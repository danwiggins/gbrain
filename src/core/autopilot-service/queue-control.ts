import { randomUUID } from 'node:crypto';
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { validatePageSlug } from '../ops/context.ts';
import { digest } from '../persistence/digest.ts';
import { isWriteRequestId } from '../persistence/types.ts';
import type { AutopilotControlService, Lease, RequiredPublication, ScheduleInput, ServiceApproval, ServiceJob, TaskPolicy } from './contracts.ts';
import { deny, lockService, QUEUE, serviceVerifier, type VerifiedService } from './authority.ts';
import { EXTRACTION_QUEUE, EXTRACTION_CHILD_QUEUE, EXTRACTION_OWNER_QUEUE } from './extraction-contract.ts';

export function assertProtectedServiceQueue(value: unknown): asserts value is string {
  if (typeof value !== 'string' || !/^[a-z][a-z0-9_-]{0,79}$/.test(value)
    || [EXTRACTION_QUEUE, EXTRACTION_CHILD_QUEUE, EXTRACTION_OWNER_QUEUE].includes(value)) {
    throw new OperationError('invalid_params', 'Invalid protected service queue.');
  }
}
/** Coupled to metadata-only startup recognition; never admit undiscoverable control work. */
export const SERVICE_TASK_HEADER_BYTES = 131072;

export interface ServiceTaskAuthority {
  version: 1;
  kind: 'autopilot_service';
  clientId: string;
  sourceId: string;
  sourceIncarnation: string;
  requestId: string;
  inputDigest: string;
  policy: TaskPolicy;
  publications: readonly RequiredPublication[];
  /** Absent on historical v1 records, whose queue remains QUEUE. */
  queue?: string;
}
type Authority = ServiceTaskAuthority;
interface Row {
  id: number; name: string; queue: string; status: string; data: Record<string, unknown>;
  submission_authority: Authority; claim_generation: string | number;
  lock_token: string | null; lock_until: Date | string | null;
  result: { claimDigest?: string; [key: string]: unknown } | null;
}
const boundedJson = <T>(value: T): T => {
  const seen = new Set<object>();
  let nodes = 0;
  let bytes = 0;
  const invalid = (): never => { throw new OperationError('invalid_params', 'Control input exceeds its finite scalar JSON contract.'); };
  const spend = (amount: number) => { bytes += amount; if (bytes > 65536) invalid(); };
  const scalar = (text: string): string => {
    if (text.length > 65536) invalid();
    for (let i = 0; i < text.length; i++) {
      const c = text.charCodeAt(i);
      if (c === 0) invalid();
      if (c >= 0xd800 && c <= 0xdbff) {
        const next = text.charCodeAt(++i);
        if (!(next >= 0xdc00 && next <= 0xdfff)) invalid();
      } else if (c >= 0xdc00 && c <= 0xdfff) invalid();
    }
    spend(Buffer.byteLength(text) + 2);
    return text;
  };
  const sanitize = (item: unknown, depth = 0): unknown => {
    if (++nodes > 4096 || depth > 32) invalid();
    if (typeof item === 'string') return scalar(item);
    if (item === null || typeof item === 'boolean' || typeof item === 'number' && Number.isFinite(item)) {
      spend(8); return item;
    }
    if (!item || typeof item !== 'object' || seen.has(item)
      || !Array.isArray(item) && Object.getPrototypeOf(item) !== Object.prototype && Object.getPrototypeOf(item) !== null) {
      return invalid();
    }
    // Global visited, not ancestor-only: a shared DAG must not expand during
    // serialization after passing a cheap depth/path check.
    seen.add(item);
    const keys = Reflect.ownKeys(item);
    if (keys.length > 4096) invalid();
    spend(2);
    const inspect = (key: string): unknown => {
      const descriptor = Object.getOwnPropertyDescriptor(item, key);
      if (!descriptor || !descriptor.enumerable || !('value' in descriptor)) return invalid();
      return sanitize(descriptor.value, depth + 1);
    };
    if (Array.isArray(item)) {
      const length = Object.getOwnPropertyDescriptor(item, 'length')?.value;
      if (!Number.isSafeInteger(length) || length < 0 || length > 4096 || keys.length !== length + 1) return invalid();
      const result: unknown[] = [];
      for (let index = 0; index < length; index++) { spend(1); result.push(inspect(String(index))); }
      return result;
    }
    const result: Record<string, unknown> = Object.create(null);
    for (const key of keys) {
      if (typeof key !== 'string') return invalid();
      scalar(key); spend(2);
      Object.defineProperty(result, key, { value: inspect(key), enumerable: true });
    }
    return result;
  };
  // Never invoke toJSON/property-get traps on the supplied object. Only the
  // fresh descriptor-value snapshot reaches the native JSON serializer.
  const encoded = JSON.stringify(sanitize(value));
  if (!encoded || Buffer.byteLength(encoded) > 65536) throw new OperationError('invalid_params', 'Control input exceeds its JSON bound.');
  return JSON.parse(encoded);
};
/** Pure validation only: trap/accessor failures never escape as backend faults. */
export function normalizeServiceControlJson<T>(value: T): T {
  try { return boundedJson(value); }
  catch (error) {
    if (error instanceof OperationError) throw error;
    throw new OperationError('invalid_params', 'Invalid finite native worker JSON.');
  }
}
function uuid(value: string): string {
  if (!isWriteRequestId(value)) throw new OperationError('invalid_params', 'A retained UUID is required.');
  return value.toLowerCase();
}
export function assertServiceTaskAuthority(row: Pick<Row, 'name' | 'queue' | 'data' | 'submission_authority'>,
  v: Pick<VerifiedService, 'clientId' | 'sourceId' | 'approval'>): Authority {
  const a = row.submission_authority;
  if (a?.version !== 1 || a.kind !== 'autopilot_service' || a.clientId !== v.clientId
    || a.sourceId !== v.sourceId || row.queue !== (a.queue ?? QUEUE)
    || a.queue !== undefined && (typeof a.queue !== 'string' || !/^[a-z][a-z0-9_-]{0,79}$/.test(a.queue))
    || a.policy?.name !== row.name || !v.approval.tasks.some(t => digest(t) === digest(a.policy))
    || a.inputDigest !== digest({ task: row.name, input: row.data, publications: a.publications })) deny('The retained service task authority differs from its original input.');
  if (!Array.isArray(a.publications) || a.policy.requiresPublication && !a.publications.length) deny('The retained original publication roster is malformed.');
  return a;
}
const authority = assertServiceTaskAuthority;

/** The native journal remains the sole publication completion authority. */
export async function assertServicePublicationReceipts(tx: BrainEngine, v: VerifiedService, a: ServiceTaskAuthority): Promise<void> {
  if (a.policy.requiresPublication && !a.publications.length) deny('This task requires authenticated publication evidence.');
  for (const p of a.publications) {
    const [native] = await tx.executeRaw<{ state: string; operation: string; source_id: string;
      source_incarnation: string; slug: string; digest: string }>(
      'SELECT state,operation,source_id,source_incarnation,slug,digest FROM persistence_requests WHERE principal_kind=$1 AND principal_id=$2 AND request_id=$3::uuid',
      ['oauth_client', v.clientId, p.requestId]);
    if (!native || native.state !== 'committed' || native.operation !== p.operation || native.source_id !== a.sourceId
      || native.source_incarnation !== p.sourceIncarnation || native.slug !== p.slug || native.digest !== p.intentDigest) deny('A required original publication is not authenticated and committed.');
  }
}
function view(row: Row, includeLease = false): ServiceJob {
  const a = row.submission_authority;
  return structuredClone({ id: Number(row.id), requestId: a.requestId, task: row.name, sourceId: a.sourceId,
    sourceIncarnation: a.sourceIncarnation, state: row.status, input: row.data, publications: a.publications,
    ...(includeLease && row.lock_token ? { lease: { jobId: Number(row.id), generation: String(row.claim_generation), token: row.lock_token } } : {}) });
}

/**
 * Owner injection only: this module never unwraps a factory facade and never
 * returns its engine. Ordinary facades still reject the control SQL. No daemon
 * or worker call site is activated by constructing this default-off component.
 */
export function createAutopilotControlService(engine: BrainEngine, options: {
  enabled?: boolean; approvals: readonly ServiceApproval[]; leaseMs?: number; queue?: string;
  /** Scheduler single flight: a NEW key whose task already has a pending row for this
   * client/source returns that row instead of inserting (checked under the grant lock). */
  singleFlight?: boolean;
}): AutopilotControlService {
  const queueName = options.queue === undefined ? QUEUE : options.queue;
  assertProtectedServiceQueue(queueName);
  const verify = serviceVerifier(engine, options.approvals);
  const enabled = options.enabled === true;
  const leaseMs = options.leaseMs ?? 30000;
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1000 || leaseMs > 300000) throw new OperationError('invalid_params', 'Invalid service lease bound.');
  const authenticated = async (token: string, role: 'scheduler' | 'worker' | 'read') => {
    if (!enabled) return deny('The autopilot control component is not activated.');
    return verify(token, role);
  };
  const retained = async (tx: BrainEngine, v: VerifiedService, id: number) => {
    if (!Number.isSafeInteger(id) || id <= 0) throw new OperationError('invalid_params', 'Invalid job identity.');
    await lockService(tx, v);
    const [row] = await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE id=$1 AND queue=$2
      AND submission_authority->>'clientId'=$3 AND submission_authority->>'sourceId'=$4 FOR UPDATE`,
      [id, queueName, v.clientId, v.sourceId]);
    if (!row) deny('The service job is not accessible.');
    const a = authority(row, v);
    const incarnation = await lockService(tx, v, a.policy, a.publications);
    if (incarnation !== a.sourceIncarnation) deny('The task source incarnation changed.');
    return row;
  };
  const leased = async (tx: BrainEngine, v: VerifiedService, lease: Lease) => {
    const row = await retained(tx, v, lease.jobId);
    if (row.status !== 'active' || row.lock_token !== lease.token || String(row.claim_generation) !== lease.generation) deny('The service lease is no longer current.');
    const [live] = await tx.executeRaw<{ live: boolean }>('SELECT lock_until>clock_timestamp() AS live FROM minion_jobs WHERE id=$1', [row.id]);
    if (!live?.live) deny('The service lease expired.');
    return row;
  };
  const finish = async (bearer: string, lease: Lease, failure?: string): Promise<ServiceJob> => {
    const v = await authenticated(bearer, 'worker');
    return engine.transaction(async tx => {
      await tx.executeRaw("SELECT set_config('synchronous_commit','on',true)");
      const previous = await retained(tx, v, lease.jobId);
      const claimDigest = digest(lease);
      if (['completed', 'failed'].includes(previous.status) && previous.result?.claimDigest === claimDigest) {
        if (previous.status === 'completed' && failure === undefined
          || previous.status === 'failed' && failure === previous.result.failure) return view(previous);
        throw new OperationError('idempotency_conflict', 'This terminal task cannot be rebound to a different completion or failure.');
      }
      const row = await leased(tx, v, lease);
      const a = row.submission_authority;
      if (!failure) await assertServicePublicationReceipts(tx, v, a);
      const [done] = await tx.executeRaw<Row>(`UPDATE minion_jobs SET status=$2,result=$3::text::jsonb,
        attempts_made=attempts_made+1,finished_at=now(),updated_at=now(),lock_until=NULL,lock_token=NULL WHERE id=$1 RETURNING *`,
        [row.id, failure ? 'failed' : 'completed', JSON.stringify({ claimDigest, ...(failure ? { failure } : { publicationRequestIds: a.publications.map(p => p.requestId) }) })]);
      return view(done);
    });
  };
  return Object.freeze({
    async schedule(bearer: string, supplied: ScheduleInput) {
      const v = await authenticated(bearer, 'scheduler');
      const input = boundedJson(supplied);
      if (Object.keys(input).sort().join(',') !== 'input,publications,requestId,task') throw new OperationError('invalid_params', 'Unexpected task input fields.');
      const requestId = uuid(input.requestId);
      const policy = v.approval.tasks.find(t => t.name === input.task);
      if (!policy || !input.input || Array.isArray(input.input) || typeof input.input !== 'object'
        || !Array.isArray(input.publications) || input.publications.length > 100
        || policy.requiresPublication && !input.publications.length) deny('The task input exceeds its protected policy.');
      const ids = new Set<string>();
      for (const p of input.publications) {
        if (!p || Object.keys(p).sort().join(',') !== 'intentDigest,operation,requestId,slug,sourceIncarnation') deny('Unexpected required publication fields.');
        if (typeof p.slug !== 'string' || typeof p.operation !== 'string' || typeof p.intentDigest !== 'string') throw new OperationError('invalid_params', 'Required publication scalar fields must be strings.');
        p.requestId = uuid(p.requestId); p.sourceIncarnation = uuid(p.sourceIncarnation);
        validatePageSlug(p.slug);
        if (p.slug !== p.slug.toLowerCase() || ids.has(p.requestId) || !policy.publicationOperations.includes(p.operation)
          || !/^[0-9a-f]{64}$/.test(p.intentDigest)) deny('Invalid required original publication.');
        ids.add(p.requestId);
      }
      return engine.transaction(async tx => {
        await tx.executeRaw("SELECT set_config('synchronous_commit','on',true)");
        const sourceIncarnation = await lockService(tx, v, policy, input.publications);
        const a: Authority = { version: 1, kind: 'autopilot_service', clientId: v.clientId, sourceId: v.sourceId,
          sourceIncarnation, requestId, policy, publications: input.publications,
          ...(queueName === QUEUE ? {} : { queue: queueName }),
          inputDigest: digest({ task: input.task, input: input.input, publications: input.publications }) };
        if (Buffer.byteLength(JSON.stringify(a)) > SERVICE_TASK_HEADER_BYTES) throw new OperationError('request_too_large', 'The original task authority exceeds its recognized private header budget.');
        const key = `${QUEUE}:${v.clientId}:${requestId}`;
        if (options.singleFlight === true) {
          const [same] = await tx.executeRaw('SELECT 1 FROM minion_jobs WHERE idempotency_key=$1', [key]);
          const [pending] = same ? [] : await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE queue=$1 AND name=$2
            AND status IN ('waiting','active','delayed','waiting-children','paused') AND submission_authority->>'kind'='autopilot_service'
            AND submission_authority->>'clientId'=$3 AND submission_authority->>'sourceId'=$4 ORDER BY id LIMIT 1`,
          [queueName, input.task, v.clientId, v.sourceId]);
          if (pending) { authority(pending, v); return view(pending); }
        }
        const inserted = await tx.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,data,submission_authority,idempotency_key)
          VALUES($1,$2,$3::text::jsonb,$4::text::jsonb,$5) ON CONFLICT(idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id`,
          [input.task, queueName, JSON.stringify(input.input), JSON.stringify(a), key]);
        if (inserted.length && input.publications.length) {
          // The task owns its original child identities BEFORE publication.
          // Serializing on this verified client's grant also prevents two
          // concurrent tasks from reserving the same child receipt identity.
          const existing = await tx.executeRaw(`SELECT 1 FROM persistence_requests WHERE principal_kind='oauth_client'
            AND principal_id=$1 AND request_id=ANY($2::uuid[]) LIMIT 1`, [v.clientId, [...ids]]);
          const reserved = await tx.executeRaw(`SELECT 1 FROM minion_jobs j,
            jsonb_array_elements(j.submission_authority->'publications') p
            WHERE j.submission_authority->>'kind'=$1 AND j.id<>$2 AND j.submission_authority->>'clientId'=$3
            AND p->>'requestId'=ANY($4::text[]) LIMIT 1`, ['autopilot_service', inserted[0].id, v.clientId, [...ids]]);
          if (existing.length || reserved.length) deny('A required publication identity was already admitted or reserved.');
        }
        const [row] = await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE idempotency_key=$1
          AND submission_authority->>'clientId'=$2 AND submission_authority->>'sourceId'=$3 FOR UPDATE`,
          [key, v.clientId, v.sourceId]);
        if (!row) throw new OperationError('idempotency_conflict', 'This task key is held by another queue or authority domain.');
        if (row.queue !== queueName) throw new OperationError('idempotency_conflict', 'This original task UUID belongs to a different protected queue.');
        if (digest(authority(row, v)) !== digest(a)) throw new OperationError('idempotency_conflict', 'This retained task key names different original input.');
        return view(row);
      });
    },
    async claim(bearer: string) {
      const v = await authenticated(bearer, 'worker');
      return engine.transaction(async tx => {
        await lockService(tx, v);
        const [candidate] = await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE queue=$1
          AND submission_authority->>'clientId'=$2 AND submission_authority->>'sourceId'=$3
          AND (status='waiting' OR status='active' AND lock_until<=clock_timestamp())
          ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1`, [queueName, v.clientId, v.sourceId]);
        if (!candidate) return null;
        const a = authority(candidate, v);
        const incarnation = await lockService(tx, v, a.policy, a.publications);
        if (incarnation !== a.sourceIncarnation) deny('The task source incarnation changed.');
        const [row] = await tx.executeRaw<Row>(`UPDATE minion_jobs SET status='active',claim_generation=claim_generation+1,
          lock_token=$2,lock_until=clock_timestamp()+($3::double precision*interval '1 millisecond'),attempts_started=attempts_started+1,
          started_at=COALESCE(started_at,now()),updated_at=now() WHERE id=$1 RETURNING *`, [candidate.id, randomUUID(), leaseMs]);
        return view(row, true);
      });
    },
    async renew(bearer: string, lease: Lease) {
      const v = await authenticated(bearer, 'worker');
      return engine.transaction(async tx => {
        const row = await leased(tx, v, lease);
        const [updated] = await tx.executeRaw<Row>(`UPDATE minion_jobs SET lock_until=clock_timestamp()+($2::double precision*interval '1 millisecond'),updated_at=now() WHERE id=$1 RETURNING *`, [row.id, leaseMs]);
        return view(updated, true);
      });
    },
    async progress(bearer: string, lease: Lease, supplied: Record<string, unknown>) {
      const v = await authenticated(bearer, 'worker');
      const value = boundedJson(supplied);
      return engine.transaction(async tx => {
        const row = await leased(tx, v, lease);
        const [updated] = await tx.executeRaw<Row>('UPDATE minion_jobs SET progress=$2::text::jsonb,updated_at=now() WHERE id=$1 RETURNING *', [row.id, JSON.stringify(value)]);
        return view(updated, true);
      });
    },
    complete: (bearer: string, lease: Lease) => finish(bearer, lease),
    async fail(bearer: string, lease: Lease, code: 'handler_failed' | 'deadline' | 'cancelled') {
      if (!['handler_failed', 'deadline', 'cancelled'].includes(code)) throw new OperationError('invalid_params', 'Invalid task failure category.');
      return finish(bearer, lease, code);
    },
    async status(bearer: string, requestId: string) {
      const v = await authenticated(bearer, 'read');
      // Read-only: no registration, transition, lease renewal or publication.
      return engine.transaction(async tx => {
        await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
        await tx.executeRaw('SELECT 1');
        const [row] = await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE queue=$1 AND idempotency_key=$2
          AND submission_authority->>'clientId'=$3 AND submission_authority->>'sourceId'=$4`,
          [queueName, `${QUEUE}:${v.clientId}:${uuid(requestId)}`, v.clientId, v.sourceId]);
        if (!row) return null;
        const a = authority(row, v);
        const incarnation = await lockService(tx, v, a.policy, a.publications, true);
        if (incarnation !== a.sourceIncarnation) deny('The retained task source is no longer accessible.');
        return view(row);
      });
    },
  });
}

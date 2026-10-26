import { randomUUID } from 'node:crypto';
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { validatePageSlug } from '../ops/context.ts';
import { digest } from '../persistence/digest.ts';
import { isWriteRequestId } from '../persistence/types.ts';
import type { AutopilotControlService, Lease, RequiredPublication, ScheduleInput, ServiceApproval, ServiceJob, TaskPolicy } from './contracts.ts';
import { deny, lockService, QUEUE, serviceVerifier, type VerifiedService } from './authority.ts';

interface Authority {
  version: 1;
  kind: 'autopilot_service';
  clientId: string;
  sourceId: string;
  sourceIncarnation: string;
  requestId: string;
  inputDigest: string;
  policy: TaskPolicy;
  publications: readonly RequiredPublication[];
}
interface Row {
  id: number; name: string; status: string; data: Record<string, unknown>;
  submission_authority: Authority; claim_generation: string | number;
  lock_token: string | null; lock_until: Date | string | null;
  result: { claimDigest?: string; [key: string]: unknown } | null;
}
const boundedJson = <T>(value: T): T => {
  const seen = new Set<object>();
  const check = (item: unknown, depth = 0): void => {
    if (item === null || typeof item === 'string' || typeof item === 'boolean') return;
    if (typeof item === 'number' && Number.isFinite(item)) return;
    if (!item || typeof item !== 'object' || seen.has(item) || depth > 64
      || !Array.isArray(item) && Object.getPrototypeOf(item) !== Object.prototype && Object.getPrototypeOf(item) !== null) {
      throw new OperationError('invalid_params', 'Control input must contain only ordinary finite JSON values.');
    }
    seen.add(item);
    const keys = Reflect.ownKeys(item);
    const inspect = (key: string | symbol) => {
      const descriptor = Object.getOwnPropertyDescriptor(item, key)!;
      if (typeof key !== 'string' || !descriptor.enumerable || !('value' in descriptor)) {
        throw new OperationError('invalid_params', 'Control input must not contain hidden or accessor JSON fields.');
      }
      check(descriptor.value, depth + 1);
    };
    if (Array.isArray(item)) {
      if (item.length > 65536 || keys.length !== item.length + 1) {
        throw new OperationError('invalid_params', 'Control arrays must contain only bounded consecutive indices.');
      }
      for (let index = 0; index < item.length; index++) {
        if (!Object.hasOwn(item, index)) throw new OperationError('invalid_params', 'Sparse control arrays are not JSON inputs.');
        inspect(String(index));
      }
    } else for (const key of keys) inspect(key);
    seen.delete(item);
  };
  check(value);
  const encoded = JSON.stringify(value);
  if (!encoded || Buffer.byteLength(encoded) > 65536) throw new OperationError('invalid_params', 'Control input exceeds its JSON bound.');
  return JSON.parse(encoded);
};
function uuid(value: string): string {
  if (!isWriteRequestId(value)) throw new OperationError('invalid_params', 'A retained UUID is required.');
  return value.toLowerCase();
}
function authority(row: Row, v: VerifiedService): Authority {
  const a = row.submission_authority;
  if (a?.version !== 1 || a.kind !== 'autopilot_service' || a.clientId !== v.clientId
    || a.sourceId !== v.sourceId || !v.approval.tasks.some(t => digest(t) === digest(a.policy))
    || a.inputDigest !== digest({ task: row.name, input: row.data, publications: a.publications })) deny('The retained service task authority differs from its original input.');
  return a;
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
  enabled?: boolean; approvals: readonly ServiceApproval[]; leaseMs?: number;
}): AutopilotControlService {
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
    const [row] = await tx.executeRaw<Row>('SELECT * FROM minion_jobs WHERE id=$1 AND queue=$2 FOR UPDATE', [id, QUEUE]);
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
      if (!failure) {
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
          inputDigest: digest({ task: input.task, input: input.input, publications: input.publications }) };
        const key = `${QUEUE}:${v.clientId}:${requestId}`;
        const inserted = await tx.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,data,submission_authority,idempotency_key)
          VALUES($1,$2,$3::text::jsonb,$4::text::jsonb,$5) ON CONFLICT(idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id`,
          [input.task, QUEUE, JSON.stringify(input.input), JSON.stringify(a), key]);
        if (inserted.length && input.publications.length) {
          // The task owns its original child identities BEFORE publication.
          // Serializing on this verified client's grant also prevents two
          // concurrent tasks from reserving the same child receipt identity.
          const existing = await tx.executeRaw(`SELECT 1 FROM persistence_requests WHERE principal_kind='oauth_client'
            AND principal_id=$1 AND request_id=ANY($2::uuid[]) LIMIT 1`, [v.clientId, [...ids]]);
          const reserved = await tx.executeRaw(`SELECT 1 FROM minion_jobs j,
            jsonb_array_elements(j.submission_authority->'publications') p
            WHERE j.queue=$1 AND j.id<>$2 AND j.submission_authority->>'clientId'=$3
            AND p->>'requestId'=ANY($4::text[]) LIMIT 1`, [QUEUE, inserted[0].id, v.clientId, [...ids]]);
          if (existing.length || reserved.length) deny('A required publication identity was already admitted or reserved.');
        }
        const [row] = await tx.executeRaw<Row>('SELECT * FROM minion_jobs WHERE idempotency_key=$1 FOR UPDATE', [key]);
        if (digest(authority(row, v)) !== digest(a)) throw new OperationError('idempotency_conflict', 'This retained task key names different original input.');
        return view(row);
      });
    },
    async claim(bearer: string) {
      const v = await authenticated(bearer, 'worker');
      return engine.transaction(async tx => {
        await lockService(tx, v);
        const [candidate] = await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE queue=$1
          AND submission_authority->>'clientId'=$2 AND (status='waiting' OR status='active' AND lock_until<=clock_timestamp())
          ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1`, [QUEUE, v.clientId]);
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
    fail(bearer: string, lease: Lease, code: 'handler_failed' | 'deadline' | 'cancelled') {
      if (!['handler_failed', 'deadline', 'cancelled'].includes(code)) throw new OperationError('invalid_params', 'Invalid task failure category.');
      return finish(bearer, lease, code);
    },
    async status(bearer: string, requestId: string) {
      const v = await authenticated(bearer, 'read');
      // Read-only: no registration, transition, lease renewal or publication.
      return engine.transaction(async tx => {
        await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
        await tx.executeRaw('SELECT 1');
        const [row] = await tx.executeRaw<Row>('SELECT * FROM minion_jobs WHERE queue=$1 AND idempotency_key=$2', [QUEUE, `${QUEUE}:${v.clientId}:${uuid(requestId)}`]);
        if (!row) return null;
        const a = authority(row, v);
        const incarnation = await lockService(tx, v, a.policy, a.publications, true);
        if (incarnation !== a.sourceIncarnation) deny('The retained task source is no longer accessible.');
        return view(row);
      });
    },
  });
}

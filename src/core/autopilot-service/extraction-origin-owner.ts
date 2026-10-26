/** Private ownership-domain bootstrap. No generic operation, provider or engine return. */
import type { BrainEngine } from '../engine.ts';
import type { AuthInfo } from '../ops/contract.ts';
import { OperationError } from '../ops/contract.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { hashToken } from '../utils.ts';
import { isValidSourceId } from '../source-id.ts';
import { digest, requireUuid } from '../persistence/digest.ts';
import { deny, lockService, QUEUE as SERVICE_QUEUE, serviceVerifier, type VerifiedService } from './authority.ts';
import { EXTRACTION_CHILD_QUEUE, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX, EXTRACTION_OWNER_KIND,
  EXTRACTION_OWNER_QUEUE, EXTRACTION_QUEUE, RESERVED_EXTRACTION_PREFIX } from './extraction-contract.ts';
import { ExtractionIntegrityError, extractionScalar, insertExtractionArtifact, readExtractionArtifact } from './extraction-plan.ts';

export const EXTRACTION_OWNER_PROTOCOL = 'native-recovery-origin-owner-v1';
export const OWNER_DOMAIN_PROOF_FILE = `${RESERVED_EXTRACTION_PREFIX}origin-domain-proof.json`;
const MAX_CONTROL_BYTES = 65536;
const MAX_BOOTSTRAP_GATES = 64;
const DOMAIN_NAME = 'extraction-origin-domain';
const QUIESCENCE = 'old-and-new-producers-stopped';

/** Protected deployment inputs, never initialize request parameters or an attestation from a client. */
export interface OwnerDomainConfig {
  protocol: typeof EXTRACTION_OWNER_PROTOCOL;
  sourceId: string;
  sourceIncarnation: string;
  deploymentEpoch: string;
}
export interface OwnerBootstrapApproval extends OwnerDomainConfig {
  version: 1;
  clientId: string;
  mode: 'require-empty';
  quiescence: typeof QUIESCENCE;
}
interface DomainProof extends OwnerBootstrapApproval {
  measuredAt: string;
  maxJobId: number;
  privateParentRows: 0;
  privateChildRows: 0;
  eventIndexRows: 0;
}
interface DomainData extends OwnerDomainConfig {
  version: 1;
  recordType: 'domain-gate';
  initializerClientId: string;
  approvalDigest: string;
  proofDigest: string;
}
interface ControlAuthority {
  version: 1;
  kind: typeof EXTRACTION_OWNER_KIND;
  recordType: 'domain-gate';
  sourceId: string;
  sourceIncarnation: string;
  controlDigest: string;
}
interface ControlRow {
  id: number;
  name: string;
  queue: string;
  status: string;
  idempotency_key: string;
  data: unknown;
  submission_authority: unknown;
}
export interface OwnerDomainStatus extends OwnerDomainConfig {
  state: 'uninitialized' | 'ready';
  gateId?: number;
  proofDigest?: string;
  /** A retained historical measurement, never a claim of current emptiness. */
  measuredAt?: string;
}
export interface OwnerDomainInitializer {
  initialize(bearer: string): Promise<OwnerDomainStatus>;
  status(bearer: string): Promise<OwnerDomainStatus>;
}
const invalid = (): never => { throw new OperationError('invalid_params', 'Invalid protected ownership initializer input.'); };
const nonempty = (): never => { throw new OperationError('ownership_domain_not_empty',
  'Private workflow history requires explicit ownership reconciliation before initialization.',
  'Preserve existing jobs and artifacts. No legacy row was ignored, retagged or deleted.'); };
function record(value: unknown, fields: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || ![null, Object.prototype].includes(Object.getPrototypeOf(value))) return invalid();
  const keys = Reflect.ownKeys(value);
  if (keys.length !== fields.length || keys.some(k => typeof k !== 'string')
    || keys.slice().sort().join(',') !== [...fields].sort().join(',')) return invalid();
  const descriptors = Object.getOwnPropertyDescriptors(value);
  const result = Object.create(null) as Record<string, unknown>;
  for (const key of fields) {
    const entry = descriptors[key];
    if (!entry?.enumerable || !('value' in entry)) return invalid();
    Object.defineProperty(result, key, { value: entry.value, enumerable: true });
  }
  return result;
}
const APPROVAL_FIELDS = ['version', 'protocol', 'clientId', 'sourceId', 'sourceIncarnation', 'deploymentEpoch', 'mode', 'quiescence'];
function approvalValue(raw: unknown): OwnerBootstrapApproval {
  try {
    const a = record(raw, APPROVAL_FIELDS);
    if (a.version !== 1 || a.protocol !== EXTRACTION_OWNER_PROTOCOL || a.mode !== 'require-empty' || a.quiescence !== QUIESCENCE) return invalid();
    const sourceId = extractionScalar(a.sourceId, 255);
    const clientId = extractionScalar(a.clientId, 255);
    if (!clientId || !isValidSourceId(sourceId)) return invalid();
    return Object.freeze({ version: 1, protocol: EXTRACTION_OWNER_PROTOCOL, clientId, sourceId,
      sourceIncarnation: requireUuid(extractionScalar(a.sourceIncarnation, 36)),
      deploymentEpoch: requireUuid(extractionScalar(a.deploymentEpoch, 36)), mode: 'require-empty', quiescence: QUIESCENCE });
  } catch { return invalid(); }
}
function domain(a: OwnerDomainConfig): OwnerDomainConfig {
  return { protocol: a.protocol, sourceId: a.sourceId, sourceIncarnation: a.sourceIncarnation, deploymentEpoch: a.deploymentEpoch };
}
export function ownerDomainKey(sourceIncarnation: string): string {
  return `${EXTRACTION_OWNER_DOMAIN_KEY_PREFIX}${requireUuid(sourceIncarnation)}`;
}
const controlColumns = `id,name,queue,status,idempotency_key,
  CASE WHEN octet_length(data::text)<=65536 THEN data ELSE NULL END AS data,
  CASE WHEN octet_length(submission_authority::text)<=65536 THEN submission_authority ELSE NULL END AS submission_authority`;
async function gateProof(tx: BrainEngine, row: ControlRow): Promise<{ data: DomainData; proof: DomainProof }> {
  try {
    const d = record(row.data, ['version', 'recordType', 'protocol', 'sourceId', 'sourceIncarnation', 'deploymentEpoch',
      'initializerClientId', 'approvalDigest', 'proofDigest']) as unknown as DomainData;
    const a = record(row.submission_authority, ['version', 'kind', 'recordType', 'sourceId', 'sourceIncarnation', 'controlDigest']) as unknown as ControlAuthority;
    const approval = approvalValue({ version: d.version, ...domain(d), clientId: d.initializerClientId, mode: 'require-empty', quiescence: QUIESCENCE });
    if (!Number.isSafeInteger(Number(row.id)) || Number(row.id) <= 0 || row.queue !== EXTRACTION_OWNER_QUEUE
      || row.name !== DOMAIN_NAME || row.status !== 'paused' || row.idempotency_key !== ownerDomainKey(d.sourceIncarnation)
      || d.recordType !== 'domain-gate' || a.version !== 1 || a.kind !== EXTRACTION_OWNER_KIND || a.recordType !== 'domain-gate'
      || a.sourceId !== d.sourceId || a.sourceIncarnation !== d.sourceIncarnation || a.controlDigest !== digest(d)
      || d.approvalDigest !== digest(approval) || typeof d.proofDigest !== 'string'
      || !/^[0-9a-f]{64}$/.test(d.proofDigest)) throw new ExtractionIntegrityError();
    const proof = await readExtractionArtifact<DomainProof>(tx, Number(row.id), OWNER_DOMAIN_PROOF_FILE, d.proofDigest, MAX_CONTROL_BYTES);
    record(proof, [...APPROVAL_FIELDS, 'measuredAt', 'maxJobId', 'privateParentRows', 'privateChildRows', 'eventIndexRows']);
    const projected = Object.fromEntries(APPROVAL_FIELDS.map(key => [key, proof[key as keyof DomainProof]]));
    if (digest(approvalValue(projected)) !== d.approvalDigest || !Number.isSafeInteger(proof.maxJobId) || proof.maxJobId < 0
      || proof.privateParentRows !== 0 || proof.privateChildRows !== 0 || proof.eventIndexRows !== 0
      || typeof proof.measuredAt !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/.test(proof.measuredAt)
      || !Number.isFinite(Date.parse(proof.measuredAt))) throw new ExtractionIntegrityError();
    return { data: d, proof };
  } catch (error) {
    if (error instanceof ExtractionIntegrityError) throw error;
    if (error instanceof OperationError && error.code === 'invalid_params') throw new ExtractionIntegrityError();
    throw error; // SQL/transient/programmer faults do not become retained-integrity authority.
  }
}
async function gateRow(tx: BrainEngine, sourceIncarnation: string): Promise<ControlRow | undefined> {
  const rows = await tx.executeRaw<ControlRow>(`SELECT ${controlColumns} FROM minion_jobs WHERE idempotency_key=$1 LIMIT 2`, [ownerDomainKey(sourceIncarnation)]);
  if (rows.length > 1) throw new ExtractionIntegrityError();
  return rows[0];
}
function ready(a: OwnerDomainConfig, row: ControlRow, proof: DomainProof): OwnerDomainStatus {
  return { ...domain(a), state: 'ready', gateId: Number(row.id), proofDigest: digest(proof), measuredAt: proof.measuredAt };
}
/** Internal metadata read only; caller supplies code-owned domain configuration, not a wire proof. */
export async function readQualifiedOwnerDomain(tx: BrainEngine, expected: OwnerDomainConfig): Promise<OwnerDomainStatus> {
  const row = await gateRow(tx, expected.sourceIncarnation);
  if (!row) throw new OperationError('ownership_domain_unqualified', 'The protected ownership domain has not been initialized.');
  const value = await gateProof(tx, row);
  if (digest(domain(value.data)) !== digest(domain(expected))) throw new ExtractionIntegrityError();
  const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [expected.sourceId]);
  if (!source || source.archived || source.incarnation !== expected.sourceIncarnation) return deny('The protected ownership source is not active.');
  return ready(expected, row, value.proof);
}

/** New and old producers must remain stopped through all planned domain bootstraps. */
export function createExtractionOwnerInitializer(engine: BrainEngine,
  options: { enabled?: boolean; approval: OwnerBootstrapApproval }): OwnerDomainInitializer {
  const approval = approvalValue(options.approval);
  if (options.enabled !== undefined && typeof options.enabled !== 'boolean') return invalid();
  const enabled = options.enabled === true;
  const base = { clientId: approval.clientId, sourceId: approval.sourceId, roles: ['scheduler' as const],
    tasks: [{ name: 'origin-owner-initialize', requiresPublication: false, publicationOperations: [] }] };
  const verify = serviceVerifier(engine, [base]);
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const active = () => { if (!enabled) return deny('The ownership initializer is not activated.'); };
  const current = async (tx: BrainEngine, v: VerifiedService) => {
    const incarnation = await lockService(tx, v);
    if (incarnation !== approval.sourceIncarnation) return deny('The protected initializer source incarnation changed.');
    const [grant] = await tx.executeRaw<{ scope: string | null; allowed_operations: string[] | null }>('SELECT scope,allowed_operations FROM oauth_clients WHERE client_id=$1', [v.clientId]);
    const [token] = await tx.executeRaw<{ scopes: string[] | null }>(`SELECT scopes FROM oauth_tokens
      WHERE token_hash=$1 AND client_id=$2 AND token_type='access' AND expires_at>EXTRACT(EPOCH FROM clock_timestamp())`, [v.tokenHash, v.clientId]);
    if (!grant || typeof grant.scope !== 'string' || !grant.scope.split(/\s+/).includes('read') || !token?.scopes?.includes('read')
      || grant.allowed_operations !== null && (!Array.isArray(grant.allowed_operations)
        || !grant.allowed_operations.every(op => typeof op === 'string') || !grant.allowed_operations.includes('extract_facts'))) return deny('The current initializer grant excludes read or extraction authority.');
  };
  return Object.freeze({
    async initialize(bearer: string) {
      if (arguments.length !== 1) return invalid();
      active(); const v = await verify(bearer, 'scheduler');
      return engine.transaction(async tx => {
        await tx.executeRaw("SELECT set_config('synchronous_commit','on',true)");
        // Exclusive source guard makes the empty measurement atomic against new
        // typed producers. Stopping old binaries remains a deployment precondition.
        const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1 FOR UPDATE', [approval.sourceId]);
        if (!source || source.archived || source.incarnation !== approval.sourceIncarnation) return deny('The protected initializer source incarnation changed.');
        await current(tx, v);
        const existing = await gateRow(tx, approval.sourceIncarnation);
        if (existing) {
          const original = await gateProof(tx, existing);
          if (original.data.approvalDigest !== digest(approval)) throw new OperationError('ownership_domain_conflict', 'This domain retains another protected initialization approval.');
          return ready(approval, existing, original.proof); // historical proof, never a fresh empty claim
        }
        const parents = await tx.executeRaw('SELECT id FROM minion_jobs WHERE queue=ANY($1::text[]) OR submission_authority->>\'kind\'=ANY($2::text[]) LIMIT 1',
          [[SERVICE_QUEUE, EXTRACTION_QUEUE, EXTRACTION_CHILD_QUEUE], ['autopilot_service', 'autopilot_extraction', 'autopilot_extraction_child']]);
        if (parents.length) return nonempty(); // no source-field absence can hide legacy parents
        const controls = await tx.executeRaw<ControlRow>(`SELECT ${controlColumns} FROM minion_jobs
          WHERE queue=$1 OR submission_authority->>'kind'=$2 ORDER BY id LIMIT 65`, [EXTRACTION_OWNER_QUEUE, EXTRACTION_OWNER_KIND]);
        if (controls.length + 1 > MAX_BOOTSTRAP_GATES) throw new OperationError('ownership_bootstrap_capacity', 'The bounded domain-gate bootstrap requires a separately qualified reconciliation lifecycle.');
        for (const row of controls) {
          if ((row.data as { recordType?: unknown } | null)?.recordType === 'event-owner') return nonempty();
          await gateProof(tx, row); // only coherent gate-only state is allowed during quiescent bootstrap
        }
        const [clock] = await tx.executeRaw<{ measured_at: string; max_job_id: number }>(`SELECT
          to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS measured_at,
          COALESCE((SELECT max(id) FROM minion_jobs),0) AS max_job_id`);
        if (!clock || typeof clock.measured_at !== 'string'
          || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/.test(clock.measured_at)
          || !Number.isSafeInteger(Number(clock.max_job_id)) || Number(clock.max_job_id) < 0) {
          throw new OperationError('storage_error', 'The ownership measurement did not return a valid bounded native clock/cutoff.');
        }
        const proof: DomainProof = { ...approval, measuredAt: clock.measured_at, maxJobId: Number(clock.max_job_id),
          privateParentRows: 0, privateChildRows: 0, eventIndexRows: 0 };
        const data: DomainData = { version: 1, recordType: 'domain-gate', ...domain(approval),
          initializerClientId: approval.clientId, approvalDigest: digest(approval), proofDigest: digest(proof) };
        const authority: ControlAuthority = { version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'domain-gate',
          sourceId: approval.sourceId, sourceIncarnation: approval.sourceIncarnation, controlDigest: digest(data) };
        await current(tx, v); // live DB clock after inventory work, before the first control write
        let inserted: ControlRow[];
        try {
          inserted = await tx.executeRaw<ControlRow>(`INSERT INTO minion_jobs(name,queue,status,data,submission_authority,idempotency_key)
            VALUES($1,$2,'paused',$3::text::jsonb,$4::text::jsonb,$5)
            ON CONFLICT(idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING *`,
            [DOMAIN_NAME, EXTRACTION_OWNER_QUEUE, JSON.stringify(data), JSON.stringify(authority), ownerDomainKey(approval.sourceIncarnation)]);
        } catch (error) {
          if (error && typeof error === 'object' && 'code' in error && error.code === '23505') {
            throw new OperationError('ownership_domain_conflict', 'A native control identity collided; the original records were preserved.');
          }
          throw error;
        }
        if (inserted.length !== 1) throw new OperationError('ownership_domain_conflict', 'A control key already exists; replay and verify its original authority.');
        await insertExtractionArtifact(tx, Number(inserted[0].id), OWNER_DOMAIN_PROOF_FILE, proof);
        return ready(approval, inserted[0], proof);
      });
    },
    async status(bearer: string) {
      if (arguments.length !== 1) return invalid();
      active();
      let auth: AuthInfo;
      try { auth = await oauth.verifyAccessToken(bearer) as unknown as AuthInfo; }
      catch { return deny('The initializer status credential is invalid or revoked.'); }
      if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== approval.clientId || auth.sourceId !== approval.sourceId
        || !auth.scopes.includes('read') || auth.fenceProjectionDegraded || auth.grantProjectionDegraded) return deny('The initializer status grant excludes this domain.');
      return engine.transaction(async tx => {
        await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'); await tx.executeRaw('SELECT 1');
        const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [approval.sourceId]);
        const [grant] = await tx.executeRaw<{ deleted_at: unknown; scope: string | null; source_id: string }>('SELECT deleted_at,scope,source_id FROM oauth_clients WHERE client_id=$1', [approval.clientId]);
        const [token] = await tx.executeRaw<{ scopes: string[] | null }>(`SELECT scopes FROM oauth_tokens WHERE token_hash=$1 AND client_id=$2
          AND token_type='access' AND expires_at>EXTRACT(EPOCH FROM clock_timestamp())`, [hashToken(bearer), approval.clientId]);
        if (!source || source.archived || source.incarnation !== approval.sourceIncarnation || !grant || grant.deleted_at != null
          || grant.source_id !== approval.sourceId || typeof grant.scope !== 'string' || !grant.scope.split(/\s+/).includes('read')
          || !token?.scopes?.includes('read')) return deny('The current initializer status grant excludes this domain.');
        const row = await gateRow(tx, approval.sourceIncarnation);
        if (!row) return { ...domain(approval), state: 'uninitialized' as const };
        const original = await gateProof(tx, row);
        if (original.data.approvalDigest !== digest(approval)) throw new OperationError('ownership_domain_conflict', 'This domain retains another protected initialization approval.');
        return ready(approval, row, original.proof);
      });
    },
  });
}

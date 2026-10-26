/** Internal fixed recovery-owner transactions, never a worker engine or generic job API. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { isValidSourceId } from '../source-id.ts';
import { digest, jsonBytes, requireUuid } from '../persistence/digest.ts';
import { deny, lockService, type VerifiedService } from './authority.ts';
import { EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_KIND, EXTRACTION_OWNER_QUEUE,
  EXTRACTION_QUEUE, RESERVED_EXTRACTION_PREFIX,
  type ExtractionAuthority, type ExtractionOwnerBinding, type ExtractionSnapshot, type ExtractionStart } from './extraction-contract.ts';
import { EXTRACTION_OWNER_PROTOCOL, readQualifiedOwnerDomain, type OwnerDomainConfig } from './extraction-origin-owner.ts';
import { ExtractionIntegrityError, extractionScalar, insertExtractionArtifact, MAX_ARTIFACT_BYTES,
  readExtractionArtifact, SNAPSHOT_FILE } from './extraction-plan.ts';
import { validateRealtimeRecoveryOrigin } from './extraction-realtime-origin.ts';

const MAX_METADATA_BYTES = 65536;
const EVENT_NAME = 'extraction-origin-owner';
const HASH = /^[0-9a-f]{64}$/;
export type IndexedOwnerCondition = 'owner_domain_missing' | 'owner_index_missing' | 'owner_presence_missing' | 'owner_binding_changed';
export class IndexedOwnerRefusal extends OperationError {
  constructor(readonly condition: IndexedOwnerCondition) {
    super('recovery_origin_integrity', 'The retained native event ownership proof is incomplete or inconsistent.',
      'Preserve original work for explicit reconciliation; no missing record authorizes a new owner.');
  }
}
interface EventOwner extends OwnerDomainConfig {
  version: 1;
  recordType: 'event-owner';
  gateId: number;
  gateProofDigest: string;
  indexKey: string;
  eventId: number;
  eventRecordDigest: string;
  slug: string;
  clientId: string;
  rootJobId: number;
  rootRequestId: string;
  rootSnapshotDigest: string;
  rootOriginDigest: string;
  tipJobId: number;
  tipRequestId: string;
  tipSnapshotDigest: string;
  tipOriginDigest: string;
  attempt: 1;
  links: [];
  presenceDigest: string;
}
interface EventPresence extends OwnerDomainConfig {
  version: 1;
  recordType: 'event-presence';
  gateId: number;
  gateProofDigest: string;
  indexId: number;
  indexKey: string;
  eventId: number;
  eventRecordDigest: string;
  clientId: string;
  rootJobId: number;
  rootRequestId: string;
  rootSnapshotDigest: string;
  rootOriginDigest: string;
}
interface IndexRow { id: number; name: string; queue: string; status: string; idempotency_key: string; data: unknown; submission_authority: unknown; }
export interface IndexedParentRow {
  id: number;
  name: string;
  status: string;
  data: ExtractionStart;
  submission_authority: ExtractionAuthority;
  claim_generation: string | number;
  lock_token: string | null;
  result: { planDigest?: string; quarantineDigest?: string; integrityFailure?: boolean; claimDigest?: string; providerClaim?: string } | null;
}
const bad = (): never => { throw new ExtractionIntegrityError(); };
const positive = (v: unknown): v is number => typeof v === 'number' && Number.isSafeInteger(v) && v > 0;
const hash = (v: unknown): v is string => typeof v === 'string' && HASH.test(v);
function shape(value: unknown, fields: string[]): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || Object.keys(value).sort().join(',') !== [...fields].sort().join(',')) return bad();
  return value as Record<string, unknown>; // parsed bounded JSONB/JSON, never a request authority
}
export function ownerEventKey(sourceIncarnation: string, eventId: number): string {
  if (!positive(eventId)) throw new TypeError('Invalid native owner event identity.');
  return `${EXTRACTION_OWNER_EVENT_KEY_PREFIX}${requireUuid(sourceIncarnation)}:${eventId}`;
}
export function ownerPresenceFile(eventId: number): string {
  if (!positive(eventId)) throw new TypeError('Invalid native owner event identity.');
  return `${RESERVED_EXTRACTION_PREFIX}origin-presence.${eventId}.json`;
}
export function ownerDomainConfig(raw: OwnerDomainConfig): OwnerDomainConfig {
  try {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)
      || Object.keys(raw).sort().join(',') !== 'deploymentEpoch,protocol,sourceId,sourceIncarnation'
      || raw.protocol !== EXTRACTION_OWNER_PROTOCOL || !isValidSourceId(raw.sourceId)) throw new Error('Invalid protected domain');
    return Object.freeze({ protocol: EXTRACTION_OWNER_PROTOCOL, sourceId: raw.sourceId,
      sourceIncarnation: requireUuid(raw.sourceIncarnation), deploymentEpoch: requireUuid(raw.deploymentEpoch) });
  } catch { throw new OperationError('invalid_params', 'Invalid protected ownership-domain configuration.'); }
}
function originalSnapshot(snapshot: ExtractionSnapshot): asserts snapshot is ExtractionSnapshot & { version: 2 } {
  try { validateRealtimeRecoveryOrigin(snapshot); }
  catch { throw new TypeError('An indexed owner requires a previously validated native recovery snapshot.'); }
  if (snapshot.version !== 2 || snapshot.recipe.visibility !== 'private') throw new TypeError('An indexed owner requires a private native recovery snapshot.');
}
function binding(raw: unknown): ExtractionOwnerBinding {
  const b = shape(raw, ['version', 'protocol', 'deploymentEpoch', 'gateId', 'gateProofDigest', 'indexId', 'indexKey',
    'presenceDigest', 'rootJobId', 'rootRequestId', 'attempt']);
  if (b.version !== 1 || b.protocol !== EXTRACTION_OWNER_PROTOCOL || b.attempt !== 1
    || !positive(b.gateId) || !positive(b.indexId) || !positive(b.rootJobId)
    || !hash(b.gateProofDigest) || !hash(b.presenceDigest) || typeof b.indexKey !== 'string'
    || typeof b.deploymentEpoch !== 'string' || typeof b.rootRequestId !== 'string') return bad();
  try { requireUuid(b.deploymentEpoch); requireUuid(b.rootRequestId); } catch { return bad(); }
  return b as unknown as ExtractionOwnerBinding;
}
async function qualified(tx: BrainEngine, config: OwnerDomainConfig) {
  try {
    const gate = await readQualifiedOwnerDomain(tx, config);
    if (gate.state !== 'ready' || !positive(gate.gateId) || !hash(gate.proofDigest)) return bad();
    return { gateId: gate.gateId, proofDigest: gate.proofDigest };
  } catch (error) {
    if (error instanceof OperationError && error.code === 'ownership_domain_unqualified') throw new IndexedOwnerRefusal('owner_domain_missing');
    if (error instanceof ExtractionIntegrityError) throw new IndexedOwnerRefusal('owner_binding_changed');
    throw error;
  }
}
const columns = `id,name,queue,status,idempotency_key,
  CASE WHEN octet_length(data::text)<=65536 THEN data ELSE NULL END AS data,
  CASE WHEN octet_length(submission_authority::text)<=65536 THEN submission_authority ELSE NULL END AS submission_authority`;
async function eventState(tx: BrainEngine, snapshot: ExtractionSnapshot & { version: 2 }, config: OwnerDomainConfig) {
  const gate = await qualified(tx, config); const key = ownerEventKey(snapshot.sourceIncarnation, snapshot.origin.failure.id);
  const indices = await tx.executeRaw<IndexRow>(`SELECT ${columns} FROM minion_jobs WHERE idempotency_key=$1 LIMIT 2`, [key]);
  const present = await tx.executeRaw<{ id: number }>('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2',
    [gate.gateId, ownerPresenceFile(snapshot.origin.failure.id)]);
  if (!indices.length && !present.length) return { gate, key, index: undefined };
  if (!indices.length) throw new IndexedOwnerRefusal('owner_index_missing');
  if (!present.length) throw new IndexedOwnerRefusal('owner_presence_missing');
  try {
    if (indices.length !== 1 || present.length !== 1) return bad();
    const row = indices[0];
    const d = shape(row.data, ['version', 'recordType', 'protocol', 'sourceId', 'sourceIncarnation', 'deploymentEpoch',
      'gateId', 'gateProofDigest', 'indexKey', 'eventId', 'eventRecordDigest', 'slug', 'clientId',
      'rootJobId', 'rootRequestId', 'rootSnapshotDigest', 'rootOriginDigest', 'tipJobId', 'tipRequestId',
      'tipSnapshotDigest', 'tipOriginDigest', 'attempt', 'links', 'presenceDigest']) as unknown as EventOwner;
    const a = shape(row.submission_authority, ['version', 'kind', 'recordType', 'sourceId', 'sourceIncarnation', 'controlDigest']);
    if (!positive(Number(row.id)) || row.name !== EVENT_NAME || row.queue !== EXTRACTION_OWNER_QUEUE || row.status !== 'paused'
      || row.idempotency_key !== key || d.version !== 1 || d.recordType !== 'event-owner' || d.protocol !== EXTRACTION_OWNER_PROTOCOL
      || d.sourceId !== config.sourceId || d.sourceIncarnation !== config.sourceIncarnation || d.deploymentEpoch !== config.deploymentEpoch
      || d.gateId !== gate.gateId || d.gateProofDigest !== gate.proofDigest || d.indexKey !== key
      || d.eventId !== snapshot.origin.failure.id || d.eventRecordDigest !== snapshot.origin.failure.recordDigest || d.slug !== snapshot.slug
      || !positive(d.rootJobId) || d.rootJobId !== d.tipJobId || d.rootRequestId !== d.tipRequestId
      || d.rootSnapshotDigest !== d.tipSnapshotDigest || d.rootOriginDigest !== d.tipOriginDigest || d.attempt !== 1
      || !Array.isArray(d.links) || d.links.length || !hash(d.presenceDigest) || !hash(d.rootSnapshotDigest) || !hash(d.rootOriginDigest)
      || a.version !== 1 || a.kind !== EXTRACTION_OWNER_KIND || a.recordType !== 'event-owner'
      || a.sourceId !== d.sourceId || a.sourceIncarnation !== d.sourceIncarnation || a.controlDigest !== digest(d)) return bad();
    const p = await readExtractionArtifact<EventPresence>(tx, gate.gateId, ownerPresenceFile(d.eventId), d.presenceDigest, MAX_METADATA_BYTES);
    shape(p, ['version', 'recordType', 'protocol', 'sourceId', 'sourceIncarnation', 'deploymentEpoch', 'gateId', 'gateProofDigest',
      'indexId', 'indexKey', 'eventId', 'eventRecordDigest', 'clientId', 'rootJobId', 'rootRequestId', 'rootSnapshotDigest', 'rootOriginDigest']);
    if (digest(p) !== digest({ version: 1, recordType: 'event-presence', ...config,
      gateId: gate.gateId, gateProofDigest: gate.proofDigest, indexId: Number(row.id), indexKey: key,
      eventId: d.eventId, eventRecordDigest: d.eventRecordDigest, clientId: d.clientId,
      rootJobId: d.rootJobId, rootRequestId: d.rootRequestId, rootSnapshotDigest: d.rootSnapshotDigest, rootOriginDigest: d.rootOriginDigest })) return bad();
    const parents = await tx.executeRaw<{ id: number; name: string; queue: string; data: unknown; submission_authority: unknown }>(`SELECT id,name,queue,
      CASE WHEN octet_length(data::text)<=65536 THEN data ELSE NULL END AS data,
      CASE WHEN octet_length(submission_authority::text)<=65536 THEN submission_authority ELSE NULL END AS submission_authority
      FROM minion_jobs WHERE id=$1`, [d.tipJobId]);
    const parent = parents[0];
    const input = parent && shape(parent.data, ['requestId', 'slug', 'task']);
    const auth = parent?.submission_authority as ExtractionAuthority | undefined;
    if (parents.length !== 1 || !input || parent.queue !== EXTRACTION_QUEUE || parent.name !== input.task
      || input.requestId !== d.tipRequestId || input.slug !== d.slug || !auth || auth.version !== 1 || auth.kind !== 'autopilot_extraction'
      || auth.discoveryVersion !== 2 || auth.clientId !== d.clientId || auth.sourceId !== d.sourceId || auth.sourceIncarnation !== d.sourceIncarnation
      || auth.requestId !== d.tipRequestId || auth.requestDigest !== digest(input) || auth.snapshotDigest !== d.tipSnapshotDigest
      || auth.originDigest !== d.tipOriginDigest || auth.originFailureId !== d.eventId || auth.originAttempt !== 1) return bad();
    const expected: ExtractionOwnerBinding = { version: 1, protocol: EXTRACTION_OWNER_PROTOCOL, deploymentEpoch: config.deploymentEpoch,
      gateId: gate.gateId, gateProofDigest: gate.proofDigest, indexId: Number(row.id), indexKey: key,
      presenceDigest: d.presenceDigest, rootJobId: d.rootJobId, rootRequestId: d.rootRequestId, attempt: 1 };
    if (digest(binding(auth.ownership)) !== digest(expected)) return bad();
    return { gate, key, index: { row, data: d, binding: expected } };
  } catch (error) {
    if (error instanceof ExtractionIntegrityError) throw new IndexedOwnerRefusal('owner_binding_changed');
    throw error;
  }
}

/** Caller already holds its S/A/J/P/E guards; this reads only exact control/header keys. */
export async function assertIndexedOwner(tx: BrainEngine, snapshot: ExtractionSnapshot, own: { id: number; authority: ExtractionAuthority }, config: OwnerDomainConfig): Promise<void> {
  originalSnapshot(snapshot);
  // Own authority faults are NOT a foreign-control custody permit.
  const ownBinding = binding(own.authority.ownership);
  if (own.authority.clientId !== snapshot.clientId || own.authority.snapshotDigest !== digest(snapshot)
    || ownBinding.indexKey !== ownerEventKey(snapshot.sourceIncarnation, snapshot.origin.failure.id)
    || ownBinding.deploymentEpoch !== config.deploymentEpoch) return bad();
  const state = await eventState(tx, snapshot, config);
  if (!state.index) throw new IndexedOwnerRefusal('owner_index_missing');
  if (state.index.data.tipJobId !== own.id || state.index.data.tipRequestId !== snapshot.requestId
    || state.index.data.tipSnapshotDigest !== digest(snapshot) || digest(state.index.binding) !== digest(ownBinding)) {
    throw new IndexedOwnerRefusal('owner_binding_changed');
  }
}

/** Internal new-parent reservation; write implementation follows producer integration. */
export async function assertEventAvailable(tx: BrainEngine, snapshot: ExtractionSnapshot, config: OwnerDomainConfig): Promise<void> {
  originalSnapshot(snapshot);
  const state = await eventState(tx, snapshot, config);
  if (state.index) throw new OperationError('recovery_origin_owned', 'This native event already has a retained indexed owner.',
    'Replay the original request or use separately qualified explicit retry; no state implicitly releases an owner.');
}

import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import type { PageType } from '../types.ts';
import { isFactsBackstopEligible } from '../facts/eligibility.ts';
import { isFactsExtractionEnabled } from '../facts/extract.ts';
import { digest, jsonBytes, sha256 } from '../persistence/digest.ts';
import type { ExtractionSnapshot } from './extraction-contract.ts';
import { EXTRACTION_QUEUE, ExtractionIntegrityError, extractionScalar, MAX_ARTIFACT_BYTES, readExtractionArtifact, SNAPSHOT_FILE } from './extraction-plan.ts';

export const REALTIME_RECOVERY_TASK = 'realtime-absorb-recovery-v2';
export const REALTIME_RECOVERED_V2 = 'facts:absorb-recovered-v2';
/** Fixed alias f; v2 timestamps NEVER cover another failure on the same slug. */
export const REALTIME_UNRESOLVED_FAILURE_SQL = `NOT EXISTS (
  SELECT 1 FROM ingest_log r WHERE r.source_id=f.source_id AND (
    (r.source_type='facts:absorb-recovered' AND r.source_ref=f.source_ref AND r.created_at>=f.created_at)
    OR (r.source_type='facts:absorb-recovered-v2' AND r.source_ref=
      (SELECT incarnation::text FROM sources WHERE id=f.source_id)||':'||f.id::text)))`;
export interface RealtimeRecoveryOrigin {
  version: 2;
  producer: typeof REALTIME_RECOVERY_TASK;
  source: 'mcp:put_page';
  sourceSession: null;
  context: null;
  sourceRef: string;
  selectedAt: string;
  failure: { id: number; createdAt: string; sourceId: string; sourceRef: string;
    sourceType: 'facts:absorb'; summaryDigest: string; recordDigest: string };
  /** A future recovery acknowledgment must cover this exact cutoff, not completion time. */
  cutoff: { failureId: number; createdAt: string };
  inputDigest: string;
  policy: { enabledAtSelection: true; eligibility: { ok: true } | { ok: false; reason: string };
    /** Absent old experimental v2 records remain unqualified, never upgraded. */
    eligibilityInput?: 'authenticated-get_page-projection'; permanentEligibilityAcknowledgment?: false;
    databaseTime: 'import-time-default'; entityPageTime: 'fact-date-or-import-time-default'; context: null };
}
interface FailureRow {
  id: number; source_id: string; source_type: string; source_ref: string;
  created_at: string; summary: string | null; pages_updated: unknown;
}
// Serialize in SQL at microsecond precision, independent of driver Date parsing
// and session timezone. Never round to JS milliseconds for lineage comparison.
const UTC_TIME = (column: string) => `to_char(${column} AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
const canonicalTime = (value: unknown): value is string => typeof value === 'string'
  && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/.test(value) && Number.isFinite(Date.parse(value));
const failureColumns = `f.id,f.source_id,f.source_type,f.source_ref,${UTC_TIME('f.created_at')} AS created_at,
  CASE WHEN octet_length(f.summary)<=65536 THEN f.summary ELSE NULL END AS summary,f.pages_updated`;
function failureProjection(row: FailureRow) {
  if (!Number.isSafeInteger(Number(row.id)) || Number(row.id) <= 0 || row.source_type !== 'facts:absorb'
    || !canonicalTime(row.created_at) || row.summary === null
    || !Array.isArray(row.pages_updated) || row.pages_updated.length > 64) throw new ExtractionIntegrityError();
  const value = { id: Number(row.id), sourceId: extractionScalar(row.source_id, 255),
    sourceType: 'facts:absorb' as const, sourceRef: extractionScalar(row.source_ref, 255),
    createdAt: row.created_at, summary: extractionScalar(row.summary),
    pagesUpdated: row.pages_updated.map(v => extractionScalar(v, 255)) };
  return { id: value.id, createdAt: value.createdAt, sourceId: value.sourceId, sourceRef: value.sourceRef,
    sourceType: value.sourceType, summaryDigest: sha256(value.summary), recordDigest: digest(value) };
}
export function recoveryInputDigest(snapshot: ExtractionSnapshot): string {
  return digest({ requestId: snapshot.requestId, clientId: snapshot.clientId, sourceId: snapshot.sourceId,
    sourceIncarnation: snapshot.sourceIncarnation, pageId: snapshot.pageId, slug: snapshot.slug,
    revision: snapshot.revision, promptSha256: snapshot.promptSha256 });
}
export function validateRealtimeRecoveryOrigin(snapshot: ExtractionSnapshot): void {
  if (snapshot.version !== 2 || !snapshot.origin || snapshot.origin.version !== 2
    || snapshot.origin.producer !== REALTIME_RECOVERY_TASK || snapshot.task !== REALTIME_RECOVERY_TASK
    || snapshot.recipe.provenance !== 'mcp:put_page' || snapshot.origin.source !== 'mcp:put_page'
    || snapshot.origin.sourceSession !== null || snapshot.origin.context !== null || snapshot.origin.sourceRef !== snapshot.slug
    || snapshot.origin.inputDigest !== recoveryInputDigest(snapshot)
    || !snapshot.origin.failure || !snapshot.origin.cutoff
    || snapshot.origin.failure.sourceId !== snapshot.sourceId || snapshot.origin.failure.sourceRef !== snapshot.slug
    || snapshot.origin.failure.sourceType !== 'facts:absorb' || snapshot.origin.cutoff.failureId !== snapshot.origin.failure.id
    || snapshot.origin.cutoff.createdAt !== snapshot.origin.failure.createdAt
    || !Number.isSafeInteger(snapshot.origin.failure.id) || snapshot.origin.failure.id <= 0
    || !canonicalTime(snapshot.origin.failure.createdAt) || !canonicalTime(snapshot.origin.selectedAt)
    || !/^[0-9a-f]{64}$/.test(snapshot.origin.failure.recordDigest) || !/^[0-9a-f]{64}$/.test(snapshot.origin.failure.summaryDigest)
    || !snapshot.origin.policy || snapshot.origin.policy.enabledAtSelection !== true
    || snapshot.origin.policy.context !== null || snapshot.origin.policy.databaseTime !== 'import-time-default'
    || snapshot.origin.policy.entityPageTime !== 'fact-date-or-import-time-default'
    || snapshot.origin.policy.eligibilityInput !== undefined && snapshot.origin.policy.eligibilityInput !== 'authenticated-get_page-projection'
    || snapshot.origin.policy.permanentEligibilityAcknowledgment !== undefined && snapshot.origin.policy.permanentEligibilityAcknowledgment !== false) throw new ExtractionIntegrityError();
  const eligibility = snapshot.origin.policy.eligibility;
  if (!eligibility || typeof eligibility !== 'object' || Array.isArray(eligibility)
    || (eligibility.ok === true ? Object.keys(eligibility).join(',') !== 'ok'
      : eligibility.ok !== false || Object.keys(eligibility).sort().join(',') !== 'ok,reason')) throw new ExtractionIntegrityError();
  if (!eligibility.ok) {
    try { extractionScalar(eligibility.reason, 512); }
    catch { throw new ExtractionIntegrityError(); }
  }
}
/** Caller already holds live credential/source and original page guards. */
export async function captureRealtimeRecoveryOrigin(tx: BrainEngine, snapshot: ExtractionSnapshot): Promise<RealtimeRecoveryOrigin> {
  if (!await isFactsExtractionEnabled(tx)) throw new OperationError('extraction_disabled', 'Automatic extraction is currently disabled; no native origin was captured.');
  const [row] = await tx.executeRaw<FailureRow>(`SELECT ${failureColumns} FROM ingest_log f
    WHERE f.source_id=$1 AND f.source_ref=$2 AND f.source_type='facts:absorb'
      AND ${REALTIME_UNRESOLVED_FAILURE_SQL}
    ORDER BY f.created_at DESC,f.id DESC LIMIT 1 FOR UPDATE OF f`, [snapshot.sourceId, snapshot.slug]);
  if (!row) throw new OperationError('recovery_origin_missing', 'No unresolved native facts absorption failure names this source page.');
  let failure;
  try { failure = failureProjection(row); }
  catch (error) {
    if (!(error instanceof ExtractionIntegrityError) && !(error instanceof OperationError && error.code === 'invalid_params')) throw error;
    throw new OperationError('recovery_origin_invalid', 'The native failure metadata is outside the bounded recovery origin contract.');
  }
  return originFromFailure(tx, snapshot, failure);
}
async function originFromFailure(tx: BrainEngine, snapshot: ExtractionSnapshot,
  failure: RealtimeRecoveryOrigin['failure']): Promise<RealtimeRecoveryOrigin> {
  const [clock] = await tx.executeRaw<{ now: string }>(`SELECT ${UTC_TIME('clock_timestamp()')} AS now`);
  let type: PageType;
  try { type = extractionScalar(snapshot.projection.type, 255) as PageType; }
  catch (error) {
    if (!(error instanceof OperationError && error.code === 'invalid_params')) throw error;
    throw new OperationError('recovery_origin_invalid', 'The native page projection is outside the bounded recovery origin contract.');
  }
  const eligibility = isFactsBackstopEligible(snapshot.slug, { type, compiled_truth: snapshot.prompt,
    frontmatter: snapshot.projection.frontmatter as Record<string, unknown> ?? {} });
  if (!eligibility.ok) extractionScalar(eligibility.reason, 512);
  return { version: 2, producer: REALTIME_RECOVERY_TASK, source: 'mcp:put_page', sourceSession: null,
    context: null, sourceRef: snapshot.slug, selectedAt: clock.now, failure,
    cutoff: { failureId: failure.id, createdAt: failure.createdAt }, inputDigest: recoveryInputDigest(snapshot),
    policy: { enabledAtSelection: true, eligibility, eligibilityInput: 'authenticated-get_page-projection',
      permanentEligibilityAcknowledgment: false,
      databaseTime: 'import-time-default', entityPageTime: 'fact-date-or-import-time-default', context: null } };
}
export class RealtimeOriginChangedError extends ExtractionIntegrityError {
  constructor(readonly condition: 'origin_missing' | 'origin_changed') { super(); }
}
/** A separate lineage fault is not proof that the current job's own bytes broke. */
export class RealtimeOwnershipRefusal extends OperationError {
  constructor(readonly condition: 'owner_unverifiable' | 'owner_duplicate' | 'owner_capacity') {
    super(condition === 'owner_capacity' ? 'recovery_origin_capacity' : 'recovery_origin_integrity',
      condition === 'owner_capacity' ? 'Retained native origin ownership exceeds its bounded validation budget.'
        : 'Retained native origin ownership cannot be uniquely verified.',
      'No owner was ignored or replaced. Preserve retained history for explicit operator reconciliation.');
  }
}
export const MAX_ORIGIN_OWNER_CANDIDATES = 64;
export const MAX_ORIGIN_OWNER_BYTES = 16 * 1024 * 1024;
/** Validate the captured row; never substitute a later native failure or page. */
export async function realtimeRecoveryOriginResolved(tx: BrainEngine, snapshot: ExtractionSnapshot): Promise<boolean> {
  validateRealtimeRecoveryOrigin(snapshot);
  if (snapshot.version !== 2) throw new ExtractionIntegrityError();
  const origin = snapshot.origin;
  const [row] = await tx.executeRaw<FailureRow>(`SELECT ${failureColumns} FROM ingest_log f
    WHERE f.id=$1 AND f.source_id=$2 AND f.source_ref=$3 AND f.source_type='facts:absorb' FOR UPDATE OF f`,
    [origin.failure.id, snapshot.sourceId, snapshot.slug]);
  if (!row) throw new RealtimeOriginChangedError('origin_missing');
  let current;
  try { current = failureProjection(row); }
  catch (error) {
    if (!(error instanceof ExtractionIntegrityError) && !(error instanceof OperationError && error.code === 'invalid_params')) throw error;
    throw new RealtimeOriginChangedError('origin_changed');
  }
  if (digest(current) !== digest(origin.failure)) throw new RealtimeOriginChangedError('origin_changed');
  const unresolved = await tx.executeRaw(`SELECT 1 FROM ingest_log f WHERE f.id=$1
    AND f.source_id=$2 AND ${REALTIME_UNRESOLVED_FAILURE_SQL}`, [origin.failure.id, snapshot.sourceId]);
  return unresolved.length === 0;
}

/**
 * Factory-only completion helper. Caller has verified the complete native
 * receipt roster and current S/A/J ownership in this SAME write transaction.
 * This function is not a public operation or a credential/receipt substitute.
 * The caller must leave its parent pending while more=true.
 */
export async function appendExactRecoveryAcknowledgments(tx: BrainEngine, snapshot: ExtractionSnapshot,
  proof: { parentJobId: number; planDigest: string }): Promise<{ acknowledged: number; more: boolean }> {
  validateRealtimeRecoveryOrigin(snapshot);
  if (snapshot.version !== 2 || !Number.isSafeInteger(proof.parentJobId) || proof.parentJobId < 1
    || !/^[a-f0-9]{64}$/.test(proof.planDigest)) throw new ExtractionIntegrityError();
  const origin = snapshot.origin;
  const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>(
    'SELECT incarnation,archived FROM sources WHERE id=$1', [snapshot.sourceId]);
  if (!source || source.archived || source.incarnation !== snapshot.sourceIncarnation) {
    throw new OperationError('source_changed', 'The original recovery source changed before acknowledgment.');
  }
  const candidates = await tx.executeRaw<{ id: number }>(`SELECT f.id FROM ingest_log f
    WHERE f.source_id=$1 AND f.source_ref=$2 AND f.source_type='facts:absorb'
      AND f.id<=$3 AND f.created_at<=$4::timestamptz AND ${REALTIME_UNRESOLVED_FAILURE_SQL}
    ORDER BY f.id LIMIT 257`, [snapshot.sourceId, snapshot.slug, origin.cutoff.failureId, origin.cutoff.createdAt]);
  const selected = candidates.slice(0, 256).map(r => Number(r.id));
  // Include original E in the same ascending lock set. Taking original first
  // and then older events could deadlock overlapping cutoff acknowledgments.
  const ids = [...new Set([...selected, origin.failure.id])].sort((a, b) => a - b);
  const locked = await tx.executeRaw<FailureRow>(`SELECT ${failureColumns} FROM ingest_log f
    WHERE f.id=ANY($1::integer[]) AND f.source_id=$2 AND f.source_type='facts:absorb'
    ORDER BY f.id FOR UPDATE OF f`, [ids, snapshot.sourceId]);
  const captured = locked.find(r => Number(r.id) === origin.failure.id);
  if (!captured || digest(failureProjection(captured)) !== digest(origin.failure)) throw new RealtimeOriginChangedError('origin_changed');
  let acknowledged = 0;
  for (const id of selected) {
    const row = locked.find(r => Number(r.id) === id);
    if (!row || row.source_ref !== snapshot.slug || row.created_at > origin.cutoff.createdAt) throw new ExtractionIntegrityError();
    // Fresh statement after E locks: another valid parent may have committed an
    // acknowledgment while this transaction waited. Never overwrite that row.
    const unresolved = await tx.executeRaw(`SELECT 1 FROM ingest_log f WHERE f.id=$1
      AND f.source_id=$2 AND ${REALTIME_UNRESOLVED_FAILURE_SQL}`, [id, snapshot.sourceId]);
    if (!unresolved.length) continue;
    const record = failureProjection(row);
    await tx.executeRaw(`INSERT INTO ingest_log(source_id,source_type,source_ref,pages_updated,summary)
      VALUES($1,$2,$3,$4::text::jsonb,$5)`, [snapshot.sourceId, REALTIME_RECOVERED_V2,
      `${snapshot.sourceIncarnation}:${id}`, JSON.stringify([snapshot.slug]), JSON.stringify({
        version: 2, protocol: 'exact-native-recovery-ack-v2', failureId: id, failureRecordDigest: record.recordDigest,
        sourceIncarnation: snapshot.sourceIncarnation, parentJobId: proof.parentJobId,
        snapshotDigest: digest(snapshot), planDigest: proof.planDigest, cutoff: origin.cutoff })]);
    acknowledged++;
  }
  return { acknowledged, more: candidates.length > selected.length };
}

/** Explicit NEW replacement intent only. Caller holds S/A/old-J/P; validate and
 * lock the exact retained event E, never select a newer failure or refresh a
 * same-key intent. The new current projection/CAS was deliberately authorized. */
export async function captureExactRealtimeRecoveryOrigin(tx: BrainEngine, snapshot: ExtractionSnapshot,
  previous: ExtractionSnapshot): Promise<RealtimeRecoveryOrigin> {
  validateRealtimeRecoveryOrigin(previous);
  if (previous.version !== 2 || snapshot.sourceId !== previous.sourceId
    || snapshot.sourceIncarnation !== previous.sourceIncarnation || snapshot.slug !== previous.slug
    || snapshot.clientId !== previous.clientId || snapshot.task !== REALTIME_RECOVERY_TASK
    || snapshot.requestId === previous.requestId) throw new ExtractionIntegrityError();
  if (!await isFactsExtractionEnabled(tx)) throw new OperationError('extraction_disabled', 'Automatic extraction is disabled; no replacement origin was captured.');
  if (await realtimeRecoveryOriginResolved(tx, previous)) throw new OperationError('recovery_origin_resolved',
    'The exact retained native failure is already resolved; no replacement was created.');
  return originFromFailure(tx, snapshot, previous.origin.failure);
}

/** Historical bounded-scan validator, retained for direct diagnostic regression
 * tests only; no src caller in the indexed-only producer. It is not a fallback.
 * Scope: attempt-1 lineage only. Any originAttempt >= 2 row is refused as
 * owner_unverifiable and a multi-attempt chain would also count as duplicate
 * owners, so it is not valid against replacement lineage and must never be
 * enabled as a replacement or indexed-owner fallback. */
export async function assertRealtimeOriginOwnership(tx: BrainEngine, snapshot: ExtractionSnapshot, ownJobId?: number): Promise<void> {
  validateRealtimeRecoveryOrigin(snapshot);
  if (snapshot.version !== 2) throw new ExtractionIntegrityError();
  const rows = await tx.executeRaw<{ id: number; name: string; data: Record<string, unknown>; submission_authority: Record<string, unknown> }>(
    `SELECT id,name,data,submission_authority FROM minion_jobs WHERE queue=$1 AND
      (((submission_authority->>'sourceId'=$2 OR submission_authority->>'sourceIncarnation'=$3)
        AND (data->>'slug'=$4 OR submission_authority->>'originFailureId'=$5)) OR id=$6) ORDER BY id LIMIT 65`,
    [EXTRACTION_QUEUE, snapshot.sourceId, snapshot.sourceIncarnation, snapshot.slug, String(snapshot.origin.failure.id), ownJobId ?? null]);
  // The extra row is only an overflow sentinel, never an ignored possible owner.
  // A new start must reserve the row/bytes it is about to retain; otherwise it
  // could admit a job that its very first discovery cannot validate.
  const newOwner = ownJobId === undefined;
  if (rows.length + Number(newOwner) > MAX_ORIGIN_OWNER_CANDIDATES) throw new RealtimeOwnershipRefusal('owner_capacity');
  const owners: number[] = [];
  let validatedBytes = newOwner ? jsonBytes(snapshot) : 0;
  if (validatedBytes > MAX_ORIGIN_OWNER_BYTES) throw new RealtimeOwnershipRefusal('owner_capacity');
  for (const row of rows) {
    try {
    const a = row.submission_authority;
    if (!a || a.version !== 1 || a.kind !== 'autopilot_extraction' || !row.data
      || typeof a.snapshotDigest !== 'string' || a.requestDigest !== digest(row.data)) throw new ExtractionIntegrityError();
    // Read actual DB length before transferring/parsing any snapshot content.
    // The full read independently caps actual bytes to defeat metadata races.
    const sizes = await tx.executeRaw<{ encoded_bytes: number | null }>(
      'SELECT octet_length(content) AS encoded_bytes FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2', [row.id, SNAPSHOT_FILE]);
    const encodedBytes = Number(sizes[0]?.encoded_bytes);
    if (sizes.length !== 1 || sizes[0].encoded_bytes === null || !Number.isSafeInteger(encodedBytes)
      || encodedBytes < 1 || encodedBytes > MAX_ARTIFACT_BYTES) throw new ExtractionIntegrityError();
    if (encodedBytes > MAX_ORIGIN_OWNER_BYTES - validatedBytes) throw new RealtimeOwnershipRefusal('owner_capacity');
    validatedBytes += encodedBytes;
    const original = await readExtractionArtifact<ExtractionSnapshot>(tx, Number(row.id), SNAPSHOT_FILE, a.snapshotDigest, encodedBytes);
    if (!original || typeof original !== 'object' || original.clientId !== a.clientId || original.sourceId !== a.sourceId || original.sourceIncarnation !== a.sourceIncarnation
      || original.slug !== row.data.slug || original.requestId !== a.requestId || original.requestId !== row.data.requestId
      || original.task !== row.name || original.task !== row.data.task || typeof original.prompt !== 'string'
      || original.promptSha256 !== sha256(original.prompt)) throw new ExtractionIntegrityError();
    if (original.version === 1) {
      if (a.discoveryVersion !== undefined || a.originDigest !== undefined || a.originFailureId !== undefined) throw new ExtractionIntegrityError();
      continue;
    }
    validateRealtimeRecoveryOrigin(original);
    if (original.version !== 2 || a.discoveryVersion !== 2 || a.originDigest !== digest(original.origin)
      || a.originFailureId !== undefined && a.originFailureId !== original.origin.failure.id
      || a.originAttempt !== undefined && a.originAttempt !== 1
      || original.origin.policy.eligibilityInput !== undefined && (a.originFailureId === undefined || a.originAttempt !== 1)) throw new ExtractionIntegrityError();
    if (original.sourceIncarnation === snapshot.sourceIncarnation && original.origin.failure.id === snapshot.origin.failure.id) owners.push(Number(row.id));
    } catch (error) {
      // SQL/auth/argument faults retain their original error classes. The old
      // checked() caller proved its own snapshot; this residual row-ID guard
      // is historical diagnostic behavior, not a live indexed boundary.
      if (!(error instanceof ExtractionIntegrityError) || Number(row.id) === ownJobId) throw error;
      throw new RealtimeOwnershipRefusal('owner_unverifiable');
    }
  }
  if (ownJobId !== undefined) {
    if (owners.length > 1) throw new RealtimeOwnershipRefusal('owner_duplicate');
    if (owners.length !== 1 || owners[0] !== ownJobId) throw new ExtractionIntegrityError();
  } else if (owners.length > 1) throw new RealtimeOwnershipRefusal('owner_duplicate');
  else if (owners.length) throw new OperationError('recovery_origin_owned', 'This native failure already has a retained discovery owner.',
    'Replay its original request. A different request cannot replace completed, failed, pending or unknown work; explicit qualified retry is required.');
}

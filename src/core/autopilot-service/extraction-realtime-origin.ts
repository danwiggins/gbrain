import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import type { PageType } from '../types.ts';
import { isFactsBackstopEligible } from '../facts/eligibility.ts';
import { digest, sha256 } from '../persistence/digest.ts';
import type { ExtractionSnapshot } from './extraction-contract.ts';
import { ExtractionIntegrityError, extractionScalar } from './extraction-plan.ts';

export const REALTIME_RECOVERY_TASK = 'realtime-absorb-recovery-v2';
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
    databaseTime: 'import-time-default'; entityPageTime: 'fact-date-or-import-time-default'; context: null };
}
interface FailureRow {
  id: number; source_id: string; source_type: string; source_ref: string;
  created_at: string; summary: string | null; pages_updated: unknown;
}
// Serialize in SQL at microsecond precision, independent of driver Date parsing
// and session timezone. Never round to JS milliseconds for lineage comparison.
const UTC_TIME = (column: string) => `to_char(${column} AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
const failureColumns = `f.id,f.source_id,f.source_type,f.source_ref,${UTC_TIME('f.created_at')} AS created_at,
  CASE WHEN octet_length(f.summary)<=65536 THEN f.summary ELSE NULL END AS summary,f.pages_updated`;
function failureProjection(row: FailureRow) {
  if (!Number.isSafeInteger(Number(row.id)) || Number(row.id) <= 0 || row.source_type !== 'facts:absorb'
    || typeof row.created_at !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/.test(row.created_at)
    || !Number.isFinite(Date.parse(row.created_at)) || row.summary === null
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
    || !snapshot.origin.policy || snapshot.origin.policy.enabledAtSelection !== true
    || snapshot.origin.policy.context !== null || snapshot.origin.policy.databaseTime !== 'import-time-default'
    || snapshot.origin.policy.entityPageTime !== 'fact-date-or-import-time-default') throw new ExtractionIntegrityError();
}
/** Caller already holds live credential/source and original page guards. */
export async function captureRealtimeRecoveryOrigin(tx: BrainEngine, snapshot: ExtractionSnapshot): Promise<RealtimeRecoveryOrigin> {
  const [row] = await tx.executeRaw<FailureRow>(`SELECT ${failureColumns} FROM ingest_log f
    WHERE f.source_id=$1 AND f.source_ref=$2 AND f.source_type='facts:absorb'
      AND NOT EXISTS (SELECT 1 FROM ingest_log r WHERE r.source_type='facts:absorb-recovered'
        AND r.source_id=f.source_id AND r.source_ref=f.source_ref AND r.created_at>=f.created_at)
    ORDER BY f.created_at DESC,f.id DESC LIMIT 1 FOR SHARE OF f`, [snapshot.sourceId, snapshot.slug]);
  if (!row) throw new OperationError('recovery_origin_missing', 'No unresolved native facts absorption failure names this source page.');
  const failure = failureProjection(row);
  const [clock] = await tx.executeRaw<{ now: string }>(`SELECT ${UTC_TIME('clock_timestamp()')} AS now`);
  return { version: 2, producer: REALTIME_RECOVERY_TASK, source: 'mcp:put_page', sourceSession: null,
    context: null, sourceRef: snapshot.slug, selectedAt: clock.now, failure,
    cutoff: { failureId: failure.id, createdAt: failure.createdAt }, inputDigest: recoveryInputDigest(snapshot),
    policy: { enabledAtSelection: true, eligibility: isFactsBackstopEligible(snapshot.slug, {
      type: snapshot.projection.type as PageType, compiled_truth: snapshot.prompt,
      frontmatter: snapshot.projection.frontmatter as Record<string, unknown> ?? {} }),
      databaseTime: 'import-time-default', entityPageTime: 'fact-date-or-import-time-default', context: null } };
}
/** Validate the captured row; never substitute a later native failure or page. */
export async function realtimeRecoveryOriginResolved(tx: BrainEngine, snapshot: ExtractionSnapshot): Promise<boolean> {
  validateRealtimeRecoveryOrigin(snapshot);
  if (snapshot.version !== 2) throw new ExtractionIntegrityError();
  const origin = snapshot.origin;
  const [row] = await tx.executeRaw<FailureRow>(`SELECT ${failureColumns} FROM ingest_log f
    WHERE f.id=$1 AND f.source_id=$2 AND f.source_ref=$3 AND f.source_type='facts:absorb' FOR SHARE OF f`,
    [origin.failure.id, snapshot.sourceId, snapshot.slug]);
  if (!row || digest(failureProjection(row)) !== digest(origin.failure)) throw new ExtractionIntegrityError();
  const resolved = await tx.executeRaw(`SELECT 1 FROM ingest_log r WHERE r.source_type='facts:absorb-recovered'
    AND r.source_id=$1 AND r.source_ref=$2 AND r.created_at>=$3::timestamptz LIMIT 1`,
    [snapshot.sourceId, snapshot.slug, origin.failure.createdAt]);
  return resolved.length > 0;
}

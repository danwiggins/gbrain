/** Protected setup and bounded maintenance continuation in the existing store.
 * No ordinary operation or generic checkpoint API exposes this lifecycle. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { assertAutomaticRetention, currentRetentionDecision } from '../retention-policy.ts';
import { pruneGenericBatch, verifyGenericRetentionCatalog, GENERIC_RETENTION_CATALOG_SQL, type GenericPruneReport } from './generic-retention.ts';
import { RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT, parseRetentionSweepHeader,
  retentionSweepUnavailable, type RetentionSweepHeader } from './retention-sweep-contract.ts';

// Changing this scope requires a new reviewed protocol, not a fresh cursor under
// the same key. It preserves the original automatic prune default statuses.
const STATUSES = ['completed', 'dead', 'cancelled'];
function approvedHours(): number {
  assertAutomaticRetention('receipt-history');
  const decision = currentRetentionDecision('receipt-history');
  if (decision.status !== 'approved-window' || !Number.isSafeInteger(decision.hours) || decision.hours! <= 0) {
    throw new OperationError('retention_held', 'Managed job retention is held by operator policy.');
  }
  return decision.hours!;
}
async function captureScope(engine: BrainEngine): Promise<{ header: RetentionSweepHeader; databaseRole: string }> {
  // One DB statement supplies its clock and ID watermark. No host clock and no
  // continuously growing admission tail can change the admitted sweep range.
  const rows = await engine.executeRaw<{ cutoff: unknown; upper_id: unknown; database_role: unknown }>(
    `SELECT to_char((statement_timestamp()-($1::double precision*interval '1 hour')) AT TIME ZONE 'UTC',
      'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS cutoff,
      COALESCE((SELECT id FROM minion_jobs ORDER BY id DESC LIMIT 1),0) AS upper_id,current_user::text AS database_role`, [approvedHours()]);
  if (!Array.isArray(rows) || rows.length !== 1 || typeof rows[0].database_role !== 'string' || !rows[0].database_role) retentionSweepUnavailable();
  return { header: parseRetentionSweepHeader([{ version: 1, cutoff: rows[0].cutoff, afterId: 0, upperId: rows[0].upper_id, state: 'running' }]),
    databaseRole: rows[0].database_role };
}
async function readLocked(engine: BrainEngine): Promise<RetentionSweepHeader> {
  const rows = await engine.executeRaw<{ fingerprint: unknown; completed_keys: unknown; state_type: unknown }>(
    'SELECT fingerprint,completed_keys,jsonb_typeof(completed_keys) AS state_type FROM op_checkpoints WHERE op=$1 ORDER BY fingerprint LIMIT 2 FOR UPDATE', [RETENTION_SWEEP_OP]);
  if (!Array.isArray(rows) || rows.length !== 1 || rows[0].fingerprint !== RETENTION_SWEEP_FINGERPRINT || rows[0].state_type !== 'array') retentionSweepUnavailable();
  const children = await engine.executeRaw('SELECT 1 FROM op_checkpoint_paths WHERE op=$1 LIMIT 1', [RETENTION_SWEEP_OP]);
  if (!Array.isArray(children) || children.length) retentionSweepUnavailable();
  return parseRetentionSweepHeader(rows[0].completed_keys);
}

/** Explicit operator/qualification initializer only, with the existing receipt
 * policy capability and a concrete operator engine. The ordinary facade cannot
 * perform this INSERT. Never called automatically by the normal runner.
 * Any existing namespace, including an empty/corrupt row, refuses replacement.
 * Restore must preserve this control row and its matching jobs snapshot. */
export async function initializeGenericRetentionSweep(engine: BrainEngine): Promise<{ header: RetentionSweepHeader; databaseRole: string }> {
  approvedHours();
  return engine.transaction(async tx => {
    verifyGenericRetentionCatalog(await tx.executeRaw<Record<string, unknown>>(GENERIC_RETENTION_CATALOG_SQL));
    const existing = await tx.executeRaw('SELECT fingerprint FROM op_checkpoints WHERE op=$1 LIMIT 1 FOR UPDATE', [RETENTION_SWEEP_OP]);
    const children = await tx.executeRaw('SELECT 1 FROM op_checkpoint_paths WHERE op=$1 LIMIT 1', [RETENTION_SWEEP_OP]);
    if (!Array.isArray(existing) || existing.length || !Array.isArray(children) || children.length) retentionSweepUnavailable();
    const scope = await captureScope(tx);
    const inserted = await tx.executeRaw<{ fingerprint: unknown }>(`INSERT INTO op_checkpoints(op,fingerprint,completed_keys,updated_at)
      VALUES($1,$2,$3::text::jsonb,now()) ON CONFLICT DO NOTHING RETURNING fingerprint`,
    [RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT, JSON.stringify([scope.header])]);
    if (!Array.isArray(inserted) || inserted.length !== 1 || inserted[0].fingerprint !== RETENTION_SWEEP_FINGERPRINT) retentionSweepUnavailable();
    return scope;
  });
}

export async function runGenericRetentionSweep(engine: BrainEngine): Promise<GenericPruneReport & { cursor: RetentionSweepHeader }> {
  approvedHours();
  return engine.transaction(async tx => {
    // Global order: single source-owned cursor first, then generic batch job IDs
    // in ascending order. No principal/source locks or private graph adoption.
    const before = await readLocked(tx);
    const admitted = before.state === 'observed-end' ? (await captureScope(tx)).header : before;
    const report = await pruneGenericBatch(tx, { olderThan: new Date(admitted.cutoff), status: STATUSES,
      afterId: admitted.afterId, upperId: admitted.upperId });
    const next: RetentionSweepHeader = { ...admitted, afterId: report.nextCursorId, state: report.remaining ? 'running' : 'observed-end' };
    const updated = await tx.executeRaw<{ fingerprint: unknown }>(`UPDATE op_checkpoints SET completed_keys=$4::text::jsonb,updated_at=now()
      WHERE op=$1 AND fingerprint=$2 AND completed_keys=$3::text::jsonb RETURNING fingerprint`,
    [RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT, JSON.stringify([before]), JSON.stringify([next])]);
    if (!Array.isArray(updated) || updated.length !== 1 || updated[0].fingerprint !== RETENTION_SWEEP_FINGERPRINT) retentionSweepUnavailable();
    return { ...report, cursor: next };
  });
}

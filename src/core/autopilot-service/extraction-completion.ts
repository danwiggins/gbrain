/** Private receipt-based completion. Discovery output alone never completes facts. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { readOriginalExtractionPlan, readVerifiedPreparedFactRequest } from '../persistence/extracted-fact-admission.ts';
import { requirePreparedFactPublication, withPreparedFactReceiptVisibility, type PreparedFactRefs } from '../persistence/extracted-fact-contract.ts';
import { authorizeStoredRequest } from '../persistence/authority.ts';
import { ExtractionIntegrityError } from './extraction-plan.ts';
import type { ProtectedOwnerRuntime } from './owner-runtime.ts';
import { createProtectedPublicationOwner, verifyProtectedExtractionParent } from './publication-owner.ts';
import { appendExactRecoveryAcknowledgments } from './extraction-realtime-origin.ts';

export interface ExtractionCompletionRef {
  parentJobId: number; snapshotDigest: string; planDigest: string;
}
export type ExtractionCompletion =
  | { state: 'pending'; committed: number; total: number; reason: 'native_receipts' | 'recovery_acknowledgments' }
  | { state: 'failed'; committed: number; total: number; reason: 'native_publication_failed' | 'discovery_failed' }
  | { state: 'skipped'; committed: 0; total: 0; reason: string; recoveryAcknowledged: false }
  | { state: 'completed'; committed: number; total: number; recoveryAcknowledged: boolean };
const corrupt = (): never => { throw new ExtractionIntegrityError(); };

/** Token refresh must already have completed outside this transaction. */
export async function completeProtectedExtraction(engine: BrainEngine, runtime: ProtectedOwnerRuntime,
  supplied: ExtractionCompletionRef): Promise<ExtractionCompletion> {
  if (!supplied || Object.keys(supplied).sort().join(',') !== 'parentJobId,planDigest,snapshotDigest') return corrupt();
  const refs = Object.freeze({ ...supplied });
  const factOwner = createProtectedPublicationOwner(runtime);
  return engine.transaction(async tx => {
    await tx.executeRaw("SELECT set_config('synchronous_commit','on',true),set_config('lock_timeout','1s',true),set_config('statement_timeout','5s',true)");
    const observed = await verifyProtectedExtractionParent(runtime, tx, refs, 'complete');
    // S/A are held by the shared guard. J is acquired in ascending order, then
    // the immutable roster is reread. No generic job control schema is used.
    const ids = [refs.parentJobId, ...observed.roster.map(c => Number(c.id))].sort((a, b) => a - b);
    const locked = await tx.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE id=ANY($1::integer[]) ORDER BY id FOR UPDATE', [ids]);
    if (locked.length !== ids.length) return corrupt();
    const original = await readOriginalExtractionPlan(tx, refs.parentJobId, refs.planDigest, refs.snapshotDigest);
    const { parent, snapshot, plan, roster } = original;
    if (digest(roster.map(c => c.id)) !== digest(observed.roster.map(c => c.id))) return corrupt();
    if (!plan.outcome.ok) return { state: 'failed', committed: 0, total: 0, reason: 'discovery_failed' };
    if (plan.outcome.completion === 'skipped') {
      // The retained v2 origin explicitly forbids permanent eligibility ACKs.
      // A skip remains visible and its original failure remains unresolved.
      return { state: 'skipped', committed: 0, total: 0, reason: plan.outcome.skipReason, recoveryAcknowledged: false };
    }
    if (!['waiting-children', 'completed'].includes(parent.status)) {
      throw new OperationError('extraction_completion_blocked', 'This original extraction no longer permits completion.');
    }
    let committed = 0;
    let failed = false;
    for (let i = 0; i < plan.reservations.length; i++) {
      const reservation = plan.reservations[i];
      const child = roster[i];
      const childRefs: PreparedFactRefs = { ...refs, childJobId: Number(child.id), ordinal: i,
        requestId: reservation.requestId, factDigest: reservation.factDigest };
      // Hold the genuine native receipt against compaction/deletion while its
      // immutable request and original artifact are checked together.
      await tx.executeRaw(`SELECT id FROM persistence_requests WHERE principal_kind='oauth_client'
        AND principal_id=$1 AND request_id=$2::uuid FOR SHARE`, [snapshot.clientId, reservation.requestId]);
      const native = await readVerifiedPreparedFactRequest(tx, childRefs, runtime.files.policy.brainId);
      if (!native) continue;
      const { row, intent } = native;
      const permit = requirePreparedFactPublication(await factOwner.guard(tx, childRefs, 'status',
        { intentDigest: digest(intent), intent }));
      await withPreparedFactReceiptVisibility(tx, row, intent, permit, () => authorizeStoredRequest(tx, row, true));
      if (row.state === 'failed' || row.state === 'conflict' || row.state === 'cancelled') { failed = true; continue; }
      if (row.state !== 'committed') continue;
      if (!row.outcome || row.outcome.prepared_intent_digest !== digest(intent)
        || row.outcome.fact_digest !== reservation.factDigest || row.outcome.parent_job_id !== refs.parentJobId
        || row.outcome.child_job_id !== childRefs.childJobId || row.outcome.ordinal !== i
        || !Number.isSafeInteger(row.outcome.fact_id) || Number(row.outcome.fact_id) < 1
        || !['inserted', 'duplicate'].includes(String(row.outcome.status))) return corrupt();
      if (!['paused', 'completed'].includes(child.status)) return corrupt();
      const reference = { requestId: row.request_id, nativeRequestId: row.id, nativeIntentDigest: row.digest,
        planDigest: refs.planDigest, factDigest: reservation.factDigest };
      if (child.status === 'completed') {
        if (digest(child.result) !== digest(reference)) return corrupt();
      } else {
        await tx.executeRaw(`UPDATE minion_jobs SET status='completed',result=$2::text::jsonb,
          finished_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$1`, [child.id, JSON.stringify(reference)]);
      }
      committed++;
    }
    const total = plan.reservations.length;
    if (failed) {
      await tx.executeRaw(`UPDATE minion_jobs SET status='failed',error_text='native_publication_failed',
        finished_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$1`, [refs.parentJobId]);
      return { state: 'failed', committed, total, reason: 'native_publication_failed' };
    }
    if (committed !== total) return { state: 'pending', committed, total, reason: 'native_receipts' };
    if (snapshot.version === 2) {
      const acknowledgment = await appendExactRecoveryAcknowledgments(tx, snapshot,
        { parentJobId: refs.parentJobId, planDigest: refs.planDigest });
      if (acknowledgment.more) return { state: 'pending', committed, total, reason: 'recovery_acknowledgments' };
    }
    // This result contains references only. Canonical commitment remains the
    // native request/receipt history; there is no replacement receipt ledger.
    await tx.executeRaw(`UPDATE minion_jobs SET status='completed',result=$2::text::jsonb,
      finished_at=COALESCE(finished_at,clock_timestamp()),updated_at=clock_timestamp() WHERE id=$1`,
    [refs.parentJobId, JSON.stringify({ ...parent.result, publicationComplete: true,
      recoveryAcknowledged: snapshot.version === 2 })]);
    return { state: 'completed', committed, total, recoveryAcknowledged: snapshot.version === 2 };
  });
}

/** Private original-plan drain. No caller body, revision, principal or SQL enters it. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { readOriginalExtractionPlan } from '../persistence/extracted-fact-admission.ts';
import type { PreparedFactAdapter, PreparedFactRefs } from '../persistence/extracted-fact-contract.ts';
import type { ProtectedOwnerRuntime } from './owner-runtime.ts';
import { EXTRACTION_QUEUE } from './extraction-contract.ts';
import { completeProtectedExtraction } from './extraction-completion.ts';
import { ExtractionIntegrityError } from './extraction-plan.ts';
import { readWorkerExecutionBinding, prepareWorkerExecutionPhase, assertWorkerExecutionPhase,
  type WorkerExecutionPermit } from './worker-extraction-permit.ts';

export type PublicationDrainResult = Readonly<{
  state: 'completed' | 'parked'; parentCount: number; committedCount: number; reason?: string;
}>;
const park = (committedCount: number, reason: string): PublicationDrainResult =>
  ({ state: 'parked', parentCount: 1, committedCount, reason });

/** A private pump selects parentId from native storage. It is not a handler argument.
 * Original native requests remain valid independently of the outer worker lease;
 * this lease gates NEW actions, never takes over durable consumer recovery. */
export async function drainOriginalExtractionPlan(engine: BrainEngine, owner: ProtectedOwnerRuntime,
  facts: PreparedFactAdapter, permit: WorkerExecutionPermit, parentId: number,
  signal?: AbortSignal): Promise<PublicationDrainResult> {
  const binding = readWorkerExecutionBinding(engine, permit);
  if (!['autopilot-cycle', 'autopilot-global-maintenance'].includes(binding.task)
    || !Number.isSafeInteger(parentId) || parentId < 1) {
    throw new OperationError('permission_denied', 'This worker cannot drain original extraction plans.');
  }
  const phase = async () => {
    signal?.throwIfAborted();
    const current = await prepareWorkerExecutionPhase(engine, permit);
    await engine.transaction(async tx => { await assertWorkerExecutionPhase(tx, current); });
  };
  await phase();
  const [header] = await engine.executeRaw<{
    snapshot_digest: string; plan_digest: string | null;
  }>(`SELECT submission_authority->>'snapshotDigest' AS snapshot_digest,
      result->>'planDigest' AS plan_digest FROM minion_jobs
    WHERE id=$1 AND queue=$2 AND submission_authority->>'clientId'=$3
      AND submission_authority->>'sourceId'=$4 AND submission_authority->>'sourceIncarnation'=$5`,
  [parentId, EXTRACTION_QUEUE, binding.clientId, binding.sourceId, binding.sourceIncarnation]);
  if (!header) throw new OperationError('permission_denied', 'The original extraction is outside this worker binding.');
  if (!header.plan_digest) return park(0, 'discovery_pending');
  const refs = { parentJobId: parentId, snapshotDigest: header.snapshot_digest, planDigest: header.plan_digest };
  const original = await readOriginalExtractionPlan(engine, parentId, refs.planDigest, refs.snapshotDigest);
  if (original.snapshot.clientId !== binding.clientId || original.snapshot.sourceId !== binding.sourceId
    || original.snapshot.sourceIncarnation !== binding.sourceIncarnation) throw new ExtractionIntegrityError();
  // Refresh only outside native transactions. Every adapter action revalidates
  // the actual original principal, grants, input and target under native locks.
  await owner.credentials.prepare(binding.clientId);
  if (!original.plan.outcome.ok) return park(0, 'discovery_failed');
  if (original.plan.outcome.completion === 'skipped') return park(0, 'discovery_skipped');
  let committed = 0;
  for (let ordinal = 0; ordinal < original.plan.reservations.length; ordinal++) {
    const reservation = original.plan.reservations[ordinal];
    const child = original.roster[ordinal];
    const childRefs: PreparedFactRefs = { ...refs, childJobId: Number(child.id), ordinal,
      requestId: reservation.requestId, factDigest: reservation.factDigest };
    await phase();
    await owner.credentials.prepare(binding.clientId);
    // Exact original retry also restarts the native consumer for a queued
    // request after process restart. It never refreshes a stale body/CAS.
    const receipt = await facts.admit(childRefs);
    if (receipt.state !== 'committed') {
      if (['failed', 'conflict', 'cancelled'].includes(receipt.state)) {
        // Record the original child's terminal failure through the same native
        // receipt completion path. Never replace its intent or mark it done.
        await phase();
        await owner.credentials.prepare(binding.clientId);
        await completeProtectedExtraction(engine, owner, refs);
        return park(committed, 'native_publication_failed');
      }
      return park(committed, 'native_receipts_pending');
    }
    committed++;
  }
  await phase();
  await owner.credentials.prepare(binding.clientId);
  const completion = await completeProtectedExtraction(engine, owner, refs);
  if (completion.state !== 'completed') return park(completion.committed, completion.reason);
  return { state: 'completed', parentCount: 1, committedCount: completion.committed };
}

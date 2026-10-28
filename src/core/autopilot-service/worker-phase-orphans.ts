/**
 * Protected `orphans` phase adapter (Track D3): the legacy read-only diagnostic,
 * retained under the job's authenticated read projection, with no writer.
 *
 * The measurement is the legacy phase's own `findOrphans`, scoped to the job's
 * bound source and to the read projection of a remote (OAuth) principal
 * (`resolveExcludePrivatePages(_, remote=true)`: private pages are excluded
 * unless the brain's remote-private-pages setting exposes them). It runs inside
 * the transaction that runs the pump's PhaseFence (live permit + cycle-lock
 * acquisition + claimed job row FOR SHARE) and is recorded insert-once as this
 * generation's outcome: counts plus a digest of the orphan slugs (no slug or
 * title is copied into the artifact). Nothing else is written.
 *
 * The verifier accepts only a recorded diagnostic that is still TRUE: it
 * re-runs the same measurement in the completion transaction and requires the
 * identical record. A brain that changed since is "not proven", never success.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { sha256, stableJson } from '../persistence/digest.ts';
import { resolveExcludePrivatePages } from '../search/private-visibility.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, readPhaseArtifact, writePhaseArtifact,
  type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export interface OrphansMeasurement {
  sourceId: string; excludePrivate: boolean;
  totalOrphans: number; totalLinkable: number; totalPages: number; excluded: number;
  /** sha256 of the sorted orphan slugs, newline-joined. */
  orphanDigest: string;
}
export interface OrphansOutcome extends PhaseHeader { disposition: 'diagnosed'; measured: OrphansMeasurement; }

async function measureOrphans(db: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<OrphansMeasurement> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>(
    'SELECT incarnation,archived FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  const excludePrivate = await resolveExcludePrivatePages(db, true);
  const { findOrphans } = await import('../../commands/orphans.ts');
  const result = await findOrphans(db, { sourceId: b.sourceId, excludePrivate });
  return { sourceId: b.sourceId, excludePrivate, totalOrphans: result.total_orphans, totalLinkable: result.total_linkable,
    totalPages: result.total_pages, excluded: result.excluded,
    orphanDigest: sha256(Buffer.from(result.orphans.map(o => o.slug).sort().join('\n'))) };
}

export async function runProtectedOrphans(raw: BrainEngine, permit: WorkerExecutionPermit, guard: PhaseFence): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const live = await prepareWorkerExecutionPhase(raw, permit);
  return raw.transaction(async (tx): Promise<PhaseRunResult> => {
    await guard.fence(tx, live);
    // Measured HERE, at the permit-checked point; the record is exactly what was measured.
    const outcome: OrphansOutcome = { ...phaseHeader('orphans', b), disposition: 'diagnosed', measured: await measureOrphans(tx, b) };
    await writePhaseArtifact(tx, b.jobId, outcomeFile('orphans', b.generation), outcome);
    return { state: 'ran', disposition: outcome.disposition };
  });
}

/** Read-only completion proof: the recorded diagnostic re-measures identically now. */
export async function verifyProtectedOrphans(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<OrphansOutcome>(tx, b.jobId, outcomeFile('orphans', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('orphans', b));
  if (outcome.disposition !== 'diagnosed') return false;
  return stableJson(await measureOrphans(tx, b)) === stableJson(outcome.measured);
}

/**
 * Factory-owned protected phase pump for `autopilot-cycle` (Track D adapters).
 *
 * Bound once per private raw engine by installProtectedWorkerRuntime; reached
 * only through the controlled job context (`runProtectedPhases`) of a job the
 * protected worker claimed. Runs the adapter phases of the job's ORIGINAL
 * whole-phase plan, in cycle order, each finite and permit-guarded. The typed
 * pause control is enforced here as well as at claim time: while paused, a plan
 * that includes any adapter phase not in `allow_phases` parks the original job
 * before ANY adapter performs a read-write transaction, provider call or
 * publication. A recorded outcome for this claim generation is never re-run.
 * Adapters run under the same per-source cycle lock runCycle takes; every
 * adapter mutation transaction re-proves that acquisition (and the claimed job
 * row) FOR SHARE, and every provider call/publication is preceded by a lock
 * refresh. A busy or lost lock parks the original job without an attempt.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { tryAcquireDbLock } from '../db-lock.ts';
import type { AutopilotPauseState } from './autopilot-pause.ts';
import { assertWorkerExecutionPhase, readWorkerExecutionBinding, shareWorkerExecutionJob, type WorkerExecutionBinding,
  type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, CycleLockLostError, outcomeFile, phaseHeader, planProtectedCyclePhases, type PhaseFence, PROTECTED_PHASES, readOriginalCycleInput,
  readPhaseArtifact, type PhaseReport, type ProtectedPhase, type WorkerPhaseResult } from './worker-phase-contract.ts';
import { runProtectedExtractFacts, verifyProtectedExtractFacts, type PhaseRunResult } from './worker-phase-facts.ts';
import { runProtectedExtractAtoms, verifyProtectedExtractAtoms, type AtomsDeps } from './worker-phase-atoms.ts';
import { plannedSkipRefusal, runProtectedSkip, SKIP_PHASES, verifyProtectedSkip, type SkipPhase } from './worker-phase-skips.ts';
import { runProtectedRecomputeEmotionalWeight, runProtectedResolveSymbolEdges, verifyProtectedRecomputeEmotionalWeight,
  verifyProtectedResolveSymbolEdges } from './worker-phase-derived.ts';
import { runProtectedOrphans, verifyProtectedOrphans } from './worker-phase-orphans.ts';
import { runProtectedConsolidate, verifyProtectedConsolidate } from './worker-phase-consolidate.ts';
import { runProtectedProposeTakes, verifyProtectedProposeTakes } from './worker-phase-propose.ts';
import { runProtectedGradeTakes, verifyProtectedGradeTakes } from './worker-phase-grade.ts';
import { runProtectedCalibrationProfile, verifyProtectedCalibrationProfile } from './worker-phase-calibration.ts';
import { runProtectedEmbed, verifyProtectedEmbed } from './worker-phase-embed.ts';
import { runProtectedSchemaSuggest, verifyProtectedSchemaSuggest } from './worker-phase-schema-suggest.ts';
import { plannedPurgeRefusal, runProtectedPurge, verifyProtectedPurge } from './worker-phase-purge.ts';
import { runProtectedConversationFactsBackfill, verifyProtectedConversationFactsBackfill } from './worker-phase-conversation-facts.ts';

const denied = (): never => { throw new OperationError('permission_denied', 'A current owner-bound native worker execution permit is required.'); };

type Run = (raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps, guard: PhaseFence,
  signal?: AbortSignal, shutdownSignal?: AbortSignal) => Promise<PhaseRunResult>;
type Verify = (tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, owner?: BrainEngine) => Promise<boolean>;
const SKIP_ADAPTERS = Object.fromEntries(SKIP_PHASES.map(phase => [phase, {
  run: ((raw, permit, _deps, guard) => runProtectedSkip(phase, raw, permit, guard)) as Run,
  verify: ((tx, b, owner) => verifyProtectedSkip(phase, tx, b, owner)) as Verify }])) as Record<SkipPhase, { run: Run; verify: Verify }>;
const ADAPTERS: Readonly<Record<ProtectedPhase, { run: Run; verify: Verify }>> = Object.freeze({
  ...SKIP_ADAPTERS,
  extract_facts: { run: (raw, permit, _deps, guard, signal, shutdown) => runProtectedExtractFacts(raw, permit, guard, signal, shutdown),
    verify: verifyProtectedExtractFacts },
  extract_atoms: { run: runProtectedExtractAtoms, verify: (tx, b, owner) => verifyProtectedExtractAtoms(tx, b, owner) },
  resolve_symbol_edges: { run: (raw, permit, _deps, guard, signal, shutdown) => runProtectedResolveSymbolEdges(raw, permit, guard, signal, shutdown),
    verify: verifyProtectedResolveSymbolEdges },
  recompute_emotional_weight: { run: (raw, permit, _deps, guard, signal, shutdown) => runProtectedRecomputeEmotionalWeight(raw, permit, guard, signal, shutdown),
    verify: verifyProtectedRecomputeEmotionalWeight },
  consolidate: { run: runProtectedConsolidate, verify: verifyProtectedConsolidate },
  propose_takes: { run: runProtectedProposeTakes, verify: verifyProtectedProposeTakes },
  grade_takes: { run: runProtectedGradeTakes, verify: verifyProtectedGradeTakes },
  calibration_profile: { run: runProtectedCalibrationProfile, verify: verifyProtectedCalibrationProfile },
  conversation_facts_backfill: { run: runProtectedConversationFactsBackfill, verify: verifyProtectedConversationFactsBackfill },
  orphans: { run: (raw, permit, _deps, guard) => runProtectedOrphans(raw, permit, guard), verify: verifyProtectedOrphans },
  embed: { run: (raw, permit, _deps, guard) => runProtectedEmbed(raw, permit, guard), verify: verifyProtectedEmbed },
  'schema-suggest': { run: (raw, permit, _deps, guard) => runProtectedSchemaSuggest(raw, permit, guard), verify: verifyProtectedSchemaSuggest },
  purge: { run: (raw, permit, _deps, guard) => runProtectedPurge(raw, permit, guard), verify: verifyProtectedPurge },
});

async function plan(db: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<readonly string[]> {
  if (b.task !== 'autopilot-cycle') return [];
  return planProtectedCyclePhases(await readOriginalCycleInput(db, b), b.sourceId);
}

export type WorkerPhasePump = (permit: WorkerExecutionPermit, pause: AutopilotPauseState,
  signal?: AbortSignal, shutdownSignal?: AbortSignal) => Promise<WorkerPhaseResult>;

export function createWorkerPhasePump(raw: BrainEngine, deps: AtomsDeps): WorkerPhasePump {
  if (isDeploymentRuntime(raw)) return denied();
  return async (permit, pause, signal, shutdownSignal) => {
    const b = readWorkerExecutionBinding(raw, permit);
    if (b.task !== 'autopilot-cycle') return denied();
    const planned = await plan(raw, b);
    const selected = PROTECTED_PHASES.filter(phase => planned.includes(phase));
    // Defense in depth behind the claim-time park: no adapter write while paused.
    if (pause.state !== 'running' && selected.some(phase => !pause.allowPhases.includes(phase))) {
      return { state: 'parked', phases: [], reason: 'autopilot_paused' };
    }
    const phases: PhaseReport[] = PROTECTED_PHASES.filter(p => !planned.includes(p)).map(phase => ({ phase, state: 'excluded' as const }));
    if (!selected.length) return { state: 'completed', phases };
    // A planned genuine-skip phase whose condition does not hold is unmigrated
    // real work, and a planned purge needs a trusted operator policy: park
    // before any adapter (and before any paid call) runs.
    const refusal = await plannedSkipRefusal(raw, b, selected) ?? plannedPurgeRefusal(raw, selected);
    if (refusal) return { state: 'parked', phases, reason: refusal };
    // The same per-source cycle lock runCycle takes: one cycle's phases at a time per source.
    const { cycleLockIdFor, LOCK_TTL_MINUTES } = await import('../cycle.ts');
    const lock = await tryAcquireDbLock(raw, cycleLockIdFor(b.sourceId), LOCK_TTL_MINUTES);
    if (!lock) return { state: 'parked', phases, reason: 'cycle_already_running' };
    const guard: PhaseFence = {
      heartbeat: async () => { if (!await lock.refresh()) throw new CycleLockLostError(); },
      fence: async (tx, phase) => {
        await assertWorkerExecutionPhase(tx, phase);
        const held = await tx.executeRaw(`SELECT 1 FROM gbrain_cycle_locks WHERE id=$1 AND acquisition_token=$2::uuid
          AND ttl_expires_at>clock_timestamp() FOR SHARE`, [lock.id, lock.acquisitionToken]);
        if (!held.length) throw new CycleLockLostError();
        await shareWorkerExecutionJob(tx, phase);
      },
    };
    try {
      for (const phase of selected) {
        signal?.throwIfAborted();
        if (shutdownSignal?.aborted) return { state: 'parked', phases, reason: 'worker_shutdown' };
        const recorded = await readPhaseArtifact<{ disposition?: unknown }>(raw, b.jobId, outcomeFile(phase, b.generation));
        if (recorded) {
          assertHeader(recorded, phaseHeader(phase, b));
          phases.push({ phase, state: 'replayed', disposition: String(recorded.disposition) });
          continue;
        }
        const result = await ADAPTERS[phase].run(raw, permit, deps, guard, signal, shutdownSignal);
        if (result.state === 'parked') return { state: 'parked', phases, reason: result.reason ?? 'native_receipts_pending' };
        phases.push({ phase, state: 'ran', disposition: result.disposition });
        await guard.heartbeat();
      }
    } catch (error) {
      if (error instanceof CycleLockLostError) return { state: 'parked', phases, reason: 'cycle_lock_lost' };
      throw error;
    } finally { await lock.release(); }
    return { state: 'completed', phases };
  };
}

/**
 * Completion-verifier entry for one adapter phase (read-only savepoint). A phase
 * the original plan excludes is a genuine exclusion; otherwise the adapter's
 * native proof decides. Integrity and pending-receipt conditions throw.
 */
export async function verifyProtectedPhase(phase: ProtectedPhase, tx: BrainEngine, b: Readonly<WorkerExecutionBinding>,
  owner?: BrainEngine): Promise<boolean> {
  // Adapters run only inside autopilot-cycle jobs: another task's (empty) plan is no exclusion proof.
  if (b.task !== 'autopilot-cycle') return false;
  if (!(await plan(tx, b)).includes(phase)) return true;
  return ADAPTERS[phase].verify(tx, b, owner);
}

/**
 * Factory-owned runtime binding for the protected unattended tasks
 * (autopilot-cycle, autopilot-global-maintenance, embed-backfill).
 *
 * Installed exactly once per private raw engine by bindFactoryAutopilotRuntime
 * after the protected owner initialized. Nothing here is reachable from a
 * handler, a JobContext, an HTTP operation or the deployment facade: handlers
 * only see the finite controlled-context calls that route back to these pumps.
 *
 * Scope rules (all native, immutable, server-owned; never a handler argument):
 *  - extraction: protected extraction parents of the job's own OAuth client,
 *    source and incarnation, admitted no later than this job, with a frozen
 *    plan that still needs native publication (children awaiting receipts, or
 *    a zero-fact provider plan without its receipt-based completion stamp).
 *    Intentional discovery skips stay visible and are not publication work.
 *  - embedding: embedding effects of the job's own source/incarnation whose
 *    native request was admitted no later than this job.
 */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { OperationError } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { readOriginalExtractionPlan, readVerifiedPreparedFactRequest } from '../persistence/extracted-fact-admission.ts';
import type { PreparedFactAdapter, PreparedFactRefs } from '../persistence/extracted-fact-contract.ts';
import { runPersistenceEffects } from '../persistence/effects.ts';
import { localHostId } from '../persistence/identity.ts';
import { getCurrentBudgetTracker, withBudgetTracker } from '../ai/gateway.ts';
import type { ProtectedOwnerRuntime } from './owner-runtime.ts';
import { EXTRACTION_QUEUE } from './extraction-contract.ts';
import { ExtractionIntegrityError, PLAN_FILE } from './extraction-plan.ts';
import { drainOriginalExtractionPlan } from './extraction-publication-drain.ts';
import { WorkerTaskParkedError } from './worker-task-parked.ts';
import { bindWorkerTaskCompletion, type WorkerCompletionDecision, type WorkerTaskCompletionVerifier } from './worker-completion.ts';
import { PROTECTED_PHASES } from './worker-phase-contract.ts';
import { createWorkerPhasePump, verifyProtectedPhase } from './worker-phase-pump.ts';
import { bindProtectedPackSource, ownerPackSource } from './worker-phase-skips.ts';
import { bindProtectedRetentionPolicySource } from './worker-phase-purge.ts';
import { inspectRetentionPolicy } from '../retention-policy.ts';
import { assertWorkerExecutionPhase, bindWorkerEmbeddingMaintenancePump, bindWorkerExtractionPump, bindWorkerPhasePump, prepareWorkerExecutionPhase,
  readWorkerExecutionBinding, type WorkerEmbeddingMaintenanceResult, type WorkerExecutionBinding, type WorkerExecutionPermit,
  type WorkerExtractionResult } from './worker-extraction-permit.ts';

/** Bounded per-run work; anything beyond parks the original job without an attempt. */
export const WORKER_EXTRACTION_PARENT_LIMIT = 64;
export const WORKER_EMBEDDING_ITERATION_LIMIT = 64;
const RECEIPT_WAIT_POLLS = 40;
const RECEIPT_WAIT_MS = 250;
const EMBEDDING_RUN_MS = 10 * 60_000;
const EXTRACTION_TASKS = ['autopilot-cycle', 'autopilot-global-maintenance'];

const denied = (): never => { throw new OperationError('permission_denied', 'A current owner-bound native worker execution permit is required.'); };
const corrupt = (): never => { throw new ExtractionIntegrityError(); };

interface ParentRow { id: number; plan_digest: string; snapshot_digest: string; }

/** Publication-pending protected parents bound to this worker task (read-only SQL). */
async function pendingExtractionParents(db: BrainEngine, b: Readonly<WorkerExecutionBinding>, limit: number): Promise<ParentRow[]> {
  return db.executeRaw<ParentRow>(`SELECT e.id,e.result->>'planDigest' AS plan_digest,
      e.submission_authority->>'snapshotDigest' AS snapshot_digest
    FROM minion_jobs e WHERE e.queue=$1 AND e.submission_authority->>'kind'='autopilot_extraction'
      AND e.submission_authority->>'clientId'=$2 AND e.submission_authority->>'sourceId'=$3
      AND e.submission_authority->>'sourceIncarnation'=$4
      AND e.result->>'planDigest' IS NOT NULL
      AND COALESCE(e.result->>'integrityFailure','false')<>'true'
      AND COALESCE(e.result->>'publicationComplete','false')<>'true'
      AND e.created_at<=(SELECT j.created_at FROM minion_jobs j WHERE j.id=$5)
      AND (e.status='waiting-children' OR e.status='completed' AND NOT EXISTS (
        SELECT 1 FROM minion_attachments a WHERE a.job_id=e.id AND a.filename=$6 AND a.sha256=e.result->>'planDigest'
          AND convert_from(a.content,'UTF8')::jsonb #>> '{outcome,completion}'='skipped'))
    ORDER BY e.id LIMIT $7`,
  [EXTRACTION_QUEUE, b.clientId, b.sourceId, b.sourceIncarnation, b.jobId, PLAN_FILE, limit]);
}

/** Owner pump: selects parents from native storage, drains each original plan. */
export function createWorkerExtractionPump(raw: BrainEngine, owner: ProtectedOwnerRuntime, facts: PreparedFactAdapter) {
  if (isDeploymentRuntime(raw)) return denied();
  return async (permit: WorkerExecutionPermit, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerExtractionResult> => {
    const b = readWorkerExecutionBinding(raw, permit);
    if (!EXTRACTION_TASKS.includes(b.task)) return denied();
    const parents = await pendingExtractionParents(raw, b, WORKER_EXTRACTION_PARENT_LIMIT + 1);
    let parentCount = 0; let committedCount = 0; let reason: string | undefined;
    for (const parent of parents.slice(0, WORKER_EXTRACTION_PARENT_LIMIT)) {
      let drained;
      for (let poll = 0; ; poll++) {
        signal?.throwIfAborted();
        if (shutdownSignal?.aborted) return { state: 'parked', parentCount, committedCount, reason: 'worker_shutdown' };
        drained = await drainOriginalExtractionPlan(raw, owner, facts, permit, Number(parent.id), signal);
        // Exact original replay only re-observes the native consumer; nothing
        // is resubmitted and no provider is invoked while a receipt is pending.
        if (drained.state !== 'parked' || drained.reason !== 'native_receipts_pending' || poll >= RECEIPT_WAIT_POLLS) break;
        await Bun.sleep(RECEIPT_WAIT_MS);
      }
      parentCount++;
      committedCount += drained.committedCount;
      if (drained.state === 'parked') reason ??= drained.reason ?? 'native_receipts_pending';
    }
    if (parents.length > WORKER_EXTRACTION_PARENT_LIMIT) reason ??= 'extraction_backlog';
    return reason ? { state: 'parked', parentCount, committedCount, reason } : { state: 'completed', parentCount, committedCount };
  };
}

interface EffectRow { id: number; state: string; error_code: string | null; budget_stop: boolean; claimable: boolean; }
/** Embedding effects this job is responsible for: own source/incarnation, admitted no later than the job. */
async function boundEmbeddingEffects(db: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<EffectRow[]> {
  return db.executeRaw<EffectRow>(`SELECT e.id,e.state,e.error_code,
      (e.state='queued' AND e.error_code='job_budget_exhausted' AND j.started_at IS NOT NULL AND e.updated_at>=j.started_at) AS budget_stop,
      ((e.state='queued' OR e.state='running' AND e.claim_expires_at<now()) AND e.next_attempt_at<=now() AND e.recovery IS NULL) AS claimable
    FROM persistence_effects e JOIN persistence_requests r ON r.id=e.request_id JOIN minion_jobs j ON j.id=$1
    WHERE e.kind='embedding' AND e.source_id=$2 AND e.source_incarnation=$3::uuid AND r.created_at<=j.created_at
    ORDER BY e.id`, [b.jobId, b.sourceId, b.sourceIncarnation]);
}
const open = (e: EffectRow) => e.state === 'queued' || e.state === 'running';

/** Owner pump for the embed-backfill source job. Runs under the handler's
 * existing BudgetTracker; BudgetExhausted propagates to the handler unchanged. */
export function createWorkerEmbeddingPump(raw: BrainEngine, config: GBrainConfig) {
  if (isDeploymentRuntime(raw)) return denied();
  return async (permit: WorkerExecutionPermit, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerEmbeddingMaintenanceResult> => {
    const b = readWorkerExecutionBinding(raw, permit);
    if (b.task !== 'embed-backfill') return denied();
    const tracker = getCurrentBudgetTracker();
    if (!tracker) throw new OperationError('maintenance_job_budget_required', 'Protected embedding requires the existing source-job budget scope.');
    const hostId = localHostId();
    const initial = (await boundEmbeddingEffects(raw, b)).filter(open);
    const assigned = new Set(initial.map(e => Number(e.id)));
    const stopAt = Math.min(Date.now() + EMBEDDING_RUN_MS, b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - 30_000);
    let backlog = false;
    for (let iteration = 0; ; iteration++) {
      signal?.throwIfAborted();
      if (shutdownSignal?.aborted) return { state: 'parked', requestCount: assigned.size, committedCount: 0, reason: 'worker_shutdown' };
      const current = await boundEmbeddingEffects(raw, b);
      if (!current.some(e => e.claimable)) break;
      if (iteration >= WORKER_EMBEDDING_ITERATION_LIMIT || Date.now() >= stopAt) { backlog = true; break; }
      // A fresh live-permit phase precedes every claim; the admit hook re-proves
      // it inside the transaction that reserves any NEW paid maintenance attempt.
      const phase = await prepareWorkerExecutionPhase(raw, permit);
      await withBudgetTracker(tracker, () => runPersistenceEffects(raw, config, {
        hostId, embeddingSourceId: b.sourceId, limit: 1, signal,
        admit: async (tx, effect) => {
          if (effect.kind !== 'embedding' || effect.source_id !== b.sourceId || effect.source_incarnation !== b.sourceIncarnation) return denied();
          await assertWorkerExecutionPhase(tx, phase);
        },
      }));
    }
    const final = await boundEmbeddingEffects(raw, b);
    const committedCount = final.filter(e => assigned.has(Number(e.id)) && e.state === 'committed').length;
    const pending = final.filter(open);
    if (pending.length) {
      const reason = pending.some(e => e.error_code === 'projection_pending') ? 'projection_pending'
        : backlog ? 'embedding_backlog' : 'native_effects_pending';
      return { state: 'parked', requestCount: assigned.size, committedCount, reason };
    }
    return { state: 'completed', requestCount: assigned.size, committedCount };
  };
}

/** Read-only receipt proof of a parent the native completion already stamped. */
async function verifyPublishedParent(tx: BrainEngine, parentId: number, planDigest: string, snapshotDigest: string, brainId: string): Promise<void> {
  const { parent, snapshot, plan, roster } = await readOriginalExtractionPlan(tx, parentId, planDigest, snapshotDigest);
  const result = parent.result as Record<string, unknown> | null;
  if (parent.status !== 'completed' || result?.publicationComplete !== true
    || result.recoveryAcknowledged !== (snapshot.version === 2)
    || !plan.outcome.ok || plan.outcome.completion !== 'provider') return corrupt();
  for (let i = 0; i < plan.reservations.length; i++) {
    const reservation = plan.reservations[i]; const child = roster[i];
    const refs: PreparedFactRefs = { parentJobId: parentId, childJobId: Number(child.id), ordinal: i, requestId: reservation.requestId,
      factDigest: reservation.factDigest, planDigest, snapshotDigest };
    const native = await readVerifiedPreparedFactRequest(tx, refs, brainId);
    if (!native) return corrupt();
    const { row, intent } = native;
    if (row.state !== 'committed' || !row.outcome || row.outcome.prepared_intent_digest !== digest(intent)
      || row.outcome.fact_digest !== reservation.factDigest || row.outcome.parent_job_id !== parentId
      || row.outcome.child_job_id !== refs.childJobId || row.outcome.ordinal !== i
      || !Number.isSafeInteger(row.outcome.fact_id) || Number(row.outcome.fact_id) < 1
      || !['inserted', 'duplicate'].includes(String(row.outcome.status))) return corrupt();
    const reference = { requestId: row.request_id, nativeRequestId: row.id, nativeIntentDigest: row.digest, planDigest,
      factDigest: reservation.factDigest };
    if (child.status !== 'completed' || digest(child.result) !== digest(reference)) return corrupt();
  }
}

/**
 * Phase-adapter hook point. The original whole-phase plan of a protected cycle
 * or global-maintenance job is its admitted input; until a native outcome
 * verifier exists here for EVERY phase that plan could configure, completion
 * proves only the protected extraction-publication phase plus the adapter
 * phases below, and never stamps source-cycle or global freshness. The required
 * set is deliberately the full superset (never narrower than the original
 * plan's normalized phases). Every installed verifier runs on every completion,
 * even when another phase is still unverified, so an adapter's pending receipt
 * parks the job and a mismatched artifact refuses it.
 */
export type WorkerPhaseOutcomeVerifier = (tx: BrainEngine, binding: Readonly<WorkerExecutionBinding>, owner: BrainEngine) => Promise<boolean>;
const PHASE_OUTCOME_VERIFIERS: ReadonlyMap<string, WorkerPhaseOutcomeVerifier> = new Map(PROTECTED_PHASES.map(phase =>
  [phase, (tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, owner: BrainEngine) => verifyProtectedPhase(phase, tx, b, owner)]));
async function requiredPhases(task: string): Promise<readonly string[]> {
  const { ALL_PHASES, MAINTENANCE_PHASES } = await import('../cycle.ts');
  return task === 'autopilot-cycle' ? ALL_PHASES : MAINTENANCE_PHASES;
}

export interface PhaseVerifierCoverage { task: string; verified: string[]; unverified: string[]; }
/**
 * Doctor visibility: per protected task, which required phases have an outcome
 * verifier that can prove them. Phase adapters run only inside autopilot-cycle
 * jobs, so global maintenance has none yet. Freshness stamps only when a task's
 * `unverified` list is empty.
 */
export async function protectedPhaseVerifierCoverage(): Promise<PhaseVerifierCoverage[]> {
  const coverage: PhaseVerifierCoverage[] = [];
  for (const task of EXTRACTION_TASKS) {
    const required = await requiredPhases(task);
    const verified = task === 'autopilot-cycle' ? required.filter(p => PHASE_OUTCOME_VERIFIERS.has(p)) : [];
    coverage.push({ task, verified, unverified: required.filter(p => !verified.includes(p)) });
  }
  return coverage;
}

/** Native completion proof. Runs inside the completion TX under a READ ONLY savepoint. */
/**
 * `missingPhaseVerifiers` is a TEST SEAM for suites that construct their own verifier (production's
 * installProtectedWorkerRuntime never passes it): it supplies a verifier ONLY for a required phase that has no
 * production verifier yet, so a suite can exercise the freshness stamp before the last lane lands. It can never
 * replace an installed verifier.
 */
export function createWorkerCompletionVerifier(raw: BrainEngine, brainId: string,
  missingPhaseVerifiers?: ReadonlyMap<string, WorkerPhaseOutcomeVerifier>): WorkerTaskCompletionVerifier {
  if (isDeploymentRuntime(raw)) return denied();
  return async (tx, permit): Promise<WorkerCompletionDecision> => {
    const b = readWorkerExecutionBinding(raw, permit);
    const [brain] = await tx.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
    if (brain?.brain_id !== brainId) return denied();
    if (b.task === 'embed-backfill') {
      const effects = await boundEmbeddingEffects(tx, b);
      const pending = effects.filter(open);
      // Complete only when every assigned effect is terminal, or this claim
      // retained an actual source-job budget stop and nothing remains in flight.
      const budgetStopped = effects.some(e => e.budget_stop) && !pending.some(e => e.state === 'running');
      if (pending.length && !budgetStopped) throw new WorkerTaskParkedError('native_effects_pending');
      return { freshness: 'none' };
    }
    if (!EXTRACTION_TASKS.includes(b.task)) return denied();
    const pending = await pendingExtractionParents(tx, b, 1);
    if (pending.length) throw new WorkerTaskParkedError('native_receipts_pending');
    // Parents whose receipt-based completion landed during this claim: re-prove
    // every native receipt and child reference read-only before completing.
    const published = await tx.executeRaw<ParentRow>(`SELECT e.id,e.result->>'planDigest' AS plan_digest,
        e.submission_authority->>'snapshotDigest' AS snapshot_digest
      FROM minion_jobs e JOIN minion_jobs j ON j.id=$5
      WHERE e.queue=$1 AND e.submission_authority->>'kind'='autopilot_extraction'
        AND e.submission_authority->>'clientId'=$2 AND e.submission_authority->>'sourceId'=$3
        AND e.submission_authority->>'sourceIncarnation'=$4 AND e.created_at<=j.created_at
        AND e.status='completed' AND COALESCE(e.result->>'publicationComplete','false')='true'
        AND j.started_at IS NOT NULL AND e.updated_at>=j.started_at
      ORDER BY e.id LIMIT $6`,
    [EXTRACTION_QUEUE, b.clientId, b.sourceId, b.sourceIncarnation, b.jobId, WORKER_EXTRACTION_PARENT_LIMIT + 1]);
    if (published.length > WORKER_EXTRACTION_PARENT_LIMIT) throw new WorkerTaskParkedError('extraction_backlog');
    for (const parent of published) await verifyPublishedParent(tx, Number(parent.id), parent.plan_digest, parent.snapshot_digest, brainId);
    const phases = await requiredPhases(b.task);
    let complete = phases.length > 0;
    for (const phase of phases) {
      const verify = PHASE_OUTCOME_VERIFIERS.get(phase) ?? missingPhaseVerifiers?.get(phase);
      if (!verify) { complete = false; continue; }
      if (!await verify(tx, b, raw)) complete = false;
    }
    if (!complete) return { freshness: 'none' };
    return { freshness: b.task === 'autopilot-cycle' ? 'source-cycle' : 'global-maintenance' };
  };
}

const installed = new WeakMap<BrainEngine, ProtectedOwnerRuntime>();
/** Exactly once per raw engine; a different owner can never rebind the pumps/verifier. */
export function installProtectedWorkerRuntime(raw: BrainEngine, owner: ProtectedOwnerRuntime,
  facts: PreparedFactAdapter, config: GBrainConfig): void {
  if (isDeploymentRuntime(raw)) return denied();
  const prior = installed.get(raw);
  if (prior) {
    if (prior !== owner) throw new OperationError('worker_binding_changed', 'The protected worker runtime is immutable until engine restart.');
    return;
  }
  bindWorkerExtractionPump(raw, createWorkerExtractionPump(raw, owner, facts));
  bindWorkerEmbeddingMaintenancePump(raw, createWorkerEmbeddingPump(raw, config));
  bindWorkerPhasePump(raw, createWorkerPhasePump(raw, { config, credential: {
    prepare: clientId => owner.credentials.prepare(clientId), current: clientId => owner.credentials.current(clientId) } }));
  bindProtectedPackSource(raw, ownerPackSource());
  bindProtectedRetentionPolicySource(raw, inspectRetentionPolicy);
  bindWorkerTaskCompletion(raw, createWorkerCompletionVerifier(raw, owner.files.policy.brainId));
  installed.set(raw, owner);
}

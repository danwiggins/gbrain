/** Owner-only bridge to the private extraction pump. JSON copies are never capabilities. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { normalizeServiceControlJson } from './queue-control.ts';
import type { AutopilotPauseState } from './autopilot-pause.ts';
import type { WorkerPhaseResult } from './worker-phase-contract.ts';
import { assertWorkerQueueOwner, assertWorkerQueueRow, prepareWorkerQueueCall, shareWorkerQueueCall,
  workerQueuePredicate, type WorkerControlRow, type WorkerQueueCall, type WorkerQueueScope } from './worker-control-authority.ts';

declare const permitBrand: unique symbol;
declare const phaseBrand: unique symbol;
export interface WorkerExecutionPermit { readonly [permitBrand]: true; }
export interface WorkerExecutionPhasePermit { readonly [phaseBrand]: true; }
export interface WorkerExecutionBinding {
  readonly jobId: number; readonly requestId: string; readonly task: string; readonly queue: string;
  readonly clientId: string; readonly sourceId: string; readonly sourceIncarnation: string;
  readonly inputDigest: string; readonly policyDigest: string; readonly generation: string;
  readonly deadlineAtMs: number | null;
}
export interface WorkerExtractionResult {
  state: 'completed' | 'parked'; parentCount: number; committedCount: number;
  /** Bounded server-owned reason code, never a provider error/body. */
  reason?: string;
}
export interface WorkerEmbeddingMaintenanceResult {
  state: 'completed' | 'parked'; requestCount: number; committedCount: number;
  reason?: string;
}
type Pump = (permit: WorkerExecutionPermit, signal?: AbortSignal, shutdownSignal?: AbortSignal) => Promise<WorkerExtractionResult>;
type EmbeddingPump = (permit: WorkerExecutionPermit, signal?: AbortSignal, shutdownSignal?: AbortSignal) => Promise<WorkerEmbeddingMaintenanceResult>;
type PhasePump = (permit: WorkerExecutionPermit, pause: AutopilotPauseState, signal?: AbortSignal, shutdownSignal?: AbortSignal) => Promise<WorkerPhaseResult>;
interface PermitState {
  owner: BrainEngine; scope: WorkerQueueScope; binding: Readonly<WorkerExecutionBinding>;
  leaseToken: string; authorityDigest: string;
}
interface PhaseState { permit: PermitState; call: WorkerQueueCall; }
interface ExecutionRow extends WorkerControlRow { claim_generation: string | number; timeout_at: Date | string | null; }
const permits = new WeakMap<object, PermitState>();
const phases = new WeakMap<object, PhaseState>();
const pumps = new WeakMap<BrainEngine, Pump>();
const embeddingPumps = new WeakMap<BrainEngine, EmbeddingPump>();
const phasePumps = new WeakMap<BrainEngine, PhasePump>();
const denied = (): never => { throw new OperationError('permission_denied', 'A current owner-bound native worker execution permit is required.'); };
function retained(owner: BrainEngine, permit: WorkerExecutionPermit): PermitState {
  const value = permits.get(permit);
  if (!value || value.owner !== owner) return denied();
  return value;
}
function transaction(owner: BrainEngine, tx: BrainEngine): void {
  if (tx === owner || !Object.prototype.isPrototypeOf.call(owner, tx)
    || Object.getOwnPropertyDescriptor(tx, '_pageTransaction')?.value !== true) return denied();
}
function deadline(value: Date | string | null): number | null {
  if (value === null) return null;
  const result = value instanceof Date ? value.getTime() : Date.parse(value);
  if (!Number.isFinite(result)) return denied();
  return result;
}
/** Native queue calls only after its canonical S/A/token/parent/J proof. */
export async function issueWorkerExecutionPermit(owner: BrainEngine, tx: BrainEngine, scope: WorkerQueueScope,
  call: WorkerQueueCall, jobId: number, leaseToken: string): Promise<WorkerExecutionPermit> {
  assertWorkerQueueOwner(scope, owner); transaction(owner, tx);
  const where = workerQueuePredicate(scope, 2);
  const [row] = await tx.executeRaw<ExecutionRow>(`SELECT * FROM minion_jobs WHERE id=$1 AND lock_token=$2 AND (${where.sql})`, [jobId, leaseToken, ...where.params]);
  if (!row || !['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill'].includes(row.name)) return denied();
  await assertWorkerQueueRow(tx, scope, call, row, { lockToken: leaseToken });
  const a = row.submission_authority;
  const generation = String(row.claim_generation);
  if (!/^[1-9][0-9]*$/.test(generation)) return denied();
  const binding = Object.freeze({ jobId: row.id, requestId: a.requestId, task: row.name, queue: row.queue,
    clientId: a.clientId, sourceId: a.sourceId, sourceIncarnation: a.sourceIncarnation,
    inputDigest: a.inputDigest, policyDigest: digest(a.policy), generation, deadlineAtMs: deadline(row.timeout_at) });
  const permit = Object.freeze({}) as WorkerExecutionPermit;
  permits.set(permit, { owner, scope, binding, leaseToken, authorityDigest: digest(a) });
  return permit;
}
export function readWorkerExecutionBinding(owner: BrainEngine, permit: WorkerExecutionPermit): Readonly<WorkerExecutionBinding> {
  return retained(owner, permit).binding;
}
/** Protected bootstrap only. No callback/engine registration is exposed by jobs or JobContext. */
export function bindWorkerExtractionPump(owner: BrainEngine, pump: Pump): void {
  if (isDeploymentRuntime(owner) || typeof pump !== 'function') return denied();
  const prior = pumps.get(owner);
  if (prior && prior !== pump) throw new OperationError('worker_binding_changed', 'The native worker extraction pump is immutable until engine restart.');
  pumps.set(owner, pump);
}
/** A distinct code-owned entry: embedding authority never routes through extraction. */
export function bindWorkerEmbeddingMaintenancePump(owner: BrainEngine, pump: EmbeddingPump): void {
  if (isDeploymentRuntime(owner) || typeof pump !== 'function') return denied();
  const prior = embeddingPumps.get(owner);
  if (prior && prior !== pump) throw new OperationError('worker_binding_changed', 'The native embedding maintenance pump is immutable until engine restart.');
  embeddingPumps.set(owner, pump);
}
/** Distinct code-owned entry for the protected cycle phase adapters. */
export function bindWorkerPhasePump(owner: BrainEngine, pump: PhasePump): void {
  if (isDeploymentRuntime(owner) || typeof pump !== 'function') return denied();
  const prior = phasePumps.get(owner);
  if (prior && prior !== pump) throw new OperationError('worker_binding_changed', 'The native worker phase pump is immutable until engine restart.');
  phasePumps.set(owner, pump);
}
/** Credential refresh/verification happens outside every native transaction. */
export async function prepareWorkerExecutionPhase(owner: BrainEngine, permit: WorkerExecutionPermit): Promise<WorkerExecutionPhasePermit> {
  const current = retained(owner, permit);
  const call = await prepareWorkerQueueCall(current.scope, owner);
  const phase = Object.freeze({}) as WorkerExecutionPhasePermit;
  phases.set(phase, { permit: current, call });
  await owner.transaction(async tx => { await assertWorkerExecutionPhase(tx, phase); });
  return phase;
}
/** Short native TX. S/A/token SHARE only; no J/I lock, no A upgrade.
 * Already-admitted native recovery deliberately does not depend on outer lease. */
export async function assertWorkerExecutionPhase(tx: BrainEngine, phase: WorkerExecutionPhasePermit): Promise<void> {
  const value = phases.get(phase);
  if (!value) return denied();
  const { permit: current, call } = value; const b = current.binding;
  transaction(current.owner, tx);
  await tx.executeRaw(`SELECT set_config('lock_timeout',CASE WHEN current_setting('lock_timeout')='0' THEN '1000ms' ELSE current_setting('lock_timeout') END,true),
    set_config('statement_timeout',CASE WHEN current_setting('statement_timeout')='0' THEN '5000ms' ELSE current_setting('statement_timeout') END,true)`);
  await shareWorkerQueueCall(tx, current.scope, call);
  const where = workerQueuePredicate(current.scope, 2);
  const [row] = await tx.executeRaw<ExecutionRow>(`SELECT * FROM minion_jobs WHERE id=$1 AND lock_token=$2 AND (${where.sql})`, [b.jobId, current.leaseToken, ...where.params]);
  if (!row) return denied();
  await assertWorkerQueueRow(tx, current.scope, call, row, { lockToken: current.leaseToken, readOnly: true });
  const a = row.submission_authority;
  if (row.id !== b.jobId || row.queue !== b.queue || row.name !== b.task || String(row.claim_generation) !== b.generation
    || a.requestId !== b.requestId || a.clientId !== b.clientId || a.sourceId !== b.sourceId || a.sourceIncarnation !== b.sourceIncarnation
    || a.inputDigest !== b.inputDigest || digest(a.policy) !== b.policyDigest || digest(a) !== current.authorityDigest
    || deadline(row.timeout_at) !== b.deadlineAtMs) return denied();
  const [live] = await tx.executeRaw<{ live: boolean }>(`SELECT timeout_at IS NULL OR timeout_at>clock_timestamp() AS live FROM minion_jobs
    WHERE id=$1 AND queue=$2 AND status='active' AND lock_token=$3 AND claim_generation=$4::bigint
    AND submission_authority->>'requestId'=$5 AND submission_authority->>'inputDigest'=$6`,
    [b.jobId, b.queue, current.leaseToken, b.generation, b.requestId, b.inputDigest]);
  if (!live?.live) throw new OperationError('worker_deadline', 'The original native worker deadline has elapsed.');
}
/**
 * Holds the claimed job row FOR SHARE for the current claim (lease token and
 * generation) in a phase-artifact transaction. assertWorkerExecutionPhase reads
 * the row without locking it; this makes a concurrent re-claim wait for the
 * artifact write instead of interleaving with it.
 */
export async function shareWorkerExecutionJob(tx: BrainEngine, phase: WorkerExecutionPhasePermit): Promise<void> {
  const value = phases.get(phase);
  if (!value) return denied();
  const { permit: current } = value; const b = current.binding;
  transaction(current.owner, tx);
  const [row] = await tx.executeRaw<{ id: number }>(`SELECT id FROM minion_jobs WHERE id=$1 AND status='active' AND lock_token=$2
    AND claim_generation=$3::bigint FOR SHARE`, [b.jobId, current.leaseToken, b.generation]);
  if (!row) return denied();
}
export async function runWorkerExtractionPump(owner: BrainEngine, permit: WorkerExecutionPermit,
  signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerExtractionResult> {
  const current = retained(owner, permit);
  if (!['autopilot-cycle', 'autopilot-global-maintenance'].includes(current.binding.task)) return denied();
  const pump = pumps.get(owner);
  if (!pump) throw new OperationError('worker_handler_unavailable', 'This native engine has no installed protected extraction pump.');
  signal?.throwIfAborted();
  if (shutdownSignal?.aborted) return { state: 'parked', parentCount: 0, committedCount: 0, reason: 'worker_shutdown' };
  await prepareWorkerExecutionPhase(owner, permit);
  const result = normalizeServiceControlJson(await pump(permit, signal, shutdownSignal));
  if (!result || Object.keys(result).some(key => !['state', 'parentCount', 'committedCount', 'reason'].includes(key))
    || !['completed', 'parked'].includes(result.state) || !Number.isSafeInteger(result.parentCount) || result.parentCount < 0
    || !Number.isSafeInteger(result.committedCount) || result.committedCount < 0
    || result.reason !== undefined && (typeof result.reason !== 'string' || !/^[a-z][a-z0-9_-]{0,79}$/.test(result.reason))) {
    throw new OperationError('worker_result_invalid', 'The protected extraction pump did not return a bounded control result.');
  }
  return Object.freeze(result);
}

/** New enrollment is lease-bound. Already accepted native recovery does not call this entry. */
export async function runWorkerEmbeddingMaintenancePump(owner: BrainEngine, permit: WorkerExecutionPermit,
  signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerEmbeddingMaintenanceResult> {
  if (retained(owner, permit).binding.task !== 'embed-backfill') return denied();
  const pump = embeddingPumps.get(owner);
  if (!pump) throw new OperationError('worker_handler_unavailable', 'This native engine has no installed protected embedding maintenance pump.');
  signal?.throwIfAborted();
  if (shutdownSignal?.aborted) return { state: 'parked', requestCount: 0, committedCount: 0, reason: 'worker_shutdown' };
  await prepareWorkerExecutionPhase(owner, permit);
  const result = normalizeServiceControlJson(await pump(permit, signal, shutdownSignal));
  if (!result || Object.keys(result).some(key => !['state', 'requestCount', 'committedCount', 'reason'].includes(key))
    || !['completed', 'parked'].includes(result.state) || !Number.isSafeInteger(result.requestCount) || result.requestCount < 0
    || !Number.isSafeInteger(result.committedCount) || result.committedCount < 0
    || result.reason !== undefined && (typeof result.reason !== 'string' || !/^[a-z][a-z0-9_-]{0,79}$/.test(result.reason))) {
    throw new OperationError('worker_result_invalid', 'The protected embedding pump did not return a bounded control result.');
  }
  return Object.freeze(result);
}

const REASON = /^[a-z][a-z0-9_-]{0,79}$/;
/** autopilot-cycle only. The pause snapshot is the calling port's immutable constructor state. */
export async function runWorkerPhasePump(owner: BrainEngine, permit: WorkerExecutionPermit, pause: AutopilotPauseState,
  signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerPhaseResult> {
  if (retained(owner, permit).binding.task !== 'autopilot-cycle') return denied();
  const pump = phasePumps.get(owner);
  if (!pump) throw new OperationError('worker_handler_unavailable', 'This native engine has no installed protected phase pump.');
  signal?.throwIfAborted();
  if (shutdownSignal?.aborted) return { state: 'parked', phases: [], reason: 'worker_shutdown' };
  await prepareWorkerExecutionPhase(owner, permit);
  const result = normalizeServiceControlJson(await pump(permit, pause, signal, shutdownSignal));
  const reportOk = (r: unknown) => !!r && typeof r === 'object' && !Array.isArray(r)
    && Object.keys(r).every(key => ['phase', 'state', 'disposition'].includes(key))
    && typeof (r as { phase?: unknown }).phase === 'string' && REASON.test((r as { phase: string }).phase)
    && ['ran', 'replayed', 'excluded'].includes(String((r as { state?: unknown }).state))
    && ((r as { disposition?: unknown }).disposition === undefined || REASON.test(String((r as { disposition?: unknown }).disposition)));
  if (!result || Object.keys(result).some(key => !['state', 'phases', 'reason'].includes(key))
    || !['completed', 'parked'].includes(result.state) || !Array.isArray(result.phases) || result.phases.length > 32
    || !result.phases.every(reportOk)
    || result.reason !== undefined && (typeof result.reason !== 'string' || !REASON.test(result.reason))
    || result.state === 'parked' && result.reason === undefined) {
    throw new OperationError('worker_result_invalid', 'The protected phase pump did not return a bounded control result.');
  }
  return Object.freeze(result);
}

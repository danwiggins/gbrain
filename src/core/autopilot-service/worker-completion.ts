/** Code-owned completion proof for the deployed unattended tasks. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { normalizeServiceControlJson } from './queue-control.ts';
import { issueWorkerExecutionPermit, readWorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertWorkerQueueRow, type WorkerQueueScope, type WorkerQueueCall, type WorkerControlRow } from './worker-control-authority.ts';

export interface WorkerCompletionDecision {
  freshness: 'none' | 'source-cycle' | 'global-maintenance';
}
/** Must READ full immutable phase/install outcomes and original native receipts.
 * No provider, admission, ACK, nested transaction, or handler-result authority. */
export type WorkerTaskCompletionVerifier = (tx: BrainEngine, permit: WorkerExecutionPermit) => Promise<WorkerCompletionDecision>;
const verifiers = new WeakMap<BrainEngine, WorkerTaskCompletionVerifier>();
const tasks = new Set(['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill']);

export function bindWorkerTaskCompletion(owner: BrainEngine, verifier: WorkerTaskCompletionVerifier): void {
  if (isDeploymentRuntime(owner) || typeof verifier !== 'function') throw new OperationError('permission_denied', 'A native owner completion verifier is required.');
  const prior = verifiers.get(owner);
  if (prior && prior !== verifier) throw new OperationError('worker_binding_changed', 'The native completion verifier is immutable until engine restart.');
  verifiers.set(owner, verifier);
}

const SAVEPOINT = 'gbrain_worker_completion_verifier';
/** The verifier runs inside the completion TX that already holds the source
 * NO KEY UPDATE and authority locks. A savepoint switched to READ ONLY makes the
 * database itself refuse any verifier write or row lock (FOR SHARE/UPDATE). The
 * rollback discards the subtransaction and restores read-write for the fixed,
 * code-owned freshness stamp; no verifier-acquired lock outlives it. */
async function readOnlyVerification<T>(tx: BrainEngine, verify: () => Promise<T>): Promise<T> {
  await tx.executeRaw(`SAVEPOINT ${SAVEPOINT}`);
  await tx.executeRaw("SELECT set_config('transaction_read_only','on',true)");
  try { return await verify(); }
  finally {
    await tx.executeRaw(`ROLLBACK TO SAVEPOINT ${SAVEPOINT}`);
    await tx.executeRaw(`RELEASE SAVEPOINT ${SAVEPOINT}`);
  }
}

/** Existing S/A/parent/J completion TX only. Caller obtained source write lock before A. */
export async function verifyWorkerTaskCompletion(owner: BrainEngine, tx: BrainEngine, scope: WorkerQueueScope,
  call: WorkerQueueCall, id: number, token: string): Promise<void> {
  const [row] = await tx.executeRaw<WorkerControlRow>('SELECT * FROM minion_jobs WHERE id=$1', [id]);
  if (!row || !tasks.has(row.name)) return;
  const verifier = verifiers.get(owner);
  if (!verifier) throw new OperationError('worker_completion_unavailable', 'This production task has no installed full-phase native completion verifier.');
  const permit = await issueWorkerExecutionPermit(owner, tx, scope, call, id, token);
  const decision = normalizeServiceControlJson(await readOnlyVerification(tx, () => verifier(tx, permit)));
  const binding = readWorkerExecutionBinding(owner, permit);
  const allowed = row.name === 'autopilot-cycle' ? ['none', 'source-cycle']
    : row.name === 'autopilot-global-maintenance' ? ['none', 'global-maintenance'] : ['none'];
  if (!decision || Object.keys(decision).join(',') !== 'freshness' || !allowed.includes(decision.freshness)) {
    throw new OperationError('worker_result_invalid', 'The native full-phase completion verifier returned an invalid freshness disposition.');
  }
  // Verifier SQL may have waited; never complete an expired/revoked original lease.
  await assertWorkerQueueRow(tx, scope, call, row, { lockToken: token, completion: true });
  if (decision.freshness === 'source-cycle') {
    const at = new Date().toISOString();
    if (!await tx.updateSourceConfig(binding.sourceId, { last_source_cycle_at: at, last_full_cycle_at: at })) {
      throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
    }
  } else if (decision.freshness === 'global-maintenance') {
    await tx.setConfig('autopilot.last_global_at', new Date().toISOString());
  }
}

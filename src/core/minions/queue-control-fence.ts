/**
 * Worker-scope control fence for MinionQueue (split out of queue.ts, behaviour-identical).
 *
 * One instance per MinionQueue, holding the same engine and optional protected
 * WorkerQueueScope. With a scope it is the native worker-control fence
 * (prepare/lock/assert per call); without one, the row filter is the generic
 * job domain, never TRUE.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { assertWorkerQueueRow, lockWorkerQueueCall, prepareWorkerQueueCall, workerQueuePredicate,
  type WorkerControlRow, type WorkerQueueCall, type WorkerQueueScope } from '../autopilot-service/worker-control-authority.ts';
import { normalizeServiceControlJson } from '../autopilot-service/queue-control.ts';
import { genericJobDomainSql } from './generic-domain.ts';

export class QueueControlFence {
  constructor(readonly engine: BrainEngine, readonly workerScope?: WorkerQueueScope) {}

  controlCall(): Promise<WorkerQueueCall | undefined> {
    return this.workerScope ? prepareWorkerQueueCall(this.workerScope, this.engine) : Promise.resolve(undefined);
  }
  /** Row filter for claim, sweeps, parent locks and cancellation discovery.
   * Without a scope it is the generic domain, never TRUE: a generic worker
   * started on a private queue name must not claim or sweep private rows. */
  controlPredicate(offset: number, alias: '' | 'j' | 'c' | 'p' | 'm' = '') {
    return this.workerScope ? workerQueuePredicate(this.workerScope, offset, alias)
      : { sql: genericJobDomainSql(alias || 'minion_jobs'), params: [] as unknown[] };
  }
  validateControlTarget(id: number, token?: string): void {
    if (!this.workerScope) return;
    if (!Number.isSafeInteger(id) || id <= 0 || token !== undefined && (typeof token !== 'string' || !token || token.length > 255)) {
      throw new OperationError('invalid_params', 'Invalid protected worker job or lease identity.');
    }
    if (token !== undefined) normalizeServiceControlJson(token);
  }
  validateControlDuration(token: string, duration: number): void {
    if (!this.workerScope) return;
    if (typeof token !== 'string' || !token || token.length > 255 || !Number.isSafeInteger(duration) || duration < 1000 || duration > 3600000) {
      throw new OperationError('invalid_params', 'Invalid protected native worker lease.');
    }
    normalizeServiceControlJson(token);
  }
  async controlEntry(tx: BrainEngine, call?: WorkerQueueCall, sourceWrite = false): Promise<void> {
    if (this.workerScope) {
      if (!call) throw new OperationError('permission_denied', 'Missing native worker transaction authority.');
      await tx.executeRaw("SELECT set_config('lock_timeout','1000ms',true),set_config('statement_timeout','5000ms',true)");
      await lockWorkerQueueCall(tx, this.workerScope, call, sourceWrite);
    }
  }
  /** Only native methods without their own transaction use this single wrapper. */
  async controlSingle<T>(id: number, lockToken: string | undefined, run: (tx: BrainEngine) => Promise<T>): Promise<T> {
    if (!this.workerScope) return run(this.engine);
    this.validateControlTarget(id, lockToken);
    const call = await this.controlCall();
    return this.engine.transactionDirect(async tx => {
      await this.controlEntry(tx, call);
      await this.controlTarget(tx, call, id, lockToken);
      return run(tx);
    });
  }
  /** Parent then child, matching the native complete/fail graph lock order. */
  async controlTarget(tx: BrainEngine, call: WorkerQueueCall | undefined, id: number,
    lockToken?: string, completion = false): Promise<void> {
    if (!this.workerScope) return;
    this.validateControlTarget(id, lockToken);
    if (!call) throw new OperationError('permission_denied', 'Missing native worker call.');
    const scope = this.controlPredicate(1);
    const [peek] = await tx.executeRaw<{ parent_job_id: number | null }>(
      `SELECT parent_job_id FROM minion_jobs WHERE id=$1 AND (${scope.sql})`, [id, ...scope.params]);
    if (!peek) throw new OperationError('permission_denied', 'This job is outside the protected worker scope.');
    if (peek.parent_job_id != null) {
      const [parent] = await tx.executeRaw<WorkerControlRow>(`SELECT * FROM minion_jobs WHERE id=$1 AND (${scope.sql}) FOR UPDATE`, [peek.parent_job_id, ...scope.params]);
      if (!parent) throw new OperationError('permission_denied', 'The job graph crosses its protected worker scope.');
      await assertWorkerQueueRow(tx, this.workerScope, call, parent);
    }
    const [row] = await tx.executeRaw<WorkerControlRow>(`SELECT * FROM minion_jobs WHERE id=$1 AND (${scope.sql}) FOR UPDATE`, [id, ...scope.params]);
    if (!row) throw new OperationError('permission_denied', 'This job is outside the protected worker scope.');
    await assertWorkerQueueRow(tx, this.workerScope, call, row, { lockToken, completion });
    if (row.parent_job_id !== peek.parent_job_id) throw new OperationError('permission_denied', 'The protected job graph changed.');
  }
  /** Validate complete native cancellation membership without reading foreign payloads. */
  async controlGraph(tx: BrainEngine, call: WorkerQueueCall | undefined, ids: number[]): Promise<void> {
    if (!this.workerScope) return;
    if (!call || ids.length > 5000 || new Set(ids).size !== ids.length || ids.some(id => !Number.isSafeInteger(id) || id <= 0)) {
      throw new OperationError('invalid_params', 'Invalid protected native job graph.');
    }
    const members = await tx.executeRaw<{ id: number; parent_job_id: number | null }>(`WITH RECURSIVE tree AS (
      SELECT id,parent_job_id,0 AS depth FROM minion_jobs WHERE id=ANY($1::int[])
      UNION ALL SELECT c.id,c.parent_job_id,t.depth+1 FROM minion_jobs c JOIN tree t ON c.parent_job_id=t.id WHERE t.depth<100
      ) SELECT id,parent_job_id FROM tree LIMIT 5001`, [ids]);
    const memberIds = members.map(row => row.id);
    if (members.length > 5000 || new Set(memberIds).size !== members.length) throw new OperationError('worker_control_capacity', 'The native graph needs bounded protected disposition.');
    const scope = this.controlPredicate(1);
    const rows = await tx.executeRaw<WorkerControlRow>(`SELECT * FROM minion_jobs WHERE id=ANY($1::int[]) AND (${scope.sql})`, [memberIds, ...scope.params]);
    if (rows.length !== members.length || ids.some(id => !memberIds.includes(id))) throw new OperationError('permission_denied', 'The native graph crosses its protected worker scope.');
    for (const row of rows) await assertWorkerQueueRow(tx, this.workerScope, call, row);
    const externalParents = [...new Set(members.map(row => row.parent_job_id).filter((id): id is number => id != null && !memberIds.includes(id)))];
    if (externalParents.length) await this.lockParentsOrdered(tx, externalParents.map(parent_job_id => ({ parent_job_id })), call);
  }

  /** Generic callers never act as the private authenticated producer (generic-domain.ts).
   * A protected worker scope IS that producer: its native worker-control fence
   * (controlEntry/controlTarget/controlGraph) is the authority for its rows, so the
   * generic domain predicate and original-authority CAS apply only without a scope. */
  genericDomainSql(alias = 'minion_jobs'): string {
    return this.workerScope ? 'TRUE' : genericJobDomainSql(alias);
  }

  /**
   * W0 (D5.12): take parent row locks in ASCENDING id order before any child
   * transition. Matches failJob's parent-first order so the three reapers and
   * failJob can never deadlock each other on parent/child lock acquisition.
   */
  async lockParentsOrdered(
    tx: BrainEngine,
    candidates: Array<{ parent_job_id: number | null }>,
    call?: WorkerQueueCall,
  ): Promise<void> {
    const parentIds = [...new Set(
      candidates.map(c => c.parent_job_id).filter((p): p is number => p != null),
    )].sort((a, b) => a - b);
    if (parentIds.length === 0) return;
    const scope = this.controlPredicate(1);
    const parents = await tx.executeRaw<WorkerControlRow>(
      `SELECT ${this.workerScope ? '*' : 'id'} FROM minion_jobs WHERE id = ANY($1::bigint[]) AND (${scope.sql}) ORDER BY id FOR UPDATE`,
      [parentIds, ...scope.params]);
    if (this.workerScope) {
      if (!call || parents.length !== parentIds.length) throw new OperationError('permission_denied', 'The native job graph exceeds its protected worker scope.');
      for (const parent of parents) await assertWorkerQueueRow(tx, this.workerScope, call, parent);
    }
  }
}

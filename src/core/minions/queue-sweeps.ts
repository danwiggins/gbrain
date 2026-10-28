/**
 * MinionQueue maintenance sweeps (split out of queue.ts, behaviour-identical):
 * timeout, wall-clock, stalled and delayed-promotion sweeps plus the shared
 * parent-notification tail. Each takes the queue's QueueControlFence, which
 * carries the queue engine and optional protected worker scope.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { assertWorkerQueueRow, type WorkerControlRow } from '../autopilot-service/worker-control-authority.ts';
import { genericJobDomainSql } from './generic-domain.ts';
import { assertNoUnreviewedJobs } from './submission-authority.ts';
import type { MinionJob, ChildDoneMessage, ChildOutcome } from './types.ts';
import { rowToMinionJob } from './types.ts';
import type { QueueControlFence } from './queue-control-fence.ts';
import {
  withRetry, BULK_RETRY_OPTS, resolveBulkRetryOpts, computeNextDelay,
  isRetryableConnError,
} from '../retry.ts';
import {
  logBatchRetry as auditLogBatchRetry,
  logBatchExhausted as auditLogBatchExhausted,
} from '../audit/batch-retry-audit.ts';

/**
 * Stall-sweep reclaim grace (#4145, CDX-7): don't reclaim a row whose
 * `lock_until` lapsed within the last N ms. When a CPU-starved worker's
 * event loop unblocks, its coalesced renewal tick and the stall sweep
 * fire in the same burst — if the sweep's UPDATE lands first it steals
 * the OWNER'S live job. The grace is a HEAD-START for the owner's
 * recovery renewal, not a guarantee: it only covers starvation bursts
 * shorter than the grace, and a healthy second worker's sweep still
 * wins beyond it. Minion analog of `GBRAIN_LOCK_STEAL_GRACE_SECONDS`
 * (db-lock.ts), adapted because minion_jobs has no last_refreshed_at.
 *
 * Cost: dead-worker recovery becomes lock_until + grace + up to
 * stalledInterval. Env `GBRAIN_MINION_STALL_RECLAIM_GRACE_MS` (0 allowed
 * — restores the exact legacy reclaim predicate).
 */
export const DEFAULT_STALL_RECLAIM_GRACE_MS = 15_000;

const _warnedGraceEnv = new Set<string>();

export function _resetStallGraceWarningsForTests(): void {
  _warnedGraceEnv.clear();
}

export function resolveStallReclaimGraceMs(
  env: Record<string, string | undefined> = process.env,
): number {
  const raw = env.GBRAIN_MINION_STALL_RECLAIM_GRACE_MS;
  if (raw === undefined || raw.trim() === '') return DEFAULT_STALL_RECLAIM_GRACE_MS;
  // Unlike the lock-renewal knobs, 0 is a VALID value here (legacy reclaim).
  if (!/^\d+$/.test(raw.trim())) {
    if (!_warnedGraceEnv.has(raw)) {
      _warnedGraceEnv.add(raw);
      process.stderr.write(
        `[minions] env GBRAIN_MINION_STALL_RECLAIM_GRACE_MS=${JSON.stringify(raw)} is not a non-negative integer; ` +
        `falling back to default ${DEFAULT_STALL_RECLAIM_GRACE_MS}\n`,
      );
    }
    return DEFAULT_STALL_RECLAIM_GRACE_MS;
  }
  const n = Number(raw.trim());
  // Cap at 10 minutes: an absurd digit string (Number → huge/Infinity)
  // would otherwise push the sweep cutoff to -infinity and silently
  // disable stalled-job recovery altogether.
  const MAX_GRACE_MS = 600_000;
  if (n > MAX_GRACE_MS) {
    if (!_warnedGraceEnv.has(raw)) {
      _warnedGraceEnv.add(raw);
      process.stderr.write(
        `[minions] env GBRAIN_MINION_STALL_RECLAIM_GRACE_MS=${JSON.stringify(raw)} exceeds the ${MAX_GRACE_MS}ms cap; clamping\n`,
      );
    }
    return MAX_GRACE_MS;
  }
  return n;
}

/**
 * Dead-letter active jobs whose timeout_at has passed.
 *
 * The lock_until > now() guard is critical: a stalled job (lock_until < now)
 * is being requeued by handleStalled, NOT timed out terminally. Stall →
 * retry, timeout → dead. Order in worker loop: handleStalled() before
 * handleTimeouts() to give stall recovery first crack.
 *
 * Honest scope: 1-tick TOCTOU window remains. A job whose lock_until
 * expires between handleStalled and handleTimeouts may miss this tick
 * but will be caught the next one (after re-claim). Never double-handled.
 */
export async function sweepTimeouts(fence: QueueControlFence): Promise<MinionJob[]> {
  const call = await fence.controlCall();
  if (!fence.workerScope) await assertNoUnreviewedJobs(fence.engine);
  const scope = fence.controlPredicate(0);
  return fence.engine.transaction(async (tx) => {
    await fence.controlEntry(tx, call);
    // #1737: count the timed-out run as a spent attempt (terminal, no retry).
    // Safe against double-count: the worker sweep runs handleStalled ->
    // handleTimeouts -> handleWallClockTimeouts sequentially and awaited, and
    // each guards on `status = 'active'`, so the first to set status='dead'
    // excludes the row from the later sweeps.
    //
    // W0 (D5.12): candidates are discovered with a plain read, PARENTS are
    // locked first in sorted order (matching failJob's parent-before-child
    // order), and the child UPDATE re-checks every predicate under a
    // SKIP LOCKED subselect — see killJobs() for the shared tail.
    const candidates = await tx.executeRaw<{ id: number; parent_job_id: number | null }>(
      `SELECT id, parent_job_id FROM minion_jobs
        WHERE status = 'active'
          AND timeout_at IS NOT NULL
          AND timeout_at < now()
          AND lock_until > now() AND (${scope.sql})`, scope.params
    );
    if (candidates.length === 0) return [];
    await fence.lockParentsOrdered(tx, candidates, call);
    const rows = await tx.executeRaw<Record<string, unknown>>(
      `UPDATE minion_jobs SET
        status = 'dead',
        error_text = 'timeout exceeded',
        attempts_made = attempts_made + 1,
        lock_token = NULL,
        lock_until = NULL,
        finished_at = now(),
        updated_at = now()
       WHERE id IN (
         SELECT id FROM minion_jobs
          WHERE id = ANY($1::bigint[])
            AND status = 'active'
            AND timeout_at IS NOT NULL
            AND timeout_at < now()
            AND lock_until > now()
            AND ${fence.genericDomainSql()}
          FOR UPDATE SKIP LOCKED
       )
       RETURNING *`,
      [candidates.map(c => c.id)]
    );
    if (fence.workerScope && call) for (const row of rows) await assertWorkerQueueRow(tx, fence.workerScope, call, row as unknown as WorkerControlRow);
    await killJobs(fence, tx, rows, 'timeout', 'timeout exceeded');
    return rows.map(rowToMinionJob);
  });
}

/**
 * W0 fix-wave (Tier-1 #4, D5.12): the ONE parent-notification tail shared
 * by every reaper that terminally kills active jobs. Pre-fix this ~45-line
 * block was hand-copied between handleTimeouts and handleWallClockTimeouts
 * (differing only in the error string), and handleStalled's dead-letter
 * branch had NO copy at all — a child that died via max-stall left its
 * aggregator parent in 'waiting-children' forever (the exact hang the v0.15
 * comment says was fixed for timeouts).
 *
 * Runs inside the caller's transaction, AFTER the child transitions.
 * Callers must have locked the parents first via lockParentsOrdered() —
 * parents-before-children is the queue-wide lock order (failJob locks the
 * parent before touching the child), so the reapers can never deadlock
 * against a concurrent failJob/completeJob.
 *
 * Emits child_done(outcome) to each non-terminal parent's inbox, then flips
 * any 'waiting-children' parent whose last open child we just killed back
 * to 'waiting'.
 */
async function killJobs(
  fence: QueueControlFence,
  tx: Pick<BrainEngine, 'executeRaw'>,
  rows: Array<Record<string, unknown>>,
  outcome: ChildOutcome,
  errorText: string,
): Promise<void> {
  const parentIds = new Set<number>();
  for (const r of rows) {
    const parentJobId = r.parent_job_id as number | null;
    if (parentJobId == null) continue;
    parentIds.add(parentJobId);
    const childDone: ChildDoneMessage = {
      type: 'child_done',
      child_id: r.id as number,
      job_name: r.name as string,
      result: null,
      outcome,
      error: errorText,
    };
    await tx.executeRaw(
      `INSERT INTO minion_inbox (job_id, sender, payload)
       SELECT $1, 'minions', $2::jsonb
       WHERE EXISTS (
         SELECT 1 FROM minion_jobs
         WHERE id = $1 AND ${fence.genericDomainSql()} AND status NOT IN ('completed','failed','dead','cancelled')
       )`,
      [parentJobId, childDone]
    );
  }

  // Unblock any aggregator parents whose last open child we just killed.
  for (const parentId of [...parentIds].sort((a, b) => a - b)) {
    await tx.executeRaw(
      `UPDATE minion_jobs SET status = 'waiting', started_at = NULL, updated_at = now()
       WHERE id = $1 AND ${fence.genericDomainSql()} AND status = 'waiting-children'
         AND NOT EXISTS (
           SELECT 1 FROM minion_jobs
           WHERE parent_job_id = $1
             AND status NOT IN ('completed', 'failed', 'dead', 'cancelled')
         )`,
      [parentId]
    );
  }
}

/**
 * Dead-letter active jobs that exceed a wall-clock runtime threshold,
 * regardless of lock state. This catches jobs stuck while still holding
 * DB resources (e.g. blocked on file locks) where stall sweeps skip rows.
 *
 * Threshold (ms):
 *   timeout_ms set   -> timeout_ms * 2
 *   timeout_ms null  -> 2 * lockDurationMs * max_stalled
 */
export async function sweepWallClockTimeouts(fence: QueueControlFence, lockDurationMs: number): Promise<MinionJob[]> {
  const call = await fence.controlCall();
  if (!fence.workerScope) await assertNoUnreviewedJobs(fence.engine);
  const scope = fence.controlPredicate(1);
  return fence.engine.transaction(async (tx) => {
    await fence.controlEntry(tx, call);
    // W0 (D5.12): same parents-first discover/lock/kill shape as
    // handleTimeouts; shared tail in killJobs().
    const candidates = await tx.executeRaw<{ id: number; parent_job_id: number | null }>(
      `SELECT id, parent_job_id FROM minion_jobs
        WHERE status = 'active'
          AND started_at IS NOT NULL
          AND EXTRACT(EPOCH FROM (now() - started_at)) * 1000 >
            CASE
              WHEN timeout_ms IS NOT NULL THEN timeout_ms * 2
              ELSE COALESCE(lock_duration_ms, $1)::double precision * 2 * GREATEST(max_stalled, 1)
            END AND (${scope.sql})`,
      [lockDurationMs, ...scope.params]
    );
    if (candidates.length === 0) return [];
    await fence.lockParentsOrdered(tx, candidates, call);
    const rows = await tx.executeRaw<Record<string, unknown>>(
      `UPDATE minion_jobs SET
        status = 'dead',
        error_text = 'wall-clock timeout exceeded',
        attempts_made = attempts_made + 1,
        lock_token = NULL,
        lock_until = NULL,
        finished_at = now(),
        updated_at = now()
       WHERE id IN (
         SELECT id FROM minion_jobs
          WHERE id = ANY($2::bigint[])
            AND status = 'active'
            AND started_at IS NOT NULL
            AND EXTRACT(EPOCH FROM (now() - started_at)) * 1000 >
              CASE
                WHEN timeout_ms IS NOT NULL THEN timeout_ms * 2
                ELSE COALESCE(lock_duration_ms, $1)::double precision * 2 * GREATEST(max_stalled, 1)
              END
            AND ${fence.genericDomainSql()}
          FOR UPDATE SKIP LOCKED
       )
       RETURNING *`,
      [lockDurationMs, candidates.map(c => c.id)]
    );
    if (fence.workerScope && call) for (const row of rows) await assertWorkerQueueRow(tx, fence.workerScope, call, row as unknown as WorkerControlRow);
    await killJobs(fence, tx, rows, 'timeout', 'wall-clock timeout exceeded');
    return rows.map(rowToMinionJob);
  });
}

/**
 * issue #1678 — self-healing retry for the Minion hot-path lock SQL.
 * ONLY promoteDelayed routes through this: it's idempotent (re-running the
 * same UPDATE on already-promoted rows is a no-op), so a retry after a
 * reaped pooler socket can't cause double-work. `claim` and `renewLock`
 * deliberately do NOT use this — see their call sites for why (Codex #1/#2):
 * blind-retrying claim can double-claim a job, and retrying renewLock races
 * the renewal-tick's own timeout. The reconnect callback rebuilds the
 * instance pool between attempts when the engine supports it (Postgres);
 * PGLite has no pooler reaping so reconnect is absent and the retry is a
 * cheap pass-through.
 */
async function lockRetry<T>(engine: BrainEngine, fn: () => Promise<T>): Promise<T> {
  const reconnect = (engine as { reconnect?: () => Promise<void> }).reconnect;
  const opts = resolveBulkRetryOpts();
  let prevDelay = 0;
  try {
    return await withRetry(fn, {
      maxRetries: opts.maxRetries,
      delayMs: opts.delayMs,
      delayMaxMs: opts.delayMaxMs,
      jitter: BULK_RETRY_OPTS.jitter,
      auditSite: 'minion-lock',
      onRetry: (attempt, err) => {
        const delay = computeNextDelay(attempt - 1, prevDelay, opts.delayMs, opts.delayMaxMs, BULK_RETRY_OPTS.jitter);
        prevDelay = delay;
        auditLogBatchRetry('minion-lock', 1, attempt, delay, err);
      },
      reconnect: reconnect ? () => reconnect.call(engine) : undefined,
    });
  } catch (err) {
    if (err instanceof Error && err.name === 'RetryAbortError') throw err;
    if (isRetryableConnError(err)) auditLogBatchExhausted('minion-lock', 1, opts.maxRetries + 1, err);
    throw err;
  }
}

/** Promote delayed jobs whose delay_until has passed. Returns promoted jobs. */
export async function sweepPromoteDelayed(fence: QueueControlFence): Promise<MinionJob[]> {
  const call = await fence.controlCall();
  if (!fence.workerScope) await assertNoUnreviewedJobs(fence.engine);
  const scope = fence.controlPredicate(0);
  const run = async (tx: BrainEngine) => {
  await fence.controlEntry(tx, call);
  const rows = await tx.executeRaw<Record<string, unknown>>(
    `UPDATE minion_jobs SET status = 'waiting', delay_until = NULL,
      started_at = NULL,
      lock_token = NULL, lock_until = NULL, updated_at = now()
     WHERE status = 'delayed' AND delay_until <= now() AND (${scope.sql})
     RETURNING *`, scope.params
  );
  if (fence.workerScope && call) for (const row of rows) await assertWorkerQueueRow(tx, fence.workerScope, call, row as unknown as WorkerControlRow);
  return rows.map(rowToMinionJob);
  };
  return lockRetry(fence.engine, () => fence.workerScope ? fence.engine.transaction(run) : run(fence.engine));
}

/** Detect and handle stalled jobs. Single CTE, no off-by-one. Returns affected jobs. */
export async function sweepStalled(fence: QueueControlFence, graceMsOverride?: number): Promise<{ requeued: MinionJob[]; dead: MinionJob[] }> {
  const call = await fence.controlCall();
  if (!fence.workerScope) await assertNoUnreviewedJobs(fence.engine);
  const scope = fence.controlPredicate(1);
  // W0 fix-wave (Tier-1 #4): the dead-letter branch previously emitted NO
  // child_done and never unblocked aggregator parents — a child that died
  // via max-stall stranded its parent in 'waiting-children' forever (the
  // exact hang the v0.15 comment says was fixed for timeouts; there was no
  // compensating sweep anywhere). Restructured into the parents-first
  // discover/lock/kill shape (D5.12) with the shared killJobs() tail.
  //
  // #4145 (CDX-7): the reclaim predicate carries a grace — see
  // resolveStallReclaimGraceMs. Callers (tests) may pass an explicit
  // override; the worker sweep resolves from env/default.
  const graceMs = graceMsOverride ?? resolveStallReclaimGraceMs();
  return fence.engine.transaction(async (tx) => {
    await fence.controlEntry(tx, call);
    const candidates = await tx.executeRaw<{ id: number; parent_job_id: number | null; stalled_counter: number; max_stalled: number }>(
      `SELECT id, parent_job_id, stalled_counter, max_stalled
         FROM minion_jobs
        WHERE status = 'active'
          AND lock_until < now() - ($1::double precision * interval '1 millisecond') AND (${scope.sql})`,
      [graceMs, ...scope.params]
    );
    if (candidates.length === 0) return { requeued: [], dead: [] };
    const ids = candidates.map(c => c.id);
    // Only the dead-letter branch touches parents; lock just those, sorted.
    await fence.lockParentsOrdered(
      tx,
      candidates.filter(c => Number(c.stalled_counter) + 1 >= Number(c.max_stalled)),
      call,
    );

    const requeuedRows = await tx.executeRaw<Record<string, unknown>>(
      `UPDATE minion_jobs SET
        status = 'waiting', stalled_counter = stalled_counter + 1,
        started_at = NULL,
        lock_token = NULL, lock_until = NULL, updated_at = now()
       WHERE id IN (
         SELECT id FROM minion_jobs
          WHERE id = ANY($1::bigint[])
            AND status = 'active'
            AND lock_until < now() - ($2::double precision * interval '1 millisecond')
            AND stalled_counter + 1 < max_stalled
            AND ${fence.genericDomainSql()}
          FOR UPDATE SKIP LOCKED
       )
       RETURNING *`,
      [ids, graceMs]
    );
    const deadRows = await tx.executeRaw<Record<string, unknown>>(
      `UPDATE minion_jobs SET
        status = 'dead', stalled_counter = stalled_counter + 1,
        attempts_made = attempts_made + 1,
        error_text = 'max stalled count exceeded',
        lock_token = NULL, lock_until = NULL, finished_at = now(), updated_at = now()
       WHERE id IN (
         SELECT id FROM minion_jobs
          WHERE id = ANY($1::bigint[])
            AND status = 'active'
            AND lock_until < now() - ($2::double precision * interval '1 millisecond')
            AND stalled_counter + 1 >= max_stalled
            AND ${fence.genericDomainSql()}
          FOR UPDATE SKIP LOCKED
       )
       RETURNING *`,
      [ids, graceMs]
    );
    // THE FIX: stall-death now notifies + unblocks parents like every
    // other terminal kill. Outcome 'dead' (not 'timeout') so consumers can
    // distinguish "died via max-stall" from "timed out during run".
    if (fence.workerScope && call) for (const row of [...requeuedRows, ...deadRows]) await assertWorkerQueueRow(tx, fence.workerScope, call, row as unknown as WorkerControlRow);
    await killJobs(fence, tx, deadRows, 'dead', 'max stalled count exceeded');
    return { requeued: requeuedRows.map(rowToMinionJob), dead: deadRows.map(rowToMinionJob) };
  }).then(async (result) => {
    // W0 ship-review (data-migration): the per-kill unblock above is
    // forward-only — parents stranded in 'waiting-children' by PRE-upgrade
    // stall-deaths (children already status='dead') are never revisited by
    // any per-event unblock site. This idempotent sweep self-heals ALL
    // stranding classes, retroactive included, once per stall tick: any
    // waiting-children parent with zero non-terminal children flips back to
    // 'waiting'. Cheap (single UPDATE, NOT EXISTS on an indexed FK) at the
    // 30s sweep cadence.
    try {
      if (fence.workerScope) {
        const freshCall = await fence.controlCall();
        const repair = fence.controlPredicate(0);
        await fence.engine.transaction(async tx => {
          await fence.controlEntry(tx, freshCall);
          const repaired = await tx.executeRaw<WorkerControlRow>(`UPDATE minion_jobs SET status='waiting',started_at=NULL,updated_at=now()
            WHERE status='waiting-children' AND (${repair.sql}) AND NOT EXISTS (
              SELECT 1 FROM minion_jobs c WHERE c.parent_job_id=minion_jobs.id
              AND c.status NOT IN ('completed','failed','dead','cancelled')) RETURNING *`, repair.params);
          if (!freshCall) throw new OperationError('permission_denied', 'Missing native worker backstop authority.');
          for (const row of repaired) await assertWorkerQueueRow(tx, fence.workerScope!, freshCall, row);
        });
        return result;
      }
      await fence.engine.executeRaw(
        `UPDATE minion_jobs SET status = 'waiting', started_at = NULL, updated_at = now()
          WHERE status = 'waiting-children' AND ${genericJobDomainSql()}
            AND NOT EXISTS (
              SELECT 1 FROM minion_jobs c
              WHERE c.parent_job_id = minion_jobs.id
                AND c.status NOT IN ('completed', 'failed', 'dead', 'cancelled')
            )`
      );
    } catch (error) {
      if (fence.workerScope) throw error;
      /* best-effort legacy backstop; the per-kill unblock is the primary path */
    }
    return result;
  });
}

/**
 * MinionWorker periodic ticks (split out of worker.ts, behaviour-identical):
 * the stall/timeout/wall-clock/waiting-TTL sweep tick run on stalledInterval,
 * and the typed autopilot pause parked-count report run from the health check.
 */
import type { BrainEngine } from '../engine.ts';
import type { MinionQueue } from './queue.ts';
import { runWaitingTtlTick, ttlNoticeGraceMs } from './admission.ts';
import type { WorkerControlPort } from '../autopilot-service/worker-control-contract.ts';
import { isRetryableConnError } from '../retry-matcher.ts';
import { countParkedAutopilotJobs, formatAutopilotPause } from '../autopilot-service/autopilot-pause.ts';

export interface WorkerSweepTickDeps {
  queue: MinionQueue | WorkerControlPort;
  engine: BrainEngine;
  workerControl?: WorkerControlPort;
  legacyQueue?: MinionQueue;
  lockDuration: number;
  reconnect: (site: string, e: unknown) => Promise<void>;
}

/** One stall + timeout detection tick. Order matters: handleStalled FIRST so a
 * stalled job (lock_until expired) gets requeued before handleTimeouts'
 * `lock_until > now()` guard would skip it. Stall -> retry, timeout -> dead. */
export async function runWorkerSweepTick(deps: WorkerSweepTickDeps): Promise<void> {
  // issue #1720: a dead pool used to spray "Stall detection error: write
  // CONNECTION_CLOSED ..." every tick forever — this interval was the only
  // background loop without the #1491-style reconnect. Rebuild the
  // worker-owned pool AT MOST ONCE per tick, shared across the three
  // sweeps: a dead pool fails all three, and one rebuild is enough (three
  // back-to-back connect attempts would just add pooler pressure).
  let reconnectedThisTick = false;
  const recoverConnection = async (site: string, e: unknown): Promise<void> => {
    if (reconnectedThisTick || !isRetryableConnError(e)) return;
    reconnectedThisTick = true;
    await deps.reconnect(site, e);
  };
  try {
    const { requeued, dead } = await deps.queue.handleStalled();
    if (requeued.length > 0) console.log(`Stall detector: requeued ${requeued.length} jobs`);
    if (dead.length > 0) console.log(`Stall detector: dead-lettered ${dead.length} jobs`);
  } catch (e) {
    console.error('Stall detection error:', e instanceof Error ? e.message : String(e));
    await recoverConnection('handleStalled', e);
  }
  try {
    const timedOut = await deps.queue.handleTimeouts();
    if (timedOut.length > 0) console.log(`Timeout detector: dead-lettered ${timedOut.length} jobs (timeout exceeded)`);
  } catch (e) {
    console.error('Timeout detection error:', e instanceof Error ? e.message : String(e));
    await recoverConnection('handleTimeouts', e);
  }
  try {
    const wallClockTimedOut = await deps.queue.handleWallClockTimeouts(deps.lockDuration);
    if (wallClockTimedOut.length > 0) {
      console.log(`Wall-clock detector: dead-lettered ${wallClockTimedOut.length} jobs (wall-clock timeout exceeded)`);
    }
  } catch (e) {
    console.error('Wall-clock timeout detection error:', e instanceof Error ? e.message : String(e));
    await recoverConnection('handleWallClockTimeouts', e);
  }
  // 4th sweep: waiting-TTL (admission control). Warn-before-act (user
  // requirement D1A) lives in runWaitingTtlTick (admission.ts): the first
  // tick counts + stamps the notice timestamp, sweeping starts only after
  // the grace window elapses. The gate is engine-state (not process
  // state) because the worker restarts via self-upgrade/systemd without
  // ever running the CLI's runPostUpgrade banner; the notice must precede
  // the cancellation on EVERY channel, and the worker log is the daemon
  // channel.
  try {
    const tick = deps.workerControl ? await deps.workerControl.waitingTtlTick()
      : deps.legacyQueue ? await runWaitingTtlTick(deps.engine, deps.legacyQueue)
      : (() => { throw new Error('Worker control is unavailable.'); })();
    if (tick.phase === 'notice') {
      console.log(
        `⚠ Waiting-TTL is now active: ${tick.affected ?? 0} queued job(s) currently exceed their TTL and ` +
        `will be cancelled after a ${Math.round(ttlNoticeGraceMs() / 60_000)}min grace window. ` +
        `Tune: gbrain config set minions.ttl_waiting_hours.<name> <hours|0>.`,
      );
    } else if (tick.phase === 'swept' && tick.cancelled > 0) {
      const breakdown = Object.entries(tick.by_name).map(([n, c]) => `${n}: ${c}`).join(', ');
      console.log(
        `Waiting-TTL: cancelled ${tick.cancelled} job(s) that waited past their TTL (${breakdown}). ` +
        `Tune: gbrain config set minions.ttl_waiting_hours.<name> <hours|0>. See 'gbrain jobs stats'.`,
      );
    }
  } catch (e) {
    console.error('Waiting-TTL sweep error:', e instanceof Error ? e.message : String(e));
    await recoverConnection('handleWaitingTTL', e);
  }
}

/** Typed autopilot pause: loud line whenever the parked count changes. Returns
 * the new last-reported count (unchanged when running or on a failed count). */
export async function reportParkedAutopilot(workerControl: WorkerControlPort | undefined, engine: BrainEngine,
  queue: string, names: ReadonlySet<string>, lastParked: number): Promise<number> {
  if (!(workerControl && workerControl.autopilotPause().state !== 'running')) return lastParked;
  try {
    const parked = await countParkedAutopilotJobs(engine, workerControl.autopilotPause(), { queue, names });
    if (parked.total !== lastParked) console.warn(`[health] ${formatAutopilotPause(workerControl.autopilotPause(), parked.total)}`);
    return parked.total;
  } catch { return lastParked; /* informational; the DB probe above owns liveness */ }
}

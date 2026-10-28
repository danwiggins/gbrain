/**
 * Execution preconditions and the live window guard. The rebuild runs only
 * inside an operator window: the typed autopilot pause switch must be engaged
 * (and must not allow the embed phase, which would race this spend), no cycle
 * or sync writer may hold a live lock, and this process must hold the D2
 * per-source embed-backfill lock for every planned source (the same key the
 * embed-backfill handler and `embed --stale` take).
 *
 * These are re-proven before EVERY paid dispatch, not only at start: the
 * pause file is re-read, the live-writer query re-runs, and the D2 locks must
 * have been refreshed within their TTL by the window heartbeat (a ref'd
 * interval at TTL/3 with a per-tick timeout; a failed or stolen refresh aborts
 * the window signal, cancelling an in-flight dispatch). Residual window: a
 * sync may take its lock between the last check and one page's dispatch; its
 * canonical write then wins the installer CAS and that page is reported
 * paid_not_installed.
 */
import { closeSync, fsyncSync, openSync, unlinkSync, writeSync } from 'node:fs';
import { hostname } from 'node:os';
import { join } from 'node:path';
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../autopilot-service/autopilot-pause.ts';
import { tryAcquireDbLock, syncLockId, type DbLockHandle } from '../db-lock.ts';
import { embedBackfillLockId, EMBED_BACKFILL_LOCK_TTL_MIN } from '../embed-backfill-lock.ts';
import { OperationError } from '../ops/contract.ts';

export const LOCK_TTL_MS = EMBED_BACKFILL_LOCK_TTL_MIN * 60_000;

export function assertRebuildPause(config: GBrainConfig | null | undefined): AutopilotPauseState {
  const state = resolveAutopilotPause(config);
  if (state.state === 'running') {
    throw new OperationError('autopilot_running', 'Retrieval rebuild runs only while the autopilot pause switch is engaged (config.json autopilot.pause).');
  }
  if (state.state === 'invalid') throw new OperationError('autopilot_pause_invalid', `The autopilot pause control is invalid: ${state.error}.`);
  if (state.allowPhases.includes('embed')) {
    throw new OperationError('autopilot_embed_allowed', 'The pause switch allows the embed phase; embed-backfill would race this rebuild.');
  }
  return state;
}

/** Live cycle locks and the planned sources' sync locks. */
export async function liveWriterLocks(engine: BrainEngine, sourceIds: readonly string[]): Promise<string[]> {
  const rows = await engine.executeRaw<{ id: string }>(`SELECT id FROM gbrain_cycle_locks WHERE ttl_expires_at>now()
      AND (id='gbrain-cycle' OR id LIKE 'gbrain-cycle:%' OR id=ANY($1::text[])) ORDER BY id`, [[...new Set(sourceIds)].map(syncLockId)]);
  return rows.map(r => r.id);
}

export interface HeldLocks { handles: DbLockHandle[]; release(): Promise<void>; refresh(signal?: AbortSignal): Promise<boolean> }

export async function acquireRebuildLocks(engine: BrainEngine, sourceIds: readonly string[]): Promise<HeldLocks> {
  const ids = [...new Set(sourceIds)].sort();
  const live = await liveWriterLocks(engine, ids);
  if (live.length) throw new OperationError('writer_lock_held', `A protected writer holds ${live.join(', ')}; wait for it or stop it first.`);
  const handles: DbLockHandle[] = [];
  const release = async () => { for (const h of handles.splice(0).reverse()) { try { await h.release(); } catch { /* TTL backstop */ } } };
  try {
    for (const id of ids) {
      const handle = await tryAcquireDbLock(engine, embedBackfillLockId(id), EMBED_BACKFILL_LOCK_TTL_MIN);
      if (!handle) throw new OperationError('writer_lock_held', `The embed-backfill source lock for ${id} is held by another writer.`);
      handles.push(handle);
    }
  } catch (error) { await release(); throw error; }
  return { handles, release, refresh: async (signal?: AbortSignal) => {
    for (const h of handles) if (!await h.refresh({ signal })) return false;
    return true;
  } };
}

export interface LockHeartbeat { readonly signal: AbortSignal; lost(): boolean; lastOk(): number; stop(): void }

/** Ref'd interval: the process stays alive while it is armed, like embed.ts's lock heartbeat. */
export function startLockHeartbeat(locks: HeldLocks, opts: { intervalMs?: number; tickTimeoutMs?: number } = {}): LockHeartbeat {
  const abort = new AbortController();
  let last = Date.now(), lost = false, inFlight = false;
  const fail = () => { lost = true; abort.abort(new OperationError('lock_lost', 'A rebuild source lock could not be refreshed.')); };
  const tick = async () => {
    if (inFlight || lost) return;
    inFlight = true;
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(), opts.tickTimeoutMs ?? 30_000);
    try {
      const ok = await Promise.race([locks.refresh(timeout.signal),
        new Promise<boolean>(resolve => timeout.signal.addEventListener('abort', () => resolve(false), { once: true }))]);
      if (ok) last = Date.now(); else fail();
    } catch { fail(); } finally { clearTimeout(timer); inFlight = false; }
  };
  const interval = setInterval(() => { void tick(); }, opts.intervalMs ?? Math.floor(LOCK_TTL_MS / 3));
  return { signal: abort.signal, lost: () => lost, lastOk: () => last, stop: () => clearInterval(interval) };
}

/** O_EXCL run lock on the state directory: one execution per journal. */
export function acquireStateLock(dir: string): { release(): void } {
  const path = join(dir, 'run.lock');
  let fd: number;
  try { fd = openSync(path, 'wx', 0o600); }
  catch { throw new OperationError('state_locked', `${path} exists: another run holds this state directory, or a crashed run left it. Verify no run is active, then remove it.`); }
  try {
    const bytes = Buffer.from(JSON.stringify({ pid: process.pid, host: hostname(), started_at: new Date().toISOString() }) + '\n');
    writeSync(fd, bytes); fsyncSync(fd);
  } finally { closeSync(fd); }
  let released = false;
  return { release: () => { if (!released) { released = true; try { unlinkSync(path); } catch { /* already gone */ } } } };
}

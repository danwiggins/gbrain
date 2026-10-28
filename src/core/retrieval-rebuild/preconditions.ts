/**
 * Execution preconditions. The rebuild runs only inside an operator window:
 * the typed autopilot pause switch must be engaged (and must not allow the
 * embed phase, which would race this spend), no cycle or sync writer may hold
 * a live lock, and this process must hold the D2 per-source embed-backfill
 * lock for every planned source (the same key the embed-backfill handler and
 * `embed --stale` take), so no queued backfill can spend on the same pages.
 */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../autopilot-service/autopilot-pause.ts';
import { tryAcquireDbLock, syncLockId, type DbLockHandle } from '../db-lock.ts';
import { embedBackfillLockId, EMBED_BACKFILL_LOCK_TTL_MIN } from '../embed-backfill-lock.ts';
import { OperationError } from '../ops/contract.ts';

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

export interface HeldLocks { handles: DbLockHandle[]; release(): Promise<void>; refresh(): Promise<boolean> }

export async function acquireRebuildLocks(engine: BrainEngine, sourceIds: readonly string[]): Promise<HeldLocks> {
  const ids = [...new Set(sourceIds)].sort();
  const live = await engine.executeRaw<{ id: string }>(`SELECT id FROM gbrain_cycle_locks WHERE ttl_expires_at>now()
      AND (id='gbrain-cycle' OR id LIKE 'gbrain-cycle:%' OR id=ANY($1::text[])) ORDER BY id`, [ids.map(syncLockId)]);
  if (live.length) throw new OperationError('writer_lock_held', `A protected writer holds ${live.map(r => r.id).join(', ')}; wait for it or stop it first.`);
  const handles: DbLockHandle[] = [];
  const release = async () => { for (const h of handles.splice(0).reverse()) { try { await h.release(); } catch { /* TTL backstop */ } } };
  try {
    for (const id of ids) {
      const handle = await tryAcquireDbLock(engine, embedBackfillLockId(id), EMBED_BACKFILL_LOCK_TTL_MIN);
      if (!handle) throw new OperationError('writer_lock_held', `The embed-backfill source lock for ${id} is held by another writer.`);
      handles.push(handle);
    }
  } catch (error) { await release(); throw error; }
  return { handles, release, refresh: async () => {
    for (const h of handles) if (!await h.refresh()) return false;
    return true;
  } };
}

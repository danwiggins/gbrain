/**
 * autopilot_pause: the typed B3 pause switch, reported as its own state.
 *
 * running (no control)        -> ok
 * running + DB-plane key      -> warn (the DB plane is ignored; never a silent no-op)
 * paused                      -> warn, never ok: since/reason/allow_phases + parked count
 * invalid control             -> fail (the engine treats it as paused, no phase allowed)
 *
 * File-plane only (config.json `autopilot.pause`). Runs with or without a DB;
 * the parked-job count needs one and says so when it is unavailable.
 */
import type { BrainEngine } from '../../../core/engine.ts';
import { loadConfig, type GBrainConfig } from '../../../core/config.ts';
import { AUTOPILOT_PAUSE_PARK_REASON, countParkedAutopilotJobs, formatAutopilotPause,
  resolveAutopilotPause } from '../../../core/autopilot-service/autopilot-pause.ts';
import type { Check } from '../../doctor.ts';

export async function computeAutopilotPauseCheck(
  engine: BrainEngine | null,
  opts: { config?: GBrainConfig | null } = {},
): Promise<Check> {
  const state = resolveAutopilotPause(opts.config !== undefined ? opts.config : loadConfig());
  let ignoredDbKeys: string[] = [];
  let parked: { total: number; byName: Record<string, number> } | null = null;
  let parkedError: string | undefined;
  if (engine) {
    try {
      ignoredDbKeys = (await engine.executeRaw<{ key: string }>(
        "SELECT key FROM config WHERE key = 'autopilot.pause' OR key LIKE 'autopilot.pause.%' ORDER BY key")).map(r => r.key);
    } catch { /* config table unreadable: the file-plane state still reports */ }
    if (state.state !== 'running') {
      try { parked = await countParkedAutopilotJobs(engine, state); }
      catch (e) { parkedError = e instanceof Error ? e.message : String(e); }
    }
  }
  const ignored = ignoredDbKeys.length
    ? ` DB-plane key(s) ${ignoredDbKeys.join(', ')} are IGNORED: the pause control is file-plane only (config.json autopilot.pause).`
    : '';
  if (state.state === 'running') {
    return ignored
      ? { name: 'autopilot_pause', status: 'warn', message: `${formatAutopilotPause(state)}.${ignored}`, details: { state: 'running', ignored_db_keys: ignoredDbKeys } }
      : { name: 'autopilot_pause', status: 'ok', message: formatAutopilotPause(state), details: { state: 'running' } };
  }
  const count = parked
    ? ` Parked autopilot jobs: ${parked.total}${parked.total ? ` (${Object.entries(parked.byName).map(([n, c]) => `${n}=${c}`).join(', ')})` : ''}, reason=${AUTOPILOT_PAUSE_PARK_REASON}; waiting rows are untouched and resume on unpause + restart.`
    : engine ? ` Parked job count unavailable (${parkedError ?? 'unknown error'}).` : ' Parked job count unavailable (no database connection).';
  const details: Record<string, unknown> = {
    state: state.state,
    allow_phases: state.allowPhases,
    park_reason: AUTOPILOT_PAUSE_PARK_REASON,
    parked_total: parked?.total ?? null,
    parked_by_name: parked?.byName ?? null,
    ...(state.state === 'paused' ? { since: state.since, reason: state.reason } : { error: state.error }),
    ...(ignoredDbKeys.length ? { ignored_db_keys: ignoredDbKeys } : {}),
  };
  return {
    name: 'autopilot_pause',
    // A paused engine is never "healthy": warn while paused, fail when the control is invalid.
    status: state.state === 'invalid' ? 'fail' : 'warn',
    message: `${formatAutopilotPause(state, parked?.total)}.${count}${ignored}`,
    details,
  };
}

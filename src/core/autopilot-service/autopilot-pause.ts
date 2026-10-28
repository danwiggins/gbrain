/**
 * Explicit, typed autopilot pause switch (cutover control B3).
 *
 * File-plane only: `autopilot.pause` in config.json. It is read ONCE when a
 * process constructs its autopilot runtime (protected worker port, autopilot
 * scheduler daemon, supervisor wedge watchdog, doctor); changing it requires a
 * restart of those processes. A DB-plane `autopilot.pause*` row is ignored and
 * doctor flags it, so nobody can believe they paused autopilot when they did not.
 *
 * Semantics:
 *  - absent, or `paused: false`  -> running (today's behaviour, unchanged).
 *  - `paused: true` + valid shape -> paused: the scheduler enqueues no autopilot
 *    work, and the protected worker does not claim governed autopilot jobs.
 *    Those jobs stay `waiting` exactly as they were: no status change, no
 *    attempt consumed, no deletion, no failure. Their typed park reason is
 *    AUTOPILOT_PAUSE_PARK_REASON. Unpause + restart claims them unchanged.
 *  - any malformed value         -> invalid: treated as paused with NO phase
 *    allowed (fail-safe), and doctor reports a failure (fail-loud).
 *
 * `allow_phases` names cycle phases (the census vocabulary). A unit of autopilot
 * work runs while paused only when EVERY phase it can execute is allowed. The
 * per-job phase sets below are deliberately the full superset a job could run
 * (same rule as the protected completion verifier), so a whole-cycle job stays
 * parked until each of its phases has been migrated and allowed.
 */
import type { GBrainConfig } from '../config.ts';
import { PHASE_SCOPE } from '../cycle/phase-scope.ts';

export const AUTOPILOT_PAUSE_PARK_REASON = 'autopilot_paused' as const;

/** Census phase that has no candidate cycle implementation yet (README). */
const REALTIME_PHASE = 'realtime_absorb_recovery';
const CYCLE_PHASES: readonly string[] = Object.keys(PHASE_SCOPE);
const MAINTENANCE: readonly string[] = CYCLE_PHASES.filter(p => PHASE_SCOPE[p as keyof typeof PHASE_SCOPE] !== 'source');

/** Closed vocabulary accepted in `allow_phases`. */
export const AUTOPILOT_PAUSE_PHASES: readonly string[] = Object.freeze([...CYCLE_PHASES, REALTIME_PHASE]);

/**
 * Autopilot-owned job names the protected worker refuses to claim while paused,
 * mapped to every phase each can execute. Ingestion/capture/sync-push jobs are
 * deliberately absent: pause never touches them at claim time.
 */
export const AUTOPILOT_PAUSE_CLAIM_PHASES: ReadonlyMap<string, readonly string[]> = new Map([
  ['autopilot-cycle', CYCLE_PHASES],
  ['autopilot-global-maintenance', MAINTENANCE],
  ['embed-backfill', ['embed']],
  ['extract-atoms-drain', ['extract_atoms']],
  // Not wired to any daemon in this engine; listed so Track D's realtime PR
  // inherits the gate rather than adding a new bypass.
  ['realtime-absorb-recovery-v2', [REALTIME_PHASE]],
]);

/**
 * Everything the autopilot SCHEDULER may enqueue, by job name. Anything the
 * scheduler would submit that is not listed here is suppressed while paused.
 * Single-phase remediation jobs (`embed`, `backlinks`, `extract`, ...) map to
 * their own phase name.
 */
function scheduledPhases(name: string): readonly string[] | undefined {
  const claim = AUTOPILOT_PAUSE_CLAIM_PHASES.get(name);
  if (claim) return claim;
  if (name === 'sync' || name === 'connector-sync') return ['sync'];
  if (name === 'embed-catch-up') return ['embed'];
  if (CYCLE_PHASES.includes(name)) return [name];
  return undefined;
}

export interface AutopilotPauseControl {
  paused: boolean;
  reason: string;
  since: string;
  allow_phases: string[];
}

export type AutopilotPauseState =
  | Readonly<{ state: 'running' }>
  | Readonly<{ state: 'paused'; reason: string; since: string; allowPhases: readonly string[] }>
  | Readonly<{ state: 'invalid'; error: string; allowPhases: readonly string[] }>;

export const AUTOPILOT_RUNNING: AutopilotPauseState = Object.freeze({ state: 'running' });
const KEYS = ['allow_phases', 'paused', 'reason', 'since'];
const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$/;
const REASON = /^[\x20-\x7E]{1,200}$/;

function invalid(error: string): AutopilotPauseState {
  return Object.freeze({ state: 'invalid', error, allowPhases: Object.freeze([]) });
}

/** Pure decoder of the typed control. Never throws; malformed input fails safe. */
export function resolveAutopilotPause(config: GBrainConfig | null | undefined): AutopilotPauseState {
  const autopilot = (config as { autopilot?: unknown } | null | undefined)?.autopilot;
  if (autopilot === undefined || autopilot === null) return AUTOPILOT_RUNNING;
  if (typeof autopilot !== 'object' || Array.isArray(autopilot)) return invalid('autopilot must be an object');
  if (!Object.hasOwn(autopilot, 'pause')) return AUTOPILOT_RUNNING;
  const raw = (autopilot as { pause?: unknown }).pause;
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return invalid('autopilot.pause must be an object');
  const extra = Object.keys(raw).filter(k => !KEYS.includes(k));
  if (extra.length) return invalid(`unknown autopilot.pause key(s): ${extra.sort().join(',').slice(0, 120)}`);
  const p = raw as Partial<Record<keyof AutopilotPauseControl, unknown>>;
  if (typeof p.paused !== 'boolean') return invalid('autopilot.pause.paused must be a boolean');
  if (p.paused === false) return AUTOPILOT_RUNNING;
  if (typeof p.reason !== 'string' || !REASON.test(p.reason)) return invalid('autopilot.pause.reason must be 1-200 printable ASCII characters');
  if (typeof p.since !== 'string' || !ISO.test(p.since) || !Number.isFinite(Date.parse(p.since))) {
    return invalid('autopilot.pause.since must be an ISO-8601 UTC timestamp');
  }
  if (!Array.isArray(p.allow_phases) || p.allow_phases.length > AUTOPILOT_PAUSE_PHASES.length) {
    return invalid('autopilot.pause.allow_phases must be an array of phase names');
  }
  const phases = p.allow_phases as unknown[];
  const unknown = phases.filter(x => typeof x !== 'string' || !AUTOPILOT_PAUSE_PHASES.includes(x));
  if (unknown.length) return invalid(`unknown allow_phases entry: ${String(unknown[0]).slice(0, 80)}`);
  if (new Set(phases).size !== phases.length) return invalid('autopilot.pause.allow_phases has duplicates');
  return Object.freeze({ state: 'paused', reason: p.reason, since: new Date(p.since).toISOString(),
    allowPhases: Object.freeze([...(phases as string[])].sort()) });
}

export function isAutopilotPaused(state: AutopilotPauseState): boolean {
  return state.state !== 'running';
}

const covered = (state: AutopilotPauseState, phases: readonly string[]) =>
  state.state !== 'running' && phases.length > 0 && phases.every(p => state.allowPhases.includes(p));

/** Claim side: true when a waiting job of this name must stay parked. */
export function autopilotPauseParksJob(state: AutopilotPauseState, name: string): boolean {
  if (state.state === 'running') return false;
  const phases = AUTOPILOT_PAUSE_CLAIM_PHASES.get(name);
  return phases !== undefined && !covered(state, phases);
}

/** Scheduler side: may the autopilot scheduler enqueue this job name now? */
export function autopilotPauseAdmitsSchedule(state: AutopilotPauseState, name: string): boolean {
  if (state.state === 'running') return true;
  const phases = scheduledPhases(name);
  return phases !== undefined && covered(state, phases);
}

/** Inline (no-worker) scheduler path: the cycle phases still runnable. */
export function autopilotPauseInlinePhases(state: AutopilotPauseState): readonly string[] | undefined {
  if (state.state === 'running') return undefined;
  return CYCLE_PHASES.filter(p => state.allowPhases.includes(p));
}

/** Names among `names` that are parked under this state (sorted, unique). */
export function autopilotParkedNames(state: AutopilotPauseState, names: Iterable<string> = AUTOPILOT_PAUSE_CLAIM_PHASES.keys()): string[] {
  return [...new Set(names)].filter(n => autopilotPauseParksJob(state, n)).sort();
}

/** One canonical status line shared by doctor, worker and scheduler logs. */
export function formatAutopilotPause(state: AutopilotPauseState, parked?: number): string {
  const count = parked === undefined ? '' : ` parked=${parked}`;
  if (state.state === 'running') return 'autopilot: running (no pause control)';
  if (state.state === 'invalid') {
    return `autopilot: PAUSED (INVALID pause control: ${state.error}; no phase allowed)${count}`;
  }
  return `autopilot: PAUSED since ${state.since} reason=${state.reason} allow_phases=[${state.allowPhases.join(',')}]${count}`;
}

/** Read-only count of parked (waiting/delayed) autopilot jobs under this state. */
export async function countParkedAutopilotJobs(
  db: { executeRaw<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T[]> },
  state: AutopilotPauseState,
  opts: { queue?: string; names?: Iterable<string> } = {},
): Promise<{ total: number; byName: Record<string, number> }> {
  const names = autopilotParkedNames(state, opts.names);
  if (!names.length) return { total: 0, byName: {} };
  const rows = await db.executeRaw<{ name: string; n: number | string }>(
    `SELECT name, count(*)::int AS n FROM minion_jobs
      WHERE status IN ('waiting','delayed') AND name = ANY($1::text[])${opts.queue === undefined ? '' : ' AND queue = $2'}
      GROUP BY name ORDER BY name`,
    opts.queue === undefined ? [names] : [names, opts.queue],
  );
  const byName: Record<string, number> = {};
  for (const r of rows) byName[r.name] = Number(r.n);
  return { total: Object.values(byName).reduce((a, b) => a + b, 0), byName };
}

/** Typed refusal from the scheduler gate; the queue row is never inserted. */
export class AutopilotPausedError extends Error {
  readonly code = AUTOPILOT_PAUSE_PARK_REASON;
  constructor(readonly jobName: string, state: AutopilotPauseState) {
    super(`refusing to enqueue '${jobName.slice(0, 80)}': ${formatAutopilotPause(state)}`);
    this.name = 'AutopilotPausedError';
  }
}

/**
 * Fail-closed scheduler chokepoint. The autopilot daemon routes every enqueue
 * (freshness sync, auto-drain, per-source fanout, global maintenance, connector
 * syncs, targeted remediation) through this queue; a name the pause does not
 * admit throws before any SQL. Running state passes through unchanged.
 */
export function gateAutopilotSchedulerQueue<Q extends { add(name: string, ...rest: never[]): Promise<unknown> }>(queue: Q, state: AutopilotPauseState): Q {
  if (state.state === 'running') return queue;
  const add = queue.add.bind(queue) as (name: string, ...rest: unknown[]) => Promise<unknown>;
  Object.defineProperty(queue, 'add', { configurable: false, writable: false, value: (name: string, ...rest: unknown[]) => {
    if (!autopilotPauseAdmitsSchedule(state, String(name ?? '').trim())) return Promise.reject(new AutopilotPausedError(String(name), state));
    return add(name, ...rest);
  } });
  return queue;
}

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
 *
 * Phase readiness rides along in `details.phase_verifiers` (and in the paused
 * message): which required phases of each protected task have a completion
 * verifier. While any is missing, protected completion never stamps freshness.
 */
import type { BrainEngine } from '../../../core/engine.ts';
import { loadConfig, type GBrainConfig } from '../../../core/config.ts';
import { AUTOPILOT_PAUSE_CLAIM_PHASES, AUTOPILOT_PAUSE_PARK_REASON, countParkedAutopilotJobs, formatAutopilotPause,
  resolveAutopilotPause } from '../../../core/autopilot-service/autopilot-pause.ts';
import type { Check } from '../../doctor.ts';

async function phaseReadiness(): Promise<{ details: Record<string, unknown> | null; summary: string }> {
  try {
    const { protectedPhaseVerifierCoverage } = await import('../../../core/autopilot-service/worker-runtime-binding.ts');
    const coverage = await protectedPhaseVerifierCoverage();
    const details: Record<string, unknown> = {};
    for (const c of coverage) details[c.task] = { verified: c.verified, unverified: c.unverified, freshness_can_stamp: c.unverified.length === 0 };
    const counts = coverage.map(c => `${c.task} ${c.verified.length}/${c.verified.length + c.unverified.length}`).join(', ');
    const blocked = coverage.some(c => c.unverified.length > 0);
    return { details, summary: ` Protected phase verifiers: ${counts}${blocked ? '; protected completion never stamps freshness until every required phase has one' : ''}.` };
  } catch (e) {
    return { details: null, summary: ` Protected phase verifier coverage unavailable (${e instanceof Error ? e.message : String(e)}).` };
  }
}

/** Protected jobs released as parked (WorkerTaskParkedError), by job name and bounded reason. */
async function parkedByReason(engine: BrainEngine): Promise<Record<string, number> | null> {
  try {
    const rows = await engine.executeRaw<{ name: string; reason: string; n: number | string }>(
      `SELECT name, substring(error_text from 'Protected native task parked: ([a-z0-9_-]+)') AS reason, count(*) AS n
         FROM minion_jobs WHERE status='delayed' AND error_text LIKE 'Protected native task parked: %' GROUP BY 1,2 ORDER BY 1,2`);
    return Object.fromEntries(rows.map(r => [`${r.name}:${r.reason}`, Number(r.n)]));
  } catch { return null; }
}

/**
 * Protected grade_takes signals (D4b): the default source above the scan cap never verifies (documented limit),
 * and takes held by an unresolved attempt or malformed strikes keep the phase in backlog until an operator clears
 * them after checking provider billing.
 */
async function gradeSignals(engine: BrainEngine): Promise<{ scan: Record<string, number> | null; blocked: Record<string, number> | null }> {
  try {
    const { gradeBlockedBySource, gradeScanOverflow } = await import('../../../core/autopilot-service/worker-phase-grade.ts');
    const over = await gradeScanOverflow(engine);
    const blocked = await gradeBlockedBySource(engine);
    return { scan: over ? { [over.sourceId]: over.candidates } : null, blocked: Object.keys(blocked).length ? blocked : null };
  } catch { return { scan: null, blocked: null }; }
}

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
  const readiness = await phaseReadiness();
  // Parked protected work stays visible in every state (never a silent loop).
  const byReason = engine ? await parkedByReason(engine) : null;
  const grade = engine ? await gradeSignals(engine) : { scan: null, blocked: null };
  const scanExceeded = grade.scan; const gradeBlocked = grade.blocked;
  const parkedReasons = (byReason && Object.keys(byReason).length
    ? ` Parked protected jobs by reason: ${Object.entries(byReason).map(([k, n]) => `${k}=${n}`).join(', ')}.` : '')
    + (scanExceeded ? ` Protected grade_takes cannot verify on source(s) above its unresolved world-take scan cap: ${
      Object.entries(scanExceeded).map(([k, n]) => `${k}=${n}`).join(', ')} (resolve or archive takes to bring them under it).` : '')
    + (gradeBlocked ? ` Protected grade_takes blocked takes (unresolved attempt or malformed strikes) by source: ${
      Object.entries(gradeBlocked).map(([k, n]) => `${k}=${n}`).join(', ')}; clear their counter rows after checking provider billing.` : '');
  const ignored = ignoredDbKeys.length
    ? ` DB-plane key(s) ${ignoredDbKeys.join(', ')} are IGNORED: the pause control is file-plane only (config.json autopilot.pause).`
    : '';
  if (state.state === 'running') {
    return ignored
      ? { name: 'autopilot_pause', status: 'warn', message: `${formatAutopilotPause(state)}.${ignored}${parkedReasons}`,
        details: { state: 'running', ignored_db_keys: ignoredDbKeys, phase_verifiers: readiness.details, parked_by_reason: byReason } }
      : parkedReasons
        ? { name: 'autopilot_pause', status: 'warn', message: `${formatAutopilotPause(state)}.${parkedReasons}`,
          details: { state: 'running', phase_verifiers: readiness.details, parked_by_reason: byReason, grade_takes_scan_exceeded: scanExceeded, grade_takes_blocked: gradeBlocked } }
        : { name: 'autopilot_pause', status: 'ok', message: formatAutopilotPause(state), details: { state: 'running', phase_verifiers: readiness.details, parked_by_reason: byReason } };
  }
  const count = parked
    ? ` Parked autopilot jobs: ${parked.total}${parked.total ? ` (${Object.entries(parked.byName).map(([n, c]) => `${n}=${c}`).join(', ')})` : ''}, reason=${AUTOPILOT_PAUSE_PARK_REASON}; waiting rows are untouched and resume on unpause + restart.`
    : engine ? ` Parked job count unavailable (${parkedError ?? 'unknown error'}).` : ' Parked job count unavailable (no database connection).';
  // The minimum allow list for a cycle job to be claimed (and so run any adapter, skip adapters included).
  const cycleMissing = (AUTOPILOT_PAUSE_CLAIM_PHASES.get('autopilot-cycle') ?? []).filter(p => !state.allowPhases.includes(p));
  const cycleNeeds = cycleMissing.length
    ? ` autopilot-cycle jobs run only when allow_phases covers every cycle phase; missing ${cycleMissing.length}: ${cycleMissing.join(',')}.` : '';
  const details: Record<string, unknown> = {
    state: state.state,
    cycle_allow_phases_missing: cycleMissing,
    allow_phases: state.allowPhases,
    park_reason: AUTOPILOT_PAUSE_PARK_REASON,
    parked_total: parked?.total ?? null,
    parked_by_name: parked?.byName ?? null,
    ...(state.state === 'paused' ? { since: state.since, reason: state.reason } : { error: state.error }),
    ...(ignoredDbKeys.length ? { ignored_db_keys: ignoredDbKeys } : {}),
    phase_verifiers: readiness.details,
    parked_by_reason: byReason,
    ...(scanExceeded ? { grade_takes_scan_exceeded: scanExceeded } : {}),
    ...(gradeBlocked ? { grade_takes_blocked: gradeBlocked } : {}),
  };
  return {
    name: 'autopilot_pause',
    // A paused engine is never "healthy": warn while paused, fail when the control is invalid.
    status: state.state === 'invalid' ? 'fail' : 'warn',
    message: `${formatAutopilotPause(state, parked?.total)}.${count}${ignored}${cycleNeeds}${parkedReasons}${readiness.summary}`,
    details,
  };
}

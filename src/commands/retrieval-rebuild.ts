/**
 * `gbrain retrieval-rebuild` — operator-driven, budgeted, resumable rebuild of
 * the post-migration projection backlog (logic in src/core/retrieval-rebuild/).
 */
import { join } from 'node:path';
import { existsSync, readFileSync } from 'node:fs';
import type { BrainEngine } from '../core/engine.ts';
import { loadConfig } from '../core/config.ts';
import { setCliExitVerdict, writeStdoutFinal } from '../core/cli-force-exit.ts';
import { OperationError } from '../core/ops/contract.ts';
import { loadPricingOverrides } from '../core/budget/budget-tracker.ts';
import { createDbPacer, createNoopPacer, type DbPacer } from '../core/db-pacer.ts';
import { loadPaceModeConfig, readPaceEnv, resolvePaceMode } from '../core/pace-mode.ts';
import { driverFingerprint, driverIdentity } from '../core/persistence/recovery-driver-identity.ts';
import { sha256 } from '../core/persistence/digest.ts';
import { buildRebuildPlan, writePlan, type RebuildDriver } from '../core/retrieval-rebuild/plan.ts';
import { describeWindowFailure, recordWindowFailure, runRebuildWindow, WindowFailedError, zeroWindowCounts } from '../core/retrieval-rebuild/execute.ts';
import { readReadiness } from '../core/retrieval-rebuild/inventory.ts';
import { configuredProfile } from '../core/retrieval-rebuild/profile.ts';
import { cumulativeUsd, loadJournal, openReservations, PLAN_FORMAT, quarantinedPages, readPinned, stateDir } from '../core/retrieval-rebuild/state.ts';
import type { RebuildPlan } from '../core/retrieval-rebuild/plan.ts';

export const RETRIEVAL_REBUILD_HELP = `Usage:
  gbrain retrieval-rebuild plan   --state-dir <abs-dir> [--adopt-old-vectors --assume-old-context-plain] [--price-model <provider:model,...>]
                                  [--sources <id,...>] [--driver-manifest <abs> [--source-archive <abs>]] [--allow-dirty]
  gbrain retrieval-rebuild run    --state-dir <abs-dir> --plan-sha256 <hex> --max-usd <usd> --max-minutes <n>
                                  [--window-max-usd <usd>] [--batch-size <n>] [--pace <off|gentle|balanced|aggressive>]
                                  [--retry-ambiguous] [--quarantine <slug|source:slug,...>]
                                  [--driver-manifest <abs> [--source-archive <abs>]] [--allow-dirty]
  gbrain retrieval-rebuild status --state-dir <abs-dir>

plan    Offline: counts the activation-held backlog, prices it with the configured cost
        policy and writes a create-once plan receipt. Never calls a provider.
run     One execution window under a hard cumulative USD cap (--max-usd, per plan) and a
        time budget. Requires the autopilot pause switch engaged without the embed phase,
        and the per-source embed-backfill locks. Resumable: installed vectors are proven in
        the database and never paid for again. Writes windows/NNNN.json and, when every
        target is accounted for, completion.json.
status  Read-only readiness proof plus journal spend.
Adoption of pre-migration vectors is OFF unless the plan was written with --adopt-old-vectors, which
also requires --assume-old-context-plain (the owner's assertion; no stored column records it).
A page whose earlier dispatch has no settlement is never re-sent unless --retry-ambiguous is given;
a token-limit rejection is never retried: --quarantine excludes that target (receipted) so the plan can complete.`;

const VALUE_FLAGS = new Set(['--state-dir', '--plan-sha256', '--max-usd', '--window-max-usd', '--max-minutes', '--batch-size',
  '--pace', '--price-model', '--sources', '--driver-manifest', '--source-archive', '--quarantine']);
const BOOL_FLAGS = new Set(['--adopt-old-vectors', '--assume-old-context-plain', '--retry-ambiguous', '--allow-dirty', '--json']);
const ALLOWED: Record<string, string[]> = {
  plan: ['--state-dir', '--adopt-old-vectors', '--assume-old-context-plain', '--price-model', '--sources', '--driver-manifest', '--source-archive', '--allow-dirty', '--json'],
  run: ['--state-dir', '--plan-sha256', '--max-usd', '--window-max-usd', '--max-minutes', '--batch-size', '--pace', '--retry-ambiguous', '--quarantine',
    '--driver-manifest', '--source-archive', '--allow-dirty', '--json'],
  status: ['--state-dir', '--json'],
};

export function parseRebuildArgs(args: string[]): { sub: string; values: Record<string, string>; flags: Set<string> } {
  const [sub, ...rest] = args;
  if (!sub || !ALLOWED[sub]) throw new OperationError('invalid_params', 'retrieval-rebuild requires plan, run or status.');
  const values: Record<string, string> = {}, flags = new Set<string>();
  for (let i = 0; i < rest.length; i++) {
    const token = rest[i], eq = token.indexOf('='), flag = eq < 0 ? token : token.slice(0, eq);
    if (!ALLOWED[sub].includes(flag)) throw new OperationError('invalid_params', `Unknown ${sub} option: ${flag}.`);
    if (values[flag] !== undefined || flags.has(flag)) throw new OperationError('invalid_params', `Duplicate option ${flag}.`);
    if (BOOL_FLAGS.has(flag)) { if (eq >= 0) throw new OperationError('invalid_params', `${flag} takes no value.`); flags.add(flag); continue; }
    if (!VALUE_FLAGS.has(flag)) throw new OperationError('invalid_params', `Unknown option: ${flag}.`);
    const value = eq >= 0 ? token.slice(eq + 1) : rest[++i];
    if (value === undefined || value.startsWith('--')) throw new OperationError('invalid_params', `${flag} requires a value.`);
    values[flag] = value;
  }
  return { sub, values, flags };
}

const list = (v: string | undefined) => v ? v.split(',').map(s => s.trim()).filter(Boolean) : undefined;
function num(v: string | undefined, flag: string, required: boolean): number | undefined {
  if (v === undefined) { if (required) throw new OperationError('invalid_params', `${flag} is required.`); return undefined; }
  const n = Number(v);
  if (!Number.isFinite(n)) throw new OperationError('invalid_params', `${flag} must be a number.`);
  return n;
}

export function rebuildDriver(values: Record<string, string>, allowDirty: boolean): RebuildDriver {
  const d = driverIdentity({ manifest: values['--driver-manifest'], sourceArchive: values['--source-archive'] });
  if (d.source_tree_clean === false && !allowDirty) throw new OperationError('driver_dirty', 'The executing source tree is dirty; commit it or pass --allow-dirty (recorded).');
  return { executable: d.executable, executable_sha256: d.executable_sha256, source_commit: d.source_commit, source_tree: d.source_tree,
    source_tree_clean: d.source_tree_clean, basis: `${d.basis}/${d.runtime}`, fingerprint: driverFingerprint(d) };
}

/** A failed window: the step, SQLSTATE and receipt on stdout (counters are numbers), one named line on stderr. */
async function reportWindowFailed(failed: WindowFailedError): Promise<void> {
  console.error(`retrieval-rebuild run: ${failed.message}`);
  await writeStdoutFinal(JSON.stringify({ status: 'failed', code: 'window_failed', step: failed.failure.step, sqlstate: failed.failure.sqlstate,
    attempts: failed.failure.attempts, message: failed.failure.message, receipt_path: failed.receiptPath, receipt_sha256: failed.receiptSha256,
    unrecorded: failed.unrecorded, receipt: failed.receipt }, null, 2) + '\n');
  setCliExitVerdict(1);
}

/**
 * `retrieval-rebuild run` whose engine connect failed (before any rebuild
 * code ran): journal `window_failed` + a failure receipt for the pinned plan
 * when the state directory is free, and report the step. False when this is
 * not a well-formed `run` (the caller's ordinary error path applies).
 */
export async function reportRebuildConnectFailure(args: string[], error: unknown): Promise<boolean> {
  let parsed: ReturnType<typeof parseRebuildArgs>;
  try { parsed = parseRebuildArgs(args); } catch { return false; }
  if (parsed.sub !== 'run') return false;
  const failure = describeWindowFailure(error, 'connect');
  let failed: WindowFailedError;
  try {
    const dir = stateDir(parsed.values['--state-dir'], false);
    const plan = readPinned<RebuildPlan>(join(dir, 'plan.json'), parsed.values['--plan-sha256'], 'plan');
    if (plan.format !== PLAN_FORMAT) throw new OperationError('plan_invalid', 'Unsupported plan format.');
    let driver: unknown = null;
    try { driver = rebuildDriver(parsed.values, parsed.flags.has('--allow-dirty')); } catch { driver = null; }
    const maxUsd = Number(parsed.values['--max-usd']);
    failed = recordWindowFailure(dir, parsed.values['--plan-sha256'], plan, failure,
      { journal: null, stateLocked: false, window: null, counts: zeroWindowCounts(), transientSkipped: [], receipt: null, started: null },
      { driver, maxUsd: Number.isFinite(maxUsd) ? maxUsd : null });
  } catch (e) {
    failed = new WindowFailedError(failure, null, null, null, e instanceof Error ? e.message : String(e));
  }
  await reportWindowFailed(failed);
  return true;
}

/**
 * cli.ts hook for a failed engine connect (a value import there, so the flag
 * registry keeps attributing this module's flags to `retrieval-rebuild` only).
 */
export const REBUILD_CONNECT_FAILURE = (command: string, args: string[], error: unknown): Promise<boolean> =>
  command === 'retrieval-rebuild' ? reportRebuildConnectFailure(args, error) : Promise.resolve(false);

async function pacerFor(engine: BrainEngine, mode: string | undefined): Promise<DbPacer> {
  const cfg = await loadPaceModeConfig(engine);
  const { envMode, envOverrides } = readPaceEnv();
  const knobs = resolvePaceMode({ mode: cfg.mode, configOverrides: cfg.configOverrides, envMode, envOverrides, perCallMode: mode });
  if (mode !== undefined && !knobs.mode_valid) throw new OperationError('invalid_params', '--pace must be off, gentle, balanced or aggressive.');
  return knobs.enabled ? createDbPacer({ bundle: knobs }) : createNoopPacer();
}

export async function runRetrievalRebuildCli(engine: BrainEngine, args: string[]): Promise<void> {
  if (!args.length || args.includes('--help') || args.includes('-h')) { console.log(RETRIEVAL_REBUILD_HELP); return; }
  const abort = new AbortController();
  const onSignal = () => abort.abort(new Error('operator abort'));
  try {
    const { sub, values, flags } = parseRebuildArgs(args);
    if (sub === 'plan') {
      const dir = stateDir(values['--state-dir'], true);
      const plan = await buildRebuildPlan(engine, { driver: rebuildDriver(values, flags.has('--allow-dirty')), adopt: flags.has('--adopt-old-vectors'),
        assumeOldContextPlain: flags.has('--assume-old-context-plain'),
        sources: list(values['--sources']), priceModels: list(values['--price-model']), pricingOverrides: await loadPricingOverrides(engine) });
      const written = writePlan(dir, plan);
      const { targets: _targets, ...summary } = plan;
      await writeStdoutFinal(JSON.stringify({ status: 'planned', plan_path: written.path, plan_sha256: written.sha256,
        adoption_assertion_scope: plan.adoption.assertion_scope, ...summary }, null, 2) + '\n');
      return;
    }
    if (sub === 'status') {
      const dir = stateDir(values['--state-dir'], false);
      const planPath = join(dir, 'plan.json');
      const planSha = existsSync(planPath) ? sha256(readFileSync(planPath)) : null;
      const plan = planSha ? JSON.parse(readFileSync(planPath, 'utf8')) : null;
      const journal = planSha ? loadJournal(dir, planSha) : null;
      let profile = null; try { profile = await configuredProfile(engine); } catch { profile = null; }
      // The latest window's transient-retry and resume counters (null before any window ended).
      const lastEnd = journal ? [...journal.records].reverse().find(r => r.kind === 'window_end' || r.kind === 'window_failed') : undefined;
      const lastCounts = (lastEnd?.counts ?? {}) as Record<string, unknown>;
      const last_window = lastEnd ? { window: lastEnd.window, stop_reason: lastEnd.kind === 'window_failed' ? 'failed' : lastEnd.stop_reason ?? null,
        failure: lastEnd.kind === 'window_failed' ? { step: lastEnd.step ?? null, sqlstate: lastEnd.sqlstate ?? null } : null,
        transient_retried_pages: lastCounts.transient_retried_pages ?? null, transient_skipped: lastCounts.transient_skipped ?? null,
        journal_installed_skipped: lastCounts.journal_installed_skipped ?? null } : null;
      const readiness = await readReadiness(engine, profile, { sources: plan ? [...new Set<string>(plan.targets.map((t: [string]) => t[0]))] : null });
      await writeStdoutFinal(JSON.stringify({ status: 'status', plan_sha256: planSha, targets: plan?.targets.length ?? null,
        adoption: plan?.adoption ?? null, windows: journal?.windows ?? 0, cumulative_policy_usd: journal ? cumulativeUsd(journal) : 0,
        unsettled_reservations: journal?.unsettled.length ?? 0, ambiguous_attempts: journal ? openReservations(journal) : [], quarantined_pages: journal ? [...quarantinedPages(journal)] : [], pages_installed: journal?.installedPages ?? 0,
        adopted_chunks: journal?.adoptedChunks ?? 0, reembedded_chunks: journal?.embeddedChunks ?? 0,
        last_window, completion: existsSync(join(dir, 'completion.json')), readiness }, null, 2) + '\n');
      return;
    }
    process.once('SIGINT', onSignal); process.once('SIGTERM', onSignal);
    const pacer = await pacerFor(engine, values['--pace']);
    try {
      const result = await runRebuildWindow(engine, { stateDir: values['--state-dir'], planSha256: values['--plan-sha256'],
        maxUsd: num(values['--max-usd'], '--max-usd', true)!, windowMaxUsd: num(values['--window-max-usd'], '--window-max-usd', false),
        maxMinutes: num(values['--max-minutes'], '--max-minutes', true)!, batchSize: num(values['--batch-size'], '--batch-size', false),
        driver: rebuildDriver(values, flags.has('--allow-dirty')), config: loadConfig(), readConfig: loadConfig,
        retryAmbiguous: flags.has('--retry-ambiguous'), quarantine: list(values['--quarantine']), pricingOverrides: await loadPricingOverrides(engine),
        pacer, signal: abort.signal });
      await writeStdoutFinal(JSON.stringify({ status: result.completion ? 'complete' : 'window_ended', stop_reason: result.stopReason,
        receipt_path: result.receiptPath, receipt_sha256: result.receiptSha256, completion: result.completion, receipt: result.receipt }, null, 2) + '\n');
      if (['provider_error', 'lock_lost', 'writer_active', 'autopilot_unpaused'].includes(result.stopReason)) setCliExitVerdict(1);
    } finally { pacer.dispose(); }
  } catch (error) {
    if (error instanceof WindowFailedError) { await reportWindowFailed(error); return; }
    const code = error instanceof OperationError ? error.code : 'error';
    console.error(JSON.stringify({ status: 'refused', code, message: error instanceof Error ? error.message : String(error) }));
    setCliExitVerdict(1);
  } finally {
    process.removeListener('SIGINT', onSignal); process.removeListener('SIGTERM', onSignal);
  }
}

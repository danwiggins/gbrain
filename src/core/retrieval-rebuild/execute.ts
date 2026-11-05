/**
 * One operator execution window of the budgeted retrieval rebuild.
 *
 * Per plan target, in plan order: (1) the keyless native projection rebuild
 * (installPageProjection, seal) for a page still holding its activation job,
 * optionally attaching provenance-qualified old vectors; (2) the strict
 * installed-vector proof; (3) only for chunks that fail the proof, one paid
 * page dispatch through nativeMaintenanceEmbedding inside this window's
 * BudgetTracker (hard USD cap + time budget, maxRetries 0, captured route),
 * then the conditional installer (installPageEmbeddings).
 *
 * Every paid dispatch is preceded by an fsync'd journal reservation and
 * followed by a settlement. A provider error, cap, time budget, abort or lost
 * source lock ends the window; no provider call is retried inside it. A
 * retained installation always passes the proof on the next window, so it is
 * never paid for again.
 *
 * Transient contention (0.51.0.9003): one page's own database transaction that
 * loses a deadlock (40P01) or a serialization failure (40001) to a concurrent
 * writer was rolled back whole by the server, so that same transaction is run
 * again, bounded and with jittered backoff. A provider call is never repeated by
 * this retry and no reservation is added. After the bound the page is skipped
 * with a journaled reason (a paid page's reservation is settled not-installed)
 * and the window continues; any other error still ends the window.
 *
 * Resume (0.51.0.9003): targets the journal records as installed at their
 * planned revision are passed over without per-page reads, so a window's
 * startup is O(pending), not O(installed). The window that would write the
 * completion receipt first re-proves every passed-over target against the
 * database in bulk and rebuilds any that no longer hold.
 */
import { join } from 'node:path';
import { existsSync, mkdirSync } from 'node:fs';
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import type { ChunkInput } from '../types.ts';
import { BudgetExhausted, BudgetTracker, isModelPriceable, type PricingOverrides } from '../budget/budget-tracker.ts';
import { isTokenLimitError, withBudgetTracker } from '../ai/gateway.ts';
import { installPageEmbeddings, installPageProjection, projectionChunkInputs, readProjectionSnapshot, type ProjectionSnapshot } from '../page-state/projections.ts';
import { PageRevisionConflictError } from '../page-state/types.ts';
import { wrapChunkTextsForStoredMode } from '../embedding-context.ts';
import { nativeMaintenanceEmbedding } from '../persistence/retrieval-provider.ts';
import { createNoopPacer, type DbPacer } from '../db-pacer.ts';
import { digest } from '../persistence/digest.ts';
import { OperationError } from '../ops/contract.ts';
import { charsPerToken, configuredProfile, databaseIdentity, policyTokens, priceTokens, REBUILD_STATUS_KEY, sameIdentity, type RebuildProfile } from './profile.ts';
export { REBUILD_STATUS_KEY };
import { readReadiness, unverifiedChunkIndexes, verifiedSql, type PlanTarget, type Readiness } from './inventory.ts';
import { quoteIdentifier } from '../search/embedding-column.ts';
import { applyAdoption, noRefusals, readOldChunks, type AdoptionRefusals } from './adoption.ts';
import { acquireRebuildLocks, acquireStateLock, assertRebuildPause, liveWriterLocks, LOCK_TTL_MS, startLockHeartbeat, type LockHeartbeat } from './preconditions.ts';
import { appendJournal, COMPLETION_FORMAT, cumulativeUsd, journalDigest, journalInstalledTargets, loadJournal, openReservations, quarantinedPages, readPinned, stateDir, WINDOW_FORMAT, writeOnce, type JournalState } from './state.ts';
import type { RebuildDriver, RebuildPlan } from './plan.ts';
import { PLAN_FORMAT } from './state.ts';

export const UNPROVEN = ['vendor response attestation (route/dimensions are captured, not attested)',
  'retrieval quality / search behaviour after rebuild', 'production execution'] as const;

export type StopReason = 'targets_exhausted' | 'budget_cap' | 'time_budget' | 'aborted' | 'provider_error' | 'lock_lost'
  | 'autopilot_unpaused' | 'writer_active';
export interface RunOptions {
  stateDir: string; planSha256: string; maxUsd: number; windowMaxUsd?: number; maxMinutes: number;
  batchSize?: number; driver: RebuildDriver; config: GBrainConfig | null; pricingOverrides?: PricingOverrides;
  pacer?: DbPacer; signal?: AbortSignal;
  /** Re-send pages whose earlier dispatch has no settlement (recorded in the receipt).
   * Never applies to a deterministic token-limit rejection: quarantine those. */
  retryAmbiguous?: boolean;
  /** Plan target slugs (or source:slug) the operator excludes from this plan, receipted. */
  quarantine?: string[];
  /** Re-read the file-plane pause before each paid dispatch (CLI: loadConfig). Defaults to `config`. */
  readConfig?: () => GBrainConfig | null;
  /** Failure-boundary injection and clock/heartbeat seams for tests; production never supplies them. */
  boundary?: (name: 'after_projection' | 'after_reserve' | 'after_dispatch' | 'after_install') => Promise<void> | void;
  heartbeatMs?: number; lockTtlMs?: number; now?: () => number;
  /** Transient-retry seams for tests (attempt bound, sleep, jitter source); production never supplies them. */
  transientRetry?: { attempts?: number; sleep?: (ms: number) => Promise<void>; random?: () => number };
}
type Outcome = 'installed' | 'already_ready' | 'superseded' | 'paid_not_installed' | 'ambiguous_attempt' | 'quarantined' | 'transient_skipped';
const OUTCOMES: ReadonlySet<string> = new Set<Outcome>(['installed', 'already_ready', 'superseded', 'paid_not_installed', 'ambiguous_attempt', 'quarantined', 'transient_skipped']);
interface Counts { installed: number; already_ready: number; superseded: number; paid_not_installed: number; ambiguous_attempt: number;
  ambiguous_retried: number; ambiguous_resolved: number; retry_refused_token_limit: number; quarantined: number; adopted_chunks: number; embedded_chunks: number; adoption_refusals: AdoptionRefusals; provider_dispatches: number;
  /** Pages whose own transaction was re-run at least once after 40P01/40001 (skipped pages included). */
  transient_retried_pages: number; transient_retries: number;
  /** Pages skipped after the retry bound (journaled `transient_skipped`; never counted as installed). */
  transient_skipped: number;
  /** Targets passed over because the journal records them installed at their planned revision. */
  journal_installed_skipped: number;
  /** Completion-candidate windows only: passed-over targets re-proven in bulk, and those that no longer held. */
  journal_installed_reverified: number; journal_installed_regressed: number;
  /** Window-level steps (identity, profile, locks, status, readiness) re-run after 40P01/40001. */
  startup_retries: number }
interface TransientSkip { page_id: number; source_id: string; slug: string; step: string; sqlstate: string; attempts: number }

const refuse = (code: string, message: string): never => { throw new OperationError(code, message); };
const finite = (n: unknown, max: number) => typeof n === 'number' && Number.isFinite(n) && n > 0 && n <= max;

interface Ctx { engine: BrainEngine; plan: RebuildPlan; planSha: string; profile: RebuildProfile; journal: JournalState; window: number;
  tracker: BudgetTracker; cap: number; cpt: number; pacer: DbPacer; opts: RunOptions; counts: Counts;
  heartbeat: LockHeartbeat; signal: AbortSignal; sources: string[]; ambiguous: Map<number, ReturnType<typeof openReservations>>;
  quarantined: Set<number>; quarantineNow: Set<number>; pageRetried: boolean; transientSkipped: TransientSkip[];
  /** Window clock: a retry never starts an unpaid step past the time budget. */
  now: () => number; deadline: number }

/** Re-proven before every seal and before EVERY provider send: lock refreshed
 * within its TTL, pause switch, no live cycle/sync writer, operator abort. */
async function dispatchGate(ctx: Ctx): Promise<StopReason | null> {
  if (ctx.heartbeat.lost() || Date.now() - ctx.heartbeat.lastOk() >= (ctx.opts.lockTtlMs ?? LOCK_TTL_MS)) return 'lock_lost';
  try { assertRebuildPause(ctx.opts.readConfig ? ctx.opts.readConfig() : ctx.opts.config); } catch { return 'autopilot_unpaused'; }
  if ((await liveWriterLocks(ctx.engine, ctx.sources)).length) return 'writer_active';
  if (ctx.opts.signal?.aborted) return 'aborted';
  return null;
}

/** Cancellation observed after a provider response (abort or lost lock). */
const halted = (ctx: Ctx): StopReason | null => ctx.heartbeat.lost() ? 'lock_lost' : ctx.opts.signal?.aborted ? 'aborted' : null;

/** Thrown by the per-send hook: the gate refused before that send. */
class GateStop extends Error { constructor(readonly reason: StopReason) { super(`dispatch gate: ${reason}`); } }

/**
 * SQLSTATEs a page transaction loses to a concurrent writer: deadlock_detected
 * and serialization_failure. The server rolled that transaction back whole, so
 * running the same transaction again is safe. Read from the driver error's
 * structured code (and its cause chain), never from message text.
 */
const TRANSIENT_SQLSTATES: ReadonlySet<string> = new Set(['40P01', '40001']);
export function transientSqlState(error: unknown): string | null {
  let e: unknown = error;
  for (let depth = 0; depth < 4 && e !== null && typeof e === 'object'; depth++) {
    const code = (e as { code?: unknown }).code;
    if (typeof code === 'string' && TRANSIENT_SQLSTATES.has(code)) return code;
    e = (e as { cause?: unknown }).cause;
  }
  return null;
}
/** Attempts per page transaction, the first included. */
export const TRANSIENT_ATTEMPTS = 5;
/** Jittered exponential backoff before retry n (1-based): [0.25, 0.5) s, [0.5, 1), [1, 2), [2, 4), capped at 4 s. */
export const transientBackoffMs = (retry: number, random: number) => Math.min(4_000, 250 * 2 ** (retry - 1) * (1 + Math.min(Math.max(random, 0), 1)));

/** The retry bound was reached; the page is skipped with this reason. */
class TransientExhausted extends Error {
  constructor(readonly step: string, readonly sqlstate: string, readonly attempts: number) { super(`${step}: SQLSTATE ${sqlstate} after ${attempts} attempts`); }
}
/** The step's own guard refused before a retry (same stop the unretried path would take). */
class RetryStopped extends Error { constructor(readonly reason: StopReason) { super(`retry stopped: ${reason}`); } }

type RetryGuard = () => Promise<StopReason | null> | StopReason | null;
/**
 * Before every re-run (never before a first attempt, so the unretried cadence
 * is unchanged): abort and a lost source lock always stop; the time budget
 * stops an UNPAID step. The paid install is the exception on time: its vectors
 * are already paid for and the CAS install is short, so it may finish past the
 * deadline exactly as a first attempt may (the base window checks time only
 * between targets).
 */
const retryHalt = (ctx: Ctx, paid: boolean): StopReason | null =>
  halted(ctx) ?? (!paid && ctx.now() >= ctx.deadline ? 'time_budget' : null);

/**
 * Runs ONE page transaction (or read), re-running it only on a transient
 * SQLSTATE. After each backoff, before the re-run: the common retry halt, then
 * the step's own `guard` (the gate its first attempt passed).
 */
async function transientRetry<T>(ctx: Ctx, step: string, fn: () => Promise<T>,
  guard?: RetryGuard, paid = false): Promise<T> {
  const seam = ctx.opts.transientRetry;
  const attempts = seam?.attempts ?? TRANSIENT_ATTEMPTS;
  for (let attempt = 1; ; attempt++) {
    try { return await fn(); } catch (error) {
      const sqlstate = transientSqlState(error);
      if (!sqlstate) throw error;
      if (attempt >= attempts) throw new TransientExhausted(step, sqlstate, attempt);
      ctx.counts.transient_retries++;
      if (!ctx.pageRetried) { ctx.pageRetried = true; ctx.counts.transient_retried_pages++; }
      const ms = transientBackoffMs(attempt, (seam?.random ?? Math.random)());
      await (seam?.sleep ?? (wait => new Promise<void>(resolve => setTimeout(resolve, wait))))(ms);
      // Re-checked after the awaited gate too: the re-run starts only if both still pass.
      const stop = retryHalt(ctx, paid) ?? (guard ? await guard() : null) ?? retryHalt(ctx, paid);
      if (stop) throw new RetryStopped(stop);
    }
  }
}

/** Settlements never go below the reservation (the policy figure is the floor). */
const settleUsd = (actual: number, estimate: number) => Math.max(actual, estimate);

/** A page whose open reservation is now moot (installed by any path, superseded
 * or deleted) retires it at its full estimate, so completion can be proven. */
function retireOpen(ctx: Ctx, pageId: number, installed: boolean, reason: string): void {
  const open = ctx.ambiguous.get(pageId);
  if (!open?.length) return;
  for (const r of open) appendJournal(ctx.journal, { kind: 'settle', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: r.seq,
    actual_usd: r.estimate_usd, installed, error: reason });
  ctx.ambiguous.delete(pageId); ctx.counts.ambiguous_resolved++;
}

async function pageRow(engine: BrainEngine, sourceId: string, slug: string) {
  const [row] = await engine.executeRaw<{ id: number; rev: string; tpr: string | null; deleted: boolean; job_reason: string | null; job_revision: string | null }>(
    `SELECT p.id,p.knowledge_revision::text AS rev,p.text_projection_revision::text AS tpr,(p.deleted_at IS NOT NULL) AS deleted,
       j.reason AS job_reason,j.revision::text AS job_revision
     FROM pages p JOIN sources s ON s.id=p.source_id
     LEFT JOIN page_projection_jobs j ON j.source_incarnation=s.incarnation AND j.slug=p.slug
     WHERE p.source_id=$1 AND p.slug=$2`, [sourceId, slug]);
  return row;
}

/** Keyless native projection rebuild of one activation-held page. */
async function rebuildProjection(ctx: Ctx, target: PlanTarget): Promise<{ adopted: number; chunks: number } | 'superseded' | StopReason> {
  const [sourceId, slug, pageId, revision] = target;
  const prepared = await transientRetry(ctx, 'projection_read', () => ctx.engine.transaction(async tx => {
    await tx.lockPageKeys([{ sourceId, slug }]);
    const row = await pageRow(tx, sourceId, slug);
    if (!row || row.job_reason !== 'protocol_activation' || row.job_revision !== revision) return null;
    return readProjectionSnapshot(tx, slug, sourceId, { allowUnsealed: true });
  }));
  if (!prepared || prepared.snapshot.revision !== revision || prepared.snapshot.page.id !== pageId) return 'superseded';
  if (prepared.maxChunkTokens !== ctx.profile.max_chunk_tokens) refuse('plan_stale', 'The chunk token limit changed after planning.');
  let chunks: ChunkInput[] = projectionChunkInputs(prepared.snapshot.page, prepared.maxChunkTokens);
  let adopted = 0;
  if (ctx.plan.adoption.enabled) {
    const old = await transientRetry(ctx, 'old_chunks_read', () => readOldChunks(ctx.engine, pageId, ctx.profile, true));
    const result = applyAdoption(chunks, old, ctx.profile, prepared.snapshot.page.contextual_retrieval_mode);
    chunks = result.chunks; adopted = result.adopted;
    for (const [field, n] of Object.entries(result.refusals)) ctx.counts.adoption_refusals[field as keyof AdoptionRefusals] += n;
  }
  // Sealing is free but still a derived write: no seal once the window lost its guard.
  const gate = await dispatchGate(ctx);
  if (gate) return gate;
  try {
    // The installer CAS binds the exact old chunk set (identity, text, embedding
    // completion state) read above, so an adopted vector is the one qualified.
    // A re-run re-proves the same guard first: no seal once the window lost it.
    await transientRetry(ctx, 'projection_install', () => installPageProjection(ctx.engine, prepared, chunks,
      { seal: true, ...(chunks.length && adopted === chunks.length ? { signature: ctx.profile.signature } : {}) }), () => dispatchGate(ctx));
  } catch (error) {
    if (error instanceof PageRevisionConflictError) return 'superseded';
    if (error instanceof RetryStopped) return error.reason;
    throw error;
  }
  return { adopted, chunks: chunks.length };
}

async function rebuildTarget(ctx: Ctx, target: PlanTarget): Promise<Outcome | StopReason> {
  const [sourceId, slug, pageId, revision] = target;
  const superseded = (): Outcome => { retireOpen(ctx, pageId, false, 'retired_superseded'); return 'superseded'; };
  if (ctx.quarantined.has(pageId)) return 'quarantined';
  if (ctx.quarantineNow.has(pageId)) {
    retireOpen(ctx, pageId, false, 'retired_quarantined');
    appendJournal(ctx.journal, { kind: 'page', plan_sha256: ctx.planSha, window: ctx.window, page_id: pageId, revision,
      outcome: 'quarantined', source_id: sourceId, slug });
    ctx.quarantined.add(pageId);
    return 'quarantined';
  }
  const row = await transientRetry(ctx, 'page_read', () => pageRow(ctx.engine, sourceId, slug));
  if (!row || row.deleted || row.id !== pageId || row.rev !== revision) return superseded();
  let projected = false;
  if (row.tpr !== row.rev) {
    const result = await rebuildProjection(ctx, target);
    if (result === 'superseded') return superseded();
    if (typeof result === 'string') return result;
    projected = true; ctx.counts.adopted_chunks += result.adopted;
    appendJournal(ctx.journal, { kind: 'page', plan_sha256: ctx.planSha, window: ctx.window, page_id: pageId, revision,
      outcome: 'projected', adopted_chunks: result.adopted, chunks: result.chunks });
    await ctx.opts.boundary?.('after_projection');
  }
  const prepared: ProjectionSnapshot | null = await transientRetry(ctx, 'snapshot_read', () => readProjectionSnapshot(ctx.engine, slug, sourceId));
  if (!prepared || prepared.snapshot.revision !== revision || prepared.snapshot.page.id !== pageId) return superseded();
  const missing = new Set(await transientRetry(ctx, 'proof_read', () => unverifiedChunkIndexes(ctx.engine, pageId, ctx.profile)));
  const record = (embedded: number) => appendJournal(ctx.journal, { kind: 'page', plan_sha256: ctx.planSha, window: ctx.window,
    page_id: pageId, revision, outcome: 'installed', projected, embedded_chunks: embedded });
  if (!missing.size) {
    const [page] = await transientRetry(ctx, 'signature_read', () => ctx.engine.executeRaw<{ sig: string | null }>('SELECT embedding_signature AS sig FROM pages WHERE id=$1', [pageId]));
    if (prepared.chunks.length && page?.sig !== ctx.profile.signature
      && !await transientRetry(ctx, 'signature_install', () => installPageEmbeddings(ctx.engine, prepared, [], ctx.profile.signature))) return superseded();
    // Installed (by an earlier crashed window, adoption or any other path): an
    // open reservation for it is moot and is retired at its full estimate.
    retireOpen(ctx, pageId, true, 'retired_installed');
    if (!projected) return 'already_ready';
    record(0);
    return 'installed';
  }
  const chunks = prepared.chunks.filter(c => missing.has(c.chunk_index));
  const texts = wrapChunkTextsForStoredMode(prepared.snapshot.page, chunks);
  const tokens = policyTokens(texts, ctx.cpt);
  const estimate = priceTokens(ctx.profile.model, tokens, ctx.opts.pricingOverrides);
  if (estimate === null) return refuse('no_pricing', 'The configured embedding model has no price; the cap cannot be enforced.');
  // An earlier dispatch for this page has no settlement: its outcome (and
  // vendor charge) is unknown. Never re-send it unless the operator asked.
  const open = ctx.ambiguous.get(pageId);
  if (open?.length && !ctx.opts.retryAmbiguous) return 'ambiguous_attempt';
  // A token-limit rejection repeats deterministically: re-sending only pays again.
  if (open?.some(r => r.error_class === 'token_limit')) { ctx.counts.retry_refused_token_limit++; return 'ambiguous_attempt'; }
  // Same admission rule as BudgetTracker.reserve(): never dispatch past the cap.
  if (ctx.tracker.totalSpent + estimate > ctx.cap) return 'budget_cap';
  await ctx.pacer.pace(ctx.signal);
  const gate = await dispatchGate(ctx);
  if (gate) return gate;
  if (open?.length) {
    // Retire the ambiguous reservation at its full estimate (spent, never refunded).
    for (const r of open) appendJournal(ctx.journal, { kind: 'settle', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: r.seq,
      actual_usd: r.estimate_usd, installed: false, error: 'ambiguous_attempt_retried' });
    ctx.ambiguous.delete(pageId); ctx.counts.ambiguous_retried++;
  }
  const reserve = appendJournal(ctx.journal, { kind: 'reserve', plan_sha256: ctx.planSha, window: ctx.window, page_id: pageId, revision,
    chunk_count: chunks.length, policy_tokens: tokens, estimate_usd: estimate });
  await ctx.opts.boundary?.('after_reserve');
  const before = ctx.tracker.totalSpent;
  let vectors: Float32Array[] | undefined, failure: unknown, sends = 0;
  ctx.counts.provider_dispatches++;
  // The gate runs before EVERY provider send (each native 100-text group and
  // each recipe pre-split sub-batch). A send is counted, and journaled, at the
  // transport call itself, so a stop between gate and transport is not a send.
  const beforeSend = async () => {
    const stop = await dispatchGate(ctx);
    if (stop) throw new GateStop(stop);
  };
  const onSend = (n: number) => {
    sends++;
    appendJournal(ctx.journal, { kind: 'send', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: reserve.seq, page_id: pageId, send: sends, texts: n });
  };
  const keepOpen = (errorClass: string, error: string, installed = false) => {
    appendJournal(ctx.journal, { kind: 'open', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: reserve.seq, page_id: pageId, sends,
      error, error_class: errorClass, installed });
    ctx.ambiguous.set(pageId, [{ seq: reserve.seq, page_id: pageId, revision, estimate_usd: estimate, window: ctx.window, error_class: errorClass }]);
  };
  try {
    vectors = await withBudgetTracker(ctx.tracker, async () => {
      const native = nativeMaintenanceEmbedding(prepared, { beforeSend, onSend });
      if (native.signature !== ctx.profile.signature) refuse('embedding_configuration_changed', 'The native route differs from the plan profile.');
      const result = await native.embed(texts, { abortSignal: ctx.signal });
      native.verify();
      return result;
    });
  } catch (error) { failure = error; }
  await ctx.opts.boundary?.('after_dispatch');
  const actual = ctx.tracker.totalSpent - before;
  if (failure || !vectors || vectors.length !== chunks.length) {
    const code = failure instanceof GateStop ? `gate_${failure.reason}` : failure instanceof OperationError ? failure.code
      : failure instanceof BudgetExhausted ? `budget_${failure.reason}` : failure ? 'provider_error' : 'incomplete_batch';
    if (sends > 0) {
      // A request may have reached the vendor: the outcome is unknown. The
      // reservation stays OPEN (spent, ambiguous); it is never settled here.
      keepOpen(isTokenLimitError(failure) ? 'token_limit' : failure instanceof GateStop ? 'gate' : failure instanceof BudgetExhausted ? 'budget'
        : halted(ctx) ? 'cancelled' : 'provider_error', code);
    } else {
      appendJournal(ctx.journal, { kind: 'settle', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: reserve.seq,
        actual_usd: settleUsd(actual, estimate), installed: false, error: code, sends: 0 });
    }
    if (failure instanceof GateStop) return failure.reason;
    if (failure instanceof BudgetExhausted) return failure.reason === 'runtime' ? 'time_budget' : 'budget_cap';
    if (ctx.heartbeat.lost()) return 'lock_lost';
    if (ctx.opts.signal?.aborted) return 'aborted';
    return 'provider_error';
  }
  // Cancelled after the response: do not install, do not settle; keep it open.
  const before_install = halted(ctx);
  if (before_install) { keepOpen('cancelled', `cancelled_${before_install}`); return before_install; }
  let installed: boolean;
  try {
    // Only the install transaction is re-run (with the same vectors); the provider is never called again here.
    installed = await transientRetry(ctx, 'embedding_install', () => installPageEmbeddings(ctx.engine, prepared, chunks.map((c, i) => ({ chunk_index: c.chunk_index,
      chunk_text: c.chunk_text, chunk_source: c.chunk_source, embedding: vectors![i], model: ctx.profile.model })), ctx.profile.signature), undefined, true);
  } catch (error) {
    if (error instanceof RetryStopped) { keepOpen('cancelled', `cancelled_${error.reason}`); return error.reason; }
    if (error instanceof TransientExhausted) {
      // Every install attempt rolled back: the vectors were paid for and are not installed.
      appendJournal(ctx.journal, { kind: 'settle', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: reserve.seq,
        actual_usd: settleUsd(actual, estimate), installed: false, error: `transient_${error.sqlstate}`, sends });
    }
    throw error;
  }
  await ctx.opts.boundary?.('after_install');
  const before_settle = halted(ctx);
  if (before_settle) { keepOpen('cancelled', `cancelled_${before_settle}`, installed); return before_settle; }
  appendJournal(ctx.journal, { kind: 'settle', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: reserve.seq,
    actual_usd: settleUsd(actual, estimate), installed, sends });
  if (!installed) return 'paid_not_installed';
  record(chunks.length); ctx.counts.embedded_chunks += chunks.length;
  return 'installed';
}

/** One target; a page that exhausted its transient retries is journaled and skipped, never counted installed. */
async function visitTarget(ctx: Ctx, target: PlanTarget): Promise<Outcome | StopReason> {
  ctx.pageRetried = false;
  try { return await rebuildTarget(ctx, target); } catch (error) {
    // A retry halted before any reservation of this page (reads, seal, signature install).
    if (error instanceof RetryStopped) return error.reason;
    if (!(error instanceof TransientExhausted)) throw error;
    const [sourceId, slug, pageId, revision] = target;
    const skip: TransientSkip = { page_id: pageId, source_id: sourceId, slug, step: error.step, sqlstate: error.sqlstate, attempts: error.attempts };
    appendJournal(ctx.journal, { kind: 'page', plan_sha256: ctx.planSha, window: ctx.window, revision, outcome: 'transient_skipped', ...skip });
    ctx.transientSkipped.push(skip);
    return 'transient_skipped';
  }
}

/**
 * Passed-over targets that no longer provably hold their installation: the
 * page is gone or moved, its revision changed, it is unsealed or has a pending
 * projection job, a chunk fails the strict installed-vector predicate (the
 * shared `verifiedSql`), or its chunks carry another embedding signature. A
 * superset of what rebuildTarget would act on; each returned target is visited
 * by rebuildTarget, which stays the authority. Bulk: 1,000 targets per read.
 */
async function regressedTargets(engine: BrainEngine, targets: PlanTarget[], profile: RebuildProfile,
  halt: () => StopReason | null): Promise<PlanTarget[] | StopReason> {
  const col = quoteIdentifier(profile.column.name);
  const out: PlanTarget[] = [];
  for (let i = 0; i < targets.length; i += 1000) {
    // Abort, a lost lock or the time budget stops before the next bulk read.
    const stop = halt();
    if (stop) return stop;
    const batch = targets.slice(i, i + 1000);
    const rows = await engine.executeRaw<{ id: number | string }>(`SELECT t.id FROM unnest($1::bigint[],$4::text[],$5::text[],$6::text[]) AS t(id,rev,source_id,slug)
      WHERE NOT EXISTS (SELECT 1 FROM pages p JOIN sources s ON s.id=p.source_id
        WHERE p.id=t.id AND p.source_id=t.source_id AND p.slug=t.slug AND p.deleted_at IS NULL AND NOT s.archived
          AND p.knowledge_revision::text=t.rev AND p.text_projection_revision=p.knowledge_revision
          AND NOT EXISTS (SELECT 1 FROM page_projection_jobs j WHERE j.source_incarnation=s.incarnation AND j.slug=p.slug)
          AND NOT EXISTS (SELECT 1 FROM content_chunks c WHERE c.page_id=p.id AND NOT ${verifiedSql(col)})
          AND (p.embedding_signature IS NOT DISTINCT FROM $7 OR NOT EXISTS (SELECT 1 FROM content_chunks c WHERE c.page_id=p.id)))`,
    [batch.map(t => t[2]), profile.dimensions, profile.model, batch.map(t => t[3]), batch.map(t => t[0]), batch.map(t => t[1]), profile.signature]);
    const ids = new Set(rows.map(r => Number(r.id)));
    out.push(...batch.filter(t => ids.has(t[2])));
  }
  return out;
}

export const zeroWindowCounts = (): Counts => ({ installed: 0, already_ready: 0, superseded: 0, paid_not_installed: 0, ambiguous_attempt: 0, ambiguous_retried: 0, ambiguous_resolved: 0,
  retry_refused_token_limit: 0, quarantined: 0, adopted_chunks: 0, embedded_chunks: 0, adoption_refusals: noRefusals(), provider_dispatches: 0,
  transient_retried_pages: 0, transient_retries: 0, transient_skipped: 0, journal_installed_skipped: 0, journal_installed_reverified: 0, journal_installed_regressed: 0,
  startup_retries: 0 });

/** A window-level step that failed: non-transient, or transient past the bound. */
export class WindowStepError extends Error {
  constructor(readonly step: string, readonly sqlstate: string | null, readonly attempts: number, readonly original: unknown) {
    super(`${step}: ${original instanceof Error ? original.message : String(original)}`);
  }
}
export interface WindowFailure { step: string; sqlstate: string | null; attempts: number; message: string }
/** The window failed; its `window_failed` journal record and failure receipt are written when `receiptPath` is set. */
export class WindowFailedError extends Error {
  constructor(readonly failure: WindowFailure, readonly receiptPath: string | null, readonly receiptSha256: string | null,
    readonly receipt: Record<string, unknown> | null, readonly unrecorded: string | null) {
    super(`window failed at ${failure.step}${failure.sqlstate ? ` (SQLSTATE ${failure.sqlstate})` : ''}: ${failure.message}`);
  }
}

/**
 * One window-level database step (a read, the source locks, a status write):
 * re-run on 40P01/40001 with the page retry's bound and backoff; a refusal
 * (OperationError) passes through unchanged; any other error is named.
 */
async function windowStep<T>(opts: RunOptions, counts: Counts, step: string, fn: () => Promise<T>): Promise<T> {
  const seam = opts.transientRetry;
  const attempts = seam?.attempts ?? TRANSIENT_ATTEMPTS;
  for (let attempt = 1; ; attempt++) {
    try { return await fn(); } catch (error) {
      if (error instanceof OperationError || error instanceof WindowStepError) throw error;
      const sqlstate = transientSqlState(error);
      if (!sqlstate || attempt >= attempts) {
        const code = (error as { code?: unknown } | null)?.code;
        throw new WindowStepError(step, sqlstate ?? (typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code) ? code : null), attempt, error);
      }
      counts.startup_retries++;
      await (seam?.sleep ?? (wait => new Promise<void>(resolve => setTimeout(resolve, wait))))(transientBackoffMs(attempt, (seam?.random ?? Math.random)()));
    }
  }
}

export function describeWindowFailure(error: unknown, fallbackStep: string): WindowFailure {
  if (error instanceof WindowStepError) {
    const inner = error.original instanceof Error ? error.original.message : String(error.original);
    return { step: error.step, sqlstate: error.sqlstate, attempts: error.attempts, message: inner };
  }
  const tagged = (error as { gbrainStartupStep?: unknown } | null)?.gbrainStartupStep;
  const code = (error as { code?: unknown } | null)?.code;
  return { step: typeof tagged === 'string' ? `${fallbackStep}.${tagged}` : fallbackStep,
    sqlstate: typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code) ? code : null, attempts: 1,
    message: error instanceof Error ? error.message : String(error) };
}

/** What a failing window knows when it fails. */
interface FailureState { journal: JournalState | null; stateLocked: boolean; window: number | null; counts: Counts;
  transientSkipped: TransientSkip[]; receipt: { path: string; sha256: string; body: Record<string, unknown> } | null; started: number | null }

/**
 * Journal a `window_failed` record and write the window's failure receipt
 * (counters always numbers). Under the state lock only: a caller that does not
 * hold it takes it here, and records nothing if another run holds it. A
 * window that already wrote its receipt is reported, not journaled again.
 */
export function recordWindowFailure(dir: string, planSha256: string, plan: RebuildPlan, failure: WindowFailure,
  st: FailureState, extra: { driver: unknown; maxUsd: number | null }): WindowFailedError {
  if (st.receipt) return new WindowFailedError(failure, st.receipt.path, st.receipt.sha256, st.receipt.body, null);
  let lock: { release(): void } | null = null;
  try {
    if (!st.stateLocked) {
      try { lock = acquireStateLock(dir); }
      catch { return new WindowFailedError(failure, null, null, null, 'state_locked: another run holds this state directory'); }
    }
    const journal = st.journal ?? loadJournal(dir, planSha256);
    const window = st.window ?? journal.windows + 1;
    appendJournal(journal, { kind: 'window_failed', plan_sha256: planSha256, window, step: failure.step, sqlstate: failure.sqlstate,
      attempts: failure.attempts, message: failure.message.slice(0, 500), counts: structuredClone(st.counts) });
    const receipt = { format: WINDOW_FORMAT, plan_sha256: planSha256, window, generated_at: new Date().toISOString(), driver: extra.driver,
      database: plan.database, profile: plan.profile, price: plan.price, adoption: plan.adoption,
      started_at: st.started === null ? null : new Date(st.started).toISOString(), stop_reason: 'failed', failure, targets: plan.targets.length,
      counts: structuredClone(st.counts), spend: { cap_usd: extra.maxUsd, cumulative_policy_usd: cumulativeUsd(journal), settled_policy_usd: journal.settledUsd,
        unsettled_reserved_usd: journal.unsettledUsd, unsettled_reservations: journal.unsettled.length },
      ambiguous_attempts: openReservations(journal), transient_skipped_pages: st.transientSkipped,
      quarantined_pages: [...quarantinedPages(journal)].sort((a, b) => a - b), readiness: null, journal: journalDigest(journal),
      production_gates_passed: [], unproven: [...UNPROVEN] };
    mkdirSync(join(dir, 'windows'), { recursive: true, mode: 0o700 });
    const path = join(dir, 'windows', `${String(window).padStart(4, '0')}.json`);
    return new WindowFailedError(failure, path, writeOnce(path, receipt), receipt, null);
  } catch (error) {
    return new WindowFailedError(failure, null, null, null, error instanceof Error ? error.message : String(error));
  } finally { lock?.release(); }
}

export interface WindowResult {
  receipt: Record<string, unknown>; receiptPath: string; receiptSha256: string;
  completion: { path: string; sha256: string } | null; readiness: Readiness; stopReason: StopReason;
}

export async function runRebuildWindow(engine: BrainEngine, opts: RunOptions): Promise<WindowResult> {
  const dir = stateDir(opts.stateDir, false);
  const plan = readPinned<RebuildPlan>(join(dir, 'plan.json'), opts.planSha256, 'plan');
  if (plan.format !== PLAN_FORMAT || !plan.price) refuse('plan_invalid', 'Unsupported plan format.');
  if (!finite(opts.maxUsd, 100_000)) refuse('invalid_params', '--max-usd must be a positive finite USD amount.');
  if (opts.windowMaxUsd !== undefined && !finite(opts.windowMaxUsd, 100_000)) refuse('invalid_params', '--window-max-usd must be a positive finite USD amount.');
  if (!finite(opts.maxMinutes, 24 * 60)) refuse('invalid_params', '--max-minutes must be between 0 and 1440.');
  const batchSize = opts.batchSize ?? 25;
  if (!Number.isSafeInteger(batchSize) || batchSize < 1 || batchSize > 500) refuse('invalid_params', '--batch-size must be 1-500.');
  if (existsSync(join(dir, 'completion.json'))) refuse('already_complete', 'This plan already has a completion receipt.');
  assertRebuildPause(opts.readConfig ? opts.readConfig() : opts.config);
  const fst: FailureState = { journal: null, stateLocked: false, window: null, counts: zeroWindowCounts(), transientSkipped: [], receipt: null, started: null };
  // A database failure before the window begins is journaled and receipted (refusals are not).
  const early = async <T>(fn: () => Promise<T>): Promise<T> => {
    try { return await fn(); } catch (error) {
      if (error instanceof OperationError) throw error;
      throw recordWindowFailure(dir, opts.planSha256, plan, describeWindowFailure(error, 'window_start'), fst, { driver: opts.driver, maxUsd: opts.maxUsd });
    }
  };
  if (!sameIdentity(plan.database, await early(() => windowStep(opts, fst.counts, 'database_identity', () => databaseIdentity(engine))))) refuse('plan_stale', 'The connected database is not the planned database.');
  const profile = await early(() => windowStep(opts, fst.counts, 'embedding_profile', () => configuredProfile(engine)));
  if (digest(profile) !== digest(plan.profile)) refuse('plan_stale', 'The embedding model, dimensions, vector column or chunking changed after planning.');
  if (opts.driver.fingerprint !== plan.driver.fingerprint) refuse('driver_changed', 'A different executable or source produced the plan; re-plan with this one.');
  if (!isModelPriceable(profile.model, 'embed', opts.pricingOverrides)) refuse('no_pricing', 'The configured embedding model has no price; the cap cannot be enforced.');
  const unit = priceTokens(profile.model, 1_000_000, opts.pricingOverrides);
  if (!(unit !== null && unit > 0)) refuse('price_zero', 'The configured embedding model prices at $0; a USD cap cannot bound it.');
  if (Math.abs(unit! - plan.price.usd_per_mtok) > 1e-12 * Math.max(1, Math.abs(plan.price.usd_per_mtok))) refuse('price_changed', `The resolved price $${unit}/1M differs from the planned $${plan.price.usd_per_mtok}/1M; re-plan.`);
  const sources = [...new Set(plan.targets.map(t => t[0]))].sort();
  const quarantineNow = new Set<number>();
  for (const name of opts.quarantine ?? []) {
    const matches = plan.targets.filter(t => t[1] === name || `${t[0]}:${t[1]}` === name);
    if (matches.length !== 1) refuse('invalid_params', `--quarantine ${name} must name exactly one plan target (use source:slug when a slug repeats).`);
    quarantineNow.add(matches[0][2]);
  }
  // Mutual exclusion BEFORE the journal is read: the DB source locks, then the
  // state-directory run lock. A second run on this journal refuses here.
  const locks = await early(() => windowStep(opts, fst.counts, 'source_locks', () => acquireRebuildLocks(engine, sources)));
  let stateLock: ReturnType<typeof acquireStateLock> | undefined;
  let heartbeat: LockHeartbeat | undefined;
  const pacer = opts.pacer ?? createNoopPacer();
  let phase = 'window_start';
  try {
    stateLock = acquireStateLock(dir);
    fst.stateLocked = true;
    const journal = loadJournal(dir, opts.planSha256);
    fst.journal = journal;
    const before = cumulativeUsd(journal);
    const cap = Math.min(opts.maxUsd - before, opts.windowMaxUsd ?? Infinity);
    if (!(cap > 0)) refuse('budget_exhausted', `Cumulative policy spend $${before.toFixed(6)} has reached the $${opts.maxUsd} cap.`);
    heartbeat = startLockHeartbeat(locks, { intervalMs: opts.heartbeatMs });
    const signal = opts.signal ? AbortSignal.any([opts.signal, heartbeat.signal]) : heartbeat.signal;
    const window = journal.windows + 1;
    const counts: Counts = fst.counts;
    const tracker = new BudgetTracker({ maxCostUsd: cap, maxRuntimeMs: opts.maxMinutes * 60_000, label: `retrieval-rebuild:${opts.planSha256.slice(0, 12)}`,
      pricingOverrides: opts.pricingOverrides, auditPath: join(dir, 'budget-audit.jsonl') });
    const now = opts.now ?? Date.now;
    const started = now(), deadline = started + opts.maxMinutes * 60_000;
    const ambiguous = new Map<number, ReturnType<typeof openReservations>>();
    for (const r of openReservations(journal)) ambiguous.set(r.page_id, [...(ambiguous.get(r.page_id) ?? []), r]);
    const ctx: Ctx = { engine, plan, planSha: opts.planSha256, profile, journal, window, tracker, cap, cpt: charsPerToken(profile.model), pacer, opts, counts,
      heartbeat, signal, sources, ambiguous, quarantined: quarantinedPages(journal), quarantineNow, pageRetried: false, transientSkipped: fst.transientSkipped, now, deadline };
    fst.started = started;
    appendJournal(journal, { kind: 'window_start', plan_sha256: opts.planSha256, window, max_usd: opts.maxUsd, window_cap_usd: cap,
      cumulative_before_usd: before, max_minutes: opts.maxMinutes, driver_fingerprint: opts.driver.fingerprint, adoption: plan.adoption.enabled,
      unsettled_reservations: journal.unsettled.length, retry_ambiguous: opts.retryAmbiguous === true });
    fst.window = window;
    // Recorded BEFORE any page is sealed, so doctor fails on missing vectors
    // even if this first window dies before writing its receipt.
    const status = (extra: Record<string, unknown>) => engine.setConfig(REBUILD_STATUS_KEY, JSON.stringify({ plan_sha256: opts.planSha256, window,
      adoption_enabled: plan.adoption.enabled, adopted_chunks: journal.adoptedChunks, reembedded_chunks: journal.embeddedChunks,
      cumulative_policy_usd: cumulativeUsd(journal), updated_at: new Date().toISOString(), ...extra }));
    phase = 'status_start';
    await windowStep(opts, counts, 'status_start', () => status({ running: true, complete: false, stop_reason: null, completion_sha256: null }));
    phase = 'pages';
    let stopReason: StopReason = 'targets_exhausted';
    // Resume: journal-installed targets (at their planned revision, with no open
    // reservation and no quarantine request) are passed over with no read.
    const installedAt = journalInstalledTargets(journal);
    const passedOver: PlanTarget[] = [];
    const resumable = (t: PlanTarget) => installedAt.get(t[2]) === t[3] && !ambiguous.has(t[2]) && !quarantineNow.has(t[2]) && !ctx.quarantined.has(t[2]);
    const halt = (): StopReason | null => opts.signal?.aborted ? 'aborted' : heartbeat!.lost() ? 'lock_lost' : now() >= deadline ? 'time_budget' : null;
    // The periodic gate counts visited targets (identical to the plan index when nothing is passed over).
    let visited = 0;
    const visit = async (target: PlanTarget): Promise<StopReason | null> => {
      if (visited > 0 && visited % batchSize === 0) { const gate = await dispatchGate(ctx); if (gate) return gate; }
      visited++;
      phase = `page ${target[0]}:${target[1]}`;
      const outcome = await visitTarget(ctx, target);
      if (OUTCOMES.has(outcome)) { counts[outcome as Outcome]++; return null; }
      return outcome as StopReason;
    };
    for (const target of plan.targets) {
      const stop = halt();
      if (stop) { stopReason = stop; break; }
      if (resumable(target)) { passedOver.push(target); counts.journal_installed_skipped++; continue; }
      const outcome = await visit(target);
      if (outcome) { stopReason = outcome; break; }
    }
    // A completion candidate re-proves every passed-over target in bulk first;
    // any that no longer holds is visited like a pending target.
    // Only when nothing already known blocks completion (no ambiguous or
    // paid-uninstalled page, no transient skip); passed-over pages hold none.
    if (stopReason === 'targets_exhausted') stopReason = halted(ctx) ?? stopReason;
    if (stopReason === 'targets_exhausted' && passedOver.length && counts.paid_not_installed === 0 && counts.ambiguous_attempt === 0
      && counts.transient_skipped === 0 && openReservations(journal).length === 0) {
      phase = 'reproof';
      const regressed = await regressedTargets(engine, passedOver, profile, halt);
      if (typeof regressed === 'string') stopReason = regressed;
      else { counts.journal_installed_reverified = passedOver.length; counts.journal_installed_regressed = regressed.length; }
      for (const target of typeof regressed === 'string' ? [] : regressed) {
        const stop = halt();
        if (stop) { stopReason = stop; break; }
        const outcome = await visit(target);
        if (outcome) { stopReason = outcome; break; }
      }
    }
    // A cancellation during the last target must not read as a finished window.
    if (stopReason === 'targets_exhausted') stopReason = halted(ctx) ?? stopReason;
    phase = 'readiness';
    const readiness = await windowStep(opts, counts, 'readiness', () => readReadiness(engine, profile, { sources }));
    const after = cumulativeUsd(journal);
    const ambiguousOpen = openReservations(journal);
    appendJournal(journal, { kind: 'window_end', plan_sha256: opts.planSha256, window, stop_reason: stopReason, counts,
      window_spent_usd: tracker.totalSpent, cumulative_after_usd: after });
    // Completion is proven from the journal, not this window's counters: no open reservation may remain.
    const complete = stopReason === 'targets_exhausted' && counts.paid_not_installed === 0 && counts.ambiguous_attempt === 0 && ambiguousOpen.length === 0
      && counts.transient_skipped === 0;
    const receipt = { format: WINDOW_FORMAT, plan_sha256: opts.planSha256, window, generated_at: new Date().toISOString(),
      driver: opts.driver, database: plan.database, profile, price: plan.price, adoption: plan.adoption, retry_ambiguous: opts.retryAmbiguous === true,
      started_at: new Date(started).toISOString(), stop_reason: stopReason, targets: plan.targets.length,
      // A snapshot: a later status_end retry must not change the counters of a receipt already written.
      counts: structuredClone(counts),
      spend: { cap_usd: opts.maxUsd, window_cap_usd: cap, window_policy_usd: tracker.totalSpent, cumulative_policy_usd: after,
        settled_policy_usd: journal.settledUsd, unsettled_reserved_usd: journal.unsettledUsd, unsettled_reservations: journal.unsettled.length },
      ambiguous_attempts: ambiguousOpen, transient_skipped_pages: ctx.transientSkipped, quarantine_requested: opts.quarantine ?? [],
      quarantined_pages: [...quarantinedPages(journal)].sort((a, b) => a - b), readiness, journal: journalDigest(journal), production_gates_passed: [], unproven: [...UNPROVEN] };
    mkdirSync(join(dir, 'windows'), { recursive: true, mode: 0o700 });
    const receiptPath = join(dir, 'windows', `${String(window).padStart(4, '0')}.json`);
    const receiptSha256 = writeOnce(receiptPath, receipt);
    fst.receipt = { path: receiptPath, sha256: receiptSha256, body: receipt };
    let completion: WindowResult['completion'] = null;
    if (complete) {
      const path = join(dir, 'completion.json');
      completion = { path, sha256: writeOnce(path, { format: COMPLETION_FORMAT, plan_sha256: opts.planSha256, generated_at: new Date().toISOString(),
        driver: opts.driver, database: plan.database, profile, price: plan.price, adoption: plan.adoption, targets: plan.targets.length, windows: window,
        totals: { pages_installed: journal.installedPages, adopted_chunks: journal.adoptedChunks, reembedded_chunks: journal.embeddedChunks,
          paid_not_installed: journal.paidUninstalled, quarantined_pages: [...quarantinedPages(journal)].sort((a, b) => a - b) },
        spend: { cap_usd: opts.maxUsd, cumulative_policy_usd: after, settled_policy_usd: journal.settledUsd, unsettled_reserved_usd: journal.unsettledUsd },
        last_window_receipt: { path: receiptPath, sha256: receiptSha256 }, retrieval_ready: readiness.ready, readiness,
        journal: journalDigest(journal), production_gates_passed: [], unproven: [...UNPROVEN] }) };
    }
    phase = 'status_end';
    await windowStep(opts, counts, 'status_end', () => status({ running: false, stop_reason: stopReason, complete: completion !== null, completion_sha256: completion?.sha256 ?? null,
      ambiguous_attempts: ambiguousOpen.length, transient_retried_pages: counts.transient_retried_pages, transient_skipped: counts.transient_skipped,
      journal_installed_skipped: counts.journal_installed_skipped }));
    return { receipt, receiptPath, receiptSha256, completion, readiness, stopReason };
  } catch (error) {
    // A refusal before the window began stays a refusal; anything after
    // window_start (or any non-refusal) closes the window as failed.
    if (error instanceof OperationError && fst.window === null) throw error;
    const failed = recordWindowFailure(dir, opts.planSha256, plan, describeWindowFailure(error, phase), fst, { driver: opts.driver, maxUsd: opts.maxUsd });
    // Best effort: the status row stops reading "running".
    if (fst.window !== null && fst.receipt === null) {
      try { await engine.setConfig(REBUILD_STATUS_KEY, JSON.stringify({ plan_sha256: opts.planSha256, window: fst.window, running: false, complete: false,
        stop_reason: 'failed', failure: failed.failure, completion_sha256: null, updated_at: new Date().toISOString() })); } catch { /* reported by the receipt */ }
    }
    throw failed;
  } finally {
    await heartbeat?.stop();
    if (!opts.pacer) pacer.dispose();
    stateLock?.release();
    await locks.release();
  }
}

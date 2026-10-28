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
 * source lock ends the window; nothing is retried inside it. A retained
 * installation always passes the proof on the next window, so it is never paid
 * for again.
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
import { readReadiness, unverifiedChunkIndexes, type PlanTarget, type Readiness } from './inventory.ts';
import { applyAdoption, noRefusals, readOldChunks, type AdoptionRefusals } from './adoption.ts';
import { acquireRebuildLocks, acquireStateLock, assertRebuildPause, liveWriterLocks, LOCK_TTL_MS, startLockHeartbeat, type LockHeartbeat } from './preconditions.ts';
import { appendJournal, COMPLETION_FORMAT, cumulativeUsd, journalDigest, loadJournal, openReservations, quarantinedPages, readPinned, stateDir, WINDOW_FORMAT, writeOnce, type JournalState } from './state.ts';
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
}
type Outcome = 'installed' | 'already_ready' | 'superseded' | 'paid_not_installed' | 'ambiguous_attempt' | 'quarantined';
interface Counts { installed: number; already_ready: number; superseded: number; paid_not_installed: number; ambiguous_attempt: number;
  ambiguous_retried: number; ambiguous_resolved: number; retry_refused_token_limit: number; quarantined: number; adopted_chunks: number; embedded_chunks: number; adoption_refusals: AdoptionRefusals; provider_dispatches: number }

const refuse = (code: string, message: string): never => { throw new OperationError(code, message); };
const finite = (n: unknown, max: number) => typeof n === 'number' && Number.isFinite(n) && n > 0 && n <= max;

interface Ctx { engine: BrainEngine; plan: RebuildPlan; planSha: string; profile: RebuildProfile; journal: JournalState; window: number;
  tracker: BudgetTracker; cap: number; cpt: number; pacer: DbPacer; opts: RunOptions; counts: Counts;
  heartbeat: LockHeartbeat; signal: AbortSignal; sources: string[]; ambiguous: Map<number, ReturnType<typeof openReservations>>;
  quarantined: Set<number>; quarantineNow: Set<number> }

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
  const prepared = await ctx.engine.transaction(async tx => {
    await tx.lockPageKeys([{ sourceId, slug }]);
    const row = await pageRow(tx, sourceId, slug);
    if (!row || row.job_reason !== 'protocol_activation' || row.job_revision !== revision) return null;
    return readProjectionSnapshot(tx, slug, sourceId, { allowUnsealed: true });
  });
  if (!prepared || prepared.snapshot.revision !== revision || prepared.snapshot.page.id !== pageId) return 'superseded';
  if (prepared.maxChunkTokens !== ctx.profile.max_chunk_tokens) refuse('plan_stale', 'The chunk token limit changed after planning.');
  let chunks: ChunkInput[] = projectionChunkInputs(prepared.snapshot.page, prepared.maxChunkTokens);
  let adopted = 0;
  if (ctx.plan.adoption.enabled) {
    const result = applyAdoption(chunks, await readOldChunks(ctx.engine, pageId, ctx.profile, true), ctx.profile, prepared.snapshot.page.contextual_retrieval_mode);
    chunks = result.chunks; adopted = result.adopted;
    for (const [field, n] of Object.entries(result.refusals)) ctx.counts.adoption_refusals[field as keyof AdoptionRefusals] += n;
  }
  // Sealing is free but still a derived write: no seal once the window lost its guard.
  const gate = await dispatchGate(ctx);
  if (gate) return gate;
  try {
    // The installer CAS binds the exact old chunk set (identity, text, embedding
    // completion state) read above, so an adopted vector is the one qualified.
    await installPageProjection(ctx.engine, prepared, chunks,
      { seal: true, ...(chunks.length && adopted === chunks.length ? { signature: ctx.profile.signature } : {}) });
  } catch (error) {
    if (error instanceof PageRevisionConflictError) return 'superseded';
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
  const row = await pageRow(ctx.engine, sourceId, slug);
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
  const prepared: ProjectionSnapshot | null = await readProjectionSnapshot(ctx.engine, slug, sourceId);
  if (!prepared || prepared.snapshot.revision !== revision || prepared.snapshot.page.id !== pageId) return superseded();
  const missing = new Set(await unverifiedChunkIndexes(ctx.engine, pageId, ctx.profile));
  const record = (embedded: number) => appendJournal(ctx.journal, { kind: 'page', plan_sha256: ctx.planSha, window: ctx.window,
    page_id: pageId, revision, outcome: 'installed', projected, embedded_chunks: embedded });
  if (!missing.size) {
    const [page] = await ctx.engine.executeRaw<{ sig: string | null }>('SELECT embedding_signature AS sig FROM pages WHERE id=$1', [pageId]);
    if (prepared.chunks.length && page?.sig !== ctx.profile.signature
      && !await installPageEmbeddings(ctx.engine, prepared, [], ctx.profile.signature)) return superseded();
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
  const installed = await installPageEmbeddings(ctx.engine, prepared, chunks.map((c, i) => ({ chunk_index: c.chunk_index,
    chunk_text: c.chunk_text, chunk_source: c.chunk_source, embedding: vectors![i], model: ctx.profile.model })), ctx.profile.signature);
  await ctx.opts.boundary?.('after_install');
  const before_settle = halted(ctx);
  if (before_settle) { keepOpen('cancelled', `cancelled_${before_settle}`, installed); return before_settle; }
  appendJournal(ctx.journal, { kind: 'settle', plan_sha256: ctx.planSha, window: ctx.window, reserve_seq: reserve.seq,
    actual_usd: settleUsd(actual, estimate), installed, sends });
  if (!installed) return 'paid_not_installed';
  record(chunks.length); ctx.counts.embedded_chunks += chunks.length;
  return 'installed';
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
  if (!sameIdentity(plan.database, await databaseIdentity(engine))) refuse('plan_stale', 'The connected database is not the planned database.');
  const profile = await configuredProfile(engine);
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
  const locks = await acquireRebuildLocks(engine, sources);
  let stateLock: ReturnType<typeof acquireStateLock> | undefined;
  let heartbeat: LockHeartbeat | undefined;
  const pacer = opts.pacer ?? createNoopPacer();
  try {
    stateLock = acquireStateLock(dir);
    const journal = loadJournal(dir, opts.planSha256);
    const before = cumulativeUsd(journal);
    const cap = Math.min(opts.maxUsd - before, opts.windowMaxUsd ?? Infinity);
    if (!(cap > 0)) refuse('budget_exhausted', `Cumulative policy spend $${before.toFixed(6)} has reached the $${opts.maxUsd} cap.`);
    heartbeat = startLockHeartbeat(locks, { intervalMs: opts.heartbeatMs });
    const signal = opts.signal ? AbortSignal.any([opts.signal, heartbeat.signal]) : heartbeat.signal;
    const window = journal.windows + 1;
    const counts: Counts = { installed: 0, already_ready: 0, superseded: 0, paid_not_installed: 0, ambiguous_attempt: 0, ambiguous_retried: 0, ambiguous_resolved: 0, retry_refused_token_limit: 0, quarantined: 0,
      adopted_chunks: 0, embedded_chunks: 0, adoption_refusals: noRefusals(), provider_dispatches: 0 };
    const tracker = new BudgetTracker({ maxCostUsd: cap, maxRuntimeMs: opts.maxMinutes * 60_000, label: `retrieval-rebuild:${opts.planSha256.slice(0, 12)}`,
      pricingOverrides: opts.pricingOverrides, auditPath: join(dir, 'budget-audit.jsonl') });
    const now = opts.now ?? Date.now;
    const started = now(), deadline = started + opts.maxMinutes * 60_000;
    const ambiguous = new Map<number, ReturnType<typeof openReservations>>();
    for (const r of openReservations(journal)) ambiguous.set(r.page_id, [...(ambiguous.get(r.page_id) ?? []), r]);
    const ctx: Ctx = { engine, plan, planSha: opts.planSha256, profile, journal, window, tracker, cap, cpt: charsPerToken(profile.model), pacer, opts, counts,
      heartbeat, signal, sources, ambiguous, quarantined: quarantinedPages(journal), quarantineNow };
    appendJournal(journal, { kind: 'window_start', plan_sha256: opts.planSha256, window, max_usd: opts.maxUsd, window_cap_usd: cap,
      cumulative_before_usd: before, max_minutes: opts.maxMinutes, driver_fingerprint: opts.driver.fingerprint, adoption: plan.adoption.enabled,
      unsettled_reservations: journal.unsettled.length, retry_ambiguous: opts.retryAmbiguous === true });
    // Recorded BEFORE any page is sealed, so doctor fails on missing vectors
    // even if this first window dies before writing its receipt.
    const status = (extra: Record<string, unknown>) => engine.setConfig(REBUILD_STATUS_KEY, JSON.stringify({ plan_sha256: opts.planSha256, window,
      adoption_enabled: plan.adoption.enabled, adopted_chunks: journal.adoptedChunks, reembedded_chunks: journal.embeddedChunks,
      cumulative_policy_usd: cumulativeUsd(journal), updated_at: new Date().toISOString(), ...extra }));
    await status({ running: true, complete: false, stop_reason: null, completion_sha256: null });
    let stopReason: StopReason = 'targets_exhausted';
    for (let i = 0; i < plan.targets.length; i++) {
      if (opts.signal?.aborted) { stopReason = 'aborted'; break; }
      if (heartbeat.lost()) { stopReason = 'lock_lost'; break; }
      if (now() >= deadline) { stopReason = 'time_budget'; break; }
      if (i > 0 && i % batchSize === 0) { const gate = await dispatchGate(ctx); if (gate) { stopReason = gate; break; } }
      const outcome = await rebuildTarget(ctx, plan.targets[i]);
      if (outcome === 'installed' || outcome === 'already_ready' || outcome === 'superseded' || outcome === 'paid_not_installed'
        || outcome === 'ambiguous_attempt' || outcome === 'quarantined') counts[outcome]++;
      else { stopReason = outcome; break; }
    }
    // A cancellation during the last target must not read as a finished window.
    if (stopReason === 'targets_exhausted') stopReason = halted(ctx) ?? stopReason;
    const readiness = await readReadiness(engine, profile, { sources });
    const after = cumulativeUsd(journal);
    const ambiguousOpen = openReservations(journal);
    appendJournal(journal, { kind: 'window_end', plan_sha256: opts.planSha256, window, stop_reason: stopReason, counts,
      window_spent_usd: tracker.totalSpent, cumulative_after_usd: after });
    // Completion is proven from the journal, not this window's counters: no open reservation may remain.
    const complete = stopReason === 'targets_exhausted' && counts.paid_not_installed === 0 && counts.ambiguous_attempt === 0 && ambiguousOpen.length === 0;
    const receipt = { format: WINDOW_FORMAT, plan_sha256: opts.planSha256, window, generated_at: new Date().toISOString(),
      driver: opts.driver, database: plan.database, profile, price: plan.price, adoption: plan.adoption, retry_ambiguous: opts.retryAmbiguous === true,
      started_at: new Date(started).toISOString(), stop_reason: stopReason, targets: plan.targets.length, counts,
      spend: { cap_usd: opts.maxUsd, window_cap_usd: cap, window_policy_usd: tracker.totalSpent, cumulative_policy_usd: after,
        settled_policy_usd: journal.settledUsd, unsettled_reserved_usd: journal.unsettledUsd, unsettled_reservations: journal.unsettled.length },
      ambiguous_attempts: ambiguousOpen, quarantine_requested: opts.quarantine ?? [],
      quarantined_pages: [...quarantinedPages(journal)].sort((a, b) => a - b), readiness, journal: journalDigest(journal), production_gates_passed: [], unproven: [...UNPROVEN] };
    mkdirSync(join(dir, 'windows'), { recursive: true, mode: 0o700 });
    const receiptPath = join(dir, 'windows', `${String(window).padStart(4, '0')}.json`);
    const receiptSha256 = writeOnce(receiptPath, receipt);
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
    await status({ running: false, stop_reason: stopReason, complete: completion !== null, completion_sha256: completion?.sha256 ?? null,
      ambiguous_attempts: ambiguousOpen.length });
    return { receipt, receiptPath, receiptSha256, completion, readiness, stopReason };
  } finally {
    await heartbeat?.stop();
    if (!opts.pacer) pacer.dispose();
    stateLock?.release();
    await locks.release();
  }
}

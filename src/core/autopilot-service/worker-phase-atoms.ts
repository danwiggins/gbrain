/**
 * Protected `extract_atoms` phase adapter: bounded page discovery, a plan frozen
 * before any provider call, budget-capped extraction under the job's own
 * principal, atom pages published ONLY as native `put_page` requests with
 * reserved request IDs, and a durable stale/zero-yield checkpoint.
 *
 * Order per job (all owner code; handlers see only the controlled context):
 *  1. Genuine skips: a pack that does not declare extract_atoms; nothing to do.
 *     A checkout-backed default source is `unmigrated_checkout` (its transcript
 *     corpus needs filesystem discovery that is not migrated here).
 *  2. Plan (insert-once, before provider work): discovered items, their content
 *     hashes, frozen run settings and reserved request IDs.
 *  3. Per item, a fresh live-permit proof precedes every NEW paid call. The
 *     provider result is frozen as an item record (prepared atom Markdown bound
 *     to its reserved IDs) before any publication. A replay never re-asks the
 *     provider for a recorded item; it re-submits the identical intent, which
 *     the native journal answers with the original receipt.
 *  4. Zero-yield and repeatedly malformed items are checkpointed by content hash
 *     in extract_atoms_transcript_state under a reserved page key (a source-page
 *     frontmatter stamp would be a canonical edit).
 * Pending native receipts park the job without an attempt. `visibility: private`
 * pages are never sent to the provider: this adapter holds no private-input
 * permit (unlike protected extraction's privateExtractionSources), and the atom
 * pages it publishes are not private. Not migrated here (follow-up):
 * atom-provenance graph edges and the extract receipt page.
 */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { digest } from '../persistence/digest.ts';
import { deploymentRuntime } from '../persistence/deployment-runtime.ts';
import { intentDigest } from '../persistence/journal.ts';
import { parseMutationPrecondition } from '../persistence/preconditions.ts';
import { dispatchToolCall } from '../../mcp/dispatch.ts';
import { chat, isAvailable, withBudgetTracker } from '../ai/gateway.ts';
import { createGlobalLlmHaltTracker } from '../ai/errors.ts';
import { BudgetExhausted, costForUsage, loadPricingOverrides } from '../budget/budget-tracker.ts';
import { recordSpend } from '../spend-log.ts';
import { truncateUtf8 } from '../text-safe.ts';
import { upsertExtractRollup } from '../extract/rollup-writer.ts';
import { assertAtomImportBinding, discoverExtractablePages, EXTRACT_PROMPT, MAX_DETERMINISTIC_FAILURES, parseAtomsOutcome,
  protectedPageCheckpointKey, renderAtomMarkdown, resolvePageAtomSlug, resolvePageDiscoveryLimit } from '../cycle/extract-atoms.ts';
import { createExtractAtomsBudgetTracker, resolveExtractAtomsSettings, type ExtractAtomsSettings } from '../cycle/extract-atoms-settings.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { WorkerTaskParkedError } from './worker-task-parked.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import { FACTS_FENCE_BEGIN, FACTS_FENCE_END, parseFactsFence, renderFactsTable } from '../facts-fence.ts';
import { TAKES_FENCE_BEGIN, TAKES_FENCE_END } from '../takes-fence.ts';
import { ownerPackMeasurement, PackChangedError } from './worker-phase-skips.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

/** Reserved publications per item; the prompt asks for 1-3 atoms. Extra atoms are counted, not published. */
export const ITEM_ATOM_LIMIT = 8;
const DEADLINE_MARGIN_MS = 60_000;

export interface AtomsCredential { prepare(clientId: string): Promise<unknown>; current(clientId: string): string; }
export interface AtomsDeps { config: GBrainConfig; credential: AtomsCredential; }

interface PlanItem { ordinal: number; slug: string; contentHash: string; requestIds: string[]; }
interface AtomsPlan extends Omit<PhaseHeader, 'generation'> {
  extractedAt: string; settings: ExtractAtomsSettings; limit: number; discovered: number; items: PlanItem[];
}
interface PreparedPage { requestId: string; slug: string; expectedRevision: string | null; content: string; }
type ItemState = 'prepared' | 'zero_yield' | 'malformed' | 'tombstoned' | 'superseded' | 'binding_conflict'
  | 'ambiguous_attempt' | 'attempt_bound' | 'provider_failed' | 'budget_deferred' | 'withheld' | 'withheld_fence';
interface ItemRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; slug: string; contentHash: string; state: ItemState; failCount: number; dropped: number; pages: PreparedPage[];
  /** Source revision the provider input was read at; publication requires it unchanged. */
  sourceRevision: string | null;
  /** Provider spend of this item: the estimate settled with the attempt marker, reconciled to actual here. */
  spendUsd: number;
}
/** Insert-once, committed BEFORE the provider call; an attempt without a record is ambiguous. */
interface AttemptRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; slug: string; contentHash: string; sourceRevision: string; promptDigest: string; estimateUsd: number | null;
}
/** Content-deterministic failures: counted toward MAX_DETERMINISTIC_FAILURES on identical content, then tombstoned. */
const COUNTED: ReadonlySet<ItemState> = new Set(['malformed', 'binding_conflict']);
/** Content stays discoverable (retryable) or its result is unpublished: never `complete`. */
const UNSETTLED: ReadonlySet<ItemState> = new Set(['malformed', 'superseded', 'binding_conflict', 'ambiguous_attempt',
  'attempt_bound', 'provider_failed', 'budget_deferred']);
/**
 * Interrupted provider attempts on identical content, across ALL jobs, before
 * any new call is refused. A separate counter from deterministic failures: a
 * crash never tombstones content; it only stops paying for it until an edit.
 */
export const MAX_UNRESOLVED_ATTEMPTS = 3;
export interface AtomsOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog' | 'not_in_active_pack' | 'pack_unavailable' | 'unmigrated_checkout'
    | 'provider_unavailable' | 'provider_unpriced';
  planned: number; recorded: number; published: number; failedPublications: number; withheldPublications: number;
  budgetExhausted: boolean; providerFailures: number; spendUsd: number;
}

const PLAN = 'plan';
const itemFile = (ordinal: number) => artifactFile('extract_atoms', `item-${ordinal}`);
const attemptFile = (ordinal: number) => artifactFile('extract_atoms', `attempt-${ordinal}`);
const uuidOf = (hex: string) => `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
/** Deterministic from the job's retained request and the frozen item: stable across replays, unique per job. */
const reserve = (b: Readonly<WorkerExecutionBinding>, slug: string, contentHash: string, ordinal: number) =>
  Array.from({ length: ITEM_ATOM_LIMIT }, (_, k) => uuidOf(digest({ v: 1, job: b.requestId, phase: 'extract_atoms', slug, contentHash, ordinal, k })));

const putPageParams = (sourceId: string, page: PreparedPage): Record<string, unknown> => ({
  slug: page.slug, content: page.content, source_id: sourceId, request_id: page.requestId,
  ...(page.expectedRevision ? { expected_revision: page.expectedRevision } : {}),
});
/** The digest the native journal binds to this exact intent (same normalization as page submission). */
function expectedIntentDigest(sourceId: string, page: PreparedPage): string {
  const params = putPageParams(sourceId, page);
  const callerIntent: Record<string, unknown> = { ...params, ...parseMutationPrecondition(params) };
  delete callerIntent.request_id;
  return intentDigest({ operation: 'put_page', sourceId, slug: page.slug.toLowerCase(), callerIntent });
}
interface Receipt { state: string; operation: string; source_id: string; source_incarnation: string; slug: string; digest: string; }
async function receipt(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>, requestId: string): Promise<Receipt | null> {
  const [row] = await db.executeRaw<Receipt>(`SELECT state,operation,source_id,source_incarnation,slug,digest FROM persistence_requests
    WHERE principal_kind='oauth_client' AND principal_id=$1 AND request_id=$2::uuid`, [b.clientId, requestId]);
  return row ?? null;
}
const TERMINAL = new Set(['committed', 'failed', 'conflict', 'cancelled']);
/** committed only when the native receipt is exactly this frozen intent. */
function receiptState(row: Receipt | null, b: Readonly<WorkerExecutionBinding>, page: PreparedPage): 'committed' | 'pending' | 'failed' | 'absent' {
  if (!row) return 'absent';
  if (row.operation !== 'put_page' || row.source_id !== b.sourceId || row.source_incarnation !== b.sourceIncarnation
    || row.slug !== page.slug.toLowerCase() || row.digest !== expectedIntentDigest(b.sourceId, page)) throw new PhaseIntegrityError();
  if (row.state === 'committed') return 'committed';
  return TERMINAL.has(row.state) ? 'failed' : 'pending';
}

async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>) {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean; local_path: string | null }>(
    'SELECT incarnation,archived,local_path FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  return source;
}
/**
 * Strict pack read: the owner-bound baseline shared with the D2 skip proofs,
 * re-checked against a fresh read of the live pack on every call. Unlike the
 * legacy gate it THROWS when the pack cannot be resolved (an unreadable pack is
 * never evidence that the phase is not declared) and PackChangedError when the
 * live pack differs from the baseline.
 */
async function packDeclaresStrict(owner: BrainEngine | undefined): Promise<boolean> {
  return (await ownerPackMeasurement(owner)).declared.includes('extract_atoms');
}
const packParkReason = (error: unknown) => error instanceof PackChangedError ? 'extract_atoms_pack_changed_restart_required' : 'extract_atoms_pack_unavailable';
/** A frozen plan still owns spend or publications: an attempt marker without its record, or a record with unfinished receipts. */
async function planPending(raw: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const plan = await readPhaseArtifact<AtomsPlan>(raw, b.jobId, artifactFile('extract_atoms', PLAN));
  if (!plan) return false;
  assertHeader(plan, jobHeader('extract_atoms', b));
  for (const item of plan.items) {
    const record = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    if (!record) { if (await readPhaseArtifact(raw, b.jobId, attemptFile(item.ordinal))) return true; continue; }
    for (const page of record.pages) {
      const state = receiptState(await receipt(raw, b, page.requestId), b, page);
      if (state === 'pending' || state === 'absent') return true; // not yet terminal: unpublished or in flight
    }
  }
  return false;
}
const discover = (db: BrainEngine, sourceId: string, limit: number) =>
  discoverExtractablePages(db, sourceId, undefined, limit, { strict: true, protectedCheckpoints: true, excludePrivate: true });

/** Durable per-content checkpoint row (zero-yield = tombstoned now; malformed = counted, tombstoned at the bound). */
async function checkpoint(tx: BrainEngine, sourceId: string, slug: string, contentHash: string, kind: 'zero_yield' | 'malformed'): Promise<number> {
  const rows = await tx.executeRaw<{ fail_count: number | string; tombstoned: boolean }>(kind === 'zero_yield'
    ? `INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
        VALUES($1,$2,$3,0,TRUE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET tombstoned=TRUE,updated_at=now()
        RETURNING fail_count,tombstoned`
    : `INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
        VALUES($1,$2,$3,1,FALSE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET
          fail_count=extract_atoms_transcript_state.fail_count+1,
          tombstoned=extract_atoms_transcript_state.tombstoned OR extract_atoms_transcript_state.fail_count+1>=$4,updated_at=now()
        RETURNING fail_count,tombstoned`,
  kind === 'zero_yield' ? [sourceId, protectedPageCheckpointKey(slug), contentHash.slice(0, 16)]
    : [sourceId, protectedPageCheckpointKey(slug), contentHash.slice(0, 16), MAX_DETERMINISTIC_FAILURES]);
  return Number(rows[0]?.fail_count ?? 0);
}
async function checkpointed(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, slug: string, contentHash: string): Promise<boolean> {
  const rows = await db.executeRaw(`SELECT 1 FROM extract_atoms_transcript_state WHERE source_id=$1 AND file_path=$2 AND content_hash=$3 AND tombstoned`,
    [sourceId, protectedPageCheckpointKey(slug), contentHash.slice(0, 16)]);
  return rows.length > 0;
}

/** Cross-job registry of unresolved provider attempts, keyed by source page + content hash (not job). */
const attemptKey = (slug: string) => `gbrain-protected-attempt:${slug}`;
async function unresolvedAttempts(tx: Pick<BrainEngine, 'executeRaw'>, sourceId: string, slug: string, contentHash: string): Promise<number> {
  const [row] = await tx.executeRaw<{ fail_count: number | string }>(`SELECT fail_count FROM extract_atoms_transcript_state
    WHERE source_id=$1 AND file_path=$2 AND content_hash=$3`, [sourceId, attemptKey(slug), contentHash.slice(0, 16)]);
  return Number(row?.fail_count ?? 0);
}
async function adjustAttempts(tx: BrainEngine, sourceId: string, slug: string, contentHash: string, delta: 1 | -1): Promise<void> {
  const key = [sourceId, attemptKey(slug), contentHash.slice(0, 16)];
  if (delta === 1) {
    await tx.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES($1,$2,$3,1,FALSE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET
        fail_count=extract_atoms_transcript_state.fail_count+1,updated_at=now()`, key);
    return;
  }
  // Resolved: the attempt's result is frozen. No row remains once nothing is unresolved.
  await tx.executeRaw('UPDATE extract_atoms_transcript_state SET fail_count=fail_count-1,updated_at=now() WHERE source_id=$1 AND file_path=$2 AND content_hash=$3', key);
  await tx.executeRaw('DELETE FROM extract_atoms_transcript_state WHERE source_id=$1 AND file_path=$2 AND content_hash=$3 AND fail_count<=0', key);
}
const settleSpend = (tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, usd: number, model: string) => usd === 0 ? Promise.resolve()
  : recordSpend(tx, { clientId: b.clientId, tokenName: null, operation: 'extract_atoms', spendCents: Math.round(usd * 1_000_000) / 10_000, model });

async function workerAuth(raw: BrainEngine, deps: AtomsDeps, b: Readonly<WorkerExecutionBinding>): Promise<AuthInfo> {
  await deps.credential.prepare(b.clientId); // outside every transaction
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(raw), transaction: fn => raw.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const auth = await oauth.verifyAccessToken(deps.credential.current(b.clientId)) as unknown as AuthInfo;
  if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== b.clientId || auth.sourceId !== b.sourceId
    || !auth.scopes.includes('write')) throw new OperationError('permission_denied', 'The worker principal cannot publish atom pages.');
  return auth;
}
/** Native put_page under the worker's own OAuth principal; the journal row is the only answer. */
async function publish(raw: BrainEngine, auth: AuthInfo, b: Readonly<WorkerExecutionBinding>, page: PreparedPage) {
  const prior = receiptState(await receipt(raw, b, page.requestId), b, page);
  if (prior === 'committed' || prior === 'failed') return prior;
  await dispatchToolCall(deploymentRuntime(raw), 'put_page', putPageParams(b.sourceId, page), {
    remote: true, transport: 'http', auth, sourceId: b.sourceId, config: { engine: raw.kind },
    logger: { info() {}, warn() {}, error() {} },
  });
  const state = receiptState(await receipt(raw, b, page.requestId), b, page);
  // No journal row: refused before admission (grant, slug fence, deployment policy).
  return state === 'absent' ? 'failed' : state;
}

/** Page-level privacy, compared exactly like the discovery predicate (lower(btrim())). */
export function isPrivatePage(frontmatter: unknown): boolean {
  const v = (frontmatter as Record<string, unknown> | null | undefined)?.visibility;
  return typeof v === 'string' && v.trim().toLowerCase() === 'private';
}
const MARKERS: ReadonlyMap<string, string> = new Map([[FACTS_FENCE_BEGIN, 'facts:begin'], [FACTS_FENCE_END, 'facts:end'],
  [TAKES_FENCE_BEGIN, 'takes:begin'], [TAKES_FENCE_END, 'takes:end']]);
/**
 * The only text a provider may see, REBUILT rather than stripped: prose outside
 * fences verbatim, every takes fence dropped, and each facts fence re-rendered
 * canonically from its parsed WORLD rows only. Fail-closed (null = withhold) when
 * any line mentions a fence marker that is not exactly a marker line, when
 * markers are not well-nested begin/end pairs (no crossing, nesting or open
 * fence), or when any line inside a facts fence is not a table line the parser
 * read: a header, a separator, or a valid row (comments, prose, malformed or
 * unreadable rows all withhold the page).
 */
export function providerSafeText(body: string): string | null {
  const out: string[] = []; let region: string[] | null = null; let open: 'facts' | 'takes' | null = null;
  for (const line of body.split(/\r\n|\r|\n/)) {
    const marker = MARKERS.get(line.trim());
    if (!marker && /gbrain\s*:\s*(facts|takes)/i.test(line)) return null;
    if (!marker) { if (open === null) out.push(line); else if (open === 'facts') region!.push(line); continue; }
    const [kind, edge] = marker.split(':') as ['facts' | 'takes', 'begin' | 'end'];
    if (edge === 'begin') { if (open !== null) return null; open = kind; region = []; continue; }
    if (open !== kind) return null;
    if (kind === 'facts') {
      const lines = region!.filter(l => l.trim());
      if (lines.some(l => !l.trim().startsWith('|'))) return null;
      const parsed = parseFactsFence(`${FACTS_FENCE_BEGIN}\n${region!.join('\n')}\n${FACTS_FENCE_END}`);
      if (parsed.warnings.length || lines.length !== parsed.facts.length + 2) return null;
      const world = parsed.facts.filter(f => f.visibility === 'world');
      if (world.length) out.push(renderFactsTable(world));
    }
    open = null; region = null;
  }
  if (open !== null) return null;
  const text = out.join('\n');
  const check = parseFactsFence(text);
  if (/gbrain\s*:\s*takes/i.test(text) || check.warnings.length || check.facts.some(f => f.visibility !== 'world')) return null;
  return text;
}

async function refreshGateway(raw: BrainEngine): Promise<void> {
  const { refreshGatewayEnvFromFilePlane, reconfigureGatewayWithEngine } = await import('../ai/gateway.ts');
  refreshGatewayEnvFromFilePlane();
  await reconfigureGatewayWithEngine(raw);
}

export async function runProtectedExtractAtoms(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  guard: PhaseFence, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const source = await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const counts = { planned: 0, recorded: 0, published: 0, failedPublications: 0, withheldPublications: 0, budgetExhausted: false,
    providerFailures: 0, spendUsd: 0 };
  const finish = async (disposition: AtomsOutcome['disposition']): Promise<PhaseRunResult> => {
    const outcome: AtomsOutcome = { ...phaseHeader('extract_atoms', b), disposition, ...counts };
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      await writePhaseArtifact(tx, b.jobId, outcomeFile('extract_atoms', b.generation), outcome);
    });
    return { state: 'ran', disposition };
  };
  if (b.sourceId === 'default' && source.local_path) return finish('unmigrated_checkout');
  let declared: boolean;
  try { declared = await packDeclaresStrict(raw); } catch (error) {
    if (error instanceof PackChangedError) return { state: 'parked', reason: 'extract_atoms_pack_changed_restart_required' };
    return finish('pack_unavailable');
  }
  // A frozen plan with an unsettled attempt or an unfinished publication is never abandoned as a pack skip.
  if (!declared) return await planPending(raw, b) ? { state: 'parked', reason: 'extract_atoms_plan_pending_pack_changed' } : finish('not_in_active_pack');

  let plan = await readPhaseArtifact<AtomsPlan>(raw, b.jobId, artifactFile('extract_atoms', PLAN));
  if (plan) assertHeader(plan, jobHeader('extract_atoms', b));
  else {
    const settings = await resolveExtractAtomsSettings(raw);
    const limit = await resolvePageDiscoveryLimit(raw);
    const seen = new Set<string>();
    const pages = (await discover(raw, b.sourceId, limit)).filter(p => !seen.has(p.contentHash) && !!seen.add(p.contentHash));
    if (!pages.length) return finish('complete');
    await refreshGateway(raw);
    if (!isAvailable('chat', settings.model)) return finish('provider_unavailable');
    // No ambiguity budget without a price: an unpriced model is never called here.
    if (costForUsage(settings.model, 1, 1, 'chat', await loadPricingOverrides(raw)) === null) return finish('provider_unpriced');
    const [{ now }] = await raw.executeRaw<{ now: Date | string }>('SELECT clock_timestamp() AS now');
    const frozen: AtomsPlan = { ...jobHeader('extract_atoms', b), extractedAt: new Date(now).toISOString(), settings, limit,
      discovered: pages.length, items: pages.map((p, ordinal) => ({ ordinal, slug: p.slug, contentHash: p.contentHash,
        requestIds: reserve(b, p.slug, p.contentHash, ordinal) })) };
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      await writePhaseArtifact(tx, b.jobId, artifactFile('extract_atoms', PLAN), frozen);
    });
    plan = frozen;
  }
  counts.planned = plan.items.length;
  const settings = plan.settings;
  const overrides = await loadPricingOverrides(raw);
  // The budget is per JOB and counts every attempt this job ever started: a
  // frozen record's settled spend, or an unrecorded attempt's estimate.
  let committed = 0;
  for (const item of plan.items) {
    const done = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    committed += done ? done.spendUsd : (await readPhaseArtifact<AttemptRecord>(raw, b.jobId, attemptFile(item.ordinal)))?.estimateUsd ?? 0;
  }
  const remaining = settings.budgetCap - committed;
  const tracker = remaining > 0 ? await createExtractAtomsBudgetTracker(raw, { ...settings, budgetCap: remaining }) : null;
  if (!tracker) counts.budgetExhausted = true;
  const halt = createGlobalLlmHaltTracker();
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  let auth: AuthInfo | undefined; let pending = false; let providerReady = false; let halted = false;
  let unsettled = 0; // items whose state leaves the content discoverable (retryable) or unpublished
  /** Item record + checkpoint + spend reconciliation (actual minus the settled estimate), in one fenced transaction. */
  const record = (item: PlanItem, value: ItemRecord, attempt: { estimateUsd: number; resolved: boolean } | null) => raw.transaction(async tx => {
    await guard.fence(tx, phase);
    let state = value.state; let failCount = 0;
    if (state === 'zero_yield' || state === 'withheld_fence') await checkpoint(tx, b.sourceId, item.slug, item.contentHash, 'zero_yield');
    if (COUNTED.has(state)) {
      failCount = await checkpoint(tx, b.sourceId, item.slug, item.contentHash, 'malformed');
      if (failCount >= MAX_DETERMINISTIC_FAILURES) state = 'tombstoned';
    }
    const frozen: ItemRecord = { ...value, state, failCount };
    await writePhaseArtifact(tx, b.jobId, itemFile(item.ordinal), frozen);
    if (attempt) {
      await settleSpend(tx, b, frozen.spendUsd - attempt.estimateUsd, settings.model);
      if (attempt.resolved) await adjustAttempts(tx, b.sourceId, item.slug, item.contentHash, -1);
    }
    return frozen;
  });
  for (const item of plan.items) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const header = { ...jobHeader('extract_atoms', b), ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash };
    const base: ItemRecord = { ...header, state: 'superseded', failCount: 0, dropped: 0, pages: [], sourceRevision: null, spendUsd: 0 };
    let done = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    if (done) assertHeader(done, header);
    else {
      const attempt = await readPhaseArtifact<AttemptRecord>(raw, b.jobId, attemptFile(item.ordinal));
      if (attempt) {
        // A provider call began in an earlier claim and its result was never
        // frozen: ambiguous. Never repeated within this job; its estimate was
        // settled with the marker and it stays counted as unresolved across jobs.
        assertHeader(attempt, header);
        phase = await prepareWorkerExecutionPhase(raw, permit);
        done = await record(item, { ...base, state: 'ambiguous_attempt', sourceRevision: attempt.sourceRevision, spendUsd: attempt.estimateUsd ?? 0 },
          { estimateUsd: attempt.estimateUsd ?? 0, resolved: false });
      } else {
        if (halted || counts.budgetExhausted || !tracker || Date.now() >= stopAt) continue;
        if (!providerReady) { await refreshGateway(raw); providerReady = true; }
        // Fresh permit + lock proof before every NEW paid attempt.
        phase = await prepareWorkerExecutionPhase(raw, permit);
        await guard.heartbeat();
        // Disclosure gate, cross-job attempt bound, insert-once attempt marker and
        // the settled estimate commit together, immediately before the call.
        const gate = await raw.transaction(async tx => {
          await guard.fence(tx, phase);
          // The pack that admitted this run must still be the live pack (no paid call on a stale baseline).
          try { await packDeclaresStrict(raw); } catch (error) {
            return { kind: 'pack' as const, reason: packParkReason(error) };
          }
          const snapshot = await tx.readPageSnapshot(item.slug, { sourceId: b.sourceId });
          if (!snapshot || snapshot.page.content_hash !== item.contentHash) return { kind: 'superseded' as const };
          if (isPrivatePage(snapshot.page.frontmatter)) return { kind: 'withheld' as const };
          const safe = providerSafeText(snapshot.page.compiled_truth);
          if (safe === null) return { kind: 'withheld_fence' as const, revision: snapshot.revision };
          if (await unresolvedAttempts(tx, b.sourceId, item.slug, item.contentHash) >= MAX_UNRESOLVED_ATTEMPTS) {
            return { kind: 'attempt_bound' as const, revision: snapshot.revision };
          }
          const prompt = truncateUtf8(safe, settings.maxInputChars);
          const user = `Source: ${item.slug}\n\n---\n\n${prompt}`;
          // Upper bound: one token per UTF-8 byte of input, plus the full output allowance.
          const estimateUsd = costForUsage(settings.model, Buffer.byteLength(EXTRACT_PROMPT) + Buffer.byteLength(user),
            settings.maxOutputTokens, 'chat', overrides);
          if (estimateUsd === null) return { kind: 'unpriced' as const };
          if (committed + estimateUsd > settings.budgetCap) return { kind: 'budget' as const };
          const marker: AttemptRecord = { ...header, sourceRevision: snapshot.revision, promptDigest: digest(user), estimateUsd };
          await writePhaseArtifact(tx, b.jobId, attemptFile(item.ordinal), marker);
          await adjustAttempts(tx, b.sourceId, item.slug, item.contentHash, 1);
          await settleSpend(tx, b, estimateUsd, settings.model);
          return { kind: 'disclose' as const, revision: snapshot.revision, prompt, user, estimateUsd };
        });
        if (gate.kind === 'pack') return { state: 'parked', reason: gate.reason };
        if (gate.kind === 'budget' || gate.kind === 'unpriced') { counts.budgetExhausted = true; continue; }
        if (gate.kind === 'superseded' || gate.kind === 'withheld') done = await record(item, { ...base, state: gate.kind }, null);
        else if (gate.kind === 'withheld_fence' || gate.kind === 'attempt_bound') {
          done = await record(item, { ...base, state: gate.kind, sourceRevision: gate.revision }, null);
        } else {
          committed += gate.estimateUsd;
          const before = tracker.totalSpent;
          let next: ItemRecord;
          try {
            const result = await withBudgetTracker(tracker, () => chat({ model: settings.model, system: EXTRACT_PROMPT,
              messages: [{ role: 'user', content: gate.user }], maxTokens: settings.maxOutputTokens, abortSignal: signal }));
            halt.reset();
            const parsed = parseAtomsOutcome(result.text);
            if (!parsed.ok) next = { ...base, state: 'malformed' };
            else if (!parsed.atoms.length) next = { ...base, state: 'zero_yield' };
            else {
              const pages: PreparedPage[] = []; let dropped = 0; let conflict = false;
              for (const atom of parsed.atoms) {
                const slug = await resolvePageAtomSlug(raw, atom.title, item.slug, b.sourceId);
                if (pages.length >= ITEM_ATOM_LIMIT || pages.some(p => p.slug === slug)) { dropped++; continue; }
                try { await assertAtomImportBinding(raw, slug, b.sourceId, item.slug); } catch { conflict = true; break; }
                const existing = await raw.readPageSnapshot(slug, { sourceId: b.sourceId });
                // Quote provenance is verified against the provider-safe text only.
                pages.push({ requestId: item.requestIds[pages.length], slug, expectedRevision: existing?.revision ?? null,
                  content: renderAtomMarkdown(atom, { kind: 'page', slug: item.slug }, gate.prompt, item.contentHash.slice(0, 16), plan.extractedAt) });
              }
              next = conflict ? { ...base, state: 'binding_conflict' } : { ...base, state: 'prepared', dropped, pages };
            }
          } catch (error) {
            if ((error as { name?: string })?.name === 'AbortError') throw error; // marker stays: ambiguous on resume
            if (error instanceof BudgetExhausted) { counts.budgetExhausted = true; next = { ...base, state: 'budget_deferred' }; }
            else {
              counts.providerFailures++;
              if (halt.observe(error) !== 'continue') halted = true;
              next = { ...base, state: 'provider_failed' }; // retryable; never counted against the content
            }
          }
          const actual = Math.max(0, tracker.totalSpent - before);
          done = await record(item, { ...next, sourceRevision: gate.revision, spendUsd: actual }, { estimateUsd: gate.estimateUsd, resolved: true });
          committed += actual - gate.estimateUsd;
          if (settings.pacingMs > 0) await Bun.sleep(settings.pacingMs);
        }
      }
    }
    await guard.heartbeat();
    counts.recorded++;
    if (UNSETTLED.has(done.state)) unsettled++;
    if (!done.pages.length) continue;
    phase = await prepareWorkerExecutionPhase(raw, permit);
    let withheld = false;
    for (const page of done.pages) {
      // Immediately before EACH put_page, in one fenced step with the lock proof:
      // the source is still at the disclosed revision and not private. (Residual:
      // put_page admission itself runs later, in the coordinator's own transaction.)
      await guard.heartbeat();
      const current = await raw.transaction(async tx => {
        await guard.fence(tx, phase);
        // Resumed items skip the pre-call gate: the pack is re-proven here before ANY publication (and its embedding).
        try { if (!await packDeclaresStrict(raw)) return 'extract_atoms_pack_changed_restart_required'; } catch (error) { return packParkReason(error); }
        const source = await tx.readPageSnapshot(item.slug, { sourceId: b.sourceId });
        return !!source && !isPrivatePage(source.page.frontmatter) && source.revision === done!.sourceRevision;
      });
      if (typeof current === 'string') return { state: 'parked', reason: current };
      if (!current) { withheld = true; break; }
      auth ??= await workerAuth(raw, deps, b);
      const state = await publish(raw, auth, b, page);
      if (state === 'committed') counts.published++;
      else if (state === 'failed') counts.failedPublications++;
      else pending = true;
    }
    if (withheld) { counts.withheldPublications++; unsettled++; }
  }
  counts.spendUsd = committed;
  if (pending) return { state: 'parked', reason: 'native_receipts_pending' };
  await upsertExtractRollup(raw, { kind: 'atoms', source_id: b.sourceId, cost_delta: tracker ? tracker.totalSpent : 0,
    round_completed_delta: counts.providerFailures === 0 ? 1 : 0, halt_delta: counts.providerFailures > 0 ? 1 : 0 });
  const complete = counts.recorded === counts.planned && unsettled === 0 && counts.failedPublications === 0 && !counts.budgetExhausted
    && counts.providerFailures === 0 && plan.discovered < plan.limit;
  return finish(complete ? 'complete' : 'backlog');
}

/**
 * Read-only completion proof. A recorded plan with no outcome yet parks while
 * any frozen publication is still pending. `complete` requires every frozen
 * atom page to hold its exact committed native receipt, every zero-yield or
 * tombstoned item to hold its checkpoint, and discovery to find no remaining
 * work now. A pack skip holds only while a fresh read of the live pack equals
 * the owner's baseline and that pack does not declare extract_atoms (a later
 * declaration, a pack change or an unreadable pack makes it false).
 */
export async function verifyProtectedExtractAtoms(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>,
  owner?: BrainEngine): Promise<boolean> {
  const plan = await readPhaseArtifact<AtomsPlan>(tx, b.jobId, artifactFile('extract_atoms', PLAN));
  if (plan) assertHeader(plan, jobHeader('extract_atoms', b));
  const records: ItemRecord[] = [];
  for (const item of plan?.items ?? []) {
    const record = await readPhaseArtifact<ItemRecord>(tx, b.jobId, itemFile(item.ordinal));
    if (!record) continue;
    assertHeader(record, { ...jobHeader('extract_atoms', b), ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash });
    if (record.pages.some((page, k) => page.requestId !== item.requestIds[k])) throw new PhaseIntegrityError();
    records.push(record);
  }
  const states = [];
  for (const record of records) for (const page of record.pages) states.push(receiptState(await receipt(tx, b, page.requestId), b, page));
  if (states.includes('pending')) throw new WorkerTaskParkedError('native_receipts_pending');
  const outcome = await readPhaseArtifact<AtomsOutcome>(tx, b.jobId, outcomeFile('extract_atoms', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('extract_atoms', b));
  if (outcome.disposition === 'not_in_active_pack') {
    try { return !await packDeclaresStrict(owner); } catch { return false; } // an unreadable pack proves nothing
  }
  if (outcome.disposition !== 'complete') return false;
  if (plan && records.length !== plan.items.length) return false;
  if (states.some(state => state !== 'committed')) return false;
  for (const record of records) {
    if ((record.state === 'zero_yield' || record.state === 'tombstoned' || record.state === 'withheld_fence')
      && !await checkpointed(tx, b.sourceId, record.slug, record.contentHash)) return false;
    if (UNSETTLED.has(record.state)) return false;
  }
  return (await discover(tx, b.sourceId, 1)).length === 0;
}

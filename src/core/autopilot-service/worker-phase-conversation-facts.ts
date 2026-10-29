/**
 * Protected `conversation_facts_backfill` phase adapter (Track D5): the native
 * segmented conversation backfill (cycle/conversation-facts-backfill.ts ->
 * commands/extract-conversation-facts.ts) for the job's ONE bound source, with
 * every provider call attempt-marked and budgeted, provider input REBUILT
 * world-only, and facts published only as native `extract_facts` /
 * `conversation_facts_v1` requests under the worker's own OAuth principal
 * (persistence/conversation-facts-publication.ts). No raw fact row is written
 * here.
 *
 * Order per job (owner code only):
 *  1. Measured gates, in the permit-checked transaction: the enable key (the
 *     native predicate, CONVERSATION_FACTS_BACKFILL_GATE) and the facts kill
 *     switch. Then the window: pages of the configured types (absent key ->
 *     the deployed default [meeting, slack]) without a fresh durable outcome,
 *     classified exactly as the native page loop decides (body cap, parse,
 *     speaker decline, segments). No work -> `no_eligible` with the
 *     measurement recorded. Provider availability and price come next.
 *  2. Plan (insert-once): the pages that need work (at most CFB_PAGE_LIMIT),
 *     each with revision, version token and its frozen segment digests; the
 *     settings (types, caps, model policy) and the run start (DB clock).
 *  3. Per segment, ONE fenced transaction immediately before the call: the
 *     enable key and kill switch re-read, the page still at the planned
 *     revision, not private, its rebuilt text digest unchanged, the model
 *     policy unchanged, the cross-job unresolved-attempt bound (ONE), the
 *     insert-once attempt marker, the counter and the SETTLED estimate
 *     (UTF-8 bytes as tokens for the call and both native retries, full output
 *     caps, plus every fact embedding). The call runs under a per-attempt
 *     invocation guard (maxRetries 0) that admits only those attempts within
 *     the settled estimate. The record (fenced) freezes the extracted facts.
 *  4. A page whose every segment extracted is published as ONE native request
 *     (native per-page replace: own prior rows, segment facts, terminal row);
 *     a matched page with fewer than two eligible messages publishes its
 *     non-extractable row. The page record and the native checkpoint entry
 *     (op_checkpoints, `<source>|<slug>|<endIso>`) commit fenced together.
 * Budget: min(max_cost_usd, max_total_cost_usd) per job (one source per job);
 * time: min(max_walltime_min, max_total_walltime_min) from the plan's start,
 * and the job deadline. Not migrated: the `facts.conversation` receipt page,
 * raw_transcript sidecar reads (a source with a checkout or `sync.repo_path`
 * keeps such pages unmigrated), and the opt-in LLM parse fallback.
 */
import type { BrainEngine } from '../engine.ts';
import type { Page, PageType } from '../types.ts';
import { OperationError } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { withBudgetTracker, isAvailable } from '../ai/gateway.ts';
import { isAIInvocationPolicyError, withAIInvocationGuard, type AIInvocationGuard } from '../ai/invocation-guard.ts';
import { createGlobalLlmHaltTracker } from '../ai/errors.ts';
import { BudgetExhausted, BudgetTracker, costForUsage, loadPricingOverrides } from '../budget/budget-tracker.ts';
import { recordSpend } from '../spend-log.ts';
import { classifyRunStop, upsertExtractRollup } from '../extract/rollup-writer.ts';
import { describeFactsExtractionRequest, extractFactsFromTurnWithOutcome, FrozenFactsRequestError, getFactsExtractionMaxTokens, getFactsExtractionModel,
  getFactsExtractionPromptAppendix, isFactsExtractionEnabled, isJunkFilterEnabled, type ExtractedFact } from '../facts/extract.ts';
import { ALLOWED_TYPES, type AllowedType } from '../facts/conversation-types.ts';
import { NON_EXTRACTABLE_AUDIT_SOURCE, TERMINAL_AUDIT_SOURCE } from '../facts/audit-sources.ts';
import { readSummaryBody } from '../conversation-parser/body.ts';
import { parseConversation } from '../conversation-parser/parse.ts';
import { resolveExtractedEntitiesForSave } from '../entities/resolve-on-save.ts';
import { CONVERSATION_FACTS_BACKFILL_GATE } from '../cycle/phase-gates.ts';
import { assertFactsEmbeddingDimMatchesConfig } from '../embedding-dim-check.ts';
import { CHECKPOINT_OP, decodeCheckpointEntry, encodeCheckpointEntry, extractConversationFactsFingerprint, isSpeakerShapedHeadingLabel,
  MAX_PAGE_BODY_BYTES, outcomeSession, pageTypesForAllowed, PER_SEGMENT_SOURCE_PREFIX, renderSegmentForExtraction,
  DEFAULT_INTER_CALL_SLEEP_MS, snapshotVersionToken, splitIntoSegments, type ConversationSegment } from '../../commands/extract-conversation-facts.ts';
import { admitConversationFacts, conversationFactsIntentDigest, type ConversationFactsIntent,
  type FrozenConversationFact } from '../persistence/conversation-facts-publication.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { WorkerTaskParkedError } from './worker-task-parked.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import { isPrivatePage, providerSafeText, type AtomsDeps } from './worker-phase-atoms.ts';
import { nativeReceipt, nativeWorkerAuth, reservedRequestId, type NativeReceipt } from './worker-phase-native.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

const PHASE = 'conversation_facts_backfill' as const;
const CFG = 'cycle.conversation_facts_backfill';
/** The deployed pin's default when `types` is absent (d22ed454 DEFAULT_TYPES); the v0.51 engine default is every allowed type. */
export const DEPLOYED_DEFAULT_TYPES: readonly AllowedType[] = Object.freeze(['meeting', 'slack']);
/** Pages that need work, frozen per claim. More remain -> `backlog`. */
export const CFB_PAGE_LIMIT = 200;
/** Candidate pages (no fresh outcome) the window measurement classifies; more -> not proven. */
export const CFB_WINDOW_LIMIT = 5000;
/** ONE: an attempt whose result was never frozen blocks identical segment content in every later job. */
export const MAX_CFB_UNRESOLVED_ATTEMPTS = 1;
/** The native extractor's call, its truncation retry (2x cap) and its malformed-output retry (at the escalated cap). */
export const CFB_CHAT_ATTEMPTS = 3;
/** Native per-turn fact cap (extract.ts default maxFactsPerTurn). One embedding per fact. */
export const CFB_FACTS_PER_SEGMENT = 10;
/** Upper bound of one fact's embedding input: 500 characters x 4 UTF-8 bytes, as tokens. */
const EMBED_INPUT_TOKENS = 2000;
const DEADLINE_MARGIN_MS = 60_000;
const BATCH = 100;

export interface CfbSettings {
  types: AllowedType[]; concreteTypes: string[]; capUsd: number; walltimeMs: number;
  raw: Record<string, string | null>;
  policy: { model: string; maxTokens: number; promptAppendix: string | null; junkFilter: boolean };
  /** Frozen with the plan: the embedding model the guard admits and the facts column dimension it must match. */
  embedding: { model: string | null; dims: number | null; invocation: string | null };
}
/** What every paid call is bound to (the gate and the pre-dispatch re-read compare this digest). */
const policyDigest = (s: Pick<CfbSettings, 'policy' | 'embedding'>) => digest({ policy: s.policy, embedding: s.embedding });
interface PlanSegment { index: number; startIso: string; endIso: string; textDigest: string; }
interface PlanItem { ordinal: number; slug: string; pageId: number; revision: string; versionToken: string;
  work: 'segments' | 'non_extractable'; reason: string | null; segments: PlanSegment[]; }
interface CfbPlan extends Omit<PhaseHeader, 'generation'> { startedAt: string; settings: CfbSettings; truncated: boolean; items: PlanItem[]; }
type SegState = 'extracted' | 'superseded' | 'withheld' | 'settings_changed' | 'ambiguous_attempt' | 'attempt_bound'
  | 'provider_failed' | 'failed' | 'budget_deferred';
interface SegRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; index: number; slug: string; state: SegState; facts: Omit<FrozenConversationFact, 'row_num'>[]; spendUsd: number;
}
interface SegAttempt extends Omit<PhaseHeader, 'generation'> { ordinal: number; index: number; slug: string; promptDigest: string; estimateUsd: number; }
type PageState = 'published' | 'publication_failed' | 'superseded' | 'withheld' | 'unfinished';
interface PageRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; slug: string; state: PageState; publicationRequestId: string; intentDigest: string | null; facts: number; endIso: string | null;
}
export interface CfbWindow { candidates: number; counts: Record<string, number>; work: number; truncated: boolean; }
export interface CfbOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog' | 'disabled' | 'no_eligible' | 'extraction_disabled' | 'provider_unavailable' | 'provider_unpriced'
    | 'embedding_dimension_mismatch';
  measured: { key: string; value: string | null; window?: CfbWindow };
  planned: number; published: number; failedPublications: number; segments: number; recordedSegments: number; facts: number;
  providerFailures: number; budgetExhausted: boolean; deadlineHit: boolean; spendUsd: number;
}

const PLAN = 'plan';
const segFile = (o: number, i: number) => artifactFile(PHASE, `seg-${o}-${i}`);
const attemptFile = (o: number, i: number) => artifactFile(PHASE, `attempt-${o}-${i}`);
const pageFile = (o: number) => artifactFile(PHASE, `page-${o}`);
const requestIdOf = (b: Readonly<WorkerExecutionBinding>, item: PlanItem) =>
  reservedRequestId(digest({ v: 1, job: b.requestId, phase: PHASE, slug: item.slug, versionToken: item.versionToken, ordinal: item.ordinal }));

const num = (raw: string | null, fallback: number) => { if (raw == null) return fallback; const n = parseFloat(raw); return Number.isFinite(n) && n > 0 ? n : fallback; };
/** The native loadCfg parse (caps, types), with the deployed default types; one statement so the values coexist. */
export async function resolveCfbSettings(db: BrainEngine): Promise<CfbSettings> {
  const keys = ['enabled', 'max_cost_usd', 'max_total_cost_usd', 'max_walltime_min', 'max_total_walltime_min', 'types'].map(k => `${CFG}.${k}`);
  const rows = await db.executeRaw<{ key: string; value: string }>('SELECT key,value FROM config WHERE key=ANY($1::text[])', [keys]);
  const raw = Object.fromEntries(keys.map(k => [k, rows.find(r => r.key === k)?.value ?? null]));
  let types: AllowedType[] = [...DEPLOYED_DEFAULT_TYPES];
  const typesRaw = raw[`${CFG}.types`];
  if (typesRaw) {
    try {
      const parsed = JSON.parse(typesRaw);
      if (Array.isArray(parsed)) {
        const filtered = parsed.filter((t): t is AllowedType => typeof t === 'string' && (ALLOWED_TYPES as readonly string[]).includes(t));
        if (filtered.length) types = filtered;
      }
    } catch { /* native: fall through to the default */ }
  }
  const capUsd = Math.min(num(raw[`${CFG}.max_cost_usd`], 1), num(raw[`${CFG}.max_total_cost_usd`], 5));
  const walltimeMs = Math.min(num(raw[`${CFG}.max_walltime_min`], 20), num(raw[`${CFG}.max_total_walltime_min`], 30)) * 60_000;
  const [model, maxTokens, promptAppendix, junkFilter] = await Promise.all([getFactsExtractionModel(db), getFactsExtractionMaxTokens(db),
    getFactsExtractionPromptAppendix(db), isJunkFilterEnabled(db)]);
  let embedding: CfbSettings['embedding'] = { model: null, dims: null, invocation: null };
  try {
    const { getEmbeddingModel, getEmbeddingDimensions } = await import('../ai/gateway.ts');
    const { resolveRecipe } = await import('../ai/model-resolver.ts');
    const model = getEmbeddingModel(); const { parsed, recipe } = resolveRecipe(model);
    // The exact provider identity the gateway names the attempt with (`<recipe>:<model>`).
    embedding = { model, dims: getEmbeddingDimensions(), invocation: `${recipe.id}:${parsed.modelId}` };
  } catch { /* gateway not configured in this process: no embedding is admitted */ }
  return { types, concreteTypes: pageTypesForAllowed(types), capUsd, walltimeMs, raw, policy: { model, maxTokens, promptAppendix, junkFilter }, embedding };
}

type PageClass =
  | { kind: 'done' | 'too_large' | 'no_match' | 'declined' | 'withheld' | 'withheld_fence' | 'unmigrated_sidecar' | 'unmigrated_fallback' }
  | { kind: 'non_extractable'; reason: string; token: string }
  | { kind: 'segments'; segments: ConversationSegment[]; token: string };
const WORK = new Set(['segments', 'non_extractable', 'unmigrated_sidecar', 'unmigrated_fallback']);
interface ClassifyCtx { rooted: boolean; fallback: boolean; outcomes: Map<string, string[]>; }
/**
 * What this page needs NOW, mirroring the native processPage decisions on the
 * REBUILT world-only body (shared by plan, gate and verifier; read-only).
 */
function classifyPage(page: Page, ctx: ClassifyCtx): PageClass {
  if (isPrivatePage(page.frontmatter)) return { kind: 'withheld' };
  const sidecar = typeof page.frontmatter?.raw_transcript === 'string' && page.frontmatter.raw_transcript.trim().length > 0;
  if (sidecar && ctx.rooted) return { kind: 'unmigrated_sidecar' };
  const body = readSummaryBody(page);
  const token = snapshotVersionToken(page, body);
  const sessions = ctx.outcomes.get(page.slug) ?? [];
  if (sessions.includes(outcomeSession(TERMINAL_AUDIT_SOURCE, page.slug, token))
    || sessions.includes(outcomeSession(NON_EXTRACTABLE_AUDIT_SOURCE, page.slug, token))) return { kind: 'done' };
  if (Buffer.byteLength(page.compiled_truth ?? '', 'utf8') + Buffer.byteLength(page.timeline ?? '', 'utf8') > MAX_PAGE_BODY_BYTES) return { kind: 'too_large' };
  const safe = providerSafeText(body);
  if (safe === null) return { kind: 'withheld_fence' };
  const parsed = parseConversation(safe, { page });
  let messages = parsed.messages;
  const folds = (parsed.unrecognized_headings ?? []).filter(isSpeakerShapedHeadingLabel);
  const declined = folds.length > 0 && new Set(messages.map(m => m.speaker)).size < 2;
  if (declined) messages = [];
  if (!messages.length && parsed.phase === 'no_match' && ctx.fallback) return { kind: 'unmigrated_fallback' };
  const segments = splitIntoSegments(messages);
  if (segments.length) return { kind: 'segments', segments, token };
  if (parsed.phase === 'no_match') return { kind: 'no_match' };
  if (declined) return { kind: 'declined' };
  return { kind: 'non_extractable', token, reason: messages.length === 0 ? 'no conversation messages found' : 'fewer than two eligible messages' };
}
async function classifyCtx(db: BrainEngine, sourceId: string, slugs: string[]): Promise<ClassifyCtx> {
  const [source] = await db.executeRaw<{ local_path: string | null }>('SELECT local_path FROM sources WHERE id=$1', [sourceId]);
  const rooted = !!source?.local_path || !!(await db.getConfig('sync.repo_path'));
  const fallback = (await db.getConfig('conversation_parser.llm_fallback_enabled')) === 'true';
  const rows = slugs.length ? await db.executeRaw<{ slug: string; source_session: string | null }>(`SELECT source_markdown_slug AS slug,source_session
    FROM facts WHERE source_id=$1 AND source_markdown_slug=ANY($2::text[]) AND source=ANY($3::text[])`,
  [sourceId, slugs, [TERMINAL_AUDIT_SOURCE, NON_EXTRACTABLE_AUDIT_SOURCE]]) : [];
  const outcomes = new Map<string, string[]>();
  for (const r of rows) if (r.source_session) outcomes.set(r.slug, [...(outcomes.get(r.slug) ?? []), r.source_session]);
  return { rooted, fallback, outcomes };
}
/** Every page of the configured types in the bound source, classified; `work` lists the first `limit` pages needing work. */
export async function measureCfbWindow(db: BrainEngine, sourceId: string, settings: Pick<CfbSettings, 'concreteTypes'>, limit = CFB_PAGE_LIMIT) {
  const counts: Record<string, number> = {}; const work: Array<{ page: Page; c: PageClass }> = [];
  let candidates = 0; let truncated = false; let workCount = 0;
  outer: for (const type of settings.concreteTypes) {
    for (let after = ''; ;) {
      // Keyset on slug within the bound source (a deletion between batches cannot shift a page past the cursor).
      const slugs = await db.executeRaw<{ slug: string }>(`SELECT slug FROM pages WHERE source_id=$1 AND type=$2 AND deleted_at IS NULL
        AND slug>$3 ORDER BY slug LIMIT $4`, [sourceId, type, after, BATCH]);
      const batch: Page[] = [];
      for (const r of slugs) { const p = await db.getPage(r.slug, { sourceId }); if (p) batch.push(p); }
      if (slugs.length) after = slugs[slugs.length - 1].slug;
      const ctx = await classifyCtx(db, sourceId, batch.map(p => p.slug));
      for (const page of batch) {
        const c = classifyPage(page, ctx);
        counts[c.kind] = (counts[c.kind] ?? 0) + 1;
        if (c.kind === 'done') continue;
        if (++candidates > CFB_WINDOW_LIMIT) { truncated = true; break outer; }
        if (WORK.has(c.kind)) { workCount++; if (work.length < limit) work.push({ page, c }); }
      }
      if (slugs.length < BATCH) break;
    }
  }
  return { window: { candidates, counts, work: workCount, truncated } satisfies CfbWindow, work };
}

const segmentText = (page: Pick<Page, 'title' | 'slug'>, seg: ConversationSegment) => renderSegmentForExtraction(page.title || page.slug, seg);
const sessionOf = (slug: string) => `${PER_SEGMENT_SOURCE_PREFIX}:${slug}`;
/** The provider request the native extractor builds for this segment under the frozen policy (bytes for pricing). */
const turnOf = (text: string, slug: string) => ({ turnText: text, sessionId: sessionOf(slug), source: PER_SEGMENT_SOURCE_PREFIX,
  maxFactsPerTurn: CFB_FACTS_PER_SEGMENT });
/** The provider request the native extractor builds for this segment under the frozen policy: bytes, digest and its two output caps. */
function requestBytes(policy: CfbSettings['policy'], text: string, slug: string): { bytes: number; digest: string; caps: [number, number] } | null {
  const d = describeFactsExtractionRequest(turnOf(text, slug), policy);
  if (d.disposition !== 'provider') return null;
  return { bytes: Buffer.byteLength(d.system) + Buffer.byteLength(d.malformedReminder) + Buffer.byteLength(d.userContent), digest: digest(d),
    caps: [d.maxTokens, d.truncationRetryMaxTokens] };
}
/** Upper bound for one segment: the call and both native retries at the request's own caps, plus one embedding per admitted fact. */
function segmentEstimate(policy: CfbSettings['policy'], bytes: number, caps: [number, number], overrides: Parameters<typeof costForUsage>[4],
  embedModel: string | null): number | null {
  const first = costForUsage(policy.model, bytes, caps[0], 'chat', overrides);
  const retry = costForUsage(policy.model, bytes, Math.max(...caps), 'chat', overrides);
  if (first === null || retry === null) return null;
  const embed = embedModel ? costForUsage(embedModel, EMBED_INPUT_TOKENS, 0, 'embed', overrides) ?? 0 : 0;
  return first + 2 * retry + CFB_FACTS_PER_SEGMENT * embed;
}
export interface CfbAttemptLedger { chat: number; embed: number; unknownUsage: boolean; }
/**
 * Per-attempt admission for one segment (D4 discipline): under the guard the
 * gateway sends every SDK request with `maxRetries: 0`; at most
 * CFB_CHAT_ATTEMPTS chat and CFB_FACTS_PER_SEGMENT embedding attempts, each
 * priced for its own model and caps, all within the settled estimate. An
 * unpriced embedding is refused (the native extractor keeps the fact with a
 * NULL embedding, as on a gateway outage); anything else outside is refused
 * before it is made.
 */
/** The frozen request a guard admits: its chat model, exactly its output caps, and the embedding provider identity (one text per send). */
export interface CfbFrozenCall { model: string; caps: readonly number[]; embeddingInvocation: string | null; }
export function cfbAttemptGuard(promptBytes: number, estimateUsd: number, overrides: Parameters<typeof costForUsage>[4],
  ledger: CfbAttemptLedger = { chat: 0, embed: 0, unknownUsage: false }, frozen?: CfbFrozenCall): AIInvocationGuard {
  let admitted = 0;
  return async call => {
    const isChat = call.kind === 'chat'; const isEmbed = call.kind === 'embedding';
    // Exactly the frozen request: its model, one of its two output caps, its embedding model. Anything else is refused, never re-priced.
    if (frozen && ((isChat && (call.model !== frozen.model || !frozen.caps.includes(call.maxOutputTokens ?? -1)))
      || (isEmbed && (frozen.embeddingInvocation === null || call.model !== frozen.embeddingInvocation)))) {
      throw new OperationError('budget_exhausted', 'This provider attempt is not the frozen request settled before the call.');
    }
    const cost = isChat ? costForUsage(call.model, promptBytes, call.maxOutputTokens ?? Number.POSITIVE_INFINITY, 'chat', overrides)
      : isEmbed ? costForUsage(call.model, EMBED_INPUT_TOKENS, 0, 'embed', overrides) : null;
    if (cost === null || !Number.isFinite(cost) || (isChat && ledger.chat >= CFB_CHAT_ATTEMPTS) || (isEmbed && ledger.embed >= CFB_FACTS_PER_SEGMENT)
      || admitted + cost > estimateUsd + 1e-12) {
      throw new OperationError('budget_exhausted', 'This provider attempt exceeds the attempt budget settled before the call.');
    }
    admitted += cost; if (isChat) ledger.chat++; else ledger.embed++;
    return { async settle(usage) { if (usage === null) ledger.unknownUsage = true; } };
  };
}

const attemptKey = (slug: string) => `gbrain-protected-cfb-attempt:${slug}`;
const attemptHash = (item: PlanItem, seg: PlanSegment) => digest({ token: item.versionToken, index: seg.index, text: seg.textDigest }).slice(0, 16);
async function unresolvedAttempts(tx: Pick<BrainEngine, 'executeRaw'>, sourceId: string, slug: string, hash: string): Promise<number> {
  const [row] = await tx.executeRaw<{ fail_count: number | string }>(`SELECT fail_count FROM extract_atoms_transcript_state
    WHERE source_id=$1 AND file_path=$2 AND content_hash=$3`, [sourceId, attemptKey(slug), hash]);
  return Number(row?.fail_count ?? 0);
}
async function adjustAttempts(tx: BrainEngine, sourceId: string, slug: string, hash: string, delta: 1 | -1): Promise<void> {
  const key = [sourceId, attemptKey(slug), hash];
  if (delta === 1) {
    await tx.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES($1,$2,$3,1,FALSE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET
        fail_count=extract_atoms_transcript_state.fail_count+1,updated_at=now()`, key);
    return;
  }
  await tx.executeRaw('UPDATE extract_atoms_transcript_state SET fail_count=fail_count-1,updated_at=now() WHERE source_id=$1 AND file_path=$2 AND content_hash=$3', key);
  await tx.executeRaw('DELETE FROM extract_atoms_transcript_state WHERE source_id=$1 AND file_path=$2 AND content_hash=$3 AND fail_count<=0', key);
}
const settleSpend = (tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, usd: number, model: string) => usd === 0 ? Promise.resolve()
  : recordSpend(tx, { clientId: b.clientId, tokenName: null, operation: PHASE, spendCents: Math.round(usd * 1_000_000) / 10_000, model });

/** JSON-exact frozen row of one extracted fact (the native per-segment row, before row numbering). */
function freezeFact(f: ExtractedFact, slug: string, seg: PlanSegment): Omit<FrozenConversationFact, 'row_num'> {
  const start = seg.startIso && !seg.startIso.startsWith('1970-') ? new Date(seg.startIso) : null;
  return { fact: f.fact, kind: f.kind ?? 'fact', entity_slug: f.entity_slug ?? null,
    context: f.context ?? `from ${slug} segment ${seg.startIso}..${seg.endIso}`,
    valid_from: start && Number.isFinite(start.valueOf()) ? start.toISOString() : null, source: PER_SEGMENT_SOURCE_PREFIX,
    source_session: sessionOf(slug), confidence: f.confidence ?? 1, notability: f.notability ?? 'medium',
    embedding: f.embedding ? Array.from(f.embedding) : null, claim_metric: f.claim_metric ?? null, claim_value: f.claim_value ?? null,
    claim_unit: f.claim_unit ?? null, claim_period: f.claim_period ?? null };
}
/** The exact native intent of one planned page, rebuilt from the frozen plan and segment records (adapter and verifier). */
export function buildCfbIntent(b: Readonly<WorkerExecutionBinding>, item: PlanItem, records: SegRecord[]): ConversationFactsIntent {
  const facts: FrozenConversationFact[] = records.flatMap(r => r.facts).map((f, row_num) => ({ ...f, row_num }));
  const complete = item.work === 'segments';
  const audit: FrozenConversationFact = { fact: complete ? 'EXTRACTION_COMPLETE' : 'EXTRACTION_NOT_APPLICABLE', kind: 'fact', entity_slug: null,
    context: complete ? null : `scanned, not extractable: ${item.reason}`, valid_from: null,
    source: complete ? TERMINAL_AUDIT_SOURCE : NON_EXTRACTABLE_AUDIT_SOURCE,
    source_session: outcomeSession(complete ? TERMINAL_AUDIT_SOURCE : NON_EXTRACTABLE_AUDIT_SOURCE, item.slug, item.versionToken),
    confidence: 1, notability: 'low', embedding: null, claim_metric: null, claim_value: null, claim_unit: null, claim_period: null,
    row_num: facts.length };
  return { kind: 'conversation_facts_v1', version: 1, job: { jobId: b.jobId, requestId: b.requestId, ordinal: item.ordinal },
    client_id: b.clientId, source_id: b.sourceId, source_incarnation: b.sourceIncarnation, slug: item.slug, page_id: item.pageId,
    expected_revision: item.revision, version_token: item.versionToken, outcome: complete ? 'complete' : 'non_extractable', facts, audit };
}
/**
 * The intent of plan ordinal `ordinal` rebuilt from the job's frozen plan and
 * segment records, or null when they do not (yet) make a publishable page.
 * The publication preparer re-binds every request to this (exact digest).
 */
export async function rebuildCfbIntent(db: BrainEngine, b: Readonly<WorkerExecutionBinding>, ordinal: number): Promise<ConversationFactsIntent | null> {
  const header = jobHeader(PHASE, b);
  const plan = await readPhaseArtifact<CfbPlan>(db, b.jobId, artifactFile(PHASE, PLAN));
  if (!plan) return null;
  assertHeader(plan, header);
  const item = plan.items[ordinal];
  if (!item || item.ordinal !== ordinal) return null;
  const records: SegRecord[] = [];
  for (const seg of item.segments) {
    const r = await readPhaseArtifact<SegRecord>(db, b.jobId, segFile(item.ordinal, seg.index));
    if (!r || r.state !== 'extracted') return null;
    assertHeader(r, { ...header, ordinal: item.ordinal, index: seg.index, slug: item.slug });
    records.push(r);
  }
  return buildCfbIntent(b, item, records);
}
type ReceiptState = 'committed' | 'pending' | 'failed' | 'absent';
const TERMINAL = new Set(['committed', 'failed', 'conflict', 'cancelled']);
/** committed only when the native receipt is exactly this frozen intent (digest match). */
export function cfbReceiptState(row: NativeReceipt | null, b: Readonly<WorkerExecutionBinding>, intent: ConversationFactsIntent): ReceiptState {
  if (!row) return 'absent';
  if (row.operation !== 'extract_facts' || row.source_id !== b.sourceId || row.source_incarnation !== b.sourceIncarnation
    || row.slug !== intent.slug || row.digest !== conversationFactsIntentDigest(intent)) throw new PhaseIntegrityError();
  if (row.state === 'committed') return 'committed';
  return TERMINAL.has(row.state) ? 'failed' : 'pending';
}

async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>): Promise<void> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
}
async function refreshGateway(raw: BrainEngine): Promise<void> {
  const { refreshGatewayEnvFromFilePlane, reconfigureGatewayWithEngine } = await import('../ai/gateway.ts');
  refreshGatewayEnvFromFilePlane();
  await reconfigureGatewayWithEngine(raw);
}
/** Native op_checkpoints entry (REPLACE semantics, this page's entry swapped), in the caller's fenced transaction. */
async function writeCheckpoint(tx: BrainEngine, sourceId: string, slug: string, endIso: string): Promise<void> {
  const key = { op: CHECKPOINT_OP, fingerprint: extractConversationFactsFingerprint({ sourceId }) };
  const [row] = await tx.executeRaw<{ keys: unknown }>(`SELECT CASE WHEN jsonb_typeof(completed_keys)='array' THEN completed_keys ELSE '[]'::jsonb END AS keys
    FROM op_checkpoints WHERE op=$1 AND fingerprint=$2 FOR UPDATE`, [key.op, key.fingerprint]);
  const prior = Array.isArray(row?.keys) ? row.keys.filter((k): k is string => typeof k === 'string') : [];
  const kept = prior.filter(e => { const d = decodeCheckpointEntry(e); return !d || d.sourceId !== sourceId || d.slug !== slug; });
  await tx.executeRaw(`INSERT INTO op_checkpoints (op,fingerprint,completed_keys,updated_at) VALUES ($1,$2,$3::text::jsonb,now())
    ON CONFLICT (op,fingerprint) DO UPDATE SET completed_keys=EXCLUDED.completed_keys,updated_at=now()`,
  [key.op, key.fingerprint, JSON.stringify([...kept, encodeCheckpointEntry(sourceId, slug, endIso)].sort())]);
}
async function checkpointHolds(db: BrainEngine, sourceId: string, slug: string, endIso: string): Promise<boolean> {
  const [row] = await db.executeRaw<{ keys: unknown }>(`SELECT CASE WHEN jsonb_typeof(completed_keys)='array' THEN completed_keys ELSE '[]'::jsonb END AS keys
    FROM op_checkpoints WHERE op=$1 AND fingerprint=$2`, [CHECKPOINT_OP, extractConversationFactsFingerprint({ sourceId })]);
  const keys = Array.isArray(row?.keys) ? row.keys : [];
  return keys.some(e => { const d = typeof e === 'string' ? decodeCheckpointEntry(e) : null; return !!d && d.sourceId === sourceId && d.slug === slug && Date.parse(d.endIso) >= Date.parse(endIso); });
}

export async function runProtectedConversationFactsBackfill(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  guard: PhaseFence, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const header = jobHeader(PHASE, b);
  const counts = { planned: 0, published: 0, failedPublications: 0, segments: 0, recordedSegments: 0, facts: 0, providerFailures: 0,
    budgetExhausted: false, deadlineHit: false, spendUsd: 0 };
  let measured: CfbOutcome['measured'] = { key: CONVERSATION_FACTS_BACKFILL_GATE.key, value: null };
  const outcomeOf = (disposition: CfbOutcome['disposition']): CfbOutcome => ({ ...phaseHeader(PHASE, b), disposition, measured, ...counts });
  const finish = async (disposition: CfbOutcome['disposition'], rollup = false): Promise<PhaseRunResult> => {
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      if (rollup) await upsertExtractRollup(tx, { kind: 'facts.conversation', source_id: b.sourceId, cost_delta: counts.spendUsd,
        ...classifyRunStop({ budget_exhausted: counts.budgetExhausted, deadline_hit: counts.deadlineHit, error: counts.providerFailures > 0 || counts.failedPublications > 0 }) });
      await writePhaseArtifact(tx, b.jobId, outcomeFile(PHASE, b.generation), outcomeOf(disposition));
    });
    return { state: 'ran', disposition };
  };
  // Measured gates at the permit-checked point: the enable key, then the facts kill switch.
  const gate = await raw.transaction(async tx => {
    await guard.fence(tx, phase);
    measured = { key: CONVERSATION_FACTS_BACKFILL_GATE.key, value: (await tx.getConfig(CONVERSATION_FACTS_BACKFILL_GATE.key)) ?? null };
    if (!CONVERSATION_FACTS_BACKFILL_GATE.enabled(measured.value)) {
      await writePhaseArtifact(tx, b.jobId, outcomeFile(PHASE, b.generation), outcomeOf('disabled'));
      return 'disabled' as const;
    }
    return await isFactsExtractionEnabled(tx) ? 'enabled' as const : 'extraction_disabled' as const;
  });
  if (gate === 'disabled') return { state: 'ran', disposition: 'disabled' };
  if (gate === 'extraction_disabled') return finish('extraction_disabled');

  let plan = await readPhaseArtifact<CfbPlan>(raw, b.jobId, artifactFile(PHASE, PLAN));
  if (plan) assertHeader(plan, header);
  else {
    const settings = await resolveCfbSettings(raw);
    const { window, work } = await measureCfbWindow(raw, b.sourceId, settings);
    measured = { ...measured, window };
    if (!window.truncated && window.work === 0) return finish('no_eligible', true); // native: the rollup fires on no-op runs too
    await refreshGateway(raw);
    if (!isAvailable('chat', settings.policy.model)) return finish('provider_unavailable');
    // Facts must not publish with NULL embeddings while an embedding provider is serving: freeze its identity or refuse.
    if (isAvailable('embedding') && (!settings.embedding.invocation || !settings.embedding.dims)) return finish('provider_unavailable');
    if (costForUsage(settings.policy.model, 1, 1, 'chat', await loadPricingOverrides(raw)) === null) return finish('provider_unpriced');
    try { await assertFactsEmbeddingDimMatchesConfig(raw); } catch { return finish('embedding_dimension_mismatch'); }
    const items: PlanItem[] = [];
    for (const { page, c } of work) {
      if (c.kind !== 'segments' && c.kind !== 'non_extractable') continue; // unmigrated work stays backlog, never planned
      const snapshot = await raw.readPageSnapshot(page.slug, { sourceId: b.sourceId });
      if (!snapshot || snapshot.page.id !== page.id) continue;
      items.push({ ordinal: items.length, slug: page.slug, pageId: Number(page.id), revision: snapshot.revision, versionToken: c.token,
        work: c.kind, reason: c.kind === 'non_extractable' ? c.reason : null,
        segments: c.kind === 'segments' ? c.segments.map((s, index) => ({ index, startIso: s.startIso, endIso: s.endIso, textDigest: digest(segmentText(page, s)) })) : [] });
    }
    const [{ now }] = await raw.executeRaw<{ now: Date | string }>('SELECT clock_timestamp() AS now');
    const frozen: CfbPlan = { ...header, startedAt: new Date(now).toISOString(), settings,
      truncated: window.truncated || window.work > items.length, items };
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      await writePhaseArtifact(tx, b.jobId, artifactFile(PHASE, PLAN), frozen);
    });
    plan = frozen;
  }
  const s = plan.settings;
  counts.planned = plan.items.length;
  counts.segments = plan.items.reduce((n, i) => n + i.segments.length, 0);
  const overrides = await loadPricingOverrides(raw);
  let committed = 0;
  for (const item of plan.items) for (const seg of item.segments) {
    const done = await readPhaseArtifact<SegRecord>(raw, b.jobId, segFile(item.ordinal, seg.index));
    committed += done ? done.spendUsd : (await readPhaseArtifact<SegAttempt>(raw, b.jobId, attemptFile(item.ordinal, seg.index)))?.estimateUsd ?? 0;
  }
  const remaining = s.capUsd - committed;
  const tracker = remaining > 0 ? new BudgetTracker({ maxCostUsd: remaining, label: `conversation_facts_backfill:${b.sourceId}`, pricingOverrides: overrides }) : null;
  if (!tracker) counts.budgetExhausted = true;
  const halt = createGlobalLlmHaltTracker();
  const stopAt = Math.min(Date.parse(plan.startedAt) + s.walltimeMs, b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS);
  let providerReady = false; let halted = false; let switchedOff: 'disabled' | 'extraction_disabled' | null = null; let pending = false; let unsettled = 0;
  let auth: Awaited<ReturnType<typeof nativeWorkerAuth>> | undefined;
  const recordSeg = (item: PlanItem, value: SegRecord, attempt: { estimateUsd: number; resolved: boolean; hash: string } | null) => raw.transaction(async tx => {
    await guard.fence(tx, phase);
    await writePhaseArtifact(tx, b.jobId, segFile(item.ordinal, value.index), value);
    if (attempt) {
      await settleSpend(tx, b, value.spendUsd - attempt.estimateUsd, s.policy.model);
      if (attempt.resolved) await adjustAttempts(tx, b.sourceId, item.slug, attempt.hash, -1);
    }
    return value;
  });
  const recordPage = (value: PageRecord, endIso: string | null) => raw.transaction(async tx => {
    await guard.fence(tx, phase);
    if (value.state === 'published' && endIso) await writeCheckpoint(tx, b.sourceId, value.slug, endIso);
    await writePhaseArtifact(tx, b.jobId, pageFile(value.ordinal), value);
    return value;
  });
  /** The page now, classified (fenced read inside the caller's transaction). */
  const current = async (tx: BrainEngine, item: PlanItem) => {
    const snap = await tx.readPageSnapshot(item.slug, { sourceId: b.sourceId });
    if (!snap || snap.page.id !== item.pageId || snap.revision !== item.revision) return { kind: 'superseded' as const };
    const c = classifyPage(snap.page, await classifyCtx(tx, b.sourceId, [item.slug]));
    if (c.kind === 'withheld' || c.kind === 'withheld_fence') return { kind: 'withheld' as const };
    if (c.kind !== item.work || c.token !== item.versionToken) return { kind: 'superseded' as const };
    return { kind: 'ok' as const, page: snap.page, c };
  };
  pages: for (const item of plan.items) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const pageHeader = { ...header, ordinal: item.ordinal, slug: item.slug };
    let page = await readPhaseArtifact<PageRecord>(raw, b.jobId, pageFile(item.ordinal));
    if (page) { assertHeader(page, pageHeader); if (page.state === 'published') counts.published++; else unsettled++; continue; }
    const records: SegRecord[] = [];
    for (const seg of item.segments) {
      const segHeader = { ...header, ordinal: item.ordinal, index: seg.index, slug: item.slug };
      const base: SegRecord = { ...segHeader, state: 'superseded', facts: [], spendUsd: 0 };
      let done = await readPhaseArtifact<SegRecord>(raw, b.jobId, segFile(item.ordinal, seg.index));
      if (done) assertHeader(done, segHeader);
      else {
        const hash = attemptHash(item, seg);
        const marker = await readPhaseArtifact<SegAttempt>(raw, b.jobId, attemptFile(item.ordinal, seg.index));
        if (marker) {
          // A call began in an earlier claim and its result was never frozen: ambiguous, never repeated in this job.
          assertHeader(marker, segHeader);
          phase = await prepareWorkerExecutionPhase(raw, permit);
          done = await recordSeg(item, { ...base, state: 'ambiguous_attempt', spendUsd: marker.estimateUsd }, { estimateUsd: marker.estimateUsd, resolved: false, hash });
        } else {
          if (halted || switchedOff || !tracker || counts.budgetExhausted) break;
          if (Date.now() >= stopAt) { counts.deadlineHit = true; break; }
          if (!providerReady) { await refreshGateway(raw); providerReady = true; }
          phase = await prepareWorkerExecutionPhase(raw, permit);
          await guard.heartbeat();
          const embedModel = s.embedding.invocation;
          const g = await raw.transaction(async tx => {
            await guard.fence(tx, phase);
            // The switches are re-read at every paid-call admission point, not once per claim.
            if (!CONVERSATION_FACTS_BACKFILL_GATE.enabled((await tx.getConfig(CONVERSATION_FACTS_BACKFILL_GATE.key)) ?? null)) return { kind: 'disabled' as const };
            if (!(await isFactsExtractionEnabled(tx))) return { kind: 'extraction_disabled' as const };
            const now = await current(tx, item);
            if (now.kind !== 'ok') return now;
            const segment = now.c.kind === 'segments' ? now.c.segments[seg.index] : undefined;
            const text = segment ? segmentText(now.page, segment) : null;
            if (!segment || !text || digest(text) !== seg.textDigest) return { kind: 'superseded' as const };
            const fresh = await resolveCfbSettings(tx);
            if (policyDigest(fresh) !== policyDigest(s)) return { kind: 'settings_changed' as const };
            try { await assertFactsEmbeddingDimMatchesConfig(tx); } catch { return { kind: 'settings_changed' as const }; }
            const req = requestBytes(s.policy, text, item.slug);
            if (!req) return { kind: 'skipped_turn' as const };
            const estimateUsd = segmentEstimate(s.policy, req.bytes, req.caps, overrides, embedModel);
            if (estimateUsd === null || committed + estimateUsd > s.capUsd) return { kind: 'budget' as const };
            if (await unresolvedAttempts(tx, b.sourceId, item.slug, hash) >= MAX_CFB_UNRESOLVED_ATTEMPTS) return { kind: 'attempt_bound' as const };
            await writePhaseArtifact(tx, b.jobId, attemptFile(item.ordinal, seg.index), { ...segHeader, promptDigest: req.digest, estimateUsd } satisfies SegAttempt);
            await adjustAttempts(tx, b.sourceId, item.slug, hash, 1);
            await settleSpend(tx, b, estimateUsd, s.policy.model);
            return { kind: 'disclose' as const, text, bytes: req.bytes, requestDigest: req.digest, caps: req.caps, estimateUsd };
          });
          if (g.kind === 'disabled' || g.kind === 'extraction_disabled') { switchedOff = g.kind; break; }
          if (g.kind === 'budget') { counts.budgetExhausted = true; break; }
          if (g.kind === 'superseded' || g.kind === 'withheld' || g.kind === 'settings_changed' || g.kind === 'attempt_bound') {
            done = await recordSeg(item, { ...base, state: g.kind }, null);
          } else if (g.kind === 'skipped_turn') {
            done = await recordSeg(item, { ...base, state: 'extracted' }, null); // native: a skipped turn yields no facts
          } else {
            committed += g.estimateUsd;
            const before = tracker.totalSpent;
            const ledger: CfbAttemptLedger = { chat: 0, embed: 0, unknownUsage: false };
            let state: SegState; let facts: SegRecord['facts'] = [];
            try {
              // The live policy is re-read right before dispatch: a change after the marker is refused (no call), and
              // the extractor executes the FROZEN policy, refusing unless its request still has the disclosed digest.
              if (policyDigest(await resolveCfbSettings(raw)) !== policyDigest(s)) throw new FrozenFactsRequestError();
              const out = await withAIInvocationGuard(cfbAttemptGuard(g.bytes, g.estimateUsd, overrides, ledger,
                { model: s.policy.model, caps: g.caps, embeddingInvocation: s.embedding.invocation }), () => withBudgetTracker(tracker,
                () => extractFactsFromTurnWithOutcome({ ...turnOf(g.text, item.slug), engine: raw, abortSignal: signal,
                  frozenRequest: { policy: s.policy, digest: g.requestDigest,
                    embedding: s.embedding.model && s.embedding.dims ? { model: s.embedding.model, dimensions: s.embedding.dims } : null } })));
              if (out.ok) {
                halt.reset();
                const extracted = [...out.facts];
                await resolveExtractedEntitiesForSave(raw, b.sourceId, extracted);
                facts = extracted.map(f => freezeFact(f, item.slug, seg)); state = 'extracted';
              } else if (out.failureKind === 'budget_exhausted' || out.error instanceof BudgetExhausted || isAIInvocationPolicyError(out.error)) {
                counts.budgetExhausted = true; state = 'budget_deferred';
              } else if (out.reason === 'provider_error' || out.reason === 'chat_unavailable') {
                counts.providerFailures++; if (halt.observe(out.error) !== 'continue') halted = true; state = 'provider_failed';
              } else state = 'failed'; // native: a refused/truncated/malformed segment fails the page (retried next run)
            } catch (error) {
              if ((error as { name?: string })?.name === 'AbortError' && signal?.aborted) throw error; // marker stays: ambiguous on resume
              if (error instanceof FrozenFactsRequestError) state = 'settings_changed'; // refused before any dispatch
              else if (error instanceof BudgetExhausted || isAIInvocationPolicyError(error)) { counts.budgetExhausted = true; state = 'budget_deferred'; }
              else { counts.providerFailures++; if (halt.observe(error) !== 'continue') halted = true; state = 'provider_failed'; }
            }
            // Resolution only with measured usage on every request made; otherwise the estimate stays charged and the attempt unresolved.
            const unknown = ledger.unknownUsage;
            const actual = unknown ? Math.max(g.estimateUsd, tracker.totalSpent - before) : Math.max(0, tracker.totalSpent - before);
            done = await recordSeg(item, { ...base, state, facts, spendUsd: actual }, { estimateUsd: g.estimateUsd, resolved: !unknown, hash });
            committed += actual - g.estimateUsd;
            await Bun.sleep(DEFAULT_INTER_CALL_SLEEP_MS);
          }
        }
      }
      await guard.heartbeat();
      counts.recordedSegments++;
      records.push(done);
      if (done.state !== 'extracted') break;
    }
    if (records.length !== item.segments.length || records.some(r => r.state !== 'extracted')) {
      const stale = records.find(r => r.state === 'superseded' || r.state === 'withheld');
      if (stale) page = await recordPage({ ...pageHeader, state: stale.state as PageState, publicationRequestId: requestIdOf(b, item), intentDigest: null, facts: 0, endIso: null }, null);
      unsettled++;
      if (switchedOff || halted) break pages;
      continue;
    }
    // Publication: ONE native request for the page, immediately after a fenced re-check of its disclosure conditions.
    const intent = buildCfbIntent(b, item, records);
    const requestId = requestIdOf(b, item);
    const endIso = item.segments.length ? item.segments[item.segments.length - 1].endIso : null;
    phase = await prepareWorkerExecutionPhase(raw, permit);
    await guard.heartbeat();
    let state = cfbReceiptState(await nativeReceipt(raw, b, requestId), b, intent);
    if (state === 'absent') {
      const ok = await raw.transaction(async tx => {
        await guard.fence(tx, phase);
        if (!CONVERSATION_FACTS_BACKFILL_GATE.enabled((await tx.getConfig(CONVERSATION_FACTS_BACKFILL_GATE.key)) ?? null)) return 'disabled' as const;
        if (!(await isFactsExtractionEnabled(tx))) return 'extraction_disabled' as const;
        return (await current(tx, item)).kind;
      });
      if (ok === 'disabled' || ok === 'extraction_disabled') { switchedOff = ok; unsettled++; break; }
      if (ok !== 'ok') {
        await recordPage({ ...pageHeader, state: ok, publicationRequestId: requestId, intentDigest: null, facts: 0, endIso: null }, null);
        unsettled++; continue;
      }
      auth ??= await nativeWorkerAuth(raw, deps, b);
      try { await admitConversationFacts(raw, auth, requestId, intent, deps.config); }
      catch (error) { if (!(error instanceof OperationError)) throw error; }
      state = cfbReceiptState(await nativeReceipt(raw, b, requestId), b, intent);
      if (state === 'absent') state = 'failed'; // refused before admission (grant, policy, visibility)
    }
    if (state === 'pending') { pending = true; continue; }
    await recordPage({ ...pageHeader, state: state === 'committed' ? 'published' : 'publication_failed', publicationRequestId: requestId,
      intentDigest: conversationFactsIntentDigest(intent), facts: intent.facts.length, endIso }, state === 'committed' ? endIso : null);
    if (state === 'committed') { counts.published++; counts.facts += intent.facts.length; } else { counts.failedPublications++; unsettled++; }
  }
  counts.spendUsd = committed;
  if (pending) return { state: 'parked', reason: 'native_receipts_pending' };
  if (switchedOff) {
    measured = { key: CONVERSATION_FACTS_BACKFILL_GATE.key, value: (await raw.getConfig(CONVERSATION_FACTS_BACKFILL_GATE.key)) ?? null };
    return finish(switchedOff === 'disabled' && !CONVERSATION_FACTS_BACKFILL_GATE.enabled(measured.value) ? 'disabled' : 'backlog', true);
  }
  return finish(unsettled === 0 && !plan.truncated ? 'complete' : 'backlog', true);
}

/**
 * Read-only completion proof. `disabled` holds only while the key still reads
 * disabled; `no_eligible` only while a fresh window measurement still finds no
 * work. `complete` re-proves every planned page: its published record, the
 * committed native receipt whose digest equals the intent REBUILT from the
 * frozen plan and segment records, and the native checkpoint entry; then the
 * window is re-measured in this transaction and must show no work. A pending
 * receipt parks; a contradicted record is an integrity failure.
 */
export async function verifyProtectedConversationFactsBackfill(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const header = jobHeader(PHASE, b);
  const plan = await readPhaseArtifact<CfbPlan>(tx, b.jobId, artifactFile(PHASE, PLAN));
  if (plan) assertHeader(plan, header);
  const published: Array<{ item: PlanItem; rec: PageRecord; intent: ConversationFactsIntent }> = [];
  for (const item of plan?.items ?? []) {
    const rec = await readPhaseArtifact<PageRecord>(tx, b.jobId, pageFile(item.ordinal));
    if (rec) assertHeader(rec, { ...header, ordinal: item.ordinal, slug: item.slug });
    const records: SegRecord[] = [];
    for (const seg of item.segments) {
      const r = await readPhaseArtifact<SegRecord>(tx, b.jobId, segFile(item.ordinal, seg.index));
      if (!r) break;
      assertHeader(r, { ...header, ordinal: item.ordinal, index: seg.index, slug: item.slug });
      records.push(r);
    }
    const intent = records.length === item.segments.length && records.every(r => r.state === 'extracted') ? buildCfbIntent(b, item, records) : null;
    const receipt = await nativeReceipt(tx, b, requestIdOf(b, item));
    if (intent && cfbReceiptState(receipt, b, intent) === 'pending') throw new WorkerTaskParkedError('native_receipts_pending');
    if (!intent && receipt) throw new PhaseIntegrityError(); // a request without its frozen records
    if (rec?.state === 'published') {
      if (!intent || rec.publicationRequestId !== requestIdOf(b, item) || rec.intentDigest !== conversationFactsIntentDigest(intent)) throw new PhaseIntegrityError();
      published.push({ item, rec, intent });
    }
  }
  const outcome = await readPhaseArtifact<CfbOutcome>(tx, b.jobId, outcomeFile(PHASE, b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader(PHASE, b));
  if (outcome.measured?.key !== CONVERSATION_FACTS_BACKFILL_GATE.key) throw new PhaseIntegrityError();
  if (outcome.disposition === 'disabled') {
    if (CONVERSATION_FACTS_BACKFILL_GATE.enabled(outcome.measured.value)) throw new PhaseIntegrityError();
    return !CONVERSATION_FACTS_BACKFILL_GATE.enabled((await tx.getConfig(CONVERSATION_FACTS_BACKFILL_GATE.key)) ?? null);
  }
  if (outcome.disposition !== 'complete' && outcome.disposition !== 'no_eligible') return false;
  if (!CONVERSATION_FACTS_BACKFILL_GATE.enabled((await tx.getConfig(CONVERSATION_FACTS_BACKFILL_GATE.key)) ?? null)) return false;
  if (outcome.disposition === 'complete') {
    if (!plan || plan.truncated || published.length !== plan.items.length) return false;
    for (const { item, rec, intent } of published) {
      const row = await nativeReceipt(tx, b, rec.publicationRequestId);
      if (cfbReceiptState(row, b, intent) !== 'committed') return false;
      const out = row!.outcome ?? {};
      if (out.version_token !== item.versionToken || out.facts_inserted !== intent.facts.length) throw new PhaseIntegrityError();
      if (rec.endIso && !await checkpointHolds(tx, b.sourceId, item.slug, rec.endIso)) return false;
    }
  }
  // The remaining window under the CURRENT settings (a widened `types` key is unfinished work too).
  const { window } = await measureCfbWindow(tx, b.sourceId, await resolveCfbSettings(tx), 0);
  return !window.truncated && window.work === 0;
}

/**
 * Protected `grade_takes` phase adapter (Track D4b): judge verdicts for the
 * bound source's old unresolved takes, written to `take_grade_cache` ONLY.
 *
 * OWNER POLICY (verdicts only): no take is ever resolved. Every cache row is
 * written `applied=false`. The legacy auto-resolve key
 * (`cycle.grade_takes.auto_resolve.enabled`) is dead natively (the cycle passes
 * no `autoResolve` and nothing reads the key); the adapter does not read it
 * either and records it as not consulted. The ensemble path is never used.
 *
 * Scope (owner decisions): the bound source only; only `holder='world'` takes
 * (the only take holder visible by default to remote principals) on live,
 * non-private pages, whose index row is CANONICAL (a row of the page's
 * Markdown takes fence agrees on row_num, claim, kind and holder).
 *
 * Window: eligible = active, unresolved, canonical, since_date at least
 * `GRADE_MIN_AGE_MONTHS` old at the transaction clock (legacy takeIsOldEnough).
 * Ordered by "no verdict yet for this prompt/judge" first, then since_date
 * oldest first, then id; the first `GRADE_TAKE_LIMIT` are the window. (Legacy
 * lists the 50 NEWEST takes by since_date — listTakes sorts DESC — and then
 * skips the young ones; with verdicts that never resolve, a fixed window would
 * also re-grade the same takes forever.)
 *
 * Evidence (provider text REBUILT, never stripped): candidate pages of the
 * bound source come from the chunk full-text index (no embedding call: that
 * would be a paid provider call outside the attempt discipline); each
 * candidate's text is D1's providerSafeText of its compiled_truth (prose, world
 * facts re-rendered, no takes fence); a page that cannot be rebuilt or is
 * private is dropped; candidates are re-scored on the REBUILT text, so a page
 * matched only by withheld text contributes nothing. The legacy formatter
 * (formatEvidenceBlock) renders the hits; the evidence signature is legacy.
 *
 * Per take, ONE fenced transaction immediately before the call: the take
 * re-proven eligible, cache miss at the current evidence signature, the
 * cross-job unresolved-attempt bound (ONE, keyed by take + prompt digest), the
 * insert-once attempt marker and the SETTLED estimate (prompt UTF-8 bytes as
 * tokens + the judge's 600-token cap). One guarded request per take.
 */
import type { BrainEngine, Take } from '../engine.ts';
import { digest } from '../persistence/digest.ts';
import { chat as gatewayChat, getChatModel, probeChatModel, withBudgetTracker } from '../ai/gateway.ts';
import { isAIInvocationPolicyError, withAIInvocationGuard } from '../ai/invocation-guard.ts';
import { createGlobalLlmHaltTracker } from '../ai/errors.ts';
import { normalizeModelId, splitProviderModelId } from '../model-id.ts';
import { BudgetExhausted, BudgetTracker, costForUsage, loadPricingOverrides } from '../budget/budget-tracker.ts';
import { parseTakesFence } from '../takes-fence.ts';
import { defaultJudge, EVIDENCE_SEARCH_LIMIT, evidenceSignature, formatEvidenceBlock, GRADE_TAKE_PROMPT,
  GRADE_TAKES_PROMPT_VERSION, takeIsOldEnough, type EvidenceHit, type JudgeVerdict } from '../cycle/grade-takes.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import { isPrivatePage, providerSafeText, type AtomsDeps } from './worker-phase-atoms.ts';
import { adjustAttempts, filePlaneBudget, liveSource, newLedger, refreshGateway, settledEstimate, settleSpend, slotAttemptGuard,
  SlotRefusedError, normalizedPrivateFilter, type AttemptSlot } from './worker-phase-attempts.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

/** Legacy defaults (runPhaseGradeTakes). */
export const GRADE_MIN_AGE_MONTHS = 6;
export const GRADE_TAKE_LIMIT = 50;
export const GRADE_MAX_OUTPUT_TOKENS = 600; // defaultJudge's cap
const BUDGET_KEY = 'cycle.grade_takes.budget_usd';
const BUDGET_DEFAULT = 3.0;
/** Candidate takes scanned per measurement; beyond it the phase is backlog (never verifies). */
export const GRADE_SCAN_LIMIT = 2000;
/** Candidate pages read per take before re-scoring on the rebuilt text. */
export const GRADE_EVIDENCE_CANDIDATES = 40;
/**
 * ONE unresolved attempt on a take's content (any job) blocks every later call for it until the take changes
 * (or the operator clears the counter). Keyed by take CONTENT, not by prompt, so the window can exclude blocked
 * takes without computing evidence; strictly more conservative than a per-prompt key.
 */
export const MAX_GRADE_UNRESOLVED_ATTEMPTS = 1;
/** Malformed (measured, resolved) answers on a take's content before it is bounded like an unresolved attempt. */
export const MAX_GRADE_MALFORMED_STRIKES = 2;
/** The dead legacy key: recorded as not consulted, never read. */
export const GRADE_AUTO_RESOLVE_KEY = 'cycle.grade_takes.auto_resolve.enabled';
export const GRADE_HOLDER = 'world';
const DEADLINE_MARGIN_MS = 60_000;

export interface GradeSettings { model: string; judgeModelId: string; promptVersion: string; budgetCap: number;
  maxTokens: number; minAgeMonths: number; takeLimit: number; }
interface WindowTake { takeId: number; pageId: number; pageSlug: string; rowNum: number; claim: string; kind: string;
  weight: number; sinceDate: string | null; }
/**
 * `takes` holds only takes that NEED a call: verdicts missing at the current evidence signature first (oldest
 * first), then never-graded takes (oldest first), at most takeLimit. Blocked takes are excluded and counted.
 * `evaluated` is false when the window filled before every graded take's evidence was measured.
 */
export interface GradeWindow { measuredAt: string; scanned: number; tooRecent: number; nonCanonical: number; eligible: number;
  blocked: number; settled: number; evaluated: boolean; truncated: boolean; takes: WindowTake[]; }
interface PlanItem extends WindowTake { ordinal: number; }
interface GradePlan extends Omit<PhaseHeader, 'generation'> { settings: GradeSettings; measuredAt: string; scanned: number;
  tooRecent: number; nonCanonical: number; eligible: number; blocked: number; settled: number; truncated: boolean; items: PlanItem[]; }
type ItemState = 'graded' | 'cached' | 'superseded' | 'ambiguous_attempt' | 'attempt_bound' | 'provider_failed' | 'malformed' | 'budget_deferred';
const SETTLED: ReadonlySet<ItemState> = new Set(['graded', 'cached']);
interface ItemRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; takeId: number; state: ItemState; evidenceSignature: string | null;
  verdict: JudgeVerdict['verdict'] | null; confidence: number | null; spendUsd: number;
}
interface AttemptRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; takeId: number; promptDigest: string; evidenceSignature: string; estimateUsd: number; contentKey: string;
}
export interface GradeOutcome extends PhaseHeader {
  disposition: 'complete' | 'no_eligible' | 'backlog' | 'provider_unavailable' | 'provider_unpriced';
  autoResolve: { key: string; consulted: false; applied: false };
  planned: number; recorded: number; verdicts: number; cacheHits: number; blocked: number; providerFailures: number; budgetExhausted: boolean;
  spendUsd: number;
}

const PLAN = 'plan';
const itemFile = (ordinal: number) => artifactFile('grade_takes', `item-${ordinal}`);
const attemptFile = (ordinal: number) => artifactFile('grade_takes', `attempt-${ordinal}`);
const ATTEMPT_PREFIX = 'gbrain-protected-grade-attempt:';
const STRIKE_PREFIX = 'gbrain-protected-grade-malformed:';
const attemptKey = (takeId: number) => `${ATTEMPT_PREFIX}${takeId}`;
const strikeKey = (takeId: number) => `${STRIKE_PREFIX}${takeId}`;
/** Insignificant whitespace (runs collapsed, ends trimmed): a cosmetic edit keeps the key, a real edit changes it. */
const normalizeText = (value: string | null) => value === null ? null : value.replace(/\s+/g, ' ').trim();
/**
 * The take's content as the judge sees it (plus prompt version and judge), whitespace-normalized: the key of the
 * attempt counter, the malformed strikes AND the verdict signature (an edited claim never inherits a verdict).
 */
export const takeContentKey = (t: WindowTake, s: GradeSettings) => digest({ v: 2, takeId: t.takeId, pageId: t.pageId, rowNum: t.rowNum,
  claim: normalizeText(t.claim), kind: normalizeText(t.kind), holder: GRADE_HOLDER, since: normalizeText(t.sinceDate), weight: t.weight,
  promptVersion: s.promptVersion, judge: s.judgeModelId }).slice(0, 16);
/** The verdict-cache signature: legacy evidenceSignature over the take's content key and its evidence. */
export const gradeSignature = (t: WindowTake, s: GradeSettings, evidence: string) =>
  evidenceSignature(`take:${takeContentKey(t, s)}\n${evidence}`, s.judgeModelId);
/** Unresolved attempts and malformed strikes per take, keyed `<file_path>|<content_hash>`. */
async function counterMap(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string): Promise<Map<string, number>> {
  const rows = await db.executeRaw<{ file_path: string; content_hash: string; fail_count: number | string }>(`SELECT file_path,content_hash,fail_count
    FROM extract_atoms_transcript_state WHERE source_id=$1 AND (starts_with(file_path,$2) OR starts_with(file_path,$3))`, [sourceId, ATTEMPT_PREFIX, STRIKE_PREFIX]);
  return new Map(rows.map(r => [`${r.file_path}|${r.content_hash}`, Number(r.fail_count)]));
}
const isBlocked = (counters: Map<string, number>, t: WindowTake, key: string) =>
  (counters.get(`${attemptKey(t.takeId)}|${key}`) ?? 0) >= MAX_GRADE_UNRESOLVED_ATTEMPTS
  || (counters.get(`${strikeKey(t.takeId)}|${key}`) ?? 0) >= MAX_GRADE_MALFORMED_STRIKES;
const iso = (value: Date | string) => new Date(value).toISOString();
const AUTO_RESOLVE = Object.freeze({ key: GRADE_AUTO_RESOLVE_KEY, consulted: false as const, applied: false as const });

function resolveSettings(deps: AtomsDeps): GradeSettings {
  const model = getChatModel();
  return { model, judgeModelId: splitProviderModelId(model).model || model, promptVersion: GRADE_TAKES_PROMPT_VERSION,
    budgetCap: filePlaneBudget(deps.config, BUDGET_KEY, BUDGET_DEFAULT), maxTokens: GRADE_MAX_OUTPUT_TOKENS,
    minAgeMonths: GRADE_MIN_AGE_MONTHS, takeLimit: GRADE_TAKE_LIMIT };
}

/** The page's takes fence rows (both body sections), or null when a fence cannot be parsed losslessly. */
function fenceOf(page: { compiled_truth: string | null; timeline: string | null }) {
  const sets = [page.compiled_truth ?? '', page.timeline ?? ''].map(parseTakesFence);
  return sets.some(set => set.warnings.length) ? null : sets.flatMap(set => set.takes);
}
interface CandidateRow { id: number | string; page_id: number; row_num: number; claim: string; kind: string; holder: string;
  weight: number; since_date: string | null; slug: string; frontmatter: unknown; compiled_truth: string | null; timeline: string | null; }
const CANDIDATE_SQL = (where: string) => `SELECT t.id,t.page_id,t.row_num,t.claim,t.kind,t.holder,t.weight,t.since_date,
    p.slug,p.frontmatter,p.compiled_truth,p.timeline,
    EXISTS (SELECT 1 FROM take_grade_cache g WHERE g.take_id=t.id AND g.prompt_version=$2 AND g.judge_model_id=$3) AS graded
  FROM takes t JOIN pages p ON p.id=t.page_id
  WHERE p.source_id=$1 AND p.deleted_at IS NULL AND ${normalizedPrivateFilter('p')}
    AND t.active AND t.resolved_at IS NULL AND t.holder='${GRADE_HOLDER}' ${where}`;
/** Eligible-and-canonical at `now`, or the reason it is not. */
function classifyCandidate(r: CandidateRow, now: Date, minAgeMonths: number): 'eligible' | 'too_recent' | 'non_canonical' {
  if (isPrivatePage(r.frontmatter)) return 'non_canonical';
  const fence = fenceOf(r);
  if (!fence || !fence.some(f => f.rowNum === Number(r.row_num) && f.claim === r.claim && f.kind === r.kind && f.holder === r.holder)) return 'non_canonical';
  return takeIsOldEnough({ since_date: r.since_date } as Take, minAgeMonths, now) ? 'eligible' : 'too_recent';
}
const windowTake = (r: CandidateRow): WindowTake => ({ takeId: Number(r.id), pageId: Number(r.page_id), pageSlug: r.slug,
  rowNum: Number(r.row_num), claim: r.claim, kind: r.kind, weight: Number(r.weight), sinceDate: r.since_date ?? null });

/**
 * Read-only: the window at the transaction clock (plan and completion re-measurement share it). Every graded
 * eligible take's evidence is measured (oldest first) until takeLimit current-signature misses are found; the
 * remaining room goes to never-graded takes. Blocked takes never occupy the window (no starvation).
 */
export async function measureGradeWindow(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, s: GradeSettings): Promise<GradeWindow> {
  const [{ now }] = await db.executeRaw<{ now: Date | string }>('SELECT now() AS now');
  const rows = await db.executeRaw<CandidateRow & { graded: boolean }>(`${CANDIDATE_SQL('')}
    ORDER BY t.since_date COLLATE "C" ASC NULLS LAST, t.id ASC LIMIT $4`,
  [sourceId, s.promptVersion, s.judgeModelId, GRADE_SCAN_LIMIT + 1]);
  const counters = await counterMap(db, sourceId);
  const out: GradeWindow = { measuredAt: iso(now), scanned: 0, tooRecent: 0, nonCanonical: 0, eligible: 0, blocked: 0, settled: 0,
    evaluated: true, truncated: rows.length > GRADE_SCAN_LIMIT, takes: [] };
  const misses: WindowTake[] = []; const fresh: WindowTake[] = [];
  for (const r of rows.slice(0, GRADE_SCAN_LIMIT)) {
    out.scanned++;
    const state = classifyCandidate(r, new Date(now), s.minAgeMonths);
    if (state === 'too_recent') { out.tooRecent++; continue; }
    if (state === 'non_canonical') { out.nonCanonical++; continue; }
    out.eligible++;
    const t = windowTake(r);
    // A take counts as blocked only when it NEEDS a call: a verdict at its current signature settles it whatever its counters say.
    const blocked = isBlocked(counters, t, takeContentKey(t, s));
    if (!r.graded) { if (blocked) out.blocked++; else fresh.push(t); continue; }
    if (misses.length >= s.takeLimit) { out.evaluated = false; continue; }
    if (await cacheRow(db, t.takeId, s, gradeSignature(t, s, await gradeEvidence(db, sourceId, t)))) out.settled++;
    else if (blocked) out.blocked++;
    else misses.push(t);
  }
  out.takes = [...misses, ...fresh].slice(0, s.takeLimit);
  return out;
}
/** The planned take, re-proven eligible now with identical content, or null (superseded). */
async function stillEligible(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, s: GradeSettings, item: WindowTake): Promise<boolean> {
  const [{ now }] = await db.executeRaw<{ now: Date | string }>('SELECT now() AS now');
  const [r] = await db.executeRaw<CandidateRow>(`${CANDIDATE_SQL('AND t.id=$4')}`, [sourceId, s.promptVersion, s.judgeModelId, item.takeId]);
  if (!r || classifyCandidate(r, new Date(now), s.minAgeMonths) !== 'eligible') return false;
  const live = windowTake(r);
  return live.pageId === item.pageId && live.rowNum === item.rowNum && live.claim === item.claim && live.kind === item.kind
    && live.weight === item.weight && live.sinceDate === item.sinceDate && live.pageSlug === item.pageSlug;
}

const termsOf = (text: string) => [...new Set(text.toLowerCase().match(/[a-z0-9]+/g) ?? [])].filter(t => t.length >= 3);
/** Exactly the take object the legacy judge renders. */
const judgeTake = (t: WindowTake) => ({ id: t.takeId, page_id: t.pageId, page_slug: t.pageSlug, row_num: t.rowNum, claim: t.claim,
  kind: t.kind, holder: GRADE_HOLDER, weight: t.weight, since_date: t.sinceDate }) as unknown as Take;
/**
 * The evidence block a provider may see for this take: candidates from the
 * bound source's chunk index (own page, private and deleted pages excluded),
 * each REBUILT by providerSafeText, re-scored on the rebuilt text (distinct
 * claim terms in its best paragraph), top EVIDENCE_SEARCH_LIMIT, rendered by
 * the legacy formatter. Deterministic for a given database state.
 */
export async function gradeEvidence(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, t: WindowTake): Promise<string> {
  const take = judgeTake(t);
  const terms = termsOf(t.claim).slice(0, 24);
  if (!terms.length) return formatEvidenceBlock(take, []);
  const rows = await db.executeRaw<{ slug: string; title: string | null; compiled_truth: string | null; frontmatter: unknown;
    effective_date: Date | string | null }>(`SELECT p.slug,p.title,p.compiled_truth,p.frontmatter,p.effective_date
      FROM content_chunks cc JOIN pages p ON p.id=cc.page_id CROSS JOIN to_tsquery('english',$2) q
      WHERE p.source_id=$1 AND p.deleted_at IS NULL AND p.slug<>$3 AND ${normalizedPrivateFilter('p')}
        AND cc.chunk_source='compiled_truth' AND cc.search_vector @@ q
      GROUP BY p.id ORDER BY max(ts_rank(cc.search_vector,q)) DESC, p.slug COLLATE "C" ASC LIMIT $4`,
  [sourceId, terms.join(' | '), t.pageSlug, GRADE_EVIDENCE_CANDIDATES]);
  const scored: Array<{ hit: EvidenceHit; score: number }> = [];
  for (const r of rows) {
    if (isPrivatePage(r.frontmatter)) continue;
    const safe = providerSafeText(r.compiled_truth ?? '');
    if (safe === null) continue;
    let best = { text: '', score: 0 };
    for (const block of safe.split(/\n[ \t]*\n/)) {
      const text = block.replace(/\s+/g, ' ').trim();
      if (!text) continue;
      const words = new Set(text.toLowerCase().match(/[a-z0-9]+/g) ?? []);
      const score = terms.filter(term => words.has(term)).length;
      if (score > best.score) best = { text, score };
    }
    if (best.score > 0) scored.push({ score: best.score, hit: { slug: r.slug, title: r.title ?? r.slug, chunk_text: best.text,
      effective_date: r.effective_date ? iso(r.effective_date) : null } as EvidenceHit });
  }
  scored.sort((a, b) => b.score - a.score || (a.hit.slug < b.hit.slug ? -1 : a.hit.slug > b.hit.slug ? 1 : 0));
  return formatEvidenceBlock(take, scored.slice(0, EVIDENCE_SEARCH_LIMIT).map(s => s.hit));
}
/** Exactly the prompt defaultJudge renders (same replace chain). */
export const renderGradePrompt = (t: WindowTake, evidence: string) => GRADE_TAKE_PROMPT
  .replace('{CLAIM}', t.claim).replace('{KIND}', t.kind).replace('{HOLDER}', GRADE_HOLDER)
  .replace('{SINCE_DATE}', t.sinceDate ?? 'unknown').replace('{WEIGHT}', String(t.weight)).replace('{EVIDENCE_BLOCK}', evidence);
async function cacheRow(db: Pick<BrainEngine, 'executeRaw'>, takeId: number, s: GradeSettings, sig: string) {
  const [row] = await db.executeRaw<{ verdict: string; confidence: number; applied: boolean }>(`SELECT verdict,confidence,applied
    FROM take_grade_cache WHERE take_id=$1 AND prompt_version=$2 AND judge_model_id=$3 AND evidence_signature=$4`,
  [takeId, s.promptVersion, s.judgeModelId, sig]);
  return row ?? null;
}

export async function runProtectedGradeTakes(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  guard: PhaseFence, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const header = jobHeader('grade_takes', b);
  const counts = { planned: 0, recorded: 0, verdicts: 0, cacheHits: 0, blocked: 0, providerFailures: 0, budgetExhausted: false, spendUsd: 0 };
  const finish = async (disposition: GradeOutcome['disposition']): Promise<PhaseRunResult> => {
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      await writePhaseArtifact(tx, b.jobId, outcomeFile('grade_takes', b.generation),
        { ...phaseHeader('grade_takes', b), disposition, autoResolve: AUTO_RESOLVE, ...counts } satisfies GradeOutcome);
    });
    return { state: 'ran', disposition };
  };
  let plan = await readPhaseArtifact<GradePlan>(raw, b.jobId, artifactFile('grade_takes', PLAN));
  if (plan) assertHeader(plan, header);
  else {
    await refreshGateway(raw);
    const settings = resolveSettings(deps);
    if (!probeChatModel(normalizeModelId(settings.model)).ok) return finish('provider_unavailable');
    if (costForUsage(settings.model, 1, 1, 'chat', await loadPricingOverrides(raw)) === null) return finish('provider_unpriced');
    plan = await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      const w = await measureGradeWindow(tx, b.sourceId, settings);
      const frozen: GradePlan = { ...header, settings, measuredAt: w.measuredAt, scanned: w.scanned, tooRecent: w.tooRecent,
        nonCanonical: w.nonCanonical, eligible: w.eligible, blocked: w.blocked, settled: w.settled, truncated: w.truncated,
        items: w.takes.map((t, ordinal) => ({ ...t, ordinal })) };
      await writePhaseArtifact(tx, b.jobId, artifactFile('grade_takes', PLAN), frozen);
      return frozen;
    });
  }
  const s = plan.settings;
  counts.planned = plan.items.length;
  counts.blocked = plan.blocked;
  const overrides = await loadPricingOverrides(raw);
  // Per-JOB cap counting every attempt this job ever started (record spend or unrecorded marker estimate).
  let committed = 0;
  for (const item of plan.items) {
    const done = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    committed += done ? done.spendUsd : (await readPhaseArtifact<AttemptRecord>(raw, b.jobId, attemptFile(item.ordinal)))?.estimateUsd ?? 0;
  }
  const remaining = s.budgetCap - committed;
  const tracker = remaining > 0 ? new BudgetTracker({ maxCostUsd: remaining, label: 'cycle.grade_takes', pricingOverrides: overrides }) : null;
  if (!tracker) counts.budgetExhausted = true;
  const halt = createGlobalLlmHaltTracker();
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  let providerReady = false; let halted = false; let unsettled = 0;
  const record = (value: ItemRecord, attempt: { estimateUsd: number; contentKey: string; resolved: boolean } | null,
    verdict?: JudgeVerdict) => raw.transaction(async tx => {
    await guard.fence(tx, phase);
    let frozen = value;
    if (verdict) {
      // Verdict only: applied=false, never a takes write. A conflicting identical tuple is another writer's cached verdict.
      const inserted = await tx.executeRaw(`INSERT INTO take_grade_cache(take_id,prompt_version,judge_model_id,evidence_signature,verdict,confidence,applied)
        VALUES($1,$2,$3,$4,$5,$6,false) ON CONFLICT (take_id,prompt_version,judge_model_id,evidence_signature) DO NOTHING RETURNING take_id`,
      [value.takeId, s.promptVersion, s.judgeModelId, value.evidenceSignature, verdict.verdict, verdict.confidence]);
      const row = await cacheRow(tx, value.takeId, s, value.evidenceSignature!);
      if (!row) throw new PhaseIntegrityError();
      frozen = inserted.length ? { ...value, state: 'graded', verdict: row.verdict as JudgeVerdict['verdict'], confidence: Number(row.confidence) }
        : { ...value, state: 'cached', verdict: null, confidence: null };
    }
    await writePhaseArtifact(tx, b.jobId, itemFile(value.ordinal), frozen);
    if (attempt) {
      await settleSpend(tx, b, frozen.spendUsd - attempt.estimateUsd, s.model, 'grade_takes');
      if (attempt.resolved) await adjustAttempts(tx, b.sourceId, attemptKey(value.takeId), attempt.contentKey, -1);
      // A measured malformed answer is a strike on this content: after MAX_GRADE_MALFORMED_STRIKES it is bounded.
      if (frozen.state === 'malformed') await adjustAttempts(tx, b.sourceId, strikeKey(value.takeId), attempt.contentKey, 1);
    }
    return frozen;
  });
  for (const item of plan.items) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const itemHeader = { ...header, ordinal: item.ordinal, takeId: item.takeId };
    const base: ItemRecord = { ...itemHeader, state: 'superseded', evidenceSignature: null, verdict: null, confidence: null, spendUsd: 0 };
    let done = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    if (done) assertHeader(done, itemHeader);
    else {
      const attempt = await readPhaseArtifact<AttemptRecord>(raw, b.jobId, attemptFile(item.ordinal));
      if (attempt) {
        // A call began in an earlier claim with no frozen result: ambiguous, never repeated in this job.
        assertHeader(attempt, itemHeader);
        phase = await prepareWorkerExecutionPhase(raw, permit);
        done = await record({ ...base, state: 'ambiguous_attempt', evidenceSignature: attempt.evidenceSignature, spendUsd: attempt.estimateUsd },
          { estimateUsd: attempt.estimateUsd, contentKey: attempt.contentKey, resolved: false });
      } else {
        if (halted || Date.now() >= stopAt) { unsettled++; continue; }
        phase = await prepareWorkerExecutionPhase(raw, permit);
        await guard.heartbeat();
        const gate = await raw.transaction(async tx => {
          await guard.fence(tx, phase);
          if (!await stillEligible(tx, b.sourceId, s, item)) return { kind: 'superseded' as const };
          const contentKey = takeContentKey(item, s);
          const evidence = await gradeEvidence(tx, b.sourceId, item);
          const sig = gradeSignature(item, s, evidence);
          if (await cacheRow(tx, item.takeId, s, sig)) return { kind: 'cached' as const, sig };
          if (isBlocked(await counterMap(tx, b.sourceId), item, contentKey)) return { kind: 'attempt_bound' as const, sig };
          if (counts.budgetExhausted || !tracker) return { kind: 'budget' as const };
          const prompt = renderGradePrompt(item, evidence);
          const promptDigest = digest(prompt);
          const slot: AttemptSlot = { model: s.model, maxOutputTokens: s.maxTokens, maxInputBytes: Buffer.byteLength(prompt) };
          const estimateUsd = settledEstimate([slot], overrides);
          if (estimateUsd === null || committed + estimateUsd > s.budgetCap) return { kind: 'budget' as const };
          await writePhaseArtifact(tx, b.jobId, attemptFile(item.ordinal),
            { ...itemHeader, promptDigest, evidenceSignature: sig, estimateUsd, contentKey } satisfies AttemptRecord);
          await adjustAttempts(tx, b.sourceId, attemptKey(item.takeId), contentKey, 1);
          await settleSpend(tx, b, estimateUsd, s.model, 'grade_takes');
          return { kind: 'disclose' as const, sig, evidence, prompt, contentKey, slot, estimateUsd };
        });
        if (gate.kind === 'budget') { counts.budgetExhausted = true; unsettled++; continue; }
        if (gate.kind !== 'disclose') done = await record({ ...base, state: gate.kind, evidenceSignature: 'sig' in gate ? gate.sig ?? null : null }, null);
        else {
          committed += gate.estimateUsd;
          if (!providerReady) { await refreshGateway(raw); providerReady = true; }
          const before = tracker!.totalSpent;
          const ledger = newLedger();
          let state: ItemState; let verdict: JudgeVerdict | undefined;
          try {
            verdict = await withAIInvocationGuard(slotAttemptGuard([gate.slot], gate.estimateUsd, overrides, ledger),
              () => withBudgetTracker(tracker!, () => defaultJudge({ take: judgeTake(item), evidence: gate.evidence, modelHint: s.model },
                // The settled prompt is the only text this call may send.
                async opts => {
                  if (opts.messages.length !== 1 || opts.messages[0]?.role !== 'user' || opts.messages[0]?.content !== gate.prompt
                    || opts.system !== undefined || opts.tools !== undefined) throw new SlotRefusedError();
                  return gatewayChat(opts);
                })));
            halt.reset();
            state = 'graded';
          } catch (error) {
            if ((error as { name?: string })?.name === 'AbortError' && signal?.aborted) throw error; // marker stays: ambiguous on resume
            if (error instanceof BudgetExhausted) { counts.budgetExhausted = true; state = 'budget_deferred'; }
            else if (isAIInvocationPolicyError(error) || error instanceof SlotRefusedError) state = 'budget_deferred'; // never made
            else if (error instanceof Error && error.message.startsWith('judge output parse failed')) state = 'malformed'; // legacy: retried, never cached
            else { counts.providerFailures++; if (halt.observe(error) !== 'continue') halted = true; state = 'provider_failed'; }
          }
          // Settled only with measured usage on every request made; otherwise the estimate stays charged and unresolved.
          const unknown = ledger.unknownUsage;
          const actual = unknown ? Math.max(gate.estimateUsd, tracker!.totalSpent - before) : Math.max(0, tracker!.totalSpent - before);
          done = await record({ ...base, state, evidenceSignature: gate.sig, spendUsd: actual },
            { estimateUsd: gate.estimateUsd, contentKey: gate.contentKey, resolved: !unknown }, state === 'graded' ? verdict : undefined);
          committed += actual - gate.estimateUsd;
        }
      }
    }
    await guard.heartbeat();
    counts.recorded++;
    if (done.state === 'graded') counts.verdicts++;
    if (done.state === 'cached') counts.cacheHits++;
    if (!SETTLED.has(done.state)) unsettled++;
  }
  counts.spendUsd = committed;
  if (!plan.eligible && !plan.truncated) return finish('no_eligible');
  return finish(!plan.truncated && plan.blocked === 0 && counts.recorded === counts.planned && unsettled === 0 ? 'complete' : 'backlog');
}

/**
 * Read-only completion proof. `complete` needs every planned take recorded
 * settled; every `graded` record's exact cache tuple present with its recorded
 * verdict and confidence and `applied=false`; every `cached` record's tuple
 * present; and a fresh window measurement in this transaction (no truncation)
 * in which every take already has a verdict at its CURRENT evidence signature.
 * `no_eligible` verifies only while the re-measured window is still empty.
 */
export async function verifyProtectedGradeTakes(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<GradeOutcome>(tx, b.jobId, outcomeFile('grade_takes', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('grade_takes', b));
  if (outcome.autoResolve?.consulted !== false || outcome.autoResolve?.applied !== false) throw new PhaseIntegrityError();
  if (outcome.disposition !== 'complete' && outcome.disposition !== 'no_eligible') return false;
  const header = jobHeader('grade_takes', b);
  const plan = await readPhaseArtifact<GradePlan>(tx, b.jobId, artifactFile('grade_takes', PLAN));
  if (!plan) throw new PhaseIntegrityError();
  assertHeader(plan, header);
  if (plan.truncated || plan.blocked) return false;
  if (outcome.disposition === 'no_eligible' && (plan.items.length || plan.eligible)) throw new PhaseIntegrityError();
  const s = plan.settings;
  for (const item of plan.items) {
    const rec = await readPhaseArtifact<ItemRecord>(tx, b.jobId, itemFile(item.ordinal));
    if (!rec) return false;
    assertHeader(rec, { ...header, ordinal: item.ordinal, takeId: item.takeId });
    if (!SETTLED.has(rec.state)) return false;
    if (!rec.evidenceSignature) throw new PhaseIntegrityError();
    const row = await cacheRow(tx, item.takeId, s, rec.evidenceSignature);
    if (!row) return false;
    if (row.applied !== false) throw new PhaseIntegrityError();
    if (rec.state === 'graded' && (row.verdict !== rec.verdict || Math.fround(Number(row.confidence)) !== Math.fround(Number(rec.confidence)))) {
      throw new PhaseIntegrityError();
    }
  }
  // Re-measured now: no truncation, nothing blocked, and no take needing a call (the window holds only those).
  const now = await measureGradeWindow(tx, b.sourceId, s);
  return !now.truncated && now.blocked === 0 && now.takes.length === 0;
}

/** The default source's candidate takes (CANDIDATE_SQL's predicate) beyond the scan cap, or null (doctor). */
export async function gradeScanOverflow(db: Pick<BrainEngine, 'executeRaw'>, limit = GRADE_SCAN_LIMIT): Promise<{ sourceId: string; candidates: number } | null> {
  const [row] = await db.executeRaw<{ n: number | string }>(`SELECT count(*) AS n FROM (${CANDIDATE_SQL('')}) c`, ['default', GRADE_TAKES_PROMPT_VERSION, '']);
  return Number(row?.n ?? 0) > limit ? { sourceId: 'default', candidates: Number(row.n) } : null;
}
/** Takes held by an unresolved attempt or by malformed strikes, per source (from the counter rows; doctor). */
export async function gradeBlockedBySource(db: Pick<BrainEngine, 'executeRaw'>): Promise<Record<string, number>> {
  const rows = await db.executeRaw<{ source_id: string; n: number | string }>(`SELECT source_id,count(DISTINCT split_part(file_path,':',2)) AS n FROM extract_atoms_transcript_state
    WHERE (starts_with(file_path,$1) AND fail_count>=$3) OR (starts_with(file_path,$2) AND fail_count>=$4) GROUP BY 1 ORDER BY 1`,
  [ATTEMPT_PREFIX, STRIKE_PREFIX, MAX_GRADE_UNRESOLVED_ATTEMPTS, MAX_GRADE_MALFORMED_STRIKES]);
  return Object.fromEntries(rows.map(r => [r.source_id, Number(r.n)]));
}


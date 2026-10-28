/**
 * Protected `propose_takes` phase adapter (Track D4): the legacy candidate
 * window, cache and proposal queue, with every provider call budgeted and
 * attempt-marked, and NO auto-acceptance (proposals land `pending`; the user's
 * `takes propose --accept` stays the only route to a takes fence).
 *
 * Order per job (owner code only):
 *  1. Measured gates: `cycle.propose_takes.enabled` (only an explicit falsy
 *     value disables, as legacy; a disabled skip verifies only while it still
 *     reads disabled), provider probe and price (`provider_unavailable` /
 *     `provider_unpriced` never verify).
 *  2. Plan (insert-once): the legacy window (100 most recently updated live
 *     pages of the source, receipts excluded) with each page's content hash,
 *     frozen settings and prompt version.
 *  3. Per page, ONE fenced transaction immediately before the call: content
 *     unchanged, cache miss, not private, provider text REBUILT by D1's
 *     providerSafeText with only active `world`-holder fence takes sent for
 *     dedup, the cross-job unresolved-attempt bound, the insert-once attempt
 *     marker, the attempt counter and the SETTLED estimate (UTF-8 bytes as
 *     tokens for the call AND its one truncation retry, full output caps).
 *  4. Record (fenced): proposals inserted with the legacy cache tuple, the
 *     legacy empty-extraction tombstone, spend reconciled to actual.
 * Not migrated: the `takes.proposed` extract_receipt page (as in D1).
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { isConfigTruthy } from '../config.ts';
import { getChatModel, probeChatModel, withBudgetTracker } from '../ai/gateway.ts';
import { isAIInvocationPolicyError, withAIInvocationGuard, type AIInvocationGuard } from '../ai/invocation-guard.ts';
import { createGlobalLlmHaltTracker } from '../ai/errors.ts';
import { normalizeModelId } from '../model-id.ts';
import { BudgetExhausted, BudgetTracker, costForUsage, loadPricingOverrides } from '../budget/budget-tracker.ts';
import { recordSpend } from '../spend-log.ts';
import { classifyRunStop, upsertExtractRollup } from '../extract/rollup-writer.ts';
import { parseTakesFence } from '../takes-fence.ts';
import { contentHash, defaultExtractor, EMPTY_EXTRACTION_TOMBSTONE_TEXT, EXTRACT_TAKES_PROMPT, listCandidatePages,
  PROPOSE_TAKES_MAX_TOKENS, PROPOSE_TAKES_PROMPT_VERSION, PROPOSE_TAKES_RETRY_MAX_TOKENS, type ProposedTake } from '../cycle/propose-takes.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import { isPrivatePage, providerSafeText, type AtomsDeps } from './worker-phase-atoms.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export const PROPOSE_PAGE_LIMIT = 100; // legacy pageLimit default
export const PROPOSE_ENABLED_KEY = 'cycle.propose_takes.enabled';
const BUDGET_KEY = 'cycle.propose_takes.budget_usd';
const BUDGET_DEFAULT = 5.0;
/**
 * Unresolved provider attempts on identical content, across ALL jobs, before new
 * calls stop. ONE: an attempt whose result was never frozen (a crash after the
 * marker) blocks every later job on that content until the page changes or the
 * operator removes the `gbrain-protected-propose-attempt:<slug>` counter row.
 * Identical content is never re-asked with an unsettled attempt outstanding.
 */
export const MAX_PROPOSE_UNRESOLVED_ATTEMPTS = 1;
/** The call and its one legacy truncation retry: the settled estimate covers exactly these. */
export const PROPOSE_ATTEMPTS_PER_PAGE = 2;
const DEADLINE_MARGIN_MS = 60_000;

export interface ProposeSettings { model: string; budgetCap: number; maxTokens: number; retryMaxTokens: number; promptVersion: string; }
interface PlanItem { ordinal: number; slug: string; contentHash: string; }
interface ProposePlan extends Omit<PhaseHeader, 'generation'> { settings: ProposeSettings; limit: number; items: PlanItem[]; }
type ItemState = 'proposed' | 'empty_extraction' | 'cached' | 'empty_body' | 'withheld' | 'withheld_fence'
  | 'superseded' | 'ambiguous_attempt' | 'attempt_bound' | 'provider_failed' | 'malformed' | 'budget_deferred';
/** States that leave nothing for a provider call on this content. */
const SETTLED: ReadonlySet<ItemState> = new Set(['proposed', 'empty_extraction', 'cached', 'empty_body', 'withheld', 'withheld_fence']);
interface ItemRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; slug: string; contentHash: string; state: ItemState; proposalIds: number[]; spendUsd: number;
}
interface AttemptRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; slug: string; contentHash: string; promptDigest: string; estimateUsd: number;
}
export interface ProposeOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog' | 'disabled' | 'provider_unavailable' | 'provider_unpriced';
  measured: { key: string; value: string | null }; planned: number; recorded: number; proposals: number; tombstones: number;
  providerFailures: number; budgetExhausted: boolean; spendUsd: number;
}

const PLAN = 'plan';
const itemFile = (ordinal: number) => artifactFile('propose_takes', `item-${ordinal}`);
const attemptFile = (ordinal: number) => artifactFile('propose_takes', `attempt-${ordinal}`);
const proposalRunId = (b: Readonly<WorkerExecutionBinding>) => `protected-${b.requestId}`;

/** Legacy off switch: only an explicit falsy value disables. */
export const proposeDisabled = (value: string | null) => value != null && !isConfigTruthy(value);

async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>): Promise<void> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
}

/** The legacy settings resolution: budget from the file-plane config (BaseCyclePhase), output caps from the DB plane. */
async function resolveSettings(raw: BrainEngine, deps: AtomsDeps): Promise<ProposeSettings> {
  const rawBudget = (deps.config as unknown as Record<string, unknown>)[BUDGET_KEY];
  const parsed = typeof rawBudget === 'number' ? rawBudget : typeof rawBudget === 'string' ? Number.parseFloat(rawBudget) : NaN;
  const budgetCap = Number.isFinite(parsed) && parsed >= 0 ? parsed : BUDGET_DEFAULT;
  const cap = async (key: string) => { const v = await raw.getConfig(key); const n = v == null || !String(v).trim() ? NaN : Number(v); return Number.isFinite(n) ? n : null; };
  const base = await cap('dream.propose_takes.max_tokens');
  const maxTokens = base != null ? Math.max(256, Math.floor(base)) : PROPOSE_TAKES_MAX_TOKENS;
  const retry = await cap('dream.propose_takes.retry_max_tokens');
  return { model: getChatModel(), budgetCap, maxTokens,
    retryMaxTokens: Math.max(maxTokens, retry != null ? Math.floor(retry) : PROPOSE_TAKES_RETRY_MAX_TOKENS),
    promptVersion: PROPOSE_TAKES_PROMPT_VERSION };
}
async function refreshGateway(raw: BrainEngine): Promise<void> {
  const { refreshGatewayEnvFromFilePlane, reconfigureGatewayWithEngine } = await import('../ai/gateway.ts');
  refreshGatewayEnvFromFilePlane();
  await reconfigureGatewayWithEngine(raw);
}

/** The text and dedup rows a provider may see for this body, or null (withhold). Only active world-holder takes. */
export function proposeProviderInput(body: string): { pageBody: string; existingTakes: Array<{ claim: string; kind: string; holder: string; weight: number }> } | null {
  const safe = providerSafeText(body);
  if (safe === null) return null;
  const fence = parseTakesFence(body);
  if (fence.warnings.length) return null;
  return { pageBody: safe, existingTakes: fence.takes.filter(t => t.active && t.holder === 'world')
    .map(t => ({ claim: t.claim, kind: t.kind, holder: t.holder, weight: t.weight })) };
}
/** Exactly the prompt defaultExtractor renders (same replace calls). */
const renderPrompt = (input: NonNullable<ReturnType<typeof proposeProviderInput>>) => EXTRACT_TAKES_PROMPT
  .replace('{EXISTING_TAKES_JSON}', JSON.stringify(input.existingTakes, null, 2)).replace('{PAGE_BODY}', input.pageBody);

type Classified = { kind: 'superseded' | 'empty_body' | 'cached' | 'withheld' | 'withheld_fence' }
  | { kind: 'call'; input: NonNullable<ReturnType<typeof proposeProviderInput>> };
/** What this page needs NOW (read-only; the plan gate and the verifier's window re-measurement share it). */
async function classify(db: BrainEngine, sourceId: string, slug: string, hash: string | null, promptVersion: string): Promise<Classified> {
  const snapshot = await db.readPageSnapshot(slug, { sourceId });
  if (!snapshot) return { kind: 'superseded' };
  const body = snapshot.page.compiled_truth ?? '';
  if (hash !== null && contentHash(body) !== hash) return { kind: 'superseded' };
  if (!body.trim()) return { kind: 'empty_body' };
  const cached = await db.executeRaw(`SELECT 1 FROM take_proposals WHERE source_id=$1 AND page_slug=$2 AND content_hash=$3
    AND prompt_version=$4 LIMIT 1`, [sourceId, slug, contentHash(body), promptVersion]);
  if (cached.length) return { kind: 'cached' };
  if (isPrivatePage(snapshot.page.frontmatter)) return { kind: 'withheld' };
  const input = proposeProviderInput(body);
  return input === null ? { kind: 'withheld_fence' } : { kind: 'call', input };
}

const attemptKey = (slug: string) => `gbrain-protected-propose-attempt:${slug}`;
async function unresolvedAttempts(tx: Pick<BrainEngine, 'executeRaw'>, sourceId: string, slug: string, hash: string): Promise<number> {
  const [row] = await tx.executeRaw<{ fail_count: number | string }>(`SELECT fail_count FROM extract_atoms_transcript_state
    WHERE source_id=$1 AND file_path=$2 AND content_hash=$3`, [sourceId, attemptKey(slug), hash.slice(0, 16)]);
  return Number(row?.fail_count ?? 0);
}
async function adjustAttempts(tx: BrainEngine, sourceId: string, slug: string, hash: string, delta: 1 | -1): Promise<void> {
  const key = [sourceId, attemptKey(slug), hash.slice(0, 16)];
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
  : recordSpend(tx, { clientId: b.clientId, tokenName: null, operation: 'propose_takes', spendCents: Math.round(usd * 1_000_000) / 10_000, model });

/**
 * Per-attempt admission for one page's provider call. Running under an
 * invocation guard also makes the gateway send every SDK call with
 * `maxRetries: 0` (guarded-generation.ts), so each admitted attempt is exactly
 * one billable request. At most PROPOSE_ATTEMPTS_PER_PAGE chat attempts are
 * admitted and their summed upper-bound cost (UTF-8 input bytes as tokens, the
 * attempt's full output cap, the attempt's own model) must fit the estimate
 * settled with the attempt marker; anything else (a third attempt, a fallback
 * or unpriced model, a larger cap) is refused before it is made.
 */
/** What the guard observed: attempts admitted, and whether any admitted attempt settled without measured usage. */
export interface ProposeAttemptLedger { attempts: number; unknownUsage: boolean; }
export function proposeAttemptGuard(promptBytes: number, estimateUsd: number,
  overrides: Parameters<typeof costForUsage>[4], ledger: ProposeAttemptLedger = { attempts: 0, unknownUsage: false }): AIInvocationGuard {
  let attempts = 0; let admitted = 0;
  return async call => {
    const cost = call.kind === 'chat' ? costForUsage(call.model, promptBytes, call.maxOutputTokens ?? Number.POSITIVE_INFINITY, 'chat', overrides) : null;
    if (cost === null || !Number.isFinite(cost) || attempts >= PROPOSE_ATTEMPTS_PER_PAGE || admitted + cost > estimateUsd + 1e-12) {
      throw new OperationError('budget_exhausted', 'This provider attempt exceeds the attempt budget settled before the call.');
    }
    attempts++; admitted += cost; ledger.attempts++;
    // A failed request (timeout, connection error) or a response without usage settles null: billing is unknown.
    return { async settle(usage) { if (usage === null) ledger.unknownUsage = true; } };
  };
}

/** Insert one proposal row (status default 'pending'); a conflicting identical tuple resolves to its existing id. */
async function insertProposal(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, item: PlanItem, s: ProposeSettings,
  p: Pick<ProposedTake, 'claim_text' | 'kind' | 'holder' | 'weight' | 'domain'>, model: string, dedup: unknown, status: 'pending' | 'rejected'): Promise<number> {
  const params = [b.sourceId, item.slug, item.contentHash, s.promptVersion, proposalRunId(b), p.claim_text, p.kind, p.holder, p.weight,
    p.domain ?? null, JSON.stringify(dedup), model, status];
  const [row] = await tx.executeRaw<{ id: number | string }>(`INSERT INTO take_proposals
      (source_id,page_slug,content_hash,prompt_version,proposal_run_id,claim_text,kind,holder,weight,domain,dedup_against_fence_rows,model_id,status)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::text::jsonb,$12,$13)
    ON CONFLICT (source_id,page_slug,content_hash,prompt_version,md5(claim_text)) DO NOTHING RETURNING id`, params);
  if (row) return Number(row.id);
  const [prior] = await tx.executeRaw<{ id: number | string }>(`SELECT id FROM take_proposals WHERE source_id=$1 AND page_slug=$2
    AND content_hash=$3 AND prompt_version=$4 AND md5(claim_text)=md5($5)`, [b.sourceId, item.slug, item.contentHash, s.promptVersion, p.claim_text]);
  if (!prior) throw new PhaseIntegrityError();
  return Number(prior.id);
}

export async function runProtectedProposeTakes(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  guard: PhaseFence, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const header = jobHeader('propose_takes', b);
  const counts = { planned: 0, recorded: 0, proposals: 0, tombstones: 0, providerFailures: 0, budgetExhausted: false, spendUsd: 0 };
  let measured = { key: PROPOSE_ENABLED_KEY, value: null as string | null };
  const outcomeOf = (disposition: ProposeOutcome['disposition']): ProposeOutcome =>
    ({ ...phaseHeader('propose_takes', b), disposition, measured, ...counts });
  const finish = async (disposition: ProposeOutcome['disposition'], rollup?: Parameters<typeof upsertExtractRollup>[1]): Promise<PhaseRunResult> => {
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      if (rollup) await upsertExtractRollup(tx, rollup); // fenced with the outcome, never a write after a takeover
      await writePhaseArtifact(tx, b.jobId, outcomeFile('propose_takes', b.generation), outcomeOf(disposition));
    });
    return { state: 'ran', disposition };
  };
  // The off switch is measured at the permit-checked point; a disabled skip records exactly what was read there.
  const disabled = await raw.transaction(async tx => {
    await guard.fence(tx, phase);
    measured = { key: PROPOSE_ENABLED_KEY, value: (await tx.getConfig(PROPOSE_ENABLED_KEY)) ?? null };
    if (!proposeDisabled(measured.value)) return false;
    await writePhaseArtifact(tx, b.jobId, outcomeFile('propose_takes', b.generation), outcomeOf('disabled'));
    return true;
  });
  if (disabled) return { state: 'ran', disposition: 'disabled' };

  let plan = await readPhaseArtifact<ProposePlan>(raw, b.jobId, artifactFile('propose_takes', PLAN));
  if (plan) assertHeader(plan, header);
  else {
    await refreshGateway(raw);
    const settings = await resolveSettings(raw, deps);
    if (!probeChatModel(normalizeModelId(settings.model)).ok) return finish('provider_unavailable');
    if (costForUsage(settings.model, 1, 1, 'chat', await loadPricingOverrides(raw)) === null) return finish('provider_unpriced');
    const pages = await listCandidatePages(raw, { sourceId: b.sourceId }, PROPOSE_PAGE_LIMIT);
    const frozen: ProposePlan = { ...header, settings, limit: PROPOSE_PAGE_LIMIT,
      items: pages.map((p, ordinal) => ({ ordinal, slug: p.slug, contentHash: contentHash(p.compiled_truth ?? '') })) };
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      await writePhaseArtifact(tx, b.jobId, artifactFile('propose_takes', PLAN), frozen);
    });
    plan = frozen;
  }
  const s = plan.settings;
  counts.planned = plan.items.length;
  const overrides = await loadPricingOverrides(raw);
  // Per-JOB cap counting every attempt this job ever started (record spend or unrecorded marker estimate).
  let committed = 0;
  for (const item of plan.items) {
    const done = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    committed += done ? done.spendUsd : (await readPhaseArtifact<AttemptRecord>(raw, b.jobId, attemptFile(item.ordinal)))?.estimateUsd ?? 0;
  }
  const remaining = s.budgetCap - committed;
  const tracker = remaining > 0 ? new BudgetTracker({ maxCostUsd: remaining, label: 'cycle.propose_takes', pricingOverrides: overrides }) : null;
  if (!tracker) counts.budgetExhausted = true;
  const halt = createGlobalLlmHaltTracker();
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  let providerReady = false; let halted = false; let unsettled = 0; let switchedOff = false;
  const record = (item: PlanItem, value: ItemRecord, attempt: { estimateUsd: number; resolved: boolean } | null,
    write?: (tx: BrainEngine) => Promise<number[]>) => raw.transaction(async tx => {
    await guard.fence(tx, phase);
    const frozen: ItemRecord = { ...value, proposalIds: write ? await write(tx) : value.proposalIds };
    await writePhaseArtifact(tx, b.jobId, itemFile(item.ordinal), frozen);
    if (attempt) {
      await settleSpend(tx, b, frozen.spendUsd - attempt.estimateUsd, s.model);
      if (attempt.resolved) await adjustAttempts(tx, b.sourceId, item.slug, item.contentHash, -1);
    }
    return frozen;
  });
  for (const item of plan.items) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const itemHeader = { ...header, ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash };
    const base: ItemRecord = { ...itemHeader, state: 'superseded', proposalIds: [], spendUsd: 0 };
    let done = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
    if (done) assertHeader(done, itemHeader);
    else {
      const attempt = await readPhaseArtifact<AttemptRecord>(raw, b.jobId, attemptFile(item.ordinal));
      if (attempt) {
        // A call began in an earlier claim with no frozen result: ambiguous, never repeated in this job.
        assertHeader(attempt, itemHeader);
        phase = await prepareWorkerExecutionPhase(raw, permit);
        done = await record(item, { ...base, state: 'ambiguous_attempt', spendUsd: attempt.estimateUsd }, { estimateUsd: attempt.estimateUsd, resolved: false });
      } else {
        if (halted || Date.now() >= stopAt) { unsettled++; continue; }
        phase = await prepareWorkerExecutionPhase(raw, permit);
        await guard.heartbeat();
        const gate = await raw.transaction(async tx => {
          await guard.fence(tx, phase);
          // The off switch is re-read at every paid-call admission point, not once per claim.
          const switchValue = (await tx.getConfig(PROPOSE_ENABLED_KEY)) ?? null;
          if (proposeDisabled(switchValue)) return { kind: 'disabled' as const, value: switchValue };
          const c = await classify(tx, b.sourceId, item.slug, item.contentHash, s.promptVersion);
          if (c.kind !== 'call') return c;
          if (counts.budgetExhausted || !tracker) return { kind: 'budget' as const };
          if (await unresolvedAttempts(tx, b.sourceId, item.slug, item.contentHash) >= MAX_PROPOSE_UNRESOLVED_ATTEMPTS) return { kind: 'attempt_bound' as const };
          const prompt = renderPrompt(c.input);
          const bytes = Buffer.byteLength(prompt);
          const first = costForUsage(s.model, bytes, s.maxTokens, 'chat', overrides);
          const retry = costForUsage(s.model, bytes, s.retryMaxTokens, 'chat', overrides);
          if (first === null || retry === null) return { kind: 'budget' as const };
          const estimateUsd = first + retry; // upper bound: the call and its one truncation retry
          if (committed + estimateUsd > s.budgetCap) return { kind: 'budget' as const };
          await writePhaseArtifact(tx, b.jobId, attemptFile(item.ordinal), { ...itemHeader, promptDigest: digest(prompt), estimateUsd } satisfies AttemptRecord);
          await adjustAttempts(tx, b.sourceId, item.slug, item.contentHash, 1);
          await settleSpend(tx, b, estimateUsd, s.model);
          return { kind: 'disclose' as const, input: c.input, estimateUsd, bytes };
        });
        if (gate.kind === 'disabled') { measured = { key: PROPOSE_ENABLED_KEY, value: gate.value }; switchedOff = true; break; }
        if (gate.kind === 'budget') { counts.budgetExhausted = true; unsettled++; continue; }
        if (gate.kind !== 'disclose') done = await record(item, { ...base, state: gate.kind }, null);
        else {
          committed += gate.estimateUsd;
          if (!providerReady) { await refreshGateway(raw); providerReady = true; }
          const before = tracker!.totalSpent;
          let state: ItemState; let proposals: ProposedTake[] = [];
          const ledger: ProposeAttemptLedger = { attempts: 0, unknownUsage: false };
          try {
            proposals = await withAIInvocationGuard(proposeAttemptGuard(gate.bytes, gate.estimateUsd, overrides, ledger),
              () => withBudgetTracker(tracker!, () => defaultExtractor({ pagePath: item.slug, pageBody: gate.input.pageBody,
              existingTakes: gate.input.existingTakes, modelHint: s.model, maxTokens: s.maxTokens, retryMaxTokens: s.retryMaxTokens })));
            halt.reset();
            state = proposals.length ? 'proposed' : 'empty_extraction';
          } catch (error) {
            if ((error as { name?: string })?.name === 'AbortError' && signal?.aborted) throw error; // marker stays: ambiguous on resume
            if (error instanceof BudgetExhausted) { counts.budgetExhausted = true; state = 'budget_deferred'; }
            else if (isAIInvocationPolicyError(error)) state = 'budget_deferred'; // an attempt the settled estimate does not cover: never made
            else if (error instanceof Error && error.message.startsWith('propose_takes extractor:')) state = 'malformed'; // legacy: retried, never tombstoned
            else { counts.providerFailures++; if (halt.observe(error) !== 'continue') halted = true; state = 'provider_failed'; }
          }
          // Settlement is known only when every request made returned measured usage (a returned malformed answer
          // does). Otherwise (timeout, connection error, no usage) the gateway's heuristic is not evidence: keep
          // the settled estimate charged and the attempt UNRESOLVED, so no later job pays for identical content.
          const unknown = ledger.unknownUsage;
          const actual = unknown ? Math.max(gate.estimateUsd, tracker!.totalSpent - before) : Math.max(0, tracker!.totalSpent - before);
          const dedup = gate.input.existingTakes;
          done = await record(item, { ...base, state, spendUsd: actual }, { estimateUsd: gate.estimateUsd, resolved: !unknown },
            state === 'proposed' || state === 'empty_extraction' ? async tx => {
              if (state === 'empty_extraction') return [await insertProposal(tx, b, item, s,
                { claim_text: EMPTY_EXTRACTION_TOMBSTONE_TEXT, kind: 'fact', holder: 'brain', weight: 0 }, s.model, dedup, 'rejected')];
              const ids: number[] = [];
              for (const p of proposals) ids.push(await insertProposal(tx, b, item, s, p, p.served_model ?? s.model, dedup, 'pending'));
              return [...new Set(ids)];
            } : undefined);
          committed += actual - gate.estimateUsd;
        }
      }
    }
    await guard.heartbeat();
    counts.recorded++;
    if (done.state === 'proposed') counts.proposals += done.proposalIds.length;
    if (done.state === 'empty_extraction') counts.tombstones++;
    if (!SETTLED.has(done.state)) unsettled++;
  }
  counts.spendUsd = committed;
  if (switchedOff) return finish('disabled');
  return finish(counts.recorded === counts.planned && unsettled === 0 ? 'complete' : 'backlog', { kind: 'takes.proposed', source_id: b.sourceId,
    ...classifyRunStop({ budget_exhausted: counts.budgetExhausted, deadline_hit: false, error: halted || counts.providerFailures > 0 }) });
}

/**
 * Read-only completion proof. `disabled` holds only while the switch still
 * reads disabled. `complete` needs every planned page recorded settled, every
 * recorded proposal row present with its exact cache tuple (any review
 * status: user review may act on it), and a fresh window measurement in this
 * transaction in which no page needs a provider call.
 */
export async function verifyProtectedProposeTakes(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<ProposeOutcome>(tx, b.jobId, outcomeFile('propose_takes', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('propose_takes', b));
  if (outcome.disposition === 'disabled') {
    if (outcome.measured?.key !== PROPOSE_ENABLED_KEY || !proposeDisabled(outcome.measured.value)) throw new PhaseIntegrityError();
    return proposeDisabled(await tx.getConfig(PROPOSE_ENABLED_KEY));
  }
  if (outcome.disposition !== 'complete') return false;
  const header = jobHeader('propose_takes', b);
  const plan = await readPhaseArtifact<ProposePlan>(tx, b.jobId, artifactFile('propose_takes', PLAN));
  if (!plan) throw new PhaseIntegrityError();
  assertHeader(plan, header);
  for (const item of plan.items) {
    const rec = await readPhaseArtifact<ItemRecord>(tx, b.jobId, itemFile(item.ordinal));
    if (!rec) return false;
    assertHeader(rec, { ...header, ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash });
    if (!SETTLED.has(rec.state)) return false;
    if ((rec.state === 'proposed' || rec.state === 'empty_extraction') !== rec.proposalIds.length > 0) throw new PhaseIntegrityError();
    if (!rec.proposalIds.length) continue;
    const [{ n }] = await tx.executeRaw<{ n: number | string }>(`SELECT count(*)::int AS n FROM take_proposals WHERE id=ANY($1::bigint[])
      AND source_id=$2 AND page_slug=$3 AND content_hash=$4 AND prompt_version=$5`,
    [rec.proposalIds, b.sourceId, item.slug, item.contentHash, plan.settings.promptVersion]);
    if (Number(n) !== rec.proposalIds.length) return false;
  }
  for (const page of await listCandidatePages(tx, { sourceId: b.sourceId }, plan.limit)) {
    if ((await classify(tx, b.sourceId, page.slug, null, plan.settings.promptVersion)).kind === 'call') return false;
  }
  return true;
}

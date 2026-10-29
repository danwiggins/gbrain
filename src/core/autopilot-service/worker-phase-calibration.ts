/**
 * Protected `calibration_profile` phase adapter (Track D4b): the legacy owner
 * calibration profile for the BOUND SOURCE, finite by a cache rule.
 *
 * OWNER POLICY (cache rule): at most ONE calibration_profiles row per scorecard
 * digest. The digest binds the source, the owner holder, the prompt version,
 * the scorecard, every contributing resolved take (id, kind, weight, quality)
 * and the pack's domain scorecards. While a row for the current digest exists,
 * the phase records `cached` and makes NO provider call; legacy inserted a new
 * row on every run. The digest -> row index lives in
 * extract_atoms_transcript_state under the reserved
 * `gbrain-protected-calibration-profile:<holder>` file_path (content_hash = the
 * full digest, fail_count = the profile id, never tombstoned), so the
 * insert-once is a primary-key conflict in the row's own transaction.
 *
 * Order per job (owner code only):
 *  1. Fenced measurement: holder (`emotional_weight.user_holder`, legacy
 *     resolver), scorecard over the bound source's takes on non-private pages
 *     (getScorecard with sourceId + excludePrivate). Under 5 resolved it is the
 *     legacy no-write skip, recorded with the measured count.
 *  2. Pack (strict, D2): the owner baseline must equal the live pack
 *     (otherwise park `calibration_profile_pack_changed_restart_required`); an
 *     unreadable pack is `pack_unavailable` (legacy wrote `{}`), never a skip.
 *  3. ONE fenced transaction immediately before the first call: digest, cache
 *     lookup, the cross-job unresolved-attempt bound (ONE per digest), the
 *     insert-once attempt marker and the SETTLED estimate over the five legacy
 *     request slots (two pattern generations, two voice-gate judgements, one
 *     bias-tags call), each at its own model, output cap and byte bound.
 *  4. Calls under the per-attempt guard (worker-phase-attempts.ts). The provider
 *     sees only the holder label and the numeric scorecard (no take text).
 *     Prompts are rendered here with function replacers (no `$` pattern
 *     expansion) so every prompt has a frozen byte bound.
 *  5. Fenced record: index row claimed, ONE profile row inserted with the legacy
 *     columns (published=false, cost_usd NULL), spend reconciled.
 */
import type { BrainEngine, TakesScorecard } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest, stableJson } from '../persistence/digest.ts';
import { chat as gatewayChat, getChatModel, probeChatModel, withBudgetTracker } from '../ai/gateway.ts';
import { withAIInvocationGuard } from '../ai/invocation-guard.ts';
import { normalizeModelId } from '../model-id.ts';
import { TIER_DEFAULTS } from '../model-config.ts';
import { BudgetTracker, costForUsage, loadPricingOverrides } from '../budget/budget-tracker.ts';
import { resolveOwnerHolder } from '../owner-holder.ts';
import { DEFAULT_RUBRICS, gateVoice, HAIKU_GATE_PROMPT, parseJudgeOutput, type VoiceGateGenerator,
  type VoiceGateJudge } from '../calibration/voice-gate.ts';
import { patternStatementTemplate } from '../calibration/templates.ts';
import { aggregateDomainScorecards, type DomainScorecard, type DomainScorecards } from '../calibration/domain-aggregators.ts';
import type { CalibrationDomain } from '../schema-pack/manifest-v1.ts';
import { resolveCyclePack, type PackMeasurement } from '../cycle/phase-gates.ts';
import { BIAS_TAGS_PROMPT, CALIBRATION_PROFILE_PROMPT_VERSION, parseBiasTagsOutput, parsePatternStatementsOutput,
  PATTERN_STATEMENTS_PROMPT, pickFallbackSlots } from '../cycle/calibration-profile.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import { ownerPackMeasurement, PackChangedError } from './worker-phase-skips.ts';
import type { AtomsDeps } from './worker-phase-atoms.ts';
import { adjustAttempts, assertSlotBytes, filePlaneBudget, liveSource, newLedger, normalizedPrivateFilter, refreshGateway, settledEstimate,
  settleSpend, slotAttemptGuard, unresolvedAttempts, type AttemptSlot } from './worker-phase-attempts.ts';
import { finalizeScorecard } from '../takes-resolution.ts';
import { profileIndexKey } from '../calibration/current-profile.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

/** Legacy cold-brain threshold. */
export const CALIBRATION_MIN_RESOLVED = 5;
export const HOLDER_KEY = 'emotional_weight.user_holder';
const BUDGET_KEY = 'cycle.calibration_profile.budget_usd';
const BUDGET_DEFAULT = 0.5;
/** Legacy output caps: pattern generator, voice-gate judge, bias tags. */
export const CALIBRATION_CAPS = Object.freeze({ generate: 500, judge: 100, bias: 200 });
/** Legacy voice-gate attempts (D11). */
const GATE_ATTEMPTS = 2;
const FEEDBACK_UNITS = 80; // the judge's reason cap; generator feedback is clamped to it
const LINE_UNITS = 200; const MAX_LINES = 4; // parsePatternStatementsOutput's bounds
export const MAX_CALIBRATION_UNRESOLVED_ATTEMPTS = 1;
export { profileIndexKey };
const attemptKey = (holder: string) => `gbrain-protected-calibration-attempt:${holder}`;
/** Measured repeatable failures (no row, every request measured) per digest; at the bound no new attempt is made. */
const strikeKey = (holder: string) => `gbrain-protected-calibration-strike:${holder}`;
export const MAX_CALIBRATION_STRIKES = 2;
const DEADLINE_MARGIN_MS = 60_000;

export interface CalibrationSettings { model: string; judgeModel: string; promptVersion: string; budgetCap: number; }
interface ResolvedTuple { id: number; kind: string; weight: number; quality: string; }
interface ScorecardMeasurement { holder: string; holderValue: string | null; scorecard: TakesScorecard; resolvedTakes: ResolvedTuple[]; }
interface CalibrationPack { measurement: PackMeasurement; domains: CalibrationDomain[]; }
interface AttemptRecord extends Omit<PhaseHeader, 'generation'> {
  digest: string; holder: string; settings: CalibrationSettings; slots: AttemptSlot[]; estimateUsd: number;
}
interface ProfileRecord extends Omit<PhaseHeader, 'generation'> {
  digest: string; holder: string; state: 'generated' | 'cached' | 'ambiguous_attempt' | 'provider_failed';
  profileId: number | null; voiceGatePassed: boolean | null; voiceGateAttempts: number | null; patternStatements: string[];
  activeBiasTags: string[]; modelId: string | null; spendUsd: number;
  /** Digest of the profile row's stored content as read back in the recording transaction (generated and cached). */
  rowDigest: string | null;
  /** True when an admitted request settled without measured usage: the attempt counter stays unresolved. */
  unknownUsage: boolean;
}
export interface CalibrationOutcome extends PhaseHeader {
  disposition: 'generated' | 'cached' | 'insufficient_data' | 'backlog' | 'pack_unavailable' | 'provider_unavailable' | 'provider_unpriced';
  reason: string | null; measured: { key: string; value: string | null; holder: string; resolved: number };
  digest: string | null; profileId: number | null; spendUsd: number;
}

const ATTEMPT = 'attempt';
const RECORD = 'record';
const fn = (value: string) => () => value; // replacement without `$` pattern expansion

export async function measureScorecard(db: BrainEngine, sourceId: string): Promise<ScorecardMeasurement> {
  const holderValue = (await db.getConfig(HOLDER_KEY)) ?? null;
  const holder = resolveOwnerHolder({ configValue: holderValue });
  // getScorecard's exact aggregate, scoped to the source, with the NORMALIZED private exclusion (its own excludePrivate
  // compares the raw value, so ` Private ` would pass it).
  const [raw] = await db.executeRaw<Parameters<typeof finalizeScorecard>[0]>(`SELECT
      COUNT(*) FILTER (WHERE t.kind = 'bet')::int AS total_bets,
      COUNT(*) FILTER (WHERE t.resolved_quality IN ('correct','incorrect','partial'))::int AS resolved,
      COUNT(*) FILTER (WHERE t.resolved_quality = 'correct')::int AS correct,
      COUNT(*) FILTER (WHERE t.resolved_quality = 'incorrect')::int AS incorrect,
      COUNT(*) FILTER (WHERE t.resolved_quality = 'partial')::int AS partial,
      COUNT(*) FILTER (WHERE t.resolved_quality = 'unresolvable')::int AS unresolvable_count,
      AVG(CASE WHEN t.resolved_quality IN ('correct','incorrect')
        THEN POWER(t.weight - (CASE t.resolved_quality WHEN 'correct' THEN 1 ELSE 0 END), 2) END)::float AS brier
    FROM takes t JOIN pages p ON p.id=t.page_id WHERE t.holder=$1 AND p.source_id=$2 AND ${normalizedPrivateFilter('p')}`, [holder, sourceId]);
  const scorecard = finalizeScorecard(raw);
  const rows = await db.executeRaw<{ id: number | string; kind: string; weight: number; quality: string }>(`SELECT t.id,t.kind,t.weight,t.resolved_quality AS quality
    FROM takes t JOIN pages p ON p.id=t.page_id
    WHERE t.holder=$1 AND p.source_id=$2 AND ${normalizedPrivateFilter('p')} AND t.resolved_quality IS NOT NULL
    ORDER BY t.id`, [holder, sourceId]);
  return { holder, holderValue, scorecard, resolvedTakes: rows.map(r => ({ id: Number(r.id), kind: r.kind, weight: Number(r.weight), quality: r.quality })) };
}
/** Owner baseline == live pack (D2), plus the live manifest's calibration domains, bound to that same measurement. */
async function calibrationPack(owner: BrainEngine | undefined): Promise<CalibrationPack> {
  const measurement = await ownerPackMeasurement(owner);
  const resolved = await resolveCyclePack(true);
  if (resolved.identity !== measurement.identity || resolved.manifest_sha8 !== measurement.manifestSha8
    || resolved.alias_closure_hash !== measurement.aliasClosureHash) throw new PackChangedError();
  return { measurement, domains: [...(resolved.manifest.calibration_domains ?? [])] as CalibrationDomain[] };
}
class DomainRollback extends Error {}
/** Stable failure marker: an error message (backend-specific text) must never enter the digest. */
export const DOMAIN_AGGREGATION_FAILED = 'domain_aggregation_failed';
/**
 * The legacy per-domain fail-soft aggregation, private pages excluded (normalized), each domain in its own
 * savepoint (an SQL error must not abort the fence). A failed domain records a stable code, not its message.
 */
async function domainScorecardsOf(tx: BrainEngine, holder: string, domains: CalibrationDomain[], sourceId: string): Promise<DomainScorecards> {
  const out: DomainScorecards = {};
  for (const domain of domains) {
    let entry: DomainScorecard | undefined;
    try {
      await tx.transaction(async inner => {
        entry = (await aggregateDomainScorecards(inner, holder, [domain], sourceId, { pageFilterSql: normalizedPrivateFilter('p') }))[domain.name];
        if (entry?.extras && 'error' in entry.extras) throw new DomainRollback();
      });
    } catch (error) {
      void error;
      entry = { n: 0, brier: null, accuracy: null, aggregator: domain.aggregator, page_types: [...domain.page_types],
        extras: { error: DOMAIN_AGGREGATION_FAILED } };
    }
    out[domain.name] = entry!;
  }
  return JSON.parse(JSON.stringify(out)) as DomainScorecards; // exactly what the JSONB column stores
}
export function scorecardDigest(sourceId: string, m: ScorecardMeasurement, domainScorecards: DomainScorecards, promptVersion: string): string {
  return digest({ v: 1, phase: 'calibration_profile', sourceId, holder: m.holder, promptVersion, scorecard: m.scorecard,
    resolvedTakes: m.resolvedTakes, domainScorecards });
}

const scorecardJson = (holder: string, scorecard: TakesScorecard) => JSON.stringify({ holder, ...scorecard }, null, 2);
const feedbackSuffix = (feedback: string) => `\n\nPrior attempt was rejected for: ${feedback}. Try again, more conversational.`;
const maxUtf8 = (units: number) => units * 3; // UTF-16 code units -> UTF-8 bytes upper bound
/** The five legacy request slots with frozen byte bounds (upper bounds, never exceeded by the renders below). */
export function calibrationSlots(holder: string, scorecard: TakesScorecard, s: CalibrationSettings): AttemptSlot[] {
  const patterns = Buffer.byteLength(PATTERN_STATEMENTS_PROMPT.replace('{SCORECARD_JSON}', fn(scorecardJson(holder, scorecard))))
    + Buffer.byteLength(feedbackSuffix('')) + maxUtf8(FEEDBACK_UNITS);
  const candidate = MAX_LINES * maxUtf8(LINE_UNITS) + (MAX_LINES - 1);
  const judge = Buffer.byteLength(HAIKU_GATE_PROMPT.replace('{RUBRIC}', fn(DEFAULT_RUBRICS.pattern_statement)).replace('{CANDIDATE}', fn('')))
    + candidate;
  const template = patternStatementTemplate(pickFallbackSlots(scorecard));
  const bullets = Math.max(MAX_LINES * (2 + maxUtf8(LINE_UNITS)) + (MAX_LINES - 1), Buffer.byteLength(template) * 2 + 2);
  const bias = Buffer.byteLength(BIAS_TAGS_PROMPT.replace('{PATTERNS_BULLETS}', fn(''))) + bullets;
  const slot = (model: string, maxOutputTokens: number, maxInputBytes: number) => ({ model, maxOutputTokens, maxInputBytes });
  return [slot(s.model, CALIBRATION_CAPS.generate, patterns), slot(s.model, CALIBRATION_CAPS.generate, patterns),
    slot(s.judgeModel, CALIBRATION_CAPS.judge, judge), slot(s.judgeModel, CALIBRATION_CAPS.judge, judge), slot(s.model, CALIBRATION_CAPS.bias, bias)];
}
async function chatText(prompt: string, slot: AttemptSlot): Promise<string> {
  assertSlotBytes(prompt, slot);
  const result = await gatewayChat({ messages: [{ role: 'user', content: prompt }], model: slot.model, maxTokens: slot.maxOutputTokens });
  return result.text;
}
/** The legacy voice-gated patterns + bias tags, every request inside its frozen slot. */
async function generateProfile(holder: string, scorecard: TakesScorecard, slots: AttemptSlot[]) {
  const warnings: string[] = [];
  const generate: VoiceGateGenerator = async ({ feedback }) => {
    const clamped = feedback ? feedback.slice(0, FEEDBACK_UNITS) : '';
    const prompt = PATTERN_STATEMENTS_PROMPT.replace('{SCORECARD_JSON}', fn(scorecardJson(holder, scorecard))) + (clamped ? feedbackSuffix(clamped) : '');
    return parsePatternStatementsOutput(await chatText(prompt, slots[0])).join('\n');
  };
  const judge: VoiceGateJudge = async ({ candidate, rubric }) =>
    parseJudgeOutput(await chatText(HAIKU_GATE_PROMPT.replace('{RUBRIC}', fn(rubric)).replace('{CANDIDATE}', fn(candidate)), slots[2]));
  const gated = await gateVoice({ mode: 'pattern_statement', generate, judge, maxAttempts: GATE_ATTEMPTS,
    templateFallback: { fn: patternStatementTemplate, slots: pickFallbackSlots(scorecard) } });
  const patternStatements = gated.text.split('\n').map(l => l.trim()).filter(l => l.length > 0);
  let activeBiasTags: string[] = [];
  try {
    if (patternStatements.length) {
      activeBiasTags = parseBiasTagsOutput(await chatText(BIAS_TAGS_PROMPT.replace('{PATTERNS_BULLETS}',
        fn(patternStatements.map(p => `- ${p}`).join('\n'))), slots[4]));
    }
  } catch (error) { warnings.push(`bias_tags_generator failed: ${error instanceof Error ? error.message : String(error)}`); }
  return { passed: gated.passed, attempts: gated.attempts, patternStatements, activeBiasTags, warnings };
}

/** The stored content of a profile row, normalized (REAL columns rounded to float4). */
export function profileRowDigest(row: ProfileRow): string {
  const real = (v: number | null) => v === null ? null : Math.fround(Number(v));
  return digest({ id: Number(row.id), source: row.source_id, holder: row.holder, totalResolved: Number(row.total_resolved), brier: real(row.brier),
    accuracy: real(row.accuracy), partialRate: real(row.partial_rate), gradeCompletion: real(row.grade_completion), domains: row.domain_scorecards,
    patterns: row.pattern_statements, gatePassed: row.voice_gate_passed, gateAttempts: Number(row.voice_gate_attempts), tags: row.active_bias_tags,
    model: row.model_id });
}
async function profileById(db: Pick<BrainEngine, 'executeRaw'>, id: number, sourceId: string, holder: string): Promise<ProfileRow | null> {
  const [row] = await db.executeRaw<ProfileRow>(`SELECT id,source_id,holder,total_resolved,brier,accuracy,partial_rate,grade_completion,
      domain_scorecards,pattern_statements,voice_gate_passed,voice_gate_attempts,active_bias_tags,model_id
    FROM calibration_profiles WHERE id=$1 AND source_id=$2 AND holder=$3`, [id, sourceId, holder]);
  return row ?? null;
}
async function indexedProfile(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, holder: string, d: string) {
  const [idx] = await db.executeRaw<{ fail_count: number | string }>(`SELECT fail_count FROM extract_atoms_transcript_state
    WHERE source_id=$1 AND file_path=$2 AND content_hash=$3`, [sourceId, profileIndexKey(holder), d]);
  if (!idx) return { indexed: null, row: null };
  return { indexed: Number(idx.fail_count), row: await profileById(db, Number(idx.fail_count), sourceId, holder) };
}
interface ProfileRow { id: number | string; source_id: string; holder: string; total_resolved: number; brier: number | null; accuracy: number | null;
  partial_rate: number | null; grade_completion: number; domain_scorecards: unknown; pattern_statements: string[]; voice_gate_passed: boolean;
  voice_gate_attempts: number; active_bias_tags: string[]; model_id: string; }

export async function runProtectedCalibrationProfile(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  guard: PhaseFence, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const header = jobHeader('calibration_profile', b);
  const outcomeOf = (disposition: CalibrationOutcome['disposition'], m: ScorecardMeasurement,
    extra: Partial<Pick<CalibrationOutcome, 'reason' | 'digest' | 'profileId' | 'spendUsd'>> = {}): CalibrationOutcome => ({
    ...phaseHeader('calibration_profile', b), disposition, reason: null, digest: null, profileId: null, spendUsd: 0,
    measured: { key: HOLDER_KEY, value: m.holderValue, holder: m.holder, resolved: m.scorecard.resolved }, ...extra });
  const writeOutcome = (tx: BrainEngine, value: CalibrationOutcome) =>
    writePhaseArtifact(tx, b.jobId, outcomeFile('calibration_profile', b.generation), value);
  const finish = async (value: CalibrationOutcome): Promise<PhaseRunResult> => {
    await raw.transaction(async tx => { await guard.fence(tx, phase); await writeOutcome(tx, value); });
    return { state: 'ran', disposition: value.disposition };
  };
  // 1. The legacy cold-brain skip, measured at the permit-checked point.
  const first = await raw.transaction(async tx => {
    await guard.fence(tx, phase);
    const m = await measureScorecard(tx, b.sourceId);
    if (m.scorecard.resolved >= CALIBRATION_MIN_RESOLVED) return m;
    await writeOutcome(tx, outcomeOf('insufficient_data', m));
    return null;
  });
  if (!first) return { state: 'ran', disposition: 'insufficient_data' };
  // Resume: a frozen record, or a marker with no record (ambiguous, never repeated in this job).
  const recorded = await readPhaseArtifact<ProfileRecord>(raw, b.jobId, artifactFile('calibration_profile', RECORD));
  const marker = await readPhaseArtifact<AttemptRecord>(raw, b.jobId, artifactFile('calibration_profile', ATTEMPT));
  if (recorded) {
    assertHeader(recorded, header);
    const disposition = recorded.state === 'generated' || recorded.state === 'cached' ? recorded.state : 'backlog';
    return finish(outcomeOf(disposition, first, { reason: disposition === 'backlog' ? recorded.state : null, digest: recorded.digest,
      profileId: recorded.profileId, spendUsd: recorded.spendUsd }));
  }
  if (marker) {
    assertHeader(marker, header);
    phase = await prepareWorkerExecutionPhase(raw, permit);
    const value: ProfileRecord = { ...header, digest: marker.digest, holder: marker.holder, state: 'ambiguous_attempt', profileId: null,
      voiceGatePassed: null, voiceGateAttempts: null, patternStatements: [], activeBiasTags: [], modelId: null, spendUsd: marker.estimateUsd,
      rowDigest: null, unknownUsage: true };
    await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      await writePhaseArtifact(tx, b.jobId, artifactFile('calibration_profile', RECORD), value);
      await writeOutcome(tx, outcomeOf('backlog', first, { reason: 'ambiguous_attempt', digest: marker.digest, spendUsd: marker.estimateUsd }));
    });
    return { state: 'ran', disposition: 'backlog' };
  }
  // 2. Strict pack read (outside every transaction), bound to the owner's baseline.
  let pack: CalibrationPack;
  try { pack = await calibrationPack(raw); }
  catch (error) {
    if (error instanceof PackChangedError) return { state: 'parked', reason: 'calibration_profile_pack_changed_restart_required' };
    return finish(outcomeOf('pack_unavailable', first));
  }
  await refreshGateway(raw);
  const settings: CalibrationSettings = { model: getChatModel(), judgeModel: TIER_DEFAULTS.utility, promptVersion: CALIBRATION_PROFILE_PROMPT_VERSION,
    budgetCap: filePlaneBudget(deps.config, BUDGET_KEY, BUDGET_DEFAULT) };
  if (![settings.model, settings.judgeModel].every(model => probeChatModel(normalizeModelId(model)).ok)) return finish(outcomeOf('provider_unavailable', first));
  const overrides = await loadPricingOverrides(raw);
  if ([settings.model, settings.judgeModel].some(model => costForUsage(model, 1, 1, 'chat', overrides) === null)) {
    return finish(outcomeOf('provider_unpriced', first));
  }
  signal?.throwIfAborted();
  if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  phase = await prepareWorkerExecutionPhase(raw, permit);
  await guard.heartbeat();
  // 3. Digest, cache, bound, marker and settled estimate: one fenced transaction immediately before the calls.
  const gate = await raw.transaction(async tx => {
    await guard.fence(tx, phase);
    const m = await measureScorecard(tx, b.sourceId);
    if (m.scorecard.resolved < CALIBRATION_MIN_RESOLVED) { await writeOutcome(tx, outcomeOf('insufficient_data', m)); return { kind: 'done' as const, m }; }
    const domainScorecards = await domainScorecardsOf(tx, m.holder, pack.domains, b.sourceId);
    const d = scorecardDigest(b.sourceId, m, domainScorecards, settings.promptVersion);
    const { indexed, row } = await indexedProfile(tx, b.sourceId, m.holder, d);
    if (row) {
      // The reused row is the CURRENT profile again (shared selection in calibration/current-profile.ts).
      await tx.executeRaw('UPDATE extract_atoms_transcript_state SET updated_at=now() WHERE source_id=$1 AND file_path=$2 AND content_hash=$3',
        [b.sourceId, profileIndexKey(m.holder), d]);
      await writePhaseArtifact(tx, b.jobId, artifactFile('calibration_profile', RECORD), { ...header, digest: d, holder: m.holder, state: 'cached',
        profileId: Number(row.id), voiceGatePassed: null, voiceGateAttempts: null, patternStatements: [], activeBiasTags: [], modelId: null,
        spendUsd: 0, rowDigest: profileRowDigest(row), unknownUsage: false } satisfies ProfileRecord);
      await writeOutcome(tx, outcomeOf('cached', m, { digest: d, profileId: Number(row.id) }));
      return { kind: 'done' as const, m };
    }
    // An index row whose profile was deleted (undo-wave, operator) no longer caches anything.
    if (indexed !== null) await tx.executeRaw('DELETE FROM extract_atoms_transcript_state WHERE source_id=$1 AND file_path=$2 AND content_hash=$3',
      [b.sourceId, profileIndexKey(m.holder), d]);
    const backlog = async (reason: string) => { await writeOutcome(tx, outcomeOf('backlog', m, { reason, digest: d })); return { kind: 'done' as const, m }; };
    if (Date.now() >= stopAt) return backlog('deadline');
    if (await unresolvedAttempts(tx, b.sourceId, attemptKey(m.holder), d.slice(0, 16)) >= MAX_CALIBRATION_UNRESOLVED_ATTEMPTS) return backlog('attempt_bound');
    if (await unresolvedAttempts(tx, b.sourceId, strikeKey(m.holder), d.slice(0, 16)) >= MAX_CALIBRATION_STRIKES) return backlog('strike_bound');
    const slots = calibrationSlots(m.holder, m.scorecard, settings);
    const estimateUsd = settledEstimate(slots, overrides);
    if (estimateUsd === null || estimateUsd > settings.budgetCap) return backlog('budget_deferred');
    await writePhaseArtifact(tx, b.jobId, artifactFile('calibration_profile', ATTEMPT),
      { ...header, digest: d, holder: m.holder, settings, slots, estimateUsd } satisfies AttemptRecord);
    await adjustAttempts(tx, b.sourceId, attemptKey(m.holder), d.slice(0, 16), 1);
    await settleSpend(tx, b, estimateUsd, settings.model, 'calibration_profile');
    return { kind: 'disclose' as const, m, d, domainScorecards, slots, estimateUsd };
  });
  if (gate.kind === 'done') return { state: 'ran', disposition: (await readPhaseArtifact<CalibrationOutcome>(raw, b.jobId,
    outcomeFile('calibration_profile', b.generation)))?.disposition ?? 'backlog' };
  // 4. The legacy generation, every request inside its settled slot.
  const tracker = new BudgetTracker({ maxCostUsd: settings.budgetCap, label: 'cycle.calibration_profile', pricingOverrides: overrides });
  const ledger = newLedger();
  let generated: Awaited<ReturnType<typeof generateProfile>> | null = null;
  try {
    generated = await withAIInvocationGuard(slotAttemptGuard(gate.slots, gate.estimateUsd, overrides, ledger),
      () => withBudgetTracker(tracker, () => generateProfile(gate.m.holder, gate.m.scorecard, gate.slots)));
  } catch (error) {
    if ((error as { name?: string })?.name === 'AbortError' && signal?.aborted) throw error; // marker stays: ambiguous on resume
    generated = null; // a judge failure aborts the legacy phase too: no row
  }
  const unknown = ledger.unknownUsage;
  const actual = unknown ? Math.max(gate.estimateUsd, tracker.totalSpent) : Math.max(0, tracker.totalSpent);
  await guard.heartbeat();
  phase = await prepareWorkerExecutionPhase(raw, permit);
  // 5. Record: the index row is claimed first (primary key), so a digest gets at most one profile row.
  const result = await raw.transaction(async tx => {
    await guard.fence(tx, phase);
    const base: ProfileRecord = { ...header, digest: gate.d, holder: gate.m.holder, state: 'provider_failed', profileId: null, voiceGatePassed: null,
      voiceGateAttempts: null, patternStatements: [], activeBiasTags: [], modelId: null, spendUsd: actual, rowDigest: null, unknownUsage: unknown };
    let value = base;
    if (generated) {
      const claimed = await tx.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
        VALUES($1,$2,$3,0,FALSE,now()) ON CONFLICT(source_id,file_path,content_hash) DO NOTHING RETURNING 1`,
      [b.sourceId, profileIndexKey(gate.m.holder), gate.d]);
      if (!claimed.length) {
        const { row } = await indexedProfile(tx, b.sourceId, gate.m.holder, gate.d);
        if (!row) throw new OperationError('conflict', 'A concurrent calibration profile index row has no profile.');
        value = { ...base, state: 'cached', profileId: Number(row.id), rowDigest: profileRowDigest(row) };
      } else {
        const sc = gate.m.scorecard;
        const [row] = await tx.executeRaw<{ id: number | string }>(`INSERT INTO calibration_profiles (source_id,holder,generated_at,published,
            total_resolved,brier,accuracy,partial_rate,grade_completion,domain_scorecards,pattern_statements,voice_gate_passed,voice_gate_attempts,
            active_bias_tags,model_id,cost_usd,judge_model_agreement)
          VALUES ($1,$2,now(),false,$3,$4,$5,$6,1.0,$7::text::jsonb,$8::text[],$9,$10,$11::text[],$12,NULL,NULL) RETURNING id`,
        [b.sourceId, gate.m.holder, sc.resolved, sc.brier, sc.accuracy, sc.partial_rate, JSON.stringify(gate.domainScorecards),
          generated.patternStatements, generated.passed, generated.attempts, generated.activeBiasTags, settings.model]);
        await tx.executeRaw('UPDATE extract_atoms_transcript_state SET fail_count=$4 WHERE source_id=$1 AND file_path=$2 AND content_hash=$3',
          [b.sourceId, profileIndexKey(gate.m.holder), gate.d, Number(row.id)]);
        const stored = await profileById(tx, Number(row.id), b.sourceId, gate.m.holder);
        if (!stored) throw new PhaseIntegrityError();
        value = { ...base, state: 'generated', profileId: Number(row.id), voiceGatePassed: generated.passed, voiceGateAttempts: generated.attempts,
          patternStatements: generated.patternStatements, activeBiasTags: generated.activeBiasTags, modelId: settings.model,
          rowDigest: profileRowDigest(stored) };
      }
    }
    await writePhaseArtifact(tx, b.jobId, artifactFile('calibration_profile', RECORD), value);
    await settleSpend(tx, b, actual - gate.estimateUsd, settings.model, 'calibration_profile');
    // Only measured usage on EVERY admitted request resolves the attempt, independent of the profile cache: a row
    // written under unknown billing (e.g. a bias-tags timeout) keeps the counter, so deleting that row (the
    // documented recovery) cannot launder a repeat paid attempt on the same digest.
    if (!unknown) await adjustAttempts(tx, b.sourceId, attemptKey(gate.m.holder), gate.d.slice(0, 16), -1);
    // A measured failure that wrote no row (e.g. a refused mid-generation request, a judge error with usage) would
    // repeat identically every cycle: count a strike on this digest.
    if (!unknown && value.profileId === null) await adjustAttempts(tx, b.sourceId, strikeKey(gate.m.holder), gate.d.slice(0, 16), 1);
    const disposition = value.state === 'generated' || value.state === 'cached' ? value.state : 'backlog';
    await writeOutcome(tx, outcomeOf(disposition, gate.m, { reason: disposition === 'backlog' ? value.state : null, digest: gate.d,
      profileId: value.profileId, spendUsd: actual }));
    return disposition;
  });
  return { state: 'ran', disposition: result };
}

const sameReal = (a: number | null, b: number | null) => a === null || b === null ? a === b : Math.fround(Number(a)) === Math.fround(Number(b));
/**
 * Read-only completion proof. `insufficient_data` holds while the re-measured
 * holder is unchanged and still under the threshold. `generated` / `cached`
 * hold only while the scorecard digest re-measured NOW (live pack == owner
 * baseline) equals the recorded digest, the index row maps it to the recorded
 * profile id, and that row carries the measured scorecard and the domain
 * scorecards (and, when generated here, the recorded generation). A row that
 * contradicts its record is `phase_integrity`.
 */
export async function verifyProtectedCalibrationProfile(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, owner?: BrainEngine): Promise<boolean> {
  const outcome = await readPhaseArtifact<CalibrationOutcome>(tx, b.jobId, outcomeFile('calibration_profile', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('calibration_profile', b));
  const m = await measureScorecard(tx, b.sourceId);
  if (outcome.disposition === 'insufficient_data') {
    if (outcome.measured?.key !== HOLDER_KEY || !(outcome.measured.resolved < CALIBRATION_MIN_RESOLVED)) throw new PhaseIntegrityError();
    return m.holder === outcome.measured.holder && m.scorecard.resolved < CALIBRATION_MIN_RESOLVED;
  }
  if (outcome.disposition !== 'generated' && outcome.disposition !== 'cached') return false;
  const rec = await readPhaseArtifact<ProfileRecord>(tx, b.jobId, artifactFile('calibration_profile', RECORD));
  if (!rec) throw new PhaseIntegrityError();
  assertHeader(rec, jobHeader('calibration_profile', b));
  if (rec.state !== outcome.disposition || rec.digest !== outcome.digest || rec.profileId === null || rec.profileId !== outcome.profileId) throw new PhaseIntegrityError();
  if (m.holder !== rec.holder || m.scorecard.resolved < CALIBRATION_MIN_RESOLVED) return false;
  let pack: CalibrationPack;
  try { pack = await calibrationPack(owner); } catch { return false; }
  const domainScorecards = await domainScorecardsOf(tx, m.holder, pack.domains, b.sourceId);
  if (scorecardDigest(b.sourceId, m, domainScorecards, CALIBRATION_PROFILE_PROMPT_VERSION) !== rec.digest) return false;
  const { indexed, row } = await indexedProfile(tx, b.sourceId, m.holder, rec.digest);
  if (indexed === null) return false;
  if (indexed !== rec.profileId) {
    // A re-index after the documented delete is legitimate (not proven); an index pointing away from a LIVE recorded row is not.
    if (await profileById(tx, rec.profileId, b.sourceId, m.holder)) throw new PhaseIntegrityError();
    return false;
  }
  if (!row) return false;
  if (!rec.rowDigest || profileRowDigest(row) !== rec.rowDigest) throw new PhaseIntegrityError();
  const sc = m.scorecard;
  if (Number(row.total_resolved) !== sc.resolved || !sameReal(row.brier, sc.brier) || !sameReal(row.accuracy, sc.accuracy)
    || !sameReal(row.partial_rate, sc.partial_rate) || stableJson(row.domain_scorecards) !== stableJson(domainScorecards)) throw new PhaseIntegrityError();
  if (rec.state === 'generated' && (stableJson(row.pattern_statements) !== stableJson(rec.patternStatements)
    || stableJson(row.active_bias_tags) !== stableJson(rec.activeBiasTags) || row.voice_gate_passed !== rec.voiceGatePassed
    || Number(row.voice_gate_attempts) !== rec.voiceGateAttempts || row.model_id !== rec.modelId)) throw new PhaseIntegrityError();
  // Recorded content digests exclude `published` (user action may change it).
  return true;
}

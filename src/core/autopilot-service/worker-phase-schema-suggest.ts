/**
 * Protected `schema-suggest` cycle phase (Track D6): the legacy passive schema
 * suggestion, retained as a bounded protected audit/candidate ARTIFACT on the
 * job (not canonical user data, not a page, no filesystem write).
 *
 * Native route measured before building (cycle/schema-suggest.ts ->
 * schema-pack/suggest.ts runSuggest -> detect.ts runDetect): deterministic SQL
 * over the source's live pages (slug-prefix clusters with >= 5 pages, the
 * threshold trigger; type distribution), reshaped into `add_type` suggestions
 * at confidence 0.5. The gateway branch is heuristic-only in this engine: with
 * or without a chat provider it makes NO provider call. Its only side effect is
 * one `cycle:schema-suggest` line appended to the local audit directory
 * (schema-events-<week>.jsonl, verb/outcome/flags only).
 *
 * The adapter runs the same library with the heuristic passed explicitly as
 * the suggestion function, so it can never reach a provider even if the
 * library's gateway branch changes; it is scoped to the bound source and to the
 * remote principal's read projection (private pages excluded unless the brain
 * exposes them to remote reads), measured inside the fenced transaction. The
 * candidate output (counts, suggestions, candidate manifest; library notes are
 * environment text and excluded) is the protected artifact: it is embedded in
 * the insert-once outcome under the reserved phase prefix (one atomic write, so
 * a resume can never meet a stale half), bounded to SCHEMA_SUGGEST_ARTIFACT_BYTES (the artifact budget minus the envelope),
 * with its own sha256 recorded beside it. The legacy local audit line is NOT written: the
 * artifact is the audit record. The verifier re-proves the artifact digest and
 * re-measures the trigger in the completion transaction; a brain that changed
 * since is "not proven", never success.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { sha256, stableJson } from '../persistence/digest.ts';
import { resolveExcludePrivatePages } from '../search/private-visibility.ts';
import { heuristicSuggestions, runSuggest, type Suggestion } from '../schema-pack/suggest.ts';
import { runDetect, type DetectResult } from '../schema-pack/detect.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, readPhaseArtifact, writePhaseArtifact,
  type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';
import { MAX_ARTIFACT_BYTES } from './extraction-plan.ts';

/** Bytes reserved in the outcome for the header, disposition, digest and JSON keys around the candidates. */
export const SCHEMA_SUGGEST_ENVELOPE_BYTES = 4096;
/** The candidate artifact budget, derived from the outcome's artifact budget minus its envelope. */
export const SCHEMA_SUGGEST_ARTIFACT_BYTES = MAX_ARTIFACT_BYTES - SCHEMA_SUGGEST_ENVELOPE_BYTES;
const PHASE = 'schema-suggest' as const;

export interface SchemaSuggestCandidates extends PhaseHeader {
  sourceId: string; excludePrivate: boolean;
  totalPages: number; typedPages: number; untypedPages: number;
  suggestions: Suggestion[];
  candidate: DetectResult['candidate'];
}
export interface SchemaSuggestOutcome extends PhaseHeader {
  disposition: 'suggested' | 'oversized';
  suggestions: number;
  /** The candidate artifact and its digest (sha256 of its canonical JSON); null when oversized. */
  artifact: { sha256: string; bytes: number; candidates: SchemaSuggestCandidates } | null;
}

/** `lock`: the writer transaction holds the source row FOR SHARE (a READ ONLY verifier cannot). */
async function measureCandidates(db: BrainEngine, b: Readonly<WorkerExecutionBinding>, lock = false): Promise<SchemaSuggestCandidates> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>(
    `SELECT incarnation,archived FROM sources WHERE id=$1${lock ? ' FOR SHARE' : ''}`, [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  const excludePrivate = await resolveExcludePrivatePages(db, true);
  let detected: DetectResult | undefined;
  // The heuristic is passed explicitly: this adapter never reaches a provider.
  const result = await runSuggest(db, { sourceId: b.sourceId, excludePrivate,
    suggestFn: async input => { detected = input.detected; return heuristicSuggestions(input.detected); } });
  // runSuggest always calls suggestFn when given; re-detect only if a library change ever skips it.
  const d = detected ?? await runDetect(db, { sourceId: b.sourceId, maxTypes: 50, excludePrivate });
  return { ...phaseHeader(PHASE, b), sourceId: b.sourceId, excludePrivate, totalPages: d.total_pages, typedPages: d.typed_pages,
    untypedPages: d.untyped_pages, suggestions: result.suggestions, candidate: d.candidate };
}

/** The bounded outcome: candidates beyond the budget (or an outcome that would not fit) are recorded `oversized`, never thrown. */
export function schemaSuggestOutcome(header: PhaseHeader, candidates: SchemaSuggestCandidates): SchemaSuggestOutcome {
  const text = stableJson(candidates);
  const bytes = Buffer.byteLength(text);
  const oversized: SchemaSuggestOutcome = { ...header, disposition: 'oversized', suggestions: candidates.suggestions.length, artifact: null };
  if (bytes > SCHEMA_SUGGEST_ARTIFACT_BYTES) return oversized;
  const outcome: SchemaSuggestOutcome = { ...header, disposition: 'suggested', suggestions: candidates.suggestions.length,
    artifact: { sha256: sha256(Buffer.from(text)), bytes, candidates } };
  return Buffer.byteLength(stableJson(outcome)) <= MAX_ARTIFACT_BYTES ? outcome : oversized;
}

export async function runProtectedSchemaSuggest(raw: BrainEngine, permit: WorkerExecutionPermit, guard: PhaseFence): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const live = await prepareWorkerExecutionPhase(raw, permit);
  return raw.transaction(async (tx): Promise<PhaseRunResult> => {
    await guard.fence(tx, live); // live permit + this claim's cycle lock + claimed job row, FOR SHARE
    // Measured HERE, at the permit-checked point; the artifact is exactly what was measured.
    const candidates = await measureCandidates(tx, b, true);
    const outcome = schemaSuggestOutcome(phaseHeader(PHASE, b), candidates);
    await writePhaseArtifact(tx, b.jobId, outcomeFile(PHASE, b.generation), outcome);
    return { state: 'ran', disposition: outcome.disposition };
  });
}

/** Read-only completion proof: the artifact still has its recorded digest and the trigger re-measures identically. */
export async function verifyProtectedSchemaSuggest(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<SchemaSuggestOutcome>(tx, b.jobId, outcomeFile(PHASE, b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader(PHASE, b));
  if (outcome.disposition !== 'suggested' || !outcome.artifact || !outcome.artifact.candidates) return false;
  const recorded = outcome.artifact.candidates;
  assertHeader(recorded, phaseHeader(PHASE, b));
  const text = stableJson(recorded);
  if (sha256(Buffer.from(text)) !== outcome.artifact.sha256 || Buffer.byteLength(text) !== outcome.artifact.bytes
    || recorded.suggestions?.length !== outcome.suggestions) return false;
  return stableJson(await measureCandidates(tx, b)) === text;
}

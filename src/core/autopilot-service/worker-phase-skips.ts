/**
 * Protected genuine-skip phase adapters (Track D2).
 *
 * Census phases whose correct protected behaviour is the skip the legacy cycle
 * already takes, proven per claim generation instead of assumed:
 *  - lint, backlinks, sync, synthesize, extract, patterns: `no_brain_dir`. The
 *    legacy handler's effective checkout for this job is null (source-bound
 *    input: the source's local_path; otherwise the input's repoPath, else the
 *    `sync.repo_path` config) AND the bound source has no local_path.
 *  - synthesize_concepts: `not_in_active_pack`. The active pack resolves (a
 *    resolution failure is NOT proof, unlike the legacy gate) and does not
 *    declare the phase.
 *  - enrich_thin, skillopt, drift: `disabled`. Their DB-plane enable key reads
 *    as OFF under the phase's own predicate (cycle/phase-gates.ts).
 *
 * The adapter performs no filesystem, provider or page work. It measures the
 * condition inside the transaction that re-asserts the live permit phase and
 * records it insert-once as this generation's outcome. When the condition does
 * NOT hold the phase is real work that is not migrated: the job parks with a
 * bounded `<phase>_<condition>` reason and nothing is recorded (the pump also
 * checks every planned skip before any adapter runs). The verifier accepts only
 * a recorded measurement that proves the skip AND re-measures it in the
 * completion transaction.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { PHASE_ENABLE_GATES, readActivePackPhases, type EnableGatedPhase } from '../cycle/phase-gates.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, PROTECTED_PHASES, readOriginalCycleInput, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader, type ProtectedPhase } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export type SkipPhase = Exclude<ProtectedPhase, 'extract_facts' | 'extract_atoms'>;
type Gate = 'checkout' | 'pack' | 'flag';
const GATES: Readonly<Record<SkipPhase, Gate>> = Object.freeze({
  lint: 'checkout', backlinks: 'checkout', sync: 'checkout', synthesize: 'checkout', extract: 'checkout', patterns: 'checkout',
  synthesize_concepts: 'pack', drift: 'flag', enrich_thin: 'flag', skillopt: 'flag',
});
export const SKIP_PHASES = PROTECTED_PHASES.filter((p): p is SkipPhase => p in GATES);
const DISPOSITION = { checkout: 'no_brain_dir', pack: 'not_in_active_pack', flag: 'disabled' } as const;

export type SkipMeasurement =
  | { gate: 'checkout'; sourceBound: boolean; sourceLocalPath: string | null; inputRepoPath: string | null; configRepoPath: string | null }
  | { gate: 'pack'; pack: string | null; declared: string[] | null }
  | { gate: 'flag'; key: string; value: string | null };
export interface SkipOutcome extends PhaseHeader { disposition: string; measured: SkipMeasurement; }

const configValue = async (db: Pick<BrainEngine, 'executeRaw'>, key: string) =>
  (await db.executeRaw<{ value: string }>('SELECT value FROM config WHERE key=$1', [key]))[0]?.value ?? null;

/** File-plane pack read (outside any transaction); null fields = unresolved, never "not declared". */
async function measurePack(): Promise<SkipMeasurement> {
  try { const { identity, phases } = await readActivePackPhases(); return { gate: 'pack', pack: identity, declared: [...phases].sort() }; }
  catch { return { gate: 'pack', pack: null, declared: null }; }
}

async function measure(phase: SkipPhase, db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>,
  data: Record<string, unknown>, pack?: SkipMeasurement): Promise<SkipMeasurement> {
  const gate = GATES[phase];
  if (gate === 'pack') return pack ?? measurePack();
  if (gate === 'flag') {
    const { key } = PHASE_ENABLE_GATES[phase as EnableGatedPhase];
    return { gate, key, value: await configValue(db, key) };
  }
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean; local_path: string | null }>(
    'SELECT incarnation,archived,local_path FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  return { gate, sourceBound: data.source_id !== undefined, sourceLocalPath: source.local_path ?? null,
    inputRepoPath: typeof data.repoPath === 'string' ? data.repoPath : null, configRepoPath: await configValue(db, 'sync.repo_path') };
}

const exactKeys = (value: object, keys: string[]) => Object.keys(value).sort().join() === [...keys].sort().join();
/** null when the measurement proves the genuine skip; otherwise the bounded park reason. */
export function skipRefusal(phase: SkipPhase, m: SkipMeasurement | null | undefined): string | null {
  const gate = GATES[phase];
  const malformed = `${phase}_measurement_invalid`;
  if (!m || typeof m !== 'object' || m.gate !== gate) return malformed;
  if (m.gate === 'checkout') {
    if (!exactKeys(m, ['gate', 'sourceBound', 'sourceLocalPath', 'inputRepoPath', 'configRepoPath'])
      || typeof m.sourceBound !== 'boolean') return malformed;
    // The legacy handler's checkout for this job, plus the bound source's own (as extract_facts/atoms gate it).
    const legacy = m.sourceBound ? (m.sourceLocalPath || null) : (m.inputRepoPath ?? m.configRepoPath);
    return legacy !== null || m.sourceLocalPath ? `${phase}_checkout_present` : null;
  }
  if (m.gate === 'pack') {
    if (!exactKeys(m, ['gate', 'pack', 'declared'])) return malformed;
    if (typeof m.pack !== 'string' || !Array.isArray(m.declared)) return `${phase}_pack_unresolved`;
    return m.declared.includes(phase) ? `${phase}_declared_by_pack` : null;
  }
  const spec = PHASE_ENABLE_GATES[phase as EnableGatedPhase];
  if (!exactKeys(m, ['gate', 'key', 'value']) || m.key !== spec.key || (m.value !== null && typeof m.value !== 'string')) return malformed;
  return spec.enabled(m.value) ? `${phase}_enabled` : null;
}

/** First planned skip phase whose condition does not hold now (read-only, before any adapter runs). */
export async function plannedSkipRefusal(raw: BrainEngine, b: Readonly<WorkerExecutionBinding>,
  phases: readonly string[]): Promise<string | null> {
  const planned = SKIP_PHASES.filter(p => phases.includes(p));
  if (!planned.length) return null;
  const data = await readOriginalCycleInput(raw, b);
  for (const phase of planned) {
    const refusal = skipRefusal(phase, await measure(phase, raw, b, data));
    if (refusal) return refusal;
  }
  return null;
}

export async function runProtectedSkip(phase: SkipPhase, raw: BrainEngine, permit: WorkerExecutionPermit,
  guard: PhaseFence): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const data = await readOriginalCycleInput(raw, b);
  const pack = GATES[phase] === 'pack' ? await measurePack() : undefined;
  const live = await prepareWorkerExecutionPhase(raw, permit);
  return raw.transaction(async (tx): Promise<PhaseRunResult> => {
    await guard.fence(tx, live); // live permit + this claim's cycle lock + claimed job row, FOR SHARE
    const measured = await measure(phase, tx, b, data, pack);
    const refusal = skipRefusal(phase, measured);
    if (refusal) return { state: 'parked', reason: refusal };
    const outcome: SkipOutcome = { ...phaseHeader(phase, b), disposition: DISPOSITION[GATES[phase]], measured };
    await writePhaseArtifact(tx, b.jobId, outcomeFile(phase, b.generation), outcome);
    return { state: 'ran', disposition: outcome.disposition };
  });
}

/**
 * Read-only completion proof: this generation's recorded measurement proves the
 * skip, and a fresh measurement in the completion transaction still does (a
 * checkout, pack declaration or enable key that appeared since is real work).
 */
export async function verifyProtectedSkip(phase: SkipPhase, tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<SkipOutcome>(tx, b.jobId, outcomeFile(phase, b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader(phase, b));
  if (outcome.disposition !== DISPOSITION[GATES[phase]] || skipRefusal(phase, outcome.measured) !== null) return false;
  const now = await measure(phase, tx, b, await readOriginalCycleInput(tx, b));
  return skipRefusal(phase, now) === null;
}

/**
 * Protected genuine-skip phase adapters (Track D2).
 *
 * Census phases whose correct protected behaviour is the skip the legacy cycle
 * already takes, proven per claim generation instead of assumed:
 *  - lint, backlinks, sync, synthesize, extract, patterns: `no_brain_dir`. The
 *    legacy handler's effective checkout for this job is null (source-bound
 *    input: the source's local_path; otherwise the input's repoPath, else the
 *    `sync.repo_path` config) AND the bound source has no local_path.
 *  - synthesize_concepts: `not_in_active_pack`. The owner-resolved pack
 *    measurement (identity + manifest digests + declared phases, bound once per
 *    raw engine by bindProtectedPackSource; the cycle pack gate's resolver) is
 *    present and does not declare the phase. A resolution failure is NOT proof.
 *  - enrich_thin, skillopt, drift: `disabled`. Their DB-plane enable key reads
 *    as OFF under the phase's own predicate (cycle/phase-gates.ts).
 *
 * The adapter performs no filesystem, provider or page work. It measures the
 * condition (config through tx.getConfig, the checkout through the handler's
 * own legacyCycleCheckoutInputs) inside the transaction that re-asserts the
 * live permit phase and
 * records it insert-once as this generation's outcome. When the condition does
 * NOT hold the phase is real work that is not migrated: the job parks with a
 * bounded `<phase>_<condition>` reason and nothing is recorded (the pump also
 * checks every planned skip before any adapter runs). The verifier accepts only
 * a recorded measurement that proves the skip AND re-measures it in the
 * completion transaction.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { stableJson } from '../persistence/digest.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { legacyCycleBrainDir, legacyCycleCheckoutInputs, measureCyclePack, PHASE_ENABLE_GATES,
  type EnableGatedPhase, type PackMeasurement } from '../cycle/phase-gates.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, PROTECTED_PHASES, readOriginalCycleInput, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader, type ProtectedPhase } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export type SkipPhase = Exclude<ProtectedPhase, 'extract_facts' | 'extract_atoms'
  | 'resolve_symbol_edges' | 'recompute_emotional_weight' | 'orphans' // D3 derived adapters: worker-phase-derived.ts / worker-phase-orphans.ts
  | 'consolidate' | 'propose_takes' // D4 takes adapters: worker-phase-consolidate.ts / worker-phase-propose.ts
  | 'grade_takes' | 'calibration_profile' // D4b: worker-phase-grade.ts / worker-phase-calibration.ts
  | 'embed' | 'schema-suggest' | 'purge' // D6 maintenance adapters: worker-phase-embed.ts / -schema-suggest.ts / -purge.ts
  | 'conversation_facts_backfill'>; // D5: worker-phase-conversation-facts.ts
type Gate = 'checkout' | 'pack' | 'flag';
const GATES: Readonly<Record<SkipPhase, Gate>> = Object.freeze({
  lint: 'checkout', backlinks: 'checkout', sync: 'checkout', synthesize: 'checkout', extract: 'checkout', patterns: 'checkout',
  synthesize_concepts: 'pack', drift: 'flag', enrich_thin: 'flag', skillopt: 'flag',
});
export const SKIP_PHASES = PROTECTED_PHASES.filter((p): p is SkipPhase => p in GATES);
const DISPOSITION = { checkout: 'no_brain_dir', pack: 'not_in_active_pack', flag: 'disabled' } as const;

export type SkipMeasurement =
  | { gate: 'checkout'; sourceBound: boolean; sourceLocalPath: string | null; inputRepoPath: string | null; configRepoPath: string | null }
  | { gate: 'pack'; pack: PackMeasurement | null; changed?: true }
  | { gate: 'flag'; key: string; value: string | null };
export interface SkipOutcome extends PhaseHeader { disposition: string; measured: SkipMeasurement; }

type PackSource = () => Promise<PackMeasurement>;
const packSources = new WeakMap<BrainEngine, PackSource>();
/** Owner-only, once per raw engine: the pack measurement the protected skip proofs compare against. */
export function bindProtectedPackSource(raw: BrainEngine, source: PackSource): void {
  if (isDeploymentRuntime(raw)) throw new OperationError('permission_denied', 'A current owner-bound native worker execution permit is required.');
  if (packSources.has(raw)) throw new OperationError('worker_binding_changed', 'The protected worker runtime is immutable until engine restart.');
  packSources.set(raw, source);
}
/** Production source: resolved once (manifest files read once), then frozen for the runtime's life; a failure is retried. */
export function ownerPackSource(): PackSource {
  let once: Promise<PackMeasurement> | undefined;
  return () => (once ??= measureCyclePack().then(m => Object.freeze({ ...m, declared: Object.freeze([...m.declared]) as string[] }),
    (error: unknown) => { once = undefined; throw error; }));
}
/** The live pack no longer equals the owner's baseline: nothing pack-gated may run until the worker restarts. */
export class PackChangedError extends OperationError {
  constructor() { super('pack_changed_restart_required', 'The active schema pack changed since the protected runtime resolved it; restart the worker.'); }
}
const canonical = (m: PackMeasurement): PackMeasurement => ({ identity: m.identity, manifestSha8: m.manifestSha8,
  aliasClosureHash: m.aliasClosureHash, declared: [...m.declared].sort() });
/**
 * The ONE strict protected pack read (extract_atoms' gate and synthesize_concepts' proof). The owner's bound
 * measurement is the BASELINE; every call also re-reads the live pack (measureCyclePack) and returns the
 * baseline only when the two are identical. Throws when no source is bound or the pack cannot be resolved
 * (never "not declared" by default) and PackChangedError when the live pack differs from the baseline.
 */
export async function ownerPackMeasurement(owner: BrainEngine | undefined): Promise<PackMeasurement> {
  const source = owner && packSources.get(owner);
  if (!source) throw new OperationError('pack_unavailable', 'No owner-bound schema pack measurement is installed.');
  const baseline = canonical(await source());
  const live = canonical(await measureCyclePack());
  if (stableJson(live) !== stableJson(baseline)) throw new PackChangedError();
  return baseline;
}
async function measurePack(owner: BrainEngine | undefined): Promise<SkipMeasurement> {
  try { return { gate: 'pack', pack: await ownerPackMeasurement(owner) }; }
  catch (error) { return error instanceof PackChangedError ? { gate: 'pack', pack: null, changed: true } : { gate: 'pack', pack: null }; }
}

async function measure(phase: SkipPhase, db: BrainEngine, b: Readonly<WorkerExecutionBinding>,
  data: Record<string, unknown>, owner: BrainEngine | undefined): Promise<SkipMeasurement> {
  const gate = GATES[phase];
  if (gate === 'pack') return measurePack(owner);
  if (gate === 'flag') {
    const { key } = PHASE_ENABLE_GATES[phase as EnableGatedPhase];
    return { gate, key, value: (await db.getConfig(key)) ?? null }; // the call the legacy wrapper makes
  }
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean; local_path: string | null }>(
    'SELECT incarnation,archived,local_path FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  return { gate, ...(await legacyCycleCheckoutInputs(data, db)), sourceLocalPath: source.local_path ?? null };
}

const exactKeys = (value: object, keys: string[]) => Object.keys(value).sort().join() === [...keys].sort().join();
/** null when the measurement proves the genuine skip; otherwise the bounded park reason. */
export function skipRefusal(phase: SkipPhase, m: SkipMeasurement | null | undefined): string | null {
  const gate = GATES[phase];
  const malformed = `${phase}_measurement_invalid`;
  if (!m || typeof m !== 'object' || m.gate !== gate) return malformed;
  if (m.gate === 'checkout') {
    if (!exactKeys(m, ['gate', 'sourceBound', 'sourceLocalPath', 'inputRepoPath', 'configRepoPath'])
      || typeof m.sourceBound !== 'boolean' || (m.inputRepoPath !== null && m.configRepoPath !== null)) return malformed;
    // The legacy handler's checkout for this job, plus the bound source's own (as extract_facts/atoms gate it).
    return legacyCycleBrainDir(m, m.sourceLocalPath) !== null || m.sourceLocalPath ? `${phase}_checkout_present` : null;
  }
  if (m.gate === 'pack') {
    if (m.changed === true && m.pack === null && exactKeys(m, ['gate', 'pack', 'changed'])) return `${phase}_pack_changed_restart_required`;
    if (!exactKeys(m, ['gate', 'pack'])) return malformed;
    if (m.pack === null) return `${phase}_pack_unresolved`;
    const p = m.pack;
    if (!p || typeof p !== 'object' || !exactKeys(p, ['identity', 'manifestSha8', 'aliasClosureHash', 'declared'])
      || typeof p.identity !== 'string' || typeof p.manifestSha8 !== 'string' || typeof p.aliasClosureHash !== 'string'
      || !Array.isArray(p.declared) || !p.declared.every(d => typeof d === 'string')) return malformed;
    return p.declared.includes(phase) ? `${phase}_declared_by_pack` : null;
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
    const refusal = skipRefusal(phase, await measure(phase, raw, b, data, raw));
    if (refusal) return refusal;
  }
  return null;
}

export async function runProtectedSkip(phase: SkipPhase, raw: BrainEngine, permit: WorkerExecutionPermit,
  guard: PhaseFence): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const data = await readOriginalCycleInput(raw, b);
  const live = await prepareWorkerExecutionPhase(raw, permit);
  return raw.transaction(async (tx): Promise<PhaseRunResult> => {
    await guard.fence(tx, live); // live permit + this claim's cycle lock + claimed job row, FOR SHARE
    // Measured HERE, at the permit-checked point; the record is exactly what was measured.
    const measured = await measure(phase, tx, b, data, raw);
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
 * A pack proof must equal the owner's current pack measurement exactly.
 */
export async function verifyProtectedSkip(phase: SkipPhase, tx: BrainEngine, b: Readonly<WorkerExecutionBinding>,
  owner?: BrainEngine): Promise<boolean> {
  const outcome = await readPhaseArtifact<SkipOutcome>(tx, b.jobId, outcomeFile(phase, b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader(phase, b));
  if (outcome.disposition !== DISPOSITION[GATES[phase]] || skipRefusal(phase, outcome.measured) !== null) return false;
  const now = await measure(phase, tx, b, await readOriginalCycleInput(tx, b), owner);
  if (now.gate === 'pack' && stableJson(now) !== stableJson(outcome.measured)) return false;
  return skipRefusal(phase, now) === null;
}

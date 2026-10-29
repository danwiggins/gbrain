/**
 * Cycle phase gates as ONE shared definition.
 *
 * The legacy phase wrappers (enrich_thin, skillopt, drift) and the protected
 * worker's genuine-skip proofs (autopilot-service/worker-phase-skips.ts) read
 * the same enable predicates, so a recorded "the phase would have skipped" can
 * never drift from what the phase itself decides. packDeclaresPhase (cycle.ts)
 * and the protected pack proof share resolveCyclePack; the autopilot-cycle
 * handler and the protected checkout proof share legacyCycleCheckoutInputs.
 */

const OFF_SPELLINGS = ['false', '0', 'no', 'off', ''];

/** Default-OFF phases whose wrapper returns a disabled skip unless its DB-plane config key enables it. */
export const PHASE_ENABLE_GATES = Object.freeze({
  // Any spelling other than an OFF spelling enables it (enrich-thin.ts loadCfg).
  enrich_thin: { key: 'cycle.enrich_thin.enabled', enabled: (value: string | null) => value != null && !OFF_SPELLINGS.includes(value.trim().toLowerCase()) },
  // Exactly 'true' enables it.
  skillopt: { key: 'cycle.skillopt.enabled', enabled: (value: string | null) => value === 'true' },
  drift: { key: 'dream.drift.enabled', enabled: (value: string | null) => value === 'true' },
});
export type EnableGatedPhase = keyof typeof PHASE_ENABLE_GATES;
/** conversation_facts_backfill's on/off key (conversation-facts-backfill.ts loadCfg and the protected D5 adapter): any non-OFF spelling enables. */
export const CONVERSATION_FACTS_BACKFILL_GATE = Object.freeze({ key: 'cycle.conversation_facts_backfill.enabled',
  enabled: (value: string | null) => value != null && !OFF_SPELLINGS.includes(value.trim().toLowerCase()) });

/** The active pack's identity, manifest digests and declared cycle phases (a versioned measurement). */
export interface PackMeasurement { identity: string; manifestSha8: string; aliasClosureHash: string; declared: string[]; }

/**
 * The cycle pack gate's resolver: file-plane config + env, local trust. The
 * DB-plane `schema_pack` key is NOT a tier here (packDeclaresPhase never passed
 * it). Throws when the pack cannot be resolved; packDeclaresPhase maps that to
 * "not declared", a protected proof must not.
 */
export async function resolveCyclePack(fresh = false) {
  const { loadActivePack } = await import('../schema-pack/load-active.ts');
  const { loadConfig } = await import('../config.ts');
  return loadActivePack({ cfg: loadConfig(), remote: false, fresh });
}
/** Always a fresh read of the manifest bytes (bypasses the registry's stat-TTL cache). */
export async function measureCyclePack(): Promise<PackMeasurement> {
  const resolved = await resolveCyclePack(true);
  return { identity: resolved.identity, manifestSha8: resolved.manifest_sha8, aliasClosureHash: resolved.alias_closure_hash,
    declared: [...(resolved.manifest.phases ?? [])].map(String).sort() };
}

/** What the legacy autopilot-cycle handler reads to choose its checkout (jobs.ts). */
export interface CycleCheckoutInputs { sourceBound: boolean; inputRepoPath: string | null; configRepoPath: string | null; }
/** `sync.repo_path` is consulted only when the input carries no string repoPath, exactly as the handler does. */
export async function legacyCycleCheckoutInputs(data: Record<string, unknown>,
  config: { getConfig(key: string): Promise<string | null> }): Promise<CycleCheckoutInputs> {
  const inputRepoPath = typeof data.repoPath === 'string' ? data.repoPath : null;
  return { sourceBound: data.source_id !== undefined && data.source_id !== null, inputRepoPath,
    configRepoPath: inputRepoPath === null ? (await config.getConfig('sync.repo_path')) ?? null : null };
}
/**
 * The handler's effective checkout: a bound source's own non-empty local_path, else the global repo path.
 * `sourceBound` differs from the handler's old truthiness test only for '' / 0 / false, which the handler
 * dead-letters (invalid source_id) and protected admission refuses before this runs; '' local_path → null
 * is the handler's existing normalization.
 */
export function legacyCycleBrainDir(inputs: CycleCheckoutInputs, sourceLocalPath: string | null): string | null {
  return inputs.sourceBound ? (sourceLocalPath || null) : (inputs.inputRepoPath ?? inputs.configRepoPath);
}

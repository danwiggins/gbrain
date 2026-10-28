/**
 * Cycle phase gates as ONE shared definition.
 *
 * The legacy phase wrappers (enrich_thin, skillopt, drift) and the protected
 * worker's genuine-skip proofs (autopilot-service/worker-phase-skips.ts) read
 * the same enable predicates, so a recorded "the phase would have skipped" can
 * never drift from what the phase itself decides. readActivePackPhases mirrors
 * cycle.ts packDeclaresPhase (source-pinned there by test/cycle-pack-gating);
 * test/autopilot-worker-phase-skips.serial.test.ts pins their agreement.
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

/**
 * The active schema pack's identity and declared cycle phases, resolved exactly
 * as packDeclaresPhase resolves it (file-plane config, local trust). Throws
 * when the pack cannot be resolved; the legacy gate maps that to "not
 * declared", a protected proof must not.
 */
export async function readActivePackPhases(): Promise<{ identity: string; phases: string[] }> {
  const { loadActivePack } = await import('../schema-pack/load-active.ts');
  const { loadConfig } = await import('../config.ts');
  const resolved = await loadActivePack({ cfg: loadConfig(), remote: false });
  return { identity: resolved.identity, phases: [...(resolved.manifest.phases ?? [])].map(String) };
}

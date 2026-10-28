/**
 * extract_atoms run settings + budget tracker, shared by the cycle phase and the
 * protected worker phase adapter (src/core/autopilot-service/worker-phase-atoms.ts)
 * so the two can never resolve a different model, cap, input/output bound or cost
 * gate for the same configuration. Pure move out of extract-atoms.ts.
 */
import type { BrainEngine } from '../engine.ts';
import { BudgetTracker, loadPricingOverrides } from '../budget/budget-tracker.ts';
import { resolveExtractAtomsCostGate, resolveEmbedModelForCostGate } from './extract-atoms-cost-gate.ts';
import { resolveTierDefault } from '../model-config.ts';

export const DEFAULT_BUDGET_USD = 0.3;
// #4529 + #4540: per-item extractor caps, overridable via
// cycle.extract_atoms.* config keys (max_input_chars — with the #4529
// legacy alias max_source_chars — plus max_output_tokens / pacing_ms).
// Exported so tests pin the defaults instead of re-hardcoding the literals.
export const DEFAULT_EXTRACT_MAX_INPUT_CHARS = 50_000;
export const DEFAULT_EXTRACT_MAX_OUTPUT_TOKENS = 4096;

/**
 * The exact two-step model resolution `runPhaseExtractAtoms` uses:
 * `models.dream.extract_atoms` DB config wins if set (same plain-`||`
 * truthiness as always — a whitespace-only value IS "configured"), else the
 * key-aware `resolveTierDefault('utility')`. Deliberately NOT
 * `resolveModel()`'s fuller chain (which also honors `models.tier.utility`,
 * `models.default`, and an env var) — extract_atoms has never read those, and
 * unifying the two behaviors is a separate, larger change. Exported so
 * `gbrain models` can report the actual routing instead of a generic chain
 * that can diverge from it in partially-configured installs; `source` comes
 * from the SAME call as `model` so the report's attribution can never
 * disagree with the resolved value. Fail-soft: a throwing config read routes
 * to the tier default (the same end state runPhaseExtractAtoms's config-read
 * try/catch has always produced).
 */
export async function resolveExtractAtomsModelWithSource(
  engine: BrainEngine,
): Promise<{ model: string; source: 'config' | 'tier_default' }> {
  let configuredModel: string | null = null;
  try {
    configuredModel = await engine.getConfig('models.dream.extract_atoms');
  } catch {
    // Fail-soft — fall through to the tier default.
  }
  return configuredModel
    ? { model: configuredModel, source: 'config' }
    : { model: resolveTierDefault('utility'), source: 'tier_default' };
}

/** String-returning wrapper for runtime callers (`runPhaseExtractAtoms`). */
export async function resolveExtractAtomsModel(engine: BrainEngine): Promise<string> {
  return (await resolveExtractAtomsModelWithSource(engine)).model;
}

export interface ExtractAtomsSettings {
  model: string;
  budgetCap: number;
  /** Operator SET cycle.extract_atoms.budget_usd (keeps the cap over an unpriced embed route). */
  explicitBudget: boolean;
  maxInputChars: number;
  maxOutputTokens: number;
  pacingMs: number;
}

/** Config-plane settings for one run. Fail-soft: any read failure keeps the safe defaults. */
export async function resolveExtractAtomsSettings(engine: BrainEngine): Promise<ExtractAtomsSettings> {
  // #3813: key-aware tier default, not a hardcoded Anthropic model — an
  // OPENAI_API_KEY-only install must not route to an unservable provider.
  // Pre-computed so a config-read failure inside the try below (caught, see
  // "Keep safe defaults" comment) still leaves extractModel on this default,
  // matching the pre-refactor fail-soft behavior exactly.
  let extractModel = resolveTierDefault('utility');
  let budgetCap = DEFAULT_BUDGET_USD;
  let explicitBudget = false; // operator SET cycle.extract_atoms.budget_usd
  // #4529/#4540: the per-item input/output caps were hardcoded (slice(0, 50_000) +
  // maxTokens: 4096). Operators on small-context or thinking models need to
  // shrink/grow both without a code change; defaults are unchanged.
  let maxInputChars = DEFAULT_EXTRACT_MAX_INPUT_CHARS;
  let maxOutputTokens = DEFAULT_EXTRACT_MAX_OUTPUT_TOKENS;
  let pacingMs = 0;
  try {
    extractModel = await resolveExtractAtomsModel(engine);
    const configuredBudget = await engine.getConfig('cycle.extract_atoms.budget_usd');
    if (configuredBudget) {
      const n = Number(configuredBudget);
      if (Number.isFinite(n) && n > 0) { budgetCap = n; explicitBudget = true; }
    }
    // #4529: legacy input-cap key (its own floor of 500 chars, as landed).
    // Read FIRST so the newer #4540 max_input_chars key below wins when
    // both are set — they name the same knob.
    const configuredMaxSourceChars = await engine.getConfig('cycle.extract_atoms.max_source_chars');
    if (configuredMaxSourceChars) {
      const n = Number(configuredMaxSourceChars);
      if (Number.isFinite(n) && n >= 500) maxInputChars = Math.floor(n);
    }
    const configuredMaxInput = await engine.getConfig('cycle.extract_atoms.max_input_chars');
    if (configuredMaxInput) {
      const n = Number(configuredMaxInput);
      // Floor of 1000 chars: below that the extractor sees a fragment too
      // small to yield atoms and every page burns budget for nothing.
      if (Number.isFinite(n) && n >= 1_000) maxInputChars = Math.floor(n);
    }
    const configuredMaxOutput = await engine.getConfig('cycle.extract_atoms.max_output_tokens');
    if (configuredMaxOutput) {
      const n = Number(configuredMaxOutput);
      // Floor of 256 tokens mirrors dream.triage.max_tokens: a smaller cap
      // truncates every response into the malformed-output failure path.
      if (Number.isFinite(n) && n >= 256) maxOutputTokens = Math.floor(n);
    }
    // Optional per-item pacing sleep (ms) so a large backlog doesn't hammer
    // a local/self-hosted provider back-to-back. 0 (default) = no pacing.
    const configuredPacing = await engine.getConfig('cycle.extract_atoms.pacing_ms');
    if (configuredPacing) {
      const n = Number(configuredPacing);
      if (Number.isFinite(n) && n > 0) pacingMs = Math.min(60_000, Math.floor(n));
    }
  } catch {
    // Keep safe defaults on any config-read failure: key-aware utility-tier
    // model, $0.30 cap, default input cap (max_input_chars).
  }
  return { model: extractModel, budgetCap, explicitBudget, maxInputChars, maxOutputTokens, pacingMs };
}

/** The run's BudgetTracker under the embed-aware cost gate (#4878), warning once per run like before. */
export async function createExtractAtomsBudgetTracker(engine: BrainEngine, settings: ExtractAtomsSettings): Promise<BudgetTracker> {
  const { model: extractModel, budgetCap, explicitBudget } = settings;
  // A cost cap is only meaningful when the tracker can price EVERY call made
  // under it. BudgetTracker.reserve() hard-fails with
  // BudgetExhausted(reason:'no_pricing') when a model is absent from the pricing
  // maps AND a cap is set; with no cap it warns once and proceeds. Because this
  // phase always set a cap, every non-Anthropic chat model tripped that
  // hard-fail on the first item, latched `budgetExhausted`, and skipped the
  // entire workload while reporting ok.
  //
  // The chat model is not the only call under this tracker: the atom write
  // site below goes through importFromContent, which chunks AND embeds inside
  // the same withBudgetTracker scope. So the embedding model must be priceable
  // too. Pre-fix, a $0 local chat model (ollama/llama-server) kept the cap on
  // while an unpriced embedding route (e.g. `litellm:*`, which is deliberately
  // NOT assumed free because a proxy can front a paid provider) threw
  // no_pricing on the FIRST atom import — 0 atoms, `budget_exhausted: true`,
  // $0 spent, on every run. The operator escape hatch the error message
  // advertises (`pricing.overrides`, #4312) was also never loaded here, unlike
  // enrich / ingest-facts / extract-conversation-facts.
  //
  // Only a DEFAULT cap may be dropped that way. When the operator set
  // `cycle.extract_atoms.budget_usd` they asked for a ceiling; the gate keeps
  // it and bills the unpriced embed route at $0 (warned once, below).
  const pricingOverrides = await loadPricingOverrides(engine);
  const costGate = resolveExtractAtomsCostGate(
    extractModel,
    resolveEmbedModelForCostGate(),
    pricingOverrides,
    { explicitBudget },
  );
  if (!costGate.enforceCap) {
    console.error(
      `[extract_atoms] ${costGate.unpricedKind} model "${costGate.unpricedModel}" is not in the pricing maps; ` +
        `running without a cost gate (a cap cannot be enforced on an unpriced model). ` +
        `Declare an operator rate to restore the cap: ` +
        `gbrain config set pricing.overrides '{"${costGate.unpricedModel}": <usd-per-1M-tokens>}' (0 for local inference).`,
    );
  } else if (costGate.zeroPricedEmbedModel) {
    console.error(
      `[extract_atoms] embed model "${costGate.zeroPricedEmbedModel}" is not in the pricing maps; ` +
        `cycle.extract_atoms.budget_usd is set, so the $${budgetCap.toFixed(2)} cap stays enforced and embeds bill at $0 under it. ` +
        `Declare its real rate to meter them: ` +
        `gbrain config set pricing.overrides '{"${costGate.zeroPricedEmbedModel}": <usd-per-1M-tokens>}'.`,
    );
  }
  return new BudgetTracker({
    maxCostUsd: costGate.enforceCap ? budgetCap : undefined,
    label: 'cycle.extract_atoms',
    pricingOverrides: costGate.pricingOverrides ?? pricingOverrides,
  });
}

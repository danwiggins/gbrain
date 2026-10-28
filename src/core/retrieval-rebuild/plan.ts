/**
 * Offline plan: inventory the post-migration projection backlog, price it with
 * the configured cost policy, and write a create-once plan receipt. No
 * provider call is possible here (no embed path is imported).
 */
import { join } from 'node:path';
import type { BrainEngine } from '../engine.ts';
import type { PricingOverrides } from '../budget/budget-tracker.ts';
import { digest } from '../persistence/digest.ts';
import { OperationError } from '../ops/contract.ts';
import { charsPerToken, configuredProfile, databaseIdentity, priceTokens, type DatabaseIdentity, type RebuildProfile } from './profile.ts';
import { readInventory, tokensFor, type InventoryTotals, type PlanTarget } from './inventory.ts';
import { PLAN_FORMAT, writeOnce } from './state.ts';

/** Executing binary + source binding (recovery-driver-identity's DriverIdentity, or a test value). */
export interface RebuildDriver { executable: string; executable_sha256: string; source_commit: string; source_tree: string | null;
  source_tree_clean: boolean | null; basis: string; fingerprint: string }

export interface ModelEstimate {
  model: string; configured: boolean; chars_per_token: number;
  price_usd_per_mtok: number | null; price_source: string;
  policy_tokens_full: number; usd_full: number | null;
  policy_tokens_with_adoption: number | null; usd_with_adoption: number | null;
}
export interface RebuildPlan {
  format: typeof PLAN_FORMAT; generated_at: string; provider_calls: 0;
  driver: RebuildDriver; database: DatabaseIdentity; profile: RebuildProfile;
  sources: string[] | null;
  /** assume_old_context_plain: the owner's recorded assertion that pre-migration
   * vectors were built from raw chunk text (no stored column records it). */
  adoption: { enabled: boolean; assume_old_context_plain: boolean;
    /** What the assertion covers: every source with a target in this plan (null when adoption is off). */
    assertion_scope: { sources: string[]; targets: number } | null };
  /** The configured model's resolved price, bound for every window (drift refuses). */
  price: { model: string; usd_per_mtok: number; source: string; chars_per_token: number };
  totals: InventoryTotals; estimates: ModelEstimate[];
  targets_sha256: string; targets: PlanTarget[];
  notes: string[];
}

export function estimateFor(model: string, configured: boolean, work: Parameters<typeof tokensFor>[0], adoption: boolean,
  overrides?: PricingOverrides): ModelEstimate {
  const cpt = charsPerToken(model);
  const full = tokensFor(work, cpt, false), adopted = adoption ? tokensFor(work, cpt, true) : null;
  const unit = priceTokens(model, 1_000_000, overrides);
  const overridden = overrides && Object.keys(overrides).some(k => k === model.toLowerCase());
  return { model, configured, chars_per_token: cpt, price_usd_per_mtok: unit,
    price_source: unit === null ? 'TBD: no pricing.overrides entry and no row in src/core/embedding-pricing.ts'
      : overridden ? 'pricing.overrides (operator config)' : 'src/core/embedding-pricing.ts (engine table)',
    policy_tokens_full: full, usd_full: unit === null ? null : priceTokens(model, full, overrides),
    policy_tokens_with_adoption: adopted, usd_with_adoption: unit === null || adopted === null ? null : priceTokens(model, adopted, overrides) };
}

export async function buildRebuildPlan(engine: BrainEngine, opts: { driver: RebuildDriver; adopt: boolean; assumeOldContextPlain?: boolean;
  sources?: string[] | null; priceModels?: string[]; pricingOverrides?: PricingOverrides }): Promise<RebuildPlan> {
  if (opts.adopt && opts.assumeOldContextPlain !== true) throw new OperationError('invalid_params',
    'Adoption needs --assume-old-context-plain: no stored column records whether an old vector embedded raw or title-wrapped text, so the owner must assert it.');
  if (!opts.adopt && opts.assumeOldContextPlain) throw new OperationError('invalid_params', '--assume-old-context-plain applies only with --adopt-old-vectors.');
  const profile = await configuredProfile(engine);
  const database = await databaseIdentity(engine);
  const inventory = await readInventory(engine, profile, { sources: opts.sources });
  const models = [profile.model, ...(opts.priceModels ?? []).filter(m => m !== profile.model)];
  if (models.some(m => typeof m !== 'string' || !/^[a-z0-9-]+:[A-Za-z0-9._/-]+$/.test(m))) {
    throw new OperationError('invalid_params', '--price-model entries must be provider:model ids.');
  }
  const estimates = models.map((m, i) => estimateFor(m, i === 0, inventory.work, opts.adopt, opts.pricingOverrides));
  const configured = estimates[0];
  if (configured.price_usd_per_mtok === null) throw new OperationError('no_pricing', `${profile.model} has no price; a USD cap cannot be enforced. Declare pricing.overrides.`);
  if (!(configured.price_usd_per_mtok > 0)) throw new OperationError('price_zero', `${profile.model} prices at $0; a USD cap cannot bound it.`);
  return { format: PLAN_FORMAT, generated_at: new Date().toISOString(), provider_calls: 0, driver: opts.driver, database, profile,
    sources: opts.sources?.length ? [...opts.sources].sort() : null,
    adoption: { enabled: opts.adopt, assume_old_context_plain: opts.adopt && opts.assumeOldContextPlain === true,
      assertion_scope: opts.adopt ? { sources: [...new Set(inventory.targets.map(t => t[0]))].sort(), targets: inventory.targets.length } : null },
    price: { model: profile.model, usd_per_mtok: configured.price_usd_per_mtok, source: configured.price_source, chars_per_token: configured.chars_per_token },
    totals: inventory.totals, estimates, targets_sha256: digest(inventory.targets), targets: inventory.targets,
    notes: [
      'Spend figures are the engine cost policy (ceil(chars / recipe chars_per_token) per embed call x table price), not a vendor quote or invoice.',
      'Only the configured model can execute; other rows are what-if prices for an owner model decision.',
      'Adoption counts are metadata eligibility; execution re-checks every field against the stored vector before reuse.',
    ] };
}

export function writePlan(dir: string, plan: RebuildPlan): { path: string; sha256: string } {
  const path = join(dir, 'plan.json');
  return { path, sha256: writeOnce(path, plan) };
}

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
  sources: string[] | null; adoption: { enabled: boolean };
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

export async function buildRebuildPlan(engine: BrainEngine, opts: { driver: RebuildDriver; adopt: boolean; sources?: string[] | null;
  priceModels?: string[]; pricingOverrides?: PricingOverrides }): Promise<RebuildPlan> {
  const profile = await configuredProfile(engine);
  const database = await databaseIdentity(engine);
  const inventory = await readInventory(engine, profile, { sources: opts.sources });
  const models = [profile.model, ...(opts.priceModels ?? []).filter(m => m !== profile.model)];
  if (models.some(m => typeof m !== 'string' || !/^[a-z0-9-]+:[A-Za-z0-9._/-]+$/.test(m))) {
    throw new OperationError('invalid_params', '--price-model entries must be provider:model ids.');
  }
  const estimates = models.map((m, i) => estimateFor(m, i === 0, inventory.work, opts.adopt, opts.pricingOverrides));
  return { format: PLAN_FORMAT, generated_at: new Date().toISOString(), provider_calls: 0, driver: opts.driver, database, profile,
    sources: opts.sources?.length ? [...opts.sources].sort() : null, adoption: { enabled: opts.adopt },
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

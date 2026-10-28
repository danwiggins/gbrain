/**
 * Retrieval rebuild: the configured embedding profile, the cost policy's own
 * price arithmetic, and the database identity a plan is bound to.
 *
 * No provider is contacted here. Prices come from the same path BudgetTracker
 * records with (operator `pricing.overrides`, then src/core/embedding-pricing.ts);
 * token counts use the gateway's own accounting (truncate to MAX_CHARS, then
 * ceil(chars / recipe chars_per_token) per embed() call). That is the engine's
 * cost-policy figure, not a vendor invoice or a tokenizer count.
 */
import type { BrainEngine } from '../engine.ts';
import type { ResolvedColumn } from '../types.ts';
import { DEFAULT_CHARS_PER_TOKEN, MAX_CHARS, getEmbeddingDimensions, getEmbeddingModel } from '../ai/gateway.ts';
import { getRecipe } from '../ai/recipes/index.ts';
import { estimateUsageCostUsd, type PricingOverrides } from '../budget/budget-tracker.ts';
import { truncateUtf8 } from '../text-safe.ts';
import { resolveWriteColumnFromConfigRows } from '../search/embedding-column.ts';
import { resolveMaxChunkTokens } from '../embedding-input-limit.ts';
import { MARKDOWN_CHUNKER_VERSION } from '../chunkers/recursive.ts';
import { digest } from '../persistence/digest.ts';
import { OperationError } from '../ops/contract.ts';

/** DB-plane summary of the latest rebuild window (read by doctor retrieval_readiness). */
export const REBUILD_STATUS_KEY = 'retrieval_rebuild.status';

/** nativeMaintenanceEmbedding sends at most this many texts per embed() call. */
export const NATIVE_EMBED_GROUP = 100;

export interface RebuildProfile {
  model: string;
  dimensions: number;
  signature: string;
  column: { name: string; type: string; dimensions: number };
  max_chunk_tokens: number;
  chunker_version: number;
}

export function charsPerToken(model: string): number {
  const provider = model.includes(':') ? model.slice(0, model.indexOf(':')) : 'openai';
  const cpt = getRecipe(provider)?.touchpoints?.embedding?.chars_per_token ?? DEFAULT_CHARS_PER_TOKEN;
  return Math.max(cpt, 1);
}

/** Policy tokens for one page's wrapped inputs, grouped exactly as the native helper dispatches them. */
export function policyTokens(texts: readonly string[], cpt: number): number {
  let tokens = 0;
  for (let offset = 0; offset < texts.length; offset += NATIVE_EMBED_GROUP) {
    const chars = texts.slice(offset, offset + NATIVE_EMBED_GROUP).reduce((n, t) => n + truncateUtf8(t ?? '', MAX_CHARS).length, 0);
    tokens += Math.ceil(chars / cpt);
  }
  return tokens;
}

export function priceTokens(model: string, tokens: number, overrides?: PricingOverrides): number | null {
  return estimateUsageCostUsd(model, tokens, 'embed', overrides);
}

/** The live configured profile. Refuses when the gateway has no embedding model. */
export async function configuredProfile(engine: BrainEngine): Promise<RebuildProfile> {
  let model: string, dimensions: number;
  try { model = getEmbeddingModel(); dimensions = getEmbeddingDimensions(); }
  catch { throw new OperationError('embedding_unconfigured', 'Retrieval rebuild requires a configured embedding model and dimensions.'); }
  const rows = await engine.executeRaw<{ key: string; value: string }>(
    "SELECT key,value FROM config WHERE key IN ('search_embedding_column','embedding_columns')");
  const column: ResolvedColumn = resolveWriteColumnFromConfigRows({
    searchEmbeddingColumn: rows.find(r => r.key === 'search_embedding_column')?.value ?? null,
    embeddingColumnsJson: rows.find(r => r.key === 'embedding_columns')?.value ?? null,
  });
  if (!Number.isSafeInteger(dimensions) || dimensions < 1 || column.dimensions !== dimensions) {
    throw new OperationError('embedding_configuration_changed', 'The configured embedding dimensions differ from the active vector column.');
  }
  return { model, dimensions, signature: `${model}:${dimensions}`,
    column: { name: column.name, type: column.type, dimensions: column.dimensions },
    max_chunk_tokens: resolveMaxChunkTokens(), chunker_version: MARKDOWN_CHUNKER_VERSION };
}

export interface DatabaseIdentity {
  engine: string;
  database: string;
  database_oid: string | null;
  system_identifier: string | null;
  /** sha256 over every (source id, incarnation): a restored or different brain differs. */
  brain_fingerprint: string;
}

export async function databaseIdentity(engine: BrainEngine): Promise<DatabaseIdentity> {
  const [row] = await engine.executeRaw<{ database: string; oid: string | null }>(`SELECT pg_catalog.current_database() AS database,
    (SELECT d.oid::text FROM pg_catalog.pg_database d WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()) AS oid`);
  let system: string | null = null;
  try { system = (await engine.executeRaw<{ v: string }>('SELECT system_identifier::text AS v FROM pg_catalog.pg_control_system()'))[0]?.v ?? null; }
  catch { system = null; }
  const sources = await engine.executeRaw<{ id: string; incarnation: string }>('SELECT id,incarnation::text AS incarnation FROM sources ORDER BY id');
  return { engine: engine.kind, database: row?.database ?? '', database_oid: row?.oid ?? null, system_identifier: system,
    brain_fingerprint: digest(sources.map(s => [s.id, s.incarnation])) };
}

export const sameIdentity = (a: DatabaseIdentity, b: DatabaseIdentity) => digest(a) === digest(b);

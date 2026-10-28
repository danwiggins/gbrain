/**
 * Explicit, qualified reuse of a pre-migration vector. OFF unless the plan
 * opted in. A new chunk adopts the old vector at its position only when EVERY
 * provenance field matches; each refusal is counted by its first failing field.
 *
 *   position   an old chunk exists at the same chunk_index AND chunk_source
 *   vector     that old chunk has a non-null active-column vector
 *   model      its recorded model equals the configured provider:model exactly
 *   dimensions vector_dims() equals the configured/column dimensions
 *   text_hash  its stored embedded_text_hash equals md5(old chunk_text) AND
 *              md5(new sanitized chunk_text)
 *   context    the page embeds plain chunk text now (stored mode none/NULL).
 *              The mode an OLD vector was built with is not stored anywhere,
 *              so a plan may enable adoption only with the owner's explicit
 *              assume_old_context_plain assertion, recorded in the plan
 *
 * Equal text does not prove which revision or wrapper produced a vector; this
 * check is the strongest proof the stored columns support, nothing more.
 */
import { createHash } from 'node:crypto';
import type { BrainEngine } from '../engine.ts';
import type { ChunkInput } from '../types.ts';
import { sanitizeText } from '../batch-rows.ts';
import { quoteIdentifier } from '../search/embedding-column.ts';
import type { RebuildProfile } from './profile.ts';

export const ADOPTION_FIELDS = ['position', 'vector', 'model', 'dimensions', 'text_hash', 'context'] as const;
export type AdoptionField = typeof ADOPTION_FIELDS[number];
export type AdoptionRefusals = Record<AdoptionField, number>;
export const noRefusals = (): AdoptionRefusals => ({ position: 0, vector: 0, model: 0, dimensions: 0, text_hash: 0, context: 0 });

export interface OldChunkRow {
  chunk_index: number; chunk_source: string; model: string | null; embedded_text_hash: string | null;
  text_md5: string; has_vector: boolean; dims: number | null; vector?: string | null;
}

export const md5 = (text: string) => createHash('md5').update(sanitizeText(text), 'utf8').digest('hex');
const plainContext = (mode: string | null | undefined) => mode === null || mode === undefined || mode === 'none';

/** Old chunk provenance for one page. `withVectors` adds the payload (execution only). */
export async function readOldChunks(engine: BrainEngine, pageId: number, profile: RebuildProfile, withVectors: boolean): Promise<OldChunkRow[]> {
  const col = quoteIdentifier(profile.column.name);
  return engine.executeRaw<OldChunkRow>(`SELECT c.chunk_index,c.chunk_source,c.model,c.embedded_text_hash,md5(c.chunk_text) AS text_md5,
      (c.${col} IS NOT NULL) AS has_vector,CASE WHEN c.${col} IS NULL THEN NULL ELSE vector_dims(c.${col}) END AS dims
      ${withVectors ? `,c.${col}::text AS vector` : ''}
    FROM content_chunks c WHERE c.page_id=$1 ORDER BY c.chunk_index`, [pageId]);
}

export function adoptionRefusal(chunk: Pick<ChunkInput, 'chunk_index' | 'chunk_text' | 'chunk_source'>, old: OldChunkRow | undefined,
  profile: RebuildProfile, contextMode: string | null | undefined): AdoptionField | null {
  if (!old || old.chunk_source !== chunk.chunk_source) return 'position';
  if (!old.has_vector) return 'vector';
  if (old.model !== profile.model) return 'model';
  if (Number(old.dims) !== profile.dimensions) return 'dimensions';
  if (!old.embedded_text_hash || old.embedded_text_hash !== old.text_md5 || old.embedded_text_hash !== md5(chunk.chunk_text)) return 'text_hash';
  if (!plainContext(contextMode)) return 'context';
  return null;
}

function parseVector(text: string | null | undefined, dims: number): Float32Array | null {
  if (typeof text !== 'string' || !text.startsWith('[') || !text.endsWith(']')) return null;
  const values = text.slice(1, -1).split(',').map(Number);
  if (values.length !== dims || values.some(v => !Number.isFinite(v))) return null;
  return Float32Array.from(values);
}

export interface AdoptionResult { chunks: ChunkInput[]; adopted: number; refusals: AdoptionRefusals }

/** Returns the new chunk set with qualified old vectors attached (model label kept). */
export function applyAdoption(chunks: ChunkInput[], old: OldChunkRow[], profile: RebuildProfile, contextMode: string | null | undefined): AdoptionResult {
  const byIndex = new Map(old.map(row => [row.chunk_index, row]));
  const refusals = noRefusals();
  let adopted = 0;
  const out = chunks.map(chunk => {
    const row = byIndex.get(chunk.chunk_index);
    const refused = adoptionRefusal(chunk, row, profile, contextMode);
    const vector = refused ? null : parseVector(row!.vector, profile.dimensions);
    if (refused || !vector) { refusals[refused ?? 'vector']++; return chunk; }
    adopted++;
    return { ...chunk, embedding: vector, model: profile.model };
  });
  return { chunks: out, adopted, refusals };
}

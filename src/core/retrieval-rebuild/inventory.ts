/**
 * Read-only retrieval rebuild inventory and readiness proof. No provider
 * call, no write. The plan target set is the post-migration backlog: live
 * markdown pages whose pending projection job is the `protocol_activation`
 * job the schema activation queued (the ordinary keyless consumer holds those
 * on purpose). Pages whose job became an ordinary `canonical_change` belong
 * to the ordinary write path and are not targets.
 */
import type { BrainEngine } from '../engine.ts';
import { projectionChunkInputs } from '../page-state/projections.ts';
import { wrapChunkTextsForStoredMode } from '../embedding-context.ts';
import type { CRMode } from '../types.ts';
import { quoteIdentifier } from '../search/embedding-column.ts';
import { MAX_CHARS } from '../ai/gateway.ts';
import { truncateUtf8 } from '../text-safe.ts';
import { NATIVE_EMBED_GROUP, type RebuildProfile } from './profile.ts';
import { adoptionRefusal, noRefusals, type AdoptionRefusals, type OldChunkRow } from './adoption.ts';

const ELIGIBLE_MODES = new Set<string | null>([null, 'none', 'title']);
/** [source_id, slug, page_id, revision, planned_chunks] */
export type PlanTarget = [string, string, number, string, number];

export interface PageWork {
  /** Character totals per native dispatch group (pre-ceil); priced per model later. */
  groups_full: number[];
  groups_adopted: number[];
  chunks: number; adoptable: number; input_bytes: number;
}
export interface InventoryTotals {
  pages_live: number; pages_markdown: number;
  pending_jobs_by_reason: Record<string, number>;
  targets: number; excluded: Record<string, number>;
  old_chunks: number; old_vector_chunks: number; old_stored_token_count: number; old_missing_token_count: number;
  candidate_chunks: number; adoptable_chunks: number; adoption_refusals: AdoptionRefusals;
  wrapped_input_bytes: number;
}
export interface Inventory { totals: InventoryTotals; targets: PlanTarget[]; work: PageWork[] }

const sourceFilter = (alias: string, n: number) => `($${n}::text[] IS NULL OR ${alias}.id=ANY($${n}::text[]))`;

function groupChars(texts: string[]): number[] {
  const out: number[] = [];
  for (let i = 0; i < texts.length; i += NATIVE_EMBED_GROUP) {
    out.push(texts.slice(i, i + NATIVE_EMBED_GROUP).reduce((n, t) => n + truncateUtf8(t, MAX_CHARS).length, 0));
  }
  return out;
}
export const tokensFor = (work: readonly PageWork[], cpt: number, adopted: boolean) =>
  work.reduce((n, w) => n + (adopted ? w.groups_adopted : w.groups_full).reduce((m, c) => m + Math.ceil(c / cpt), 0), 0);

export async function readInventory(engine: BrainEngine, profile: RebuildProfile, opts: { sources?: string[] | null; pageBatch?: number } = {}): Promise<Inventory> {
  const sources = opts.sources?.length ? opts.sources : null;
  const batch = Math.max(1, Math.min(opts.pageBatch ?? 200, 1000));
  const [pages] = await engine.executeRaw<{ live: number; markdown: number }>(`SELECT count(*)::int AS live,
      (count(*) FILTER (WHERE p.page_kind='markdown'))::int AS markdown
    FROM pages p JOIN sources s ON s.id=p.source_id WHERE p.deleted_at IS NULL AND NOT s.archived AND ${sourceFilter('s', 1)}`, [sources]);
  const jobs = await engine.executeRaw<{ reason: string; n: number }>(`SELECT j.reason,count(*)::int AS n FROM page_projection_jobs j
    JOIN sources s ON s.incarnation=j.source_incarnation WHERE NOT s.archived AND ${sourceFilter('s', 1)} GROUP BY j.reason ORDER BY j.reason`, [sources]);
  const [old] = await engine.executeRaw<{ chunks: number; vectors: number; tokens: string | null; missing: number }>(`SELECT count(*)::int AS chunks,
      (count(*) FILTER (WHERE c.${quoteIdentifier(profile.column.name)} IS NOT NULL))::int AS vectors,
      COALESCE(sum(c.token_count),0)::text AS tokens, (count(*) FILTER (WHERE c.token_count IS NULL))::int AS missing
    FROM content_chunks c JOIN pages p ON p.id=c.page_id JOIN sources s ON s.id=p.source_id
    WHERE p.deleted_at IS NULL AND NOT s.archived AND ${sourceFilter('s', 1)}`, [sources]);
  const totals: InventoryTotals = { pages_live: pages?.live ?? 0, pages_markdown: pages?.markdown ?? 0,
    pending_jobs_by_reason: Object.fromEntries(jobs.map(j => [j.reason, j.n])), targets: 0, excluded: {},
    old_chunks: old?.chunks ?? 0, old_vector_chunks: old?.vectors ?? 0, old_stored_token_count: Number(old?.tokens ?? 0),
    old_missing_token_count: old?.missing ?? 0, candidate_chunks: 0, adoptable_chunks: 0, adoption_refusals: noRefusals(), wrapped_input_bytes: 0 };
  const targets: PlanTarget[] = [], work: PageWork[] = [];
  let after = 0;
  for (;;) {
    const rows = await engine.executeRaw<{ page_id: number; source_id: string; slug: string; revision: string; page_kind: string;
      mode: string | null; title: string | null; compiled_truth: string | null; timeline: string | null }>(`SELECT p.id AS page_id,s.id AS source_id,p.slug,
        p.knowledge_revision::text AS revision,p.page_kind,p.contextual_retrieval_mode AS mode,p.title,p.compiled_truth,p.timeline
      FROM page_projection_jobs j JOIN sources s ON s.incarnation=j.source_incarnation JOIN pages p ON p.source_id=s.id AND p.slug=j.slug
      WHERE j.reason='protocol_activation' AND j.revision=p.knowledge_revision AND p.deleted_at IS NULL AND NOT s.archived
        AND ${sourceFilter('s', 1)} AND p.id>$2 ORDER BY p.id LIMIT $3`, [sources, after, batch]);
    if (!rows.length) break;
    after = rows[rows.length - 1].page_id;
    const oldRows = await engine.executeRaw<OldChunkRow & { page_id: number }>(`SELECT c.page_id,c.chunk_index,c.chunk_source,c.model,c.embedded_text_hash,
        md5(c.chunk_text) AS text_md5,(c.${quoteIdentifier(profile.column.name)} IS NOT NULL) AS has_vector,
        CASE WHEN c.${quoteIdentifier(profile.column.name)} IS NULL THEN NULL ELSE vector_dims(c.${quoteIdentifier(profile.column.name)}) END AS dims
      FROM content_chunks c WHERE c.page_id=ANY($1::int[])`, [rows.map(r => r.page_id)]);
    const byPage = new Map<number, Map<number, OldChunkRow>>();
    for (const row of oldRows) {
      if (!byPage.has(row.page_id)) byPage.set(row.page_id, new Map());
      byPage.get(row.page_id)!.set(row.chunk_index, row);
    }
    for (const row of rows) {
      const reason = row.page_kind !== 'markdown' ? `page_kind:${row.page_kind}`
        : !ELIGIBLE_MODES.has(row.mode) ? `contextual_mode:${row.mode}` : null;
      if (reason) { totals.excluded[reason] = (totals.excluded[reason] ?? 0) + 1; continue; }
      const page = { title: row.title ?? '', contextual_retrieval_mode: row.mode as CRMode | null,
        compiled_truth: row.compiled_truth ?? '', timeline: row.timeline ?? '' };
      const chunks = projectionChunkInputs(page, profile.max_chunk_tokens);
      const texts = wrapChunkTextsForStoredMode(page, chunks);
      const previous = byPage.get(row.page_id);
      const remaining: string[] = [];
      let adoptable = 0;
      chunks.forEach((chunk, i) => {
        const refused = adoptionRefusal(chunk, previous?.get(chunk.chunk_index), profile, row.mode);
        if (refused) { totals.adoption_refusals[refused]++; remaining.push(texts[i]); } else adoptable++;
      });
      const bytes = texts.reduce((n, t) => n + Buffer.byteLength(t, 'utf8'), 0);
      targets.push([row.source_id, row.slug, row.page_id, row.revision, chunks.length]);
      work.push({ groups_full: groupChars(texts), groups_adopted: groupChars(remaining), chunks: chunks.length, adoptable, input_bytes: bytes });
      totals.targets++; totals.candidate_chunks += chunks.length; totals.adoptable_chunks += adoptable; totals.wrapped_input_bytes += bytes;
    }
  }
  return { totals, targets, work };
}

export interface Readiness {
  pending_jobs_by_reason: Record<string, number>;
  pending_activation: number;
  unsealed_markdown_pages: number;
  sealed_chunks: number | null; verified_chunks: number | null; unverified_chunks: number | null;
  pages_missing_vectors: number | null; pages_signature_mismatch: number | null;
  vectors_checked_against: string | null;
  ready: boolean;
}

/** The strict installed-vector predicate over chunk alias `c` ($2 dimensions, $3 model); shared with the D6 embed verifier. */
export const verifiedSql = (col: string) => `COALESCE(c.${col} IS NOT NULL AND vector_dims(c.${col})=$2 AND c.model=$3
  AND c.embedded_text_hash=md5(c.chunk_text) AND c.embedded_at IS NOT NULL, false)`;

/** Strict actual-column proof. Without a profile the vector fields are null and readiness is false. */
export async function readReadiness(engine: BrainEngine, profile: RebuildProfile | null, opts: { sources?: string[] | null } = {}): Promise<Readiness> {
  const sources = opts.sources?.length ? opts.sources : null;
  const live = `p.deleted_at IS NULL AND NOT s.archived AND p.page_kind='markdown' AND ${sourceFilter('s', 1)}`;
  // Every page kind: an activation job on a code/image page is still a page
  // that is not searchable through a verified projection.
  const jobs = await engine.executeRaw<{ reason: string; n: number }>(`SELECT j.reason,count(*)::int AS n FROM page_projection_jobs j
    JOIN sources s ON s.incarnation=j.source_incarnation JOIN pages p ON p.source_id=s.id AND p.slug=j.slug
    WHERE p.deleted_at IS NULL AND NOT s.archived AND ${sourceFilter('s', 1)} GROUP BY j.reason ORDER BY j.reason`, [sources]);
  const [unsealed] = await engine.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages p JOIN sources s ON s.id=p.source_id
    WHERE ${live} AND p.text_projection_revision IS DISTINCT FROM p.knowledge_revision`, [sources]);
  const pending = Object.fromEntries(jobs.map(j => [j.reason, j.n]));
  const base = { pending_jobs_by_reason: pending, pending_activation: pending.protocol_activation ?? 0, unsealed_markdown_pages: unsealed?.n ?? 0 };
  if (!profile) return { ...base, sealed_chunks: null, verified_chunks: null, unverified_chunks: null, pages_missing_vectors: null,
    pages_signature_mismatch: null, vectors_checked_against: null, ready: false };
  const col = quoteIdentifier(profile.column.name);
  const sealed = `${live} AND p.text_projection_revision=p.knowledge_revision`;
  const [chunks] = await engine.executeRaw<{ total: number; verified: number; pages_missing: number }>(`SELECT count(*)::int AS total,
      (count(*) FILTER (WHERE ${verifiedSql(col)}))::int AS verified,
      (count(DISTINCT p.id) FILTER (WHERE NOT ${verifiedSql(col)}))::int AS pages_missing
    FROM content_chunks c JOIN pages p ON p.id=c.page_id JOIN sources s ON s.id=p.source_id WHERE ${sealed}`,
  [sources, profile.dimensions, profile.model]);
  const [signature] = await engine.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages p JOIN sources s ON s.id=p.source_id
    WHERE ${sealed} AND EXISTS(SELECT 1 FROM content_chunks c WHERE c.page_id=p.id) AND p.embedding_signature IS DISTINCT FROM $2`,
  [sources, profile.signature]);
  const total = chunks?.total ?? 0, verified = chunks?.verified ?? 0;
  const result = { ...base, sealed_chunks: total, verified_chunks: verified, unverified_chunks: total - verified,
    pages_missing_vectors: chunks?.pages_missing ?? 0, pages_signature_mismatch: signature?.n ?? 0, vectors_checked_against: profile.signature };
  return { ...result, ready: result.pending_activation === 0 && result.unsealed_markdown_pages === 0
    && result.unverified_chunks === 0 && result.pages_signature_mismatch === 0 };
}

/** One page's unverified chunk indexes (the page must already be sealed). */
export async function unverifiedChunkIndexes(engine: BrainEngine, pageId: number, profile: RebuildProfile): Promise<number[]> {
  const col = quoteIdentifier(profile.column.name);
  const rows = await engine.executeRaw<{ chunk_index: number }>(`SELECT c.chunk_index FROM content_chunks c
    WHERE c.page_id=$1 AND NOT ${verifiedSql(col)} ORDER BY c.chunk_index`, [pageId, profile.dimensions, profile.model]);
  return rows.map(r => r.chunk_index);
}

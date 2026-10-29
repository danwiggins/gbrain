/**
 * v0.34 W0c — within-file two-pass symbol resolver E2E.
 *
 * Pins:
 *   - Unambiguous within-file match → edge_metadata.resolved_chunk_id set
 *   - Multi-match within file → edge_metadata.ambiguous=true + candidates
 *   - No match → edge stays unresolved (E2: stale resolution keys removed)
 *   - E2 exclusive writer: unchanged outcomes keep byte-identical metadata;
 *     changed outcomes keep exactly the current outcome's keys
 *   - chunks_walked watermark advances (edges_backfilled_at = NOW())
 *   - Idempotency: re-run on processed chunks is a no-op
 *   - Resume: bumping EDGE_EXTRACTOR_VERSION_TS forces re-walk
 *   - Source isolation: resolver scoped to one source_id; never touches edges
 *     in a different source even if the symbol name collides
 *
 * PGLite in-memory.
 */

import { describe, test, expect, beforeAll, afterAll, beforeEach } from 'bun:test';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import {
  resolveSymbolEdgesIncremental,
  readEdgeResolution,
  planChunkBatch,
  applyChunkBatchPlan,
  EDGE_EXTRACTOR_VERSION_TS,
} from '../../src/core/chunkers/symbol-resolver.ts';
import { resetPgliteState } from '../helpers/reset-pglite.ts';

let engine: PGLiteEngine;

beforeAll(async () => {
  engine = new PGLiteEngine();
  await engine.connect({});
  await engine.initSchema();
});

afterAll(async () => {
  await engine.disconnect();
});

beforeEach(async () => {
  await resetPgliteState(engine);
});

describe('v0.34 W0c symbol-resolver — unambiguous within-file match', () => {
  test('single-file: parseMarkdown call resolves to the parseMarkdown chunk in same file', async () => {
    await registerSource(engine, 'source-a');
    const pageId = await insertCodePage(engine, 'source-a', 'src/foo.ts');
    const callerChunk = await insertChunk(engine, pageId, 0, 'callerInA', 'function');
    const defChunk = await insertChunk(engine, pageId, 1, 'parseMarkdown', 'function');
    await insertUnresolvedEdge(engine, callerChunk, 'callerInA', 'parseMarkdown', 'source-a');

    const stats = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });

    expect(stats.chunks_walked).toBeGreaterThanOrEqual(2);
    expect(stats.edges_resolved).toBe(1);
    expect(stats.edges_ambiguous).toBe(0);
    expect(stats.edges_unmatched).toBe(0);

    const edges = await engine.executeRaw<{ edge_metadata: any }>(
      `SELECT edge_metadata FROM code_edges_symbol`,
      [],
    );
    expect(edges.length).toBe(1);
    const res = readEdgeResolution(edges[0]!.edge_metadata);
    expect(res.kind).toBe('resolved');
    if (res.kind === 'resolved') {
      expect(res.chunk_id).toBe(defChunk);
    }
  });
});

describe('v0.34 W0c symbol-resolver — ambiguous within-file match', () => {
  test('two same-named methods in the same file → ambiguous + candidates list', async () => {
    await registerSource(engine, 'source-a');
    const pageId = await insertCodePage(engine, 'source-a', 'src/foo.ts');
    const callerChunk = await insertChunk(engine, pageId, 0, 'callerInA', 'function');
    const def1 = await insertChunk(engine, pageId, 1, 'render', 'function');
    const def2 = await insertChunk(engine, pageId, 2, 'render', 'function'); // dup symbol name in same file
    await insertUnresolvedEdge(engine, callerChunk, 'callerInA', 'render', 'source-a');

    const stats = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });

    expect(stats.edges_ambiguous).toBe(1);
    expect(stats.edges_resolved).toBe(0);

    const edges = await engine.executeRaw<{ edge_metadata: any }>(
      `SELECT edge_metadata FROM code_edges_symbol`,
      [],
    );
    const res = readEdgeResolution(edges[0]!.edge_metadata);
    expect(res.kind).toBe('ambiguous');
    if (res.kind === 'ambiguous') {
      expect(res.candidate_chunk_ids.sort()).toEqual([def1, def2].sort());
    }
  });
});

describe('v0.34 W0c symbol-resolver — no match', () => {
  test('call to a symbol defined in another file stays unresolved (caller two-pass handles cross-file)', async () => {
    await registerSource(engine, 'source-a');
    const pageA = await insertCodePage(engine, 'source-a', 'src/foo.ts');
    const pageB = await insertCodePage(engine, 'source-a', 'src/bar.ts');
    const callerChunk = await insertChunk(engine, pageA, 0, 'callerInA', 'function');
    await insertChunk(engine, pageB, 0, 'externalFn', 'function'); // different file
    await insertUnresolvedEdge(engine, callerChunk, 'callerInA', 'externalFn', 'source-a');

    const stats = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });

    expect(stats.edges_unmatched).toBe(1);
    expect(stats.edges_resolved).toBe(0);
    expect(stats.edges_ambiguous).toBe(0);

    const edges = await engine.executeRaw<{ edge_metadata: any }>(
      `SELECT edge_metadata FROM code_edges_symbol`,
      [],
    );
    const res = readEdgeResolution(edges[0]!.edge_metadata);
    expect(res.kind).toBe('unresolved');
  });
});

describe('v0.34 W0c symbol-resolver — watermark + idempotency', () => {
  test('edges_backfilled_at advances; second run is a no-op', async () => {
    await registerSource(engine, 'source-a');
    const pageId = await insertCodePage(engine, 'source-a', 'src/foo.ts');
    const callerChunk = await insertChunk(engine, pageId, 0, 'callerInA', 'function');
    await insertChunk(engine, pageId, 1, 'parseMarkdown', 'function');
    await insertUnresolvedEdge(engine, callerChunk, 'callerInA', 'parseMarkdown', 'source-a');

    const stats1 = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect(stats1.chunks_walked).toBeGreaterThanOrEqual(2);

    const watermarkAfter = await engine.executeRaw<{ count: number }>(
      `SELECT COUNT(*)::int AS count FROM content_chunks
        WHERE edges_backfilled_at IS NOT NULL`,
      [],
    );
    expect(watermarkAfter[0]!.count).toBeGreaterThanOrEqual(2);

    // Second run: every chunk already has edges_backfilled_at >= EDGE_EXTRACTOR_VERSION_TS.
    const stats2 = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect(stats2.chunks_walked).toBe(0);
    expect(stats2.edges_examined).toBe(0);
  });
});

describe('v0.34 W0c symbol-resolver — source isolation', () => {
  test("does not resolve via candidates in a different source", async () => {
    await registerSource(engine, 'source-a');
    await registerSource(engine, 'source-b');

    const pageA = await insertCodePage(engine, 'source-a', 'src/foo.ts');
    const pageB = await insertCodePage(engine, 'source-b', 'src/foo.ts');
    const callerInA = await insertChunk(engine, pageA, 0, 'callerInA', 'function');
    // source-b has the same-named symbol at the same relative file path
    await insertChunk(engine, pageB, 0, 'parseMarkdown', 'function');
    // source-a does NOT have a parseMarkdown definition
    await insertUnresolvedEdge(engine, callerInA, 'callerInA', 'parseMarkdown', 'source-a');

    const stats = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });

    // The edge stays unresolved — the only same-symbol candidate is in
    // source-b, which the resolver must NOT cross to.
    expect(stats.edges_unmatched).toBe(1);
    expect(stats.edges_resolved).toBe(0);
    expect(stats.edges_ambiguous).toBe(0);
  });
});

describe('E2: the legacy resolver writes exclusively (owner decision 2026-10-29)', () => {
  // Reference: the pre-E2 legacy writer (merge with ||, unmatched untouched),
  // still reachable as applyChunkBatchPlan's non-exclusive mode.
  async function mergeReference(sourceId: string): Promise<void> {
    const chunks = await engine.executeRaw<{ id: number; page_id: number }>(
      `SELECT cc.id, cc.page_id FROM content_chunks cc JOIN pages p ON p.id = cc.page_id
        WHERE p.source_id = $1 ORDER BY cc.id`, [sourceId]);
    await applyChunkBatchPlan(engine, await planChunkBatch(engine, sourceId, chunks));
  }
  const metaText = async () => engine.executeRaw<{ id: number; t: string }>(
    'SELECT id, edge_metadata::text AS t FROM code_edges_symbol ORDER BY id', []);
  const metaById = async (id: number) => (await engine.executeRaw<{ m: Record<string, unknown> }>(
    'SELECT edge_metadata AS m FROM code_edges_symbol WHERE id = $1', [id]))[0]!.m;
  const restore = async (snapshot: Array<{ id: number; t: string }>) => {
    for (const r of snapshot) await engine.executeRaw('UPDATE code_edges_symbol SET edge_metadata = $2::text::jsonb WHERE id = $1', [r.id, r.t]);
    await engine.executeRaw('UPDATE content_chunks SET edges_backfilled_at = NULL', []);
  };

  test('unchanged outcomes: a re-walk leaves byte-identical metadata, identical to the pre-E2 merge writer', async () => {
    await registerSource(engine, 'source-a');
    const page = await insertCodePage(engine, 'source-a', 'src/same.ts');
    const caller = await insertChunk(engine, page, 0, 'caller', 'function');
    await insertChunk(engine, page, 1, 'parseThing', 'function');
    await insertChunk(engine, page, 2, 'render', 'function');
    await insertChunk(engine, page, 3, 'render', 'function');
    const ids = [
      await insertEdge(engine, caller, 'parseThing', 'source-a', { note: 'kept', weight: 2 }),
      await insertEdge(engine, caller, 'render', 'source-a', { note: 'kept' }),
      await insertEdge(engine, caller, 'elsewhere', 'source-a', { note: 'kept' }),
      await insertEdge(engine, caller, 'elsewhereToo', 'source-a', {}),
    ];
    const first = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect(first).toMatchObject({ edges_resolved: 1, edges_ambiguous: 1, edges_unmatched: 2 });
    const settled = await metaText();
    expect(settled.map(r => r.id)).toEqual(ids);
    // Re-walk every chunk: same outcomes, same bytes, same stats.
    await engine.executeRaw('UPDATE content_chunks SET edges_backfilled_at = NULL', []);
    const second = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect({ ...second, ms: 0 }).toEqual({ ...first, ms: 0 });
    expect(await metaText()).toEqual(settled);
    // The pre-E2 merge writer produces the same bytes for these edges.
    await restore(settled);
    await mergeReference('source-a');
    expect(await metaText()).toEqual(settled);
    expect(await metaById(ids[2]!)).toEqual({ note: 'kept' });
    expect(await metaById(ids[3]!)).toEqual({});
  });

  test('changed outcomes keep exactly the current outcome; the merge writer kept stale keys', async () => {
    await registerSource(engine, 'source-a');
    const page = await insertCodePage(engine, 'source-a', 'src/changed.ts');
    const caller = await insertChunk(engine, page, 0, 'caller', 'function');
    const r1 = await insertChunk(engine, page, 1, 'render', 'function');
    const r2 = await insertChunk(engine, page, 2, 'render', 'function');
    const parse = await insertChunk(engine, page, 3, 'parse', 'function');
    const nowAmbiguous = await insertEdge(engine, caller, 'render', 'source-a', { resolved_chunk_id: r1 });
    const nowResolved = await insertEdge(engine, caller, 'parse', 'source-a', { ambiguous: true, candidates: [r1, r2], note: 'kept' });
    const nowUnmatched = await insertEdge(engine, caller, 'gone', 'source-a', { resolved_chunk_id: 999_999, note: 'kept' });
    const caller2 = await insertChunk(engine, page, 4, 'caller2', 'function');
    const torn = await insertEdge(engine, caller2, 'parse', 'source-a', { resolved_chunk_id: parse, ambiguous: true, candidates: [r1, r2] });
    const seed = await metaText();

    // Pre-E2 reference: every one of these edges keeps conflicting or stale keys.
    await mergeReference('source-a');
    expect(Object.keys(await metaById(nowAmbiguous)).sort()).toEqual(['ambiguous', 'candidates', 'resolved_chunk_id']);
    expect(readEdgeResolution(await metaById(nowAmbiguous)).kind).toBe('resolved'); // the stale answer won
    expect(Object.keys(await metaById(nowResolved)).sort()).toEqual(['ambiguous', 'candidates', 'note', 'resolved_chunk_id']);
    expect(await metaById(nowUnmatched)).toEqual({ resolved_chunk_id: 999_999, note: 'kept' });
    expect(Object.keys(await metaById(torn)).sort()).toEqual(['ambiguous', 'candidates', 'resolved_chunk_id']);

    // E2 legacy resolver.
    await restore(seed);
    const stats = await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect(stats).toMatchObject({ edges_resolved: 2, edges_ambiguous: 1, edges_unmatched: 1 });
    const amb = await metaById(nowAmbiguous);
    expect(Object.keys(amb).sort()).toEqual(['ambiguous', 'candidates']);
    expect([...(amb.candidates as number[])].sort((a, b) => a - b)).toEqual([r1, r2].sort((a, b) => a - b));
    expect(readEdgeResolution(amb).kind).toBe('ambiguous');
    expect(await metaById(nowResolved)).toEqual({ resolved_chunk_id: parse, note: 'kept' });
    expect(await metaById(nowUnmatched)).toEqual({ note: 'kept' });
    expect(readEdgeResolution(await metaById(nowUnmatched)).kind).toBe('unresolved');
    expect(await metaById(torn)).toEqual({ resolved_chunk_id: parse });
  });

  test('cross-file resolution is read-time only: a re-walk that clears stale keys does not lose the cross-file neighbour', async () => {
    await registerSource(engine, 'source-a');
    const pageA = await insertCodePage(engine, 'source-a', 'src/caller.ts');
    const pageB = await insertCodePage(engine, 'source-a', 'src/target.ts');
    const caller = await insertChunk(engine, pageA, 0, 'caller', 'function');
    const target = await insertChunk(engine, pageB, 0, 'externalFn', 'function');
    // Worst case: a resolution key pointing at the cross-file target (no writer produces it; pinned below).
    const e = await insertEdge(engine, caller, 'externalFn', 'source-a', { resolved_chunk_id: target });
    await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect(await metaById(e)).toEqual({});
    const { expandAnchors } = await import('../../src/core/search/two-pass.ts');
    const anchor = { chunk_id: caller, score: 1 } as unknown as import('../../src/core/types.ts').SearchResult;
    const expanded = await expandAnchors(engine, [anchor], { walkDepth: 1, sourceId: 'source-a' });
    expect(expanded.map(c => c.chunk_id)).toContain(target);
  });

  test('a torn edge is cleaned only when its chunk is walked again (no backfill sweep)', async () => {
    await registerSource(engine, 'source-a');
    const page = await insertCodePage(engine, 'source-a', 'src/fresh.ts');
    const caller = await insertChunk(engine, page, 0, 'caller', 'function');
    const parse = await insertChunk(engine, page, 1, 'parse', 'function');
    await engine.executeRaw('UPDATE content_chunks SET edges_backfilled_at = NOW()', []);
    const torn = await insertEdge(engine, caller, 'parse', 'source-a', { resolved_chunk_id: parse, ambiguous: true, candidates: [parse] });
    expect((await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' })).chunks_walked).toBe(0);
    expect(Object.keys(await metaById(torn)).sort()).toEqual(['ambiguous', 'candidates', 'resolved_chunk_id']);
    await engine.executeRaw('UPDATE content_chunks SET edges_backfilled_at = NULL WHERE id = $1', [caller]);
    await resolveSymbolEdgesIncremental(engine, { sourceId: 'source-a' });
    expect(await metaById(torn)).toEqual({ resolved_chunk_id: parse });
  });
});

describe('E2: resolution-key writer scope (structural)', () => {
  test('only the symbol resolver writes resolution keys (cross-file passes never persist them)', () => {
    const { readFileSync, readdirSync, statSync } = require('node:fs') as typeof import('node:fs');
    const { join } = require('node:path') as typeof import('node:path');
    const root = join(import.meta.dir, '..', '..');
    const hits: string[] = [];
    const walk = (dir: string) => {
      for (const name of readdirSync(join(root, dir))) {
        const rel = `${dir}/${name}`;
        if (statSync(join(root, rel)).isDirectory()) walk(rel);
        else if (/\.(ts|tsx|sql)$/.test(name) && readFileSync(join(root, rel), 'utf8').includes('resolved_chunk_id')) hits.push(rel);
      }
    };
    walk('src');
    // symbol-resolver: the writer; worker-phase-derived: the verifier (reads); cycle.ts: a comment.
    expect(hits.sort()).toEqual(['src/core/autopilot-service/worker-phase-derived.ts', 'src/core/chunkers/symbol-resolver.ts', 'src/core/cycle.ts']);
    const cycleLines = readFileSync(join(root, 'src/core/cycle.ts'), 'utf8').split('\n').filter(l => l.includes('resolved_chunk_id'));
    expect(cycleLines.length).toBeGreaterThan(0);
    for (const line of cycleLines) expect(line.trim().startsWith('//') || line.trim().startsWith('*')).toBe(true);
    const verifierWrites = readFileSync(join(root, 'src/core/autopilot-service/worker-phase-derived.ts'), 'utf8')
      .split('\n').filter(l => l.includes('resolved_chunk_id') && /jsonb_build_object|SET\s+edge_metadata|UPDATE/i.test(l));
    expect(verifierWrites).toEqual([]);
  });
});

// ─────────────────────────────────────────────────────────────────
// Seeding helpers
// ─────────────────────────────────────────────────────────────────

async function registerSource(engine: PGLiteEngine, id: string): Promise<void> {
  await engine.executeRaw(
    `INSERT INTO sources (id, name, local_path, config, created_at)
     VALUES ($1, $1, $2, '{}'::jsonb, NOW())
     ON CONFLICT (id) DO NOTHING`,
    [id, `/fake/${id}`],
  );
}

async function insertCodePage(engine: PGLiteEngine, sourceId: string, slug: string): Promise<number> {
  const rows = await engine.executeRaw<{ id: number }>(
    `INSERT INTO pages (slug, source_id, title, type, page_kind, compiled_truth, frontmatter, updated_at, created_at)
     VALUES ($1, $2, $3, 'code', 'code', '', '{}'::jsonb, NOW(), NOW())
     RETURNING id`,
    [slug, sourceId, slug],
  );
  return rows[0]!.id;
}

async function insertChunk(
  engine: PGLiteEngine,
  pageId: number,
  chunkIndex: number,
  symbolName: string,
  symbolType: string,
): Promise<number> {
  const rows = await engine.executeRaw<{ id: number }>(
    `INSERT INTO content_chunks (page_id, chunk_index, chunk_text, chunk_source, language, symbol_name_qualified, symbol_type)
     VALUES ($1, $2, $3, 'compiled_truth', 'typescript', $4, $5)
     RETURNING id`,
    [pageId, chunkIndex, `// ${symbolName} body`, symbolName, symbolType],
  );
  return rows[0]!.id;
}

async function insertUnresolvedEdge(
  engine: PGLiteEngine,
  fromChunkId: number,
  fromSymbol: string,
  toSymbol: string,
  sourceId: string,
): Promise<void> {
  await engine.executeRaw(
    `INSERT INTO code_edges_symbol (from_chunk_id, from_symbol_qualified, to_symbol_qualified, edge_type, source_id, edge_metadata)
     VALUES ($1, $2, $3, 'calls', $4, '{}'::jsonb)`,
    [fromChunkId, fromSymbol, toSymbol, sourceId],
  );
}

async function insertEdge(
  engine: PGLiteEngine,
  fromChunkId: number,
  toSymbol: string,
  sourceId: string,
  meta: Record<string, unknown>,
): Promise<number> {
  const rows = await engine.executeRaw<{ id: number }>(
    `INSERT INTO code_edges_symbol (from_chunk_id, from_symbol_qualified, to_symbol_qualified, edge_type, source_id, edge_metadata)
     VALUES ($1, 'caller', $2, 'calls', $3, $4::text::jsonb) RETURNING id`,
    [fromChunkId, toSymbol, sourceId, JSON.stringify(meta)],
  );
  return rows[0]!.id;
}

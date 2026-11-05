/**
 * B6 budgeted retrieval rebuild. Real native projection installers, real
 * gateway accounting and BudgetTracker; ONLY the SDK embed transport is a
 * fake (no network, synthetic key). PGLite always; PostgreSQL when the
 * qualification harness supplies DATABASE_URL.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { appendFileSync, existsSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { PostgresEngine } from '../src/core/postgres-engine.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { configureGateway, embed, isTokenLimitError, resetGateway, __setEmbedTransportForTests } from '../src/core/ai/gateway.ts';
import { installPageEmbeddings, installPageProjection, projectionChunkInputs, readProjectionSnapshot } from '../src/core/page-state/projections.ts';
import { tryAcquireDbLock, syncLockId } from '../src/core/db-lock.ts';
import { embedBackfillLockId } from '../src/core/embed-backfill-lock.ts';
import { buildRebuildPlan, writePlan, type RebuildDriver } from '../src/core/retrieval-rebuild/plan.ts';
import { runRebuildWindow, REBUILD_STATUS_KEY, WindowFailedError, zeroWindowCounts as next0Counts, type RunOptions } from '../src/core/retrieval-rebuild/execute.ts';
import { _resetCliExitVerdictForTests } from '../src/core/cli-force-exit.ts';
import { readReadiness } from '../src/core/retrieval-rebuild/inventory.ts';
import { configuredProfile, policyTokens, type RebuildProfile } from '../src/core/retrieval-rebuild/profile.ts';
import { adoptionRefusal, md5, type OldChunkRow } from '../src/core/retrieval-rebuild/adoption.ts';
import { loadJournal, cumulativeUsd, repairTornTail, openReservations } from '../src/core/retrieval-rebuild/state.ts';
import { parsePricingOverrides } from '../src/core/budget/budget-tracker.ts';
import { computeRetrievalReadinessCheck } from '../src/commands/doctor/checks/retrieval-readiness.ts';
import { parseRebuildArgs, reportRebuildConnectFailure } from '../src/commands/retrieval-rebuild.ts';
import { quoteIdentifier, resolveActiveEmbeddingColumnFromEngine } from '../src/core/search/embedding-column.ts';
import { wrapChunkTextsForStoredMode } from '../src/core/embedding-context.ts';
import { createNoopPacer, type DbPacer } from '../src/core/db-pacer.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';

const MODEL = 'openai:text-embedding-3-large';
const PRICE = 0.13; // src/core/embedding-pricing.ts row for MODEL; openai recipe has no chars_per_token -> 4
const DRIVER: RebuildDriver = { executable: '/synthetic/gbrain', executable_sha256: '0'.repeat(64), source_commit: '1'.repeat(40),
  source_tree: null, source_tree_clean: true, basis: 'synthetic-test', fingerprint: 'f'.repeat(64) };
const PAUSED = { autopilot: { pause: { paused: true, reason: 'B6 rebuild window', since: '2026-10-28T00:00:00Z', allow_phases: [] } } } as unknown as GBrainConfig;
const authored = (body: string) => ({ type: 'note', title: 'Rebuild fixture', compiled_truth: body, timeline: 'Timeline entry for the fixture', frontmatter: {} });

for (const kind of ['pglite', 'postgres'] as const) {
  const suite = kind === 'postgres' && !process.env.DATABASE_URL ? describe.skip : describe;
  suite(`${kind}: budgeted retrieval rebuild`, () => {
    let engine: BrainEngine;
    let dims = 0;
    let calls = 0;
    let texts: string[] = [];
    let transportDelayMs = 0;
    let onTransport: (() => Promise<void> | void) | null = null;
    let transportError: Error | null = null;
    const dirs: string[] = [];
    beforeAll(async () => {
      engine = kind === 'postgres' ? new PostgresEngine() : new PGLiteEngine();
      if (kind === 'postgres') assertSafeE2eDatabaseUrl(process.env.DATABASE_URL!);
      await engine.connect(kind === 'postgres' ? { database_url: process.env.DATABASE_URL! } : {});
      await engine.initSchema();
      dims = (await resolveActiveEmbeddingColumnFromEngine(engine)).dimensions;
    }, 120_000);
    beforeEach(() => {
      resetGateway();
      configureGateway({ embedding_model: MODEL, embedding_dimensions: dims, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
      calls = 0; texts = []; transportDelayMs = 0; onTransport = null; transportError = null;
      __setEmbedTransportForTests(fakeTransport);
    });
    const fakeTransport: Parameters<typeof __setEmbedTransportForTests>[0] = async ({ values, maxRetries, abortSignal }) => {
        calls++; texts.push(...values);
        expect(maxRetries).toBe(0);
        if (onTransport) await onTransport();
        if (transportError) throw transportError;
        if (transportDelayMs) await new Promise((resolve, reject) => {
          const t = setTimeout(resolve, transportDelayMs);
          abortSignal?.addEventListener('abort', () => { clearTimeout(t); reject(new Error('aborted by window signal')); }, { once: true });
        });
        abortSignal?.throwIfAborted();
        return { embeddings: values.map(() => { const v = Array(dims).fill(0); v[calls % dims] = 1; return v; }), usage: { tokens: values.length } } as never;
    };
    afterAll(async () => {
      __setEmbedTransportForTests(null); resetGateway();
      for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
      await engine.disconnect();
    }, 60_000);

    const vector = (seed: number) => { const v = new Float32Array(dims); v[seed % dims] = 0.5; v[(seed + 1) % dims] = 0.25; return v; };
    const stateDir = () => { const d = mkdtempSync(join(tmpdir(), 'b6-rebuild-')); dirs.push(d); return join(d, 'state'); };

    /** A source in the exact post-migration state: old native chunks WITH
     * vectors still present, every page unsealed with an activation job. */
    async function migratedSource(pages: number, opts: { mode?: string; oldModel?: string; body?: (i: number) => string } = {}) {
      const sourceId = `rr-${randomUUID().replaceAll('-', '').slice(0, 20)}`;
      await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
      for (let i = 0; i < pages; i++) {
        await engine.putPage(`page-${i}`, authored(opts.body?.(i) ?? `Distinct science body number ${i} about enzyme kinetics and assay design.`), { sourceId });
        if (opts.mode) await engine.executeRaw('UPDATE pages SET contextual_retrieval_mode=$3 WHERE source_id=$1 AND slug=$2', [sourceId, `page-${i}`, opts.mode]);
        const snapshot = (await readProjectionSnapshot(engine, `page-${i}`, sourceId, { allowUnsealed: true }))!;
        const chunks = projectionChunkInputs(snapshot.snapshot.page, snapshot.maxChunkTokens)
          .map((c, j) => ({ ...c, embedding: vector(i * 10 + j), model: opts.oldModel ?? MODEL }));
        await installPageProjection(engine, snapshot, chunks, { seal: true, signature: `${MODEL}:${dims}` });
      }
      await engine.executeRaw('UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id=$1', [sourceId]);
      await engine.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason)
        SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation' FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1
        ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation',revision=EXCLUDED.revision`, [sourceId]);
      return sourceId;
    }
    async function plan(sourceId: string, adopt = false, priceModels: string[] = []) {
      const dir = stateDir();
      const { mkdirSync } = await import('node:fs'); mkdirSync(dir);
      const built = await buildRebuildPlan(engine, { driver: DRIVER, adopt, assumeOldContextPlain: adopt, sources: [sourceId], priceModels });
      return { dir, built, ...writePlan(dir, built) };
    }
    const run = (p: { dir: string; sha256: string }, extra: Partial<RunOptions> = {}) => runRebuildWindow(engine, {
      stateDir: p.dir, planSha256: p.sha256, maxUsd: 1, maxMinutes: 10, driver: DRIVER, config: PAUSED, ...extra });
    async function expectedPageUsd(sourceId: string, slug: string, profile: RebuildProfile) {
      const snapshot = (await readProjectionSnapshot(engine, slug, sourceId, { allowUnsealed: true }))!;
      const chunks = projectionChunkInputs(snapshot.snapshot.page, snapshot.maxChunkTokens);
      expect(profile.model).toBe(MODEL);
      return policyTokens(wrapChunkTextsForStoredMode(snapshot.snapshot.page, chunks), 4) * PRICE / 1_000_000;
    }
    /** Every settlement is at least its reservation's estimate (the policy floor). */
    const settlesAtEstimate = (dir: string, sha: string) => {
      const records = loadJournal(dir, sha).records;
      for (const settle of records.filter(r => r.kind === 'settle')) {
        const reserve = records.find(r => r.kind === 'reserve' && r.seq === settle.reserve_seq)!;
        expect(settle.actual_usd).toBe(reserve.estimate_usd);
      }
    };
    /** Smaller chunks (env read by the native chunker), restored after. */
    async function withChunkTokens<T>(n: number, fn: () => Promise<T>): Promise<T> {
      const prev = process.env.GBRAIN_MAX_CHUNK_TOKENS; process.env.GBRAIN_MAX_CHUNK_TOKENS = String(n);
      try { return await fn(); } finally { if (prev === undefined) delete process.env.GBRAIN_MAX_CHUNK_TOKENS; else process.env.GBRAIN_MAX_CHUNK_TOKENS = prev; }
    }
    const longBody = (i: number) => Array.from({ length: 40 }, (_, k) => `Paragraph ${k} of page ${i}: enzyme kinetics, assay design and reagent lots differ here.`).join('\n\n');
    const activeVectors = async (sourceId: string) => {
      const col = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
      const [row] = await engine.executeRaw<{ n: number; ok: number }>(`SELECT count(*)::int AS n, (count(*) FILTER (WHERE c.${col} IS NOT NULL
          AND vector_dims(c.${col})=$2 AND c.model=$3 AND c.embedded_text_hash=md5(c.chunk_text) AND c.embedded_at IS NOT NULL))::int AS ok
        FROM content_chunks c JOIN pages p ON p.id=c.page_id WHERE p.source_id=$1`, [sourceId, dims, MODEL]);
      return row;
    };

    test('plan is offline: counts, policy price table, create-once receipt; no provider call', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId, false, ['voyage:voyage-4-large', 'litellm:unpriced-model']);
      expect(calls).toBe(0);
      expect(p.built.provider_calls).toBe(0);
      expect(p.built.totals.targets).toBe(3);
      expect(p.built.totals.pending_jobs_by_reason).toEqual({ protocol_activation: 3 });
      expect(p.built.totals.old_vector_chunks).toBe(p.built.totals.old_chunks);
      expect(p.built.totals.candidate_chunks).toBe(6);
      const profile = await configuredProfile(engine);
      let usd = 0; for (let i = 0; i < 3; i++) usd += await expectedPageUsd(sourceId, `page-${i}`, profile);
      const [configured, voyage, unpriced] = p.built.estimates;
      expect(configured).toMatchObject({ model: MODEL, configured: true, chars_per_token: 4, price_usd_per_mtok: PRICE });
      expect(configured.usd_full).toBeCloseTo(usd, 12);
      expect(voyage).toMatchObject({ chars_per_token: 1, price_usd_per_mtok: 0.12, configured: false });
      expect(voyage.policy_tokens_full).toBeGreaterThan(configured.policy_tokens_full * 3);
      expect(unpriced.price_usd_per_mtok).toBeNull();
      expect(unpriced.price_source).toStartWith('TBD');
      expect(() => writePlan(p.dir, p.built)).toThrow('already exists');
      // Nothing changed: still unsealed with the original old vectors.
      expect((await readReadiness(engine, profile, { sources: [sourceId] })).pending_activation).toBe(3);
    });

    test('a window rebuilds, pays once per page at the policy price, proves vectors and writes the completion receipt', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      const result = await run(p);
      expect(result.stopReason).toBe('targets_exhausted');
      expect(calls).toBe(3);
      const counts = result.receipt.counts as Record<string, number>;
      expect(counts).toMatchObject({ installed: 3, adopted_chunks: 0, embedded_chunks: 6, provider_dispatches: 3, paid_not_installed: 0 });
      const spend = result.receipt.spend as Record<string, number>;
      expect(spend.window_policy_usd).toBeCloseTo(p.built.estimates[0].usd_full!, 12);
      expect(spend.cumulative_policy_usd).toBeCloseTo(spend.window_policy_usd, 12);
      expect(spend.unsettled_reservations).toBe(0);
      expect(await activeVectors(sourceId)).toEqual({ n: 6, ok: 6 });
      expect(result.readiness).toMatchObject({ ready: true, pending_activation: 0, unverified_chunks: 0, pages_signature_mismatch: 0 });
      const completion = JSON.parse(readFileSync(result.completion!.path, 'utf8'));
      expect(completion).toMatchObject({ plan_sha256: p.sha256, adoption: { enabled: false }, retrieval_ready: true,
        driver: { executable_sha256: DRIVER.executable_sha256, source_commit: DRIVER.source_commit },
        totals: { pages_installed: 3, adopted_chunks: 0, reembedded_chunks: 6 }, production_gates_passed: [] });
      expect(completion.database.brain_fingerprint).toMatch(/^[a-f0-9]{64}$/);
      expect(JSON.parse((await engine.getConfig(REBUILD_STATUS_KEY))!)).toMatchObject({ plan_sha256: p.sha256, complete: true, adoption_enabled: false });
      settlesAtEstimate(p.dir, p.sha256);
      expect(loadJournal(p.dir, p.sha256).records.filter(r => r.kind === 'send')).toHaveLength(3);
      await expect(run(p)).rejects.toMatchObject({ code: 'already_complete' });
      expect(calls).toBe(3);
    });

    test('hard cap: no dispatch past the cap, cumulative across windows, owner raise continues', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      const profile = await configuredProfile(engine);
      const first = await expectedPageUsd(sourceId, 'page-0', profile);
      const tiny = await run(p, { maxUsd: first / 2 });
      expect(tiny.stopReason).toBe('budget_cap');
      expect(calls).toBe(0);
      const one = await run(p, { maxUsd: first * 1.5 });
      expect(one.stopReason).toBe('budget_cap');
      expect(calls).toBe(1);
      // The same cap again: the journal carries the spend, nothing more fits.
      const again = await run(p, { maxUsd: first * 1.5 });
      expect(again.stopReason).toBe('budget_cap');
      expect(calls).toBe(1);
      await expect(run(p, { maxUsd: first })).rejects.toMatchObject({ code: 'budget_exhausted' });
      const rest = await run(p, { maxUsd: 1 });
      expect(rest.stopReason).toBe('targets_exhausted');
      expect(calls).toBe(3);
      expect(cumulativeUsd(loadJournal(p.dir, p.sha256))).toBeCloseTo(p.built.estimates[0].usd_full!, 12);
      // A window cap narrower than the remaining plan cap stops that window only.
      const s2 = await migratedSource(2); const p2 = await plan(s2);
      const w = await run(p2, { maxUsd: 1, windowMaxUsd: (await expectedPageUsd(s2, 'page-0', profile)) * 1.2 });
      expect(w.stopReason).toBe('budget_cap'); expect(calls).toBe(4);
    });

    test('crash after install: the retained installation is never paid again; its open reservation is retired at the estimate', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      let crash = true;
      await expect(run(p, { boundary: name => { if (name === 'after_install' && crash) { crash = false; throw new Error('synthetic crash'); } } }))
        .rejects.toThrow('synthetic crash');
      expect(calls).toBe(1);
      const journal = loadJournal(p.dir, p.sha256);
      expect(journal.unsettled).toHaveLength(1);
      expect(journal.unsettledUsd).toBeGreaterThan(0);
      const resumed = await run(p);
      expect(resumed.stopReason).toBe('targets_exhausted');
      expect(calls).toBe(2);
      expect(resumed.receipt.counts).toMatchObject({ already_ready: 1, installed: 1, provider_dispatches: 1, ambiguous_resolved: 1 });
      expect((resumed.receipt.spend as Record<string, number>).unsettled_reservations).toBe(0);
      expect((resumed.receipt.spend as Record<string, number>).cumulative_policy_usd).toBeCloseTo(p.built.estimates[0].usd_full!, 12);
      expect(resumed.completion).not.toBeNull();
      settlesAtEstimate(p.dir, p.sha256);
      expect(await activeVectors(sourceId)).toEqual({ n: 4, ok: 4 });
    });

    test('completion is proven from the journal: an open reservation on a page installed or superseded elsewhere is retired first', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      await expect(run(p, { boundary: name => { if (name === 'after_dispatch') throw new Error('synthetic crash after dispatch'); } })).rejects.toThrow();
      expect(openReservations(loadJournal(p.dir, p.sha256))).toHaveLength(1);
      // Another path installs page-0's vectors; page-1 changes canonically.
      const snap = (await readProjectionSnapshot(engine, 'page-0', sourceId))!;
      const v = new Float32Array(dims); v[3] = 1;
      expect(await installPageEmbeddings(engine, snap, snap.chunks.map(c => ({ chunk_index: c.chunk_index, chunk_text: c.chunk_text,
        chunk_source: c.chunk_source, embedding: v, model: MODEL })), `${MODEL}:${dims}`)).toBe(true);
      await engine.putPage('page-1', authored('Canonical change after the crash.'), { sourceId });
      const before = calls;
      const result = await run(p);
      expect(calls).toBe(before);
      expect(result.receipt.counts).toMatchObject({ already_ready: 1, superseded: 1, ambiguous_resolved: 1 });
      expect(openReservations(loadJournal(p.dir, p.sha256))).toHaveLength(0);
      expect(result.completion).not.toBeNull();
      settlesAtEstimate(p.dir, p.sha256);
    });

    test('crash after the durable reservation but before dispatch: no provider call, never refunded, never re-sent automatically', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      await expect(run(p, { boundary: name => { if (name === 'after_reserve') throw new Error('synthetic pre-dispatch crash'); } })).rejects.toThrow();
      expect(calls).toBe(0);
      const before = loadJournal(p.dir, p.sha256);
      expect(openReservations(before)).toHaveLength(1);
      const held = await run(p);
      expect(calls).toBe(0);
      expect(held.receipt.counts).toMatchObject({ ambiguous_attempt: 1, provider_dispatches: 0 });
      expect(held.completion).toBeNull();
      expect((held.receipt.ambiguous_attempts as unknown[]).length).toBe(1);
      const retried = await run(p, { retryAmbiguous: true });
      expect(calls).toBe(1);
      expect(retried.receipt).toMatchObject({ retry_ambiguous: true, counts: { ambiguous_retried: 1, installed: 1 } });
      expect((retried.receipt.spend as Record<string, number>).cumulative_policy_usd).toBeCloseTo(before.unsettledUsd * 2, 12);
      expect(openReservations(loadJournal(p.dir, p.sha256))).toHaveLength(0);
      expect(retried.completion).not.toBeNull();
    });

    test('crash between provider completion and installation: the paid chunks are not dispatched again', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      let crash = true;
      await expect(run(p, { boundary: name => { if (name === 'after_dispatch' && crash) { crash = false; throw new Error('synthetic crash after dispatch'); } } }))
        .rejects.toThrow('synthetic crash after dispatch');
      expect(calls).toBe(1);
      const resumed = await run(p);
      expect(calls).toBe(2); // only the second page
      expect(resumed.receipt.counts).toMatchObject({ ambiguous_attempt: 1, installed: 1, provider_dispatches: 1 });
      const st = loadJournal(p.dir, p.sha256);
      expect(openReservations(st).map(r => r.page_id)).toHaveLength(1);
    });

    test('torn journal tail: truncate-only repair keeps the durable prefix byte for byte; a broken chain refuses', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      await run(p, { maxUsd: 1e-12 });
      const path = join(p.dir, 'journal.jsonl');
      const prefix = readFileSync(path);
      appendFileSync(path, '{"seq":99,"kind":"res');
      const torn = loadJournal(p.dir, p.sha256);
      expect(torn.tornTail).toBe(true);
      expect(torn.validBytes).toBe(prefix.length);
      // A crash before/while repairing leaves the torn file: it loads to the same records.
      expect(loadJournal(p.dir, p.sha256).records).toEqual(torn.records);
      repairTornTail(torn);
      expect(readFileSync(path).equals(prefix)).toBe(true);
      const again = loadJournal(p.dir, p.sha256);
      expect(again.tornTail).toBe(false);
      repairTornTail(again);
      expect(readFileSync(path).equals(prefix)).toBe(true);
      expect(() => loadJournal(p.dir, 'a'.repeat(64))).toThrow('another plan');
      const lines = readFileSync(path, 'utf8').split('\n');
      writeFileSync(path, lines[0].replace('"window":1', '"window":7') + '\n' + lines.slice(1).join('\n'));
      expect(() => loadJournal(p.dir, p.sha256)).toThrow('chain is broken');
    });

    test('one run per state directory: an existing run lock refuses before the journal is read', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      writeFileSync(join(p.dir, 'run.lock'), '{}');
      await expect(run(p)).rejects.toMatchObject({ code: 'state_locked' });
      const { hostname } = await import('node:os');
      writeFileSync(join(p.dir, 'run.lock'), JSON.stringify({ pid: 2_147_483_000, host: hostname() }));
      await expect(run(p)).rejects.toThrow('is NOT running on this host');
      writeFileSync(join(p.dir, 'run.lock'), JSON.stringify({ pid: 0, host: hostname() }));
      await expect(run(p)).rejects.toThrow('unreadable');
      writeFileSync(join(p.dir, 'run.lock'), JSON.stringify({ pid: process.pid, host: hostname() }));
      await expect(run(p)).rejects.toThrow('is alive on this host');
      expect(existsSync(join(p.dir, 'journal.jsonl'))).toBe(false);
      rmSync(join(p.dir, 'run.lock'));
      expect((await run(p)).stopReason).toBe('targets_exhausted');
      expect(existsSync(join(p.dir, 'run.lock'))).toBe(false);
    });

    test('pacing runs before every paid dispatch and never for an already-ready page', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      let paced = 0;
      const noop = createNoopPacer();
      const pacer: DbPacer = { ...noop, pace: async () => { paced++; } };
      await run(p, { pacer, maxUsd: (await expectedPageUsd(sourceId, 'page-0', await configuredProfile(engine))) * 1.5 });
      expect(paced).toBe(1); expect(calls).toBe(1);
      await run(p, { pacer });
      expect(paced).toBe(2); expect(calls).toBe(2);
    });

    test('adoption is OFF by default: eligible old vectors are re-embedded, never reused', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      expect(p.built.totals.adoptable_chunks).toBe(4);
      expect(p.built.estimates[0].policy_tokens_with_adoption).toBeNull();
      const result = await run(p);
      expect(calls).toBe(2);
      expect(result.receipt.counts).toMatchObject({ adopted_chunks: 0, embedded_chunks: 4 });
    });

    test('adoption ON reuses only fully qualified vectors and counts each refused field', async () => {
      const sourceId = await migratedSource(5);
      const pageId = async (slug: string) => (await engine.executeRaw<{ id: number }>('SELECT id FROM pages WHERE source_id=$1 AND slug=$2', [sourceId, slug]))[0].id;
      await engine.executeRaw("UPDATE content_chunks SET model='openai:text-embedding-3-small' WHERE page_id=$1", [await pageId('page-1')]);
      await engine.executeRaw('UPDATE content_chunks SET embedded_text_hash=md5(chunk_text || $2) WHERE page_id=$1 AND chunk_index=0', [await pageId('page-2'), 'drift']);
      await engine.executeRaw("UPDATE content_chunks SET chunk_source='fenced_code' WHERE page_id=$1 AND chunk_index=1", [await pageId('page-3')]);
      const col = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
      await engine.executeRaw(`UPDATE content_chunks SET ${col}=NULL WHERE page_id=$1 AND chunk_index=0`, [await pageId('page-4')]);
      const p = await plan(sourceId, true);
      expect(p.built.adoption.enabled).toBe(true);
      expect(p.built.totals.adoption_refusals).toEqual({ position: 1, vector: 1, model: 2, dimensions: 0, text_hash: 1, context: 0 });
      expect(p.built.totals.adoptable_chunks).toBe(10 - 5);
      expect(p.built.estimates[0].usd_with_adoption!).toBeLessThan(p.built.estimates[0].usd_full!);
      const result = await run(p);
      expect(result.stopReason).toBe('targets_exhausted');
      expect(calls).toBe(4); // page-0 fully adopted: no dispatch
      expect(texts).toHaveLength(5);
      expect(result.receipt.counts).toMatchObject({ adopted_chunks: 5, embedded_chunks: 5,
        adoption_refusals: { position: 1, vector: 1, model: 2, dimensions: 0, text_hash: 1, context: 0 } });
      expect(await activeVectors(sourceId)).toEqual({ n: 10, ok: 10 });
      const completion = JSON.parse(readFileSync(result.completion!.path, 'utf8'));
      expect(completion.totals).toMatchObject({ adopted_chunks: 5, reembedded_chunks: 5 });
      expect(completion.adoption).toEqual({ enabled: true, assume_old_context_plain: true, assertion_scope: { sources: [sourceId], targets: 5 } });
    });

    test('adoption refuses a title-wrapped page (context) and a bare old model label', async () => {
      const titled = await migratedSource(1, { mode: 'title' });
      const pt = await plan(titled, true);
      expect(pt.built.totals.adoption_refusals.context).toBe(2);
      await run(pt);
      expect(calls).toBe(1);
      const bare = await migratedSource(1, { oldModel: 'text-embedding-3-large' });
      const pb = await plan(bare, true);
      expect(pb.built.totals.adoption_refusals.model).toBe(2);
    });

    test('adoption refusal is per field (pure check, including dimensions)', () => {
      const profile = { model: MODEL, dimensions: 8, signature: `${MODEL}:8`, column: { name: 'embedding', type: 'vector', dimensions: 8 },
        max_chunk_tokens: 300, chunker_version: 1 } as RebuildProfile;
      const chunk = { chunk_index: 0, chunk_text: 'same text', chunk_source: 'compiled_truth' as const };
      const good: OldChunkRow = { chunk_index: 0, chunk_source: 'compiled_truth', model: MODEL, embedded_text_hash: md5('same text'),
        text_md5: md5('same text'), has_vector: true, dims: 8 };
      expect(adoptionRefusal(chunk, good, profile, null)).toBeNull();
      expect(adoptionRefusal(chunk, good, profile, 'none')).toBeNull();
      expect(adoptionRefusal(chunk, undefined, profile, null)).toBe('position');
      expect(adoptionRefusal(chunk, { ...good, chunk_source: 'timeline' }, profile, null)).toBe('position');
      expect(adoptionRefusal(chunk, { ...good, has_vector: false }, profile, null)).toBe('vector');
      expect(adoptionRefusal(chunk, { ...good, model: 'voyage:voyage-4-large' }, profile, null)).toBe('model');
      expect(adoptionRefusal(chunk, { ...good, dims: 4 }, profile, null)).toBe('dimensions');
      expect(adoptionRefusal(chunk, { ...good, embedded_text_hash: null }, profile, null)).toBe('text_hash');
      expect(adoptionRefusal(chunk, { ...good, text_md5: md5('older text') }, profile, null)).toBe('text_hash');
      expect(adoptionRefusal({ ...chunk, chunk_text: 'new text' }, good, profile, null)).toBe('text_hash');
      expect(adoptionRefusal(chunk, good, profile, 'title')).toBe('context');
    });

    test('adoption requires the owner assertion about the old build context', async () => {
      const sourceId = await migratedSource(1);
      await expect(buildRebuildPlan(engine, { driver: DRIVER, adopt: true, sources: [sourceId] })).rejects.toMatchObject({ code: 'invalid_params' });
      await expect(buildRebuildPlan(engine, { driver: DRIVER, adopt: false, assumeOldContextPlain: true, sources: [sourceId] })).rejects.toMatchObject({ code: 'invalid_params' });
    });

    test('the price is bound to the plan: drift and a zero price refuse', async () => {
      const sourceId = await migratedSource(1);
      const overrides = parsePricingOverrides({ [MODEL]: 0.2 });
      const dir = stateDir(); const { mkdirSync } = await import('node:fs'); mkdirSync(dir);
      const built = await buildRebuildPlan(engine, { driver: DRIVER, adopt: false, sources: [sourceId], pricingOverrides: overrides });
      expect(built.price).toMatchObject({ model: MODEL, usd_per_mtok: 0.2, source: 'pricing.overrides (operator config)' });
      const p = { dir, ...writePlan(dir, built) };
      await expect(run(p)).rejects.toMatchObject({ code: 'price_changed' });
      await expect(run(p, { pricingOverrides: parsePricingOverrides({ [MODEL]: 0 }) })).rejects.toMatchObject({ code: 'price_zero' });
      await expect(buildRebuildPlan(engine, { driver: DRIVER, adopt: false, sources: [sourceId], pricingOverrides: parsePricingOverrides({ [MODEL]: 0 }) }))
        .rejects.toMatchObject({ code: 'price_zero' });
      expect(calls).toBe(0);
      expect((await run(p, { pricingOverrides: overrides })).stopReason).toBe('targets_exhausted');
    });

    test('refuses unless the autopilot pause is engaged without the embed phase', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      await expect(run(p, { config: null })).rejects.toMatchObject({ code: 'autopilot_running' });
      await expect(run(p, { config: { autopilot: { pause: { paused: false } } } as unknown as GBrainConfig })).rejects.toMatchObject({ code: 'autopilot_running' });
      await expect(run(p, { config: { autopilot: { pause: { paused: true } } } as unknown as GBrainConfig })).rejects.toMatchObject({ code: 'autopilot_pause_invalid' });
      const embedAllowed = { autopilot: { pause: { ...((PAUSED as unknown as { autopilot: { pause: object } }).autopilot.pause), allow_phases: ['embed'] } } } as unknown as GBrainConfig;
      await expect(run(p, { config: embedAllowed })).rejects.toMatchObject({ code: 'autopilot_embed_allowed' });
      expect(calls).toBe(0);
      expect(existsSync(join(p.dir, 'journal.jsonl'))).toBe(false);
    });

    test('refuses while a protected writer holds the source, sync or cycle lock', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      for (const id of [embedBackfillLockId(sourceId), syncLockId(sourceId), 'gbrain-cycle']) {
        const held = await tryAcquireDbLock(engine, id, 5);
        expect(held).not.toBeNull();
        try { await expect(run(p)).rejects.toMatchObject({ code: 'writer_lock_held' }); } finally { await held!.release(); }
      }
      expect(calls).toBe(0);
      const ok = await run(p);
      expect(ok.stopReason).toBe('targets_exhausted');
      expect(await tryAcquireDbLock(engine, embedBackfillLockId(sourceId), 5).then(async h => { await h?.release(); return h !== null; })).toBe(true);
    });

    test('a stolen source lock aborts the in-flight dispatch and ends the window (heartbeat)', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      transportDelayMs = 300;
      onTransport = async () => { onTransport = null;
        await engine.executeRaw('UPDATE gbrain_cycle_locks SET acquisition_token=$2::uuid WHERE id=$1', [embedBackfillLockId(sourceId), randomUUID()]); };
      const result = await run(p, { heartbeatMs: 20 });
      expect(result.stopReason).toBe('lock_lost');
      expect(calls).toBe(1);
      expect(result.receipt.counts).toMatchObject({ installed: 0, provider_dispatches: 1 });
      // The request may have reached the vendor: the reservation stays OPEN.
      const journal = loadJournal(p.dir, p.sha256);
      expect(journal.records.filter(r => r.kind === 'settle')).toHaveLength(0);
      expect(openReservations(journal)).toHaveLength(1);
      expect(cumulativeUsd(journal)).toBeGreaterThan(0);
      await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [embedBackfillLockId(sourceId)]);
      transportDelayMs = 0;
      const next = await run(p);
      expect(next.receipt.counts).toMatchObject({ ambiguous_attempt: 1, installed: 2 });
      expect(calls).toBe(3); // page-0 not re-sent
      expect(next.completion).toBeNull();
    });

    test('a lock not refreshed within its TTL stops before any dispatch', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      const result = await run(p, { heartbeatMs: 10_000_000, lockTtlMs: 1 });
      expect(result.stopReason).toBe('lock_lost');
      expect(calls).toBe(0);
    });

    test('lifting the pause or a sync starting mid-window stops before the next dispatch', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      let lifted = false;
      onTransport = () => { lifted = true; };
      const unpaused = await run(p, { readConfig: () => lifted ? null : PAUSED });
      expect(unpaused.stopReason).toBe('autopilot_unpaused');
      expect(calls).toBe(1);
      // The gate also runs before sealing: page-1 was NOT sealed after the pause lifted.
      expect((await engine.readPageSnapshot('page-1', { sourceId }))!.page.text_projection_revision).toBeNull();
      let sync: Awaited<ReturnType<typeof tryAcquireDbLock>> = null;
      onTransport = async () => { onTransport = null; sync = await tryAcquireDbLock(engine, syncLockId(sourceId), 5); };
      const writer = await run(p);
      try {
        expect(writer.stopReason).toBe('writer_active');
        expect(calls).toBe(2);
      } finally { await (sync as Awaited<ReturnType<typeof tryAcquireDbLock>>)?.release(); }
    });

    test('cancellation after the provider response: no install and no settlement before it; after install the reservation stays open until retired', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      const a = new AbortController();
      const r1 = await run(p, { signal: a.signal, boundary: name => { if (name === 'after_dispatch') a.abort(); } });
      expect(r1.stopReason).toBe('aborted'); expect(r1.completion).toBeNull(); expect(calls).toBe(1);
      expect(openReservations(loadJournal(p.dir, p.sha256))).toMatchObject([{ error_class: 'cancelled' }]);
      expect((await activeVectors(sourceId)).ok).toBe(0);
      expect((await run(p)).receipt.counts).toMatchObject({ ambiguous_attempt: 1 });
      expect(calls).toBe(1);
      const s2 = await migratedSource(1);
      const p2 = await plan(s2);
      const b = new AbortController();
      const r2 = await run(p2, { signal: b.signal, boundary: name => { if (name === 'after_install') b.abort(); } });
      expect(r2.stopReason).toBe('aborted'); expect(r2.completion).toBeNull();
      expect(loadJournal(p2.dir, p2.sha256).records.filter(r => r.kind === 'settle')).toHaveLength(0);
      expect(openReservations(loadJournal(p2.dir, p2.sha256))).toHaveLength(1);
      const r3 = await run(p2);
      expect(r3.receipt.counts).toMatchObject({ already_ready: 1, ambiguous_resolved: 1 });
      expect(r3.completion).not.toBeNull();
      expect(calls).toBe(2);
      settlesAtEstimate(p2.dir, p2.sha256);
    });

    test('a time budget that expires between the gate and the first send settles at the estimate, not open', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      const t0 = Date.now();
      const result = await run(p, { maxMinutes: 1 / 60_000, now: () => t0 });
      expect(result.stopReason).toBe('time_budget');
      expect(calls).toBe(0);
      const journal = loadJournal(p.dir, p.sha256);
      expect(openReservations(journal)).toHaveLength(0);
      expect(journal.records.filter(r => r.kind === 'send')).toHaveLength(0);
      expect(journal.records.filter(r => r.kind === 'settle')).toMatchObject([{ sends: 0, installed: false }]);
      settlesAtEstimate(p.dir, p.sha256);
    });

    test('a gate refusal before the first send settles at the full estimate (never below the reservation)', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      let lifted = false;
      const result = await run(p, { readConfig: () => lifted ? null : PAUSED, boundary: name => { if (name === 'after_reserve') lifted = true; } });
      expect(result.stopReason).toBe('autopilot_unpaused');
      expect(calls).toBe(0);
      const journal = loadJournal(p.dir, p.sha256);
      const settle = journal.records.filter(r => r.kind === 'settle');
      expect(settle).toHaveLength(1);
      expect(settle[0]).toMatchObject({ installed: false, sends: 0, error: 'gate_autopilot_unpaused' });
      settlesAtEstimate(p.dir, p.sha256);
      expect(openReservations(journal)).toHaveLength(0);
    });

    test('a token-limit rejection is not split and re-sent (control: the default gateway does split)', () => withChunkTokens(64, async () => {
      const sourceId = await migratedSource(1, { body: longBody });
      const p = await plan(sourceId);
      expect(p.built.totals.candidate_chunks).toBeGreaterThanOrEqual(4);
      transportError = new Error('token limit exceeded for this request');
      expect(isTokenLimitError(transportError)).toBe(true);
      const result = await run(p);
      expect(result.stopReason).toBe('provider_error');
      expect(calls).toBe(1);
      expect(openReservations(loadJournal(p.dir, p.sha256))).toMatchObject([{ error_class: 'token_limit' }]);
      // A deterministic rejection is never retried, even with --retry-ambiguous ...
      transportError = null;
      const refused = await run(p, { retryAmbiguous: true });
      expect(calls).toBe(1);
      expect(refused.receipt.counts).toMatchObject({ ambiguous_attempt: 1, retry_refused_token_limit: 1 });
      expect(refused.completion).toBeNull();
      // ... the operator quarantines it (receipted) so the plan can complete.
      await expect(run(p, { quarantine: ['no-such-page'] })).rejects.toMatchObject({ code: 'invalid_params' });
      const q = await run(p, { quarantine: ['page-0'] });
      expect(calls).toBe(1);
      expect(q.receipt).toMatchObject({ quarantine_requested: ['page-0'], counts: { quarantined: 1, ambiguous_resolved: 1 } });
      expect(openReservations(loadJournal(p.dir, p.sha256))).toHaveLength(0);
      expect(JSON.parse(readFileSync(q.completion!.path, 'utf8')).totals.quarantined_pages).toHaveLength(1);
      settlesAtEstimate(p.dir, p.sha256);
      transportError = new Error('token limit exceeded for this request');
      resetGateway();
      configureGateway({ embedding_model: MODEL, embedding_dimensions: dims, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
      __setEmbedTransportForTests(fakeTransport);
      calls = 0;
      await expect(embed(['a', 'b', 'c', 'd'], { maxRetries: 0 })).rejects.toThrow('token limit exceeded');
      expect(calls).toBeGreaterThan(1);
    }));

    test('the gate runs before EVERY provider send, not once per page (101+ chunk page = two sends)', () => withChunkTokens(64, async () => {
      const sourceId = await migratedSource(1, { body: i => Array.from({ length: 12 }, () => longBody(i)).join('\n\n') });
      const p = await plan(sourceId);
      expect(p.built.totals.candidate_chunks).toBeGreaterThan(100);
      let lifted = false;
      onTransport = () => { lifted = true; };
      const result = await run(p, { readConfig: () => lifted ? null : PAUSED });
      expect(result.stopReason).toBe('autopilot_unpaused');
      expect(calls).toBe(1);
      const journal = loadJournal(p.dir, p.sha256);
      expect(journal.records.filter(r => r.kind === 'send')).toHaveLength(1);
      expect(openReservations(journal)).toHaveLength(1);
    }));

    test('a stale plan refuses: model, database identity, driver and receipt bytes are bound', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      resetGateway();
      configureGateway({ embedding_model: 'openai:text-embedding-3-small', embedding_dimensions: dims, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
      await expect(run(p)).rejects.toMatchObject({ code: 'plan_stale' });
      resetGateway();
      configureGateway({ embedding_model: MODEL, embedding_dimensions: dims, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
      await expect(run(p, { driver: { ...DRIVER, fingerprint: 'e'.repeat(64) } })).rejects.toMatchObject({ code: 'driver_changed' });
      await expect(run(p, { planSha256: 'b'.repeat(64) })).rejects.toMatchObject({ code: 'plan_changed' });
      const extra = `rr-${randomUUID().replaceAll('-', '').slice(0, 20)}`;
      await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [extra]);
      await expect(run(p)).rejects.toMatchObject({ code: 'plan_stale' });
      expect(calls).toBe(0);
    });

    test('a canonical change after planning is left to the ordinary write path, unpaid', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      await engine.putPage('page-1', authored('A newer authored body after the plan.'), { sourceId });
      const result = await run(p);
      expect(result.receipt.counts).toMatchObject({ installed: 1, superseded: 1 });
      expect(calls).toBe(1);
      expect(result.readiness.pending_jobs_by_reason).toEqual({ canonical_change: 1 });
    });

    test('abort before start, abort mid-call, and the time budget end the window without retries', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      const aborted = new AbortController(); aborted.abort();
      expect((await run(p, { signal: aborted.signal })).stopReason).toBe('aborted');
      expect(calls).toBe(0);
      const mid = new AbortController();
      transportDelayMs = 200; onTransport = () => { onTransport = null; setTimeout(() => mid.abort(), 20); };
      expect((await run(p, { signal: mid.signal })).stopReason).toBe('aborted');
      expect(calls).toBe(1);
      expect(openReservations(loadJournal(p.dir, p.sha256))).toHaveLength(1);
      transportDelayMs = 0;
      let clock = Date.now(); onTransport = () => { clock += 11 * 60_000; };
      const timed = await run(p, { maxMinutes: 10, now: () => clock });
      expect(timed.stopReason).toBe('time_budget');
      expect(calls).toBe(2); // page-0 (aborted mid-call) is held, page-1 sent once
      expect(timed.receipt.counts).toMatchObject({ ambiguous_attempt: 1, installed: 1, provider_dispatches: 1 });
    });

    test('doctor fails when a first window dies after sealing, before vectors are installed', async () => {
      await engine.executeRaw("DELETE FROM sources WHERE id LIKE 'rr-%'");
      await engine.unsetConfig(REBUILD_STATUS_KEY);
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      await expect(run(p, { boundary: name => { if (name === 'after_projection') throw new Error('synthetic crash after seal'); } })).rejects.toThrow();
      const readiness = await readReadiness(engine, await configuredProfile(engine), { sources: [sourceId] });
      expect(readiness.pending_activation).toBe(0);
      expect(readiness.unverified_chunks).toBeGreaterThan(0);
      const check = await computeRetrievalReadinessCheck(engine);
      expect(check.status).toBe('fail');
      expect(check.message).toContain('lack a verified');
      rmSync(join(p.dir, 'run.lock'), { force: true });
    });

    test('doctor counts activation jobs on non-markdown pages', async () => {
      await engine.executeRaw("DELETE FROM sources WHERE id LIKE 'rr-%'");
      await engine.unsetConfig(REBUILD_STATUS_KEY);
      const sourceId = await migratedSource(1);
      await engine.executeRaw("UPDATE pages SET page_kind='code' WHERE source_id=$1", [sourceId]);
      await engine.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason)
        SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation' FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1
        ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation',revision=EXCLUDED.revision`, [sourceId]);
      const check = await computeRetrievalReadinessCheck(engine);
      expect(check.status).toBe('fail');
      expect(check.message).toContain('1 page(s) await the post-migration rebuild');
    });

    test('doctor retrieval_readiness fails loud on the backlog and reports adoption after completion', async () => {
      await engine.executeRaw("DELETE FROM sources WHERE id LIKE 'rr-%'");
      await engine.unsetConfig(REBUILD_STATUS_KEY);
      const sourceId = await migratedSource(2);
      const before = await computeRetrievalReadinessCheck(engine);
      expect(before.status).toBe('fail');
      expect(before.message).toContain('2 page(s) await the post-migration rebuild');
      const p = await plan(sourceId, true);
      await run(p);
      const after = await computeRetrievalReadinessCheck(engine);
      expect(after.status).toBe('ok');
      expect(after.message).toContain('adoption ON, adopted 4, re-embedded 0, complete=true');
      const col = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
      await engine.executeRaw(`UPDATE content_chunks SET ${col}=NULL WHERE page_id IN (SELECT id FROM pages WHERE source_id=$1)`, [sourceId]);
      expect((await computeRetrievalReadinessCheck(engine)).status).toBe('fail');
    });

    test('CLI argument parser is closed per subcommand', () => {
      expect(parseRebuildArgs(['plan', '--state-dir', '/x', '--adopt-old-vectors']).flags.has('--adopt-old-vectors')).toBe(true);
      expect(() => parseRebuildArgs(['plan', '--max-usd', '1'])).toThrow('Unknown plan option');
      expect(() => parseRebuildArgs(['run', '--adopt-old-vectors'])).toThrow('Unknown run option');
      expect(() => parseRebuildArgs(['run', '--max-usd'])).toThrow('requires a value');
      expect(() => parseRebuildArgs(['run', '--max-usd', '1', '--max-usd=2'])).toThrow('Duplicate');
      expect(() => parseRebuildArgs(['apply'])).toThrow('plan, run or status');
    });

    // ---- 0.51.0.9003: transient retry (40P01/40001) and O(pending) resume ----

    /** Runs the matched page transaction for real, then fails it with `code` (the server rolls it back). */
    function faultTransactions(match: (stack: string) => boolean, code: string, limit = Infinity) {
      const target = engine as unknown as { transaction: BrainEngine['transaction'] };
      const original = Object.prototype.hasOwnProperty.call(target, 'transaction') ? target.transaction : undefined;
      const proto = Object.getPrototypeOf(engine).transaction as BrainEngine['transaction'];
      const state = { fired: 0, on: true };
      target.transaction = async function (this: BrainEngine, fn) {
        const stack = new Error().stack ?? '';
        if (!state.on || state.fired >= limit || !match(stack)) return proto.call(this, fn);
        state.fired++;
        return proto.call(this, async tx => { await fn(tx); throw Object.assign(new Error(code === '40P01' ? 'deadlock detected' : `sqlstate ${code}`), { code }); });
      } as BrainEngine['transaction'];
      return { state, restore: () => { if (original) target.transaction = original; else delete (target as { transaction?: unknown }).transaction; } };
    }
    const inStack = (name: string) => (stack: string) => stack.includes(name);
    /** Count of DB round trips started on the engine (top level and inside its transactions). */
    function countCalls() {
      const target = engine as unknown as { executeRaw: BrainEngine['executeRaw']; transaction: BrainEngine['transaction'] };
      const raw = Object.getPrototypeOf(engine).executeRaw as BrainEngine['executeRaw'];
      const tx = Object.getPrototypeOf(engine).transaction as BrainEngine['transaction'];
      const c = { raw: 0, tx: 0, pageReads: 0 };
      target.executeRaw = async function (this: BrainEngine, sql: string, params?: unknown[]) {
        c.raw++; if (sql.includes('LEFT JOIN page_projection_jobs j ON j.source_incarnation=s.incarnation AND j.slug=p.slug')) c.pageReads++;
        return raw.call(this, sql, params);
      } as BrainEngine['executeRaw'];
      target.transaction = async function (this: BrainEngine, fn) { c.tx++; return tx.call(this, fn); } as BrainEngine['transaction'];
      return { c, restore: () => { delete (target as { executeRaw?: unknown }).executeRaw; delete (target as { transaction?: unknown }).transaction; } };
    }
    const sleeps: number[] = [];
    const fastRetry = { sleep: async (ms: number) => { sleeps.push(ms); }, random: () => 0.5 };

    test('transient SQLSTATE classification is structural and the backoff is jittered within 0.25-4 s', () => {
      const { transientSqlState, transientBackoffMs, TRANSIENT_ATTEMPTS } = require('../src/core/retrieval-rebuild/execute.ts') as typeof import('../src/core/retrieval-rebuild/execute.ts');
      expect(transientSqlState(Object.assign(new Error('deadlock detected'), { code: '40P01' }))).toBe('40P01');
      expect(transientSqlState(Object.assign(new Error('could not serialize access'), { code: '40001' }))).toBe('40001');
      expect(transientSqlState(new Error('wrapped', { cause: Object.assign(new Error('x'), { code: '40P01' }) }))).toBe('40P01');
      // Message text alone, other SQLSTATEs, connection loss and OperationErrors are never transient.
      expect(transientSqlState(new Error('deadlock detected'))).toBeNull();
      for (const code of ['23505', '40P02', '57014', '55P03', '08006', 'CONNECTION_CLOSED', 'plan_stale']) {
        expect(transientSqlState(Object.assign(new Error('x'), { code }))).toBeNull();
      }
      expect(transientSqlState(null)).toBeNull(); expect(transientSqlState('40P01')).toBeNull();
      expect(TRANSIENT_ATTEMPTS).toBe(5);
      for (let retry = 1; retry < TRANSIENT_ATTEMPTS; retry++) for (const r of [0, 0.5, 0.999999, 1, -3, 7]) {
        const ms = transientBackoffMs(retry, r);
        expect(ms).toBeGreaterThanOrEqual(250); expect(ms).toBeLessThanOrEqual(4000);
        expect(ms).toBeGreaterThanOrEqual(250 * 2 ** (retry - 1));
      }
      expect(transientBackoffMs(4, 0.999999)).toBeLessThan(4000); expect(transientBackoffMs(9, 0)).toBe(4000);
    });

    test('a deadlock on the seal transaction re-runs only that transaction; the window completes and counts the retried page', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      sleeps.length = 0;
      // Two losses on page-0's seal, then none.
      const fault = faultTransactions(inStack('installPageProjection'), '40P01', 2);
      let result;
      try { result = await run(p, { transientRetry: fastRetry }); } finally { fault.restore(); }
      expect(fault.state.fired).toBe(2);
      expect(sleeps).toEqual([375, 750]);
      expect(result.stopReason).toBe('targets_exhausted');
      expect(calls).toBe(3);
      expect(result.receipt.counts).toMatchObject({ installed: 3, transient_retried_pages: 1, transient_retries: 2, transient_skipped: 0, provider_dispatches: 3 });
      expect(result.receipt.transient_skipped_pages).toEqual([]);
      expect(result.completion).not.toBeNull();
      expect(JSON.parse((await engine.getConfig(REBUILD_STATUS_KEY))!)).toMatchObject({ complete: true, transient_retried_pages: 1, transient_skipped: 0 });
      expect(await activeVectors(sourceId)).toEqual({ n: 6, ok: 6 });
      settlesAtEstimate(p.dir, p.sha256);
    });

    test('a serialization failure on the paid install re-runs the install with the same vectors: no second dispatch, one reservation, one settlement', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      sleeps.length = 0;
      const fault = faultTransactions(inStack('installPageEmbeddings'), '40001', 1);
      let result;
      try { result = await run(p, { transientRetry: fastRetry }); } finally { fault.restore(); }
      expect(fault.state.fired).toBe(1);
      expect(calls).toBe(2);
      expect(result.receipt.counts).toMatchObject({ installed: 2, transient_retried_pages: 1, transient_retries: 1, provider_dispatches: 2 });
      const records = loadJournal(p.dir, p.sha256).records;
      expect(records.filter(r => r.kind === 'reserve')).toHaveLength(2);
      expect(records.filter(r => r.kind === 'settle').map(r => r.installed)).toEqual([true, true]);
      expect(result.completion).not.toBeNull();
      expect(await activeVectors(sourceId)).toEqual({ n: 4, ok: 4 });
      settlesAtEstimate(p.dir, p.sha256);
    });

    test('after the bound the page is skipped with a journaled reason (paid reservation settled not-installed); the window continues; the next window completes it', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      sleeps.length = 0;
      let dispatches = 0;
      const fault = faultTransactions(inStack('installPageEmbeddings'), '40P01');
      fault.state.on = false;
      let result;
      try {
        // Every install attempt of the second page loses.
        result = await run(p, { transientRetry: fastRetry, boundary: name => {
          if (name === 'after_dispatch') fault.state.on = ++dispatches === 2;
        } });
      } finally { fault.restore(); }
      expect(fault.state.fired).toBe(5);
      expect(sleeps).toHaveLength(4);
      expect(calls).toBe(3);
      expect(result.stopReason).toBe('targets_exhausted');
      expect(result.completion).toBeNull();
      expect(result.receipt.counts).toMatchObject({ installed: 2, transient_skipped: 1, transient_retried_pages: 1, transient_retries: 4 });
      const pageId = p.built.targets.find(t => t[1] === 'page-1')![2];
      expect(result.receipt.transient_skipped_pages).toEqual([{ page_id: pageId, source_id: sourceId, slug: 'page-1', step: 'embedding_install', sqlstate: '40P01', attempts: 5 }]);
      const j = loadJournal(p.dir, p.sha256);
      expect(j.installedPages).toBe(2);
      expect(j.unsettled).toHaveLength(0);
      const skip = j.records.find(r => r.kind === 'page' && r.outcome === 'transient_skipped')!;
      expect(skip).toMatchObject({ page_id: pageId, step: 'embedding_install', sqlstate: '40P01' });
      const settle = j.records.find(r => r.kind === 'settle' && r.error === 'transient_40P01')!;
      expect(settle.installed).toBe(false);
      expect(JSON.parse((await engine.getConfig(REBUILD_STATUS_KEY))!)).toMatchObject({ complete: false, transient_skipped: 1, transient_retried_pages: 1 });
      // Next window: the two installed pages are passed over; the skipped page is paid again and installed.
      const next = await run(p);
      expect(calls).toBe(4);
      expect(next.receipt.counts).toMatchObject({ installed: 1, journal_installed_skipped: 2, journal_installed_reverified: 2, journal_installed_regressed: 0, transient_skipped: 0 });
      expect(next.completion).not.toBeNull();
      expect(await activeVectors(sourceId)).toEqual({ n: 6, ok: 6 });
    });

    test('a pre-dispatch page that exhausts its retries is skipped without a reservation', async () => {
      const sourceId = await migratedSource(2);
      const p = await plan(sourceId);
      const fault = faultTransactions(inStack('installPageProjection'), '40P01');
      let result;
      try { result = await run(p, { transientRetry: { ...fastRetry, attempts: 2 } }); } finally { fault.restore(); }
      expect(calls).toBe(0);
      expect(result.receipt.counts).toMatchObject({ installed: 0, transient_skipped: 2, transient_retries: 2, transient_retried_pages: 2 });
      const j = loadJournal(p.dir, p.sha256);
      expect(j.records.filter(r => r.kind === 'reserve')).toHaveLength(0);
      expect(j.records.filter(r => r.kind === 'page' && r.outcome === 'transient_skipped').map(r => r.step)).toEqual(['projection_install', 'projection_install']);
      expect(result.completion).toBeNull();
      expect((await readReadiness(engine, await configuredProfile(engine), { sources: [sourceId] })).pending_activation).toBe(2);
    });

    test('a non-transient error is never retried: the window ends as before and the next window resumes past its installed pages', async () => {
      const sourceId = await migratedSource(3);
      const p = await plan(sourceId);
      sleeps.length = 0;
      let projections = 0;
      const fault = faultTransactions(inStack('installPageProjection'), '23505');
      fault.state.on = false;
      try {
        await expect(run(p, { transientRetry: fastRetry, boundary: name => { if (name === 'after_install' && ++projections === 2) fault.state.on = true; } }))
          .rejects.toMatchObject({ failure: { step: `page ${sourceId}:page-2`, sqlstate: '23505', attempts: 1 } });
      } finally { fault.restore(); }
      expect(fault.state.fired).toBe(1);
      // 0.51.0.9004: the failed window is journaled and receipted (counters are numbers).
      const failedRecord = loadJournal(p.dir, p.sha256).records.find(r => r.kind === 'window_failed')!;
      expect(failedRecord).toMatchObject({ window: 1, step: `page ${sourceId}:page-2`, sqlstate: '23505' });
      const failedReceipt = JSON.parse(readFileSync(join(p.dir, 'windows', '0001.json'), 'utf8'));
      expect(failedReceipt).toMatchObject({ stop_reason: 'failed', failure: { sqlstate: '23505' }, counts: { installed: 2, transient_retries: 0, startup_retries: 0 } });
      expect(sleeps).toEqual([]);
      expect(calls).toBe(2);
      const resumed = await run(p);
      expect(resumed.receipt.counts).toMatchObject({ journal_installed_skipped: 2, installed: 1, journal_installed_reverified: 2, journal_installed_regressed: 0 });
      expect(calls).toBe(3);
      expect(resumed.completion).not.toBeNull();
    });

    test('the retry re-proves the window guard: a pause lifted during the backoff stops before the seal is re-run', async () => {
      const sourceId = await migratedSource(1);
      const p = await plan(sourceId);
      let unpaused = false;
      const fault = faultTransactions(inStack('installPageProjection'), '40P01');
      let result;
      try {
        result = await run(p, { transientRetry: { sleep: async () => { unpaused = true; }, random: () => 0 },
          readConfig: () => unpaused ? ({ autopilot: { pause: { paused: false } } } as unknown as GBrainConfig) : PAUSED });
      } finally { fault.restore(); }
      expect(fault.state.fired).toBe(1);
      expect(result.stopReason).toBe('autopilot_unpaused');
      expect(result.receipt.counts).toMatchObject({ transient_retries: 1, transient_skipped: 0, installed: 0 });
      expect((await readReadiness(engine, await configuredProfile(engine), { sources: [sourceId] })).unsealed_markdown_pages).toBe(1);
    });

    /** Window 1 installs exactly `k` of `n` pages (budget cap); returns the plan. */
    async function partlyInstalled(n: number, k: number) {
      const sourceId = await migratedSource(n);
      const p = await plan(sourceId);
      const profile = await configuredProfile(engine);
      let cap = 0; for (let i = 0; i < k; i++) cap += await expectedPageUsd(sourceId, `page-${i}`, profile);
      cap += (await expectedPageUsd(sourceId, `page-${k}`, profile)) / 2;
      const before = calls;
      const w1 = await run(p, { maxUsd: cap });
      expect(w1.stopReason).toBe('budget_cap');
      expect(calls - before).toBe(k);
      expect(loadJournal(p.dir, p.sha256).installedPages).toBe(k);
      return { sourceId, p };
    }
    /** DB round trips from window start to the first pending page's projection (then the window is aborted). */
    async function startupCalls(p: { dir: string; sha256: string }) {
      const abort = new AbortController();
      const counter = countCalls();
      let atFirstPage: { raw: number; tx: number; pageReads: number } | null = null;
      let result;
      try {
        result = await run(p, { signal: abort.signal, boundary: name => {
          if (name === 'after_projection' && !atFirstPage) { atFirstPage = { ...counter.c }; abort.abort(new Error('measured')); }
        } });
      } finally { counter.restore(); }
      expect(result.stopReason).toBe('aborted');
      return { at: atFirstPage!, counts: result.receipt.counts as Record<string, number> };
    }

    test('resume startup does not scale with installed pages: identical DB round trips before the first pending page at 2 and 7 installed', async () => {
      // Each plan is measured and completed before the next source exists (the plan binds the source set).
      const measured: Array<{ at: { raw: number; tx: number; pageReads: number }; counts: Record<string, number> }> = [];
      for (const k of [2, 7]) {
        const { p, sourceId } = await partlyInstalled(9, k);
        const m = await startupCalls(p);
        expect(m.counts.journal_installed_skipped).toBe(k);
        // Only pending pages are read: page-k (sealed by window 1 before its budget stop, so it has no
        // projection step) and page-(k+1) (its row, then the row inside its projection transaction).
        expect(m.at.pageReads).toBe(3);
        measured.push(m);
        const done = await run(p);
        expect(done.completion).not.toBeNull();
        // page-k was paid and installed by the measured window before page-(k+1)'s projection.
        expect(done.receipt.counts).toMatchObject({ journal_installed_regressed: 0, journal_installed_skipped: k + 1, journal_installed_reverified: k + 1 });
        expect(await activeVectors(sourceId)).toMatchObject({ ok: 18 });
      }
      expect(measured[1].at).toEqual(measured[0].at);
    });

    test('a passed-over page that lost its installation is caught by the completion re-proof and rebuilt before completion', async () => {
      const { sourceId, p } = await partlyInstalled(3, 2);
      const col = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
      // page-0 is journal-installed; its vectors are removed out of band.
      await engine.executeRaw(`UPDATE content_chunks SET ${col}=NULL,embedded_at=NULL WHERE page_id=(SELECT id FROM pages WHERE source_id=$1 AND slug='page-0')`, [sourceId]);
      const before = calls;
      const done = await run(p);
      expect(calls - before).toBe(2); // page-2 (pending) and page-0 (regressed)
      expect(done.receipt.counts).toMatchObject({ journal_installed_skipped: 2, journal_installed_reverified: 2, journal_installed_regressed: 1, installed: 2 });
      expect(done.completion).not.toBeNull();
      expect(done.readiness.ready).toBe(true);
      expect(await activeVectors(sourceId)).toEqual({ n: 6, ok: 6 });
    });

    test('the bulk re-proof stops at the time budget before its read and records no re-proof', async () => {
      const { p } = await partlyInstalled(3, 2);
      // One clock read per halt check: the window starts, visits page-2, then time runs out before the bulk read.
      let t = 0; const clock = () => t;
      const done = await run(p, { now: clock, maxMinutes: 1, boundary: name => { if (name === 'after_install') t = 120_000; } });
      expect(done.stopReason).toBe('time_budget');
      expect(done.receipt.counts).toMatchObject({ installed: 1, journal_installed_skipped: 2, journal_installed_reverified: 0 });
      expect(done.completion).toBeNull();
    });

    // ---- 0.51.0.9004: window-level steps retry; a failed window is journaled and receipted ----

    /** Fails statements whose SQL matches, before they run, with `code`, at most `limit` times. */
    function faultStatements(match: RegExp | ((sql: string, params?: unknown[]) => boolean), code: string, limit = Infinity) {
      const hit = (sql: string, params?: unknown[]) => match instanceof RegExp ? match.test(sql) : match(sql, params);
      const target = engine as unknown as { executeRaw: BrainEngine['executeRaw'] };
      const raw = Object.getPrototypeOf(engine).executeRaw as BrainEngine['executeRaw'];
      const state = { fired: 0 };
      target.executeRaw = async function (this: BrainEngine, sql: string, params?: unknown[]) {
        if (state.fired < limit && hit(sql, params)) { state.fired++; throw Object.assign(new Error(code === '40P01' ? 'deadlock detected' : `sqlstate ${code}`), { code }); }
        return raw.call(this, sql, params);
      } as BrainEngine['executeRaw'];
      return { state, restore: () => { delete (target as { executeRaw?: unknown }).executeRaw; } };
    }
    const IDENTITY_SQL = /pg_catalog\.current_database\(\) AS database/;
    /** Fails the rebuild status-row write with `code`, at most `limit` times. */
    function faultStatusWrite(code: string, limit: number) {
      const target = engine as unknown as { setConfig: BrainEngine['setConfig'] };
      const orig = Object.getPrototypeOf(engine).setConfig as BrainEngine['setConfig'];
      const state = { fired: 0 };
      target.setConfig = async function (this: BrainEngine, key: string, value: string) {
        if (key === REBUILD_STATUS_KEY && state.fired < limit) { state.fired++; throw Object.assign(new Error(`sqlstate ${code}`), { code }); }
        return orig.call(this, key, value);
      } as BrainEngine['setConfig'];
      return { state, restore: () => { delete (target as { setConfig?: unknown }).setConfig; } };
    }

    test('a deadlock at window start is retried: identity read and status write re-run; the window completes', async () => {
      const p = await plan(await migratedSource(2));
      sleeps.length = 0;
      const identity = faultStatements(IDENTITY_SQL, '40P01', 2);
      let result;
      try { result = await run(p, { transientRetry: fastRetry }); } finally { identity.restore(); }
      expect(identity.state.fired).toBe(2);
      expect(sleeps).toEqual([375, 750]);
      expect(result.stopReason).toBe('targets_exhausted');
      expect(result.completion).not.toBeNull();
      expect(result.receipt.counts).toMatchObject({ startup_retries: 2, installed: 2 });
      const q = await plan(await migratedSource(1));
      const statusWrite = faultStatusWrite('40001', 1);
      let second;
      try { second = await run(q, { transientRetry: fastRetry }); } finally { statusWrite.restore(); }
      expect(statusWrite.state.fired).toBe(1);
      expect(second.completion).not.toBeNull();
      expect(second.receipt.counts).toMatchObject({ startup_retries: 1, installed: 1 });
      // A retry of the final status write leaves the written receipt and the returned one identical.
      const r = await plan(await migratedSource(1));
      let third;
      const target = engine as unknown as { setConfig: BrainEngine['setConfig'] };
      const orig = Object.getPrototypeOf(engine).setConfig as BrainEngine['setConfig'];
      let writes = 0;
      target.setConfig = async function (this: BrainEngine, key: string, value: string) {
        if (key === REBUILD_STATUS_KEY && ++writes === 2) throw Object.assign(new Error('deadlock detected'), { code: '40P01' });
        return orig.call(this, key, value);
      } as BrainEngine['setConfig'];
      try { third = await run(r, { transientRetry: fastRetry }); } finally { delete (target as { setConfig?: unknown }).setConfig; }
      expect(writes).toBe(3);
      expect(third.receipt.counts).toMatchObject({ startup_retries: 0 });
      expect(readFileSync(third.receiptPath, 'utf8')).toBe(JSON.stringify(third.receipt, null, 2) + '\n');
    });

    test('a window-start step past the bound: window_failed journaled, failure receipt with numeric counters, next window resumes', async () => {
      const p = await plan(await migratedSource(2));
      const identity = faultStatements(IDENTITY_SQL, '40P01');
      let failed: unknown;
      try { failed = await run(p, { transientRetry: fastRetry }).then(() => null, e => e); } finally { identity.restore(); }
      expect(identity.state.fired).toBe(5);
      expect(failed).toBeInstanceOf(WindowFailedError);
      const f = failed as WindowFailedError;
      expect(f.failure).toMatchObject({ step: 'database_identity', sqlstate: '40P01', attempts: 5, message: 'deadlock detected' });
      expect(f.message).toBe('window failed at database_identity (SQLSTATE 40P01): deadlock detected');
      expect(f.receiptPath).toBe(join(realpathSync(p.dir), 'windows', '0001.json'));
      const receipt = JSON.parse(readFileSync(f.receiptPath!, 'utf8'));
      expect(receipt).toMatchObject({ plan_sha256: p.sha256, window: 1, stop_reason: 'failed', readiness: null,
        failure: { step: 'database_identity', sqlstate: '40P01' }, spend: { cumulative_policy_usd: 0, unsettled_reservations: 0 } });
      const leaves = (o: unknown): unknown[] => o !== null && typeof o === 'object' ? Object.values(o as object).flatMap(leaves) : [o];
      expect(Object.keys(receipt.counts).sort()).toEqual(Object.keys(next0Counts()).sort());
      for (const v of leaves(receipt.counts)) expect(typeof v).toBe('number');
      expect(receipt.counts).toMatchObject({ startup_retries: 4, transient_retries: 0, transient_skipped: 0, journal_installed_skipped: 0 });
      const j = loadJournal(p.dir, p.sha256);
      expect(j.records.map(r => r.kind)).toEqual(['window_failed']);
      expect(j.windows).toBe(1);
      expect(existsSync(join(p.dir, 'run.lock'))).toBe(false);
      expect(calls).toBe(0);
      const next = await run(p);
      expect(Object.keys(next.receipt.counts as object).sort()).toEqual(Object.keys(receipt.counts).sort()); // same counter set as a normal window
      expect(next.receipt.window).toBe(2);
      expect(next.completion).not.toBeNull();
    });

    test('a failure after window_start closes that window as failed (same number); a refusal before it writes nothing', async () => {
      const p = await plan(await migratedSource(1));
      const statusWrite = faultStatusWrite('42501', 1);
      let failed: unknown;
      try { failed = await run(p).then(() => null, e => e); } finally { statusWrite.restore(); }
      expect((failed as WindowFailedError).failure).toMatchObject({ step: 'status_start', sqlstate: '42501', attempts: 1 });
      expect(loadJournal(p.dir, p.sha256).records.map(r => [r.kind, r.window])).toEqual([['window_start', 1], ['window_failed', 1]]);
      expect(JSON.parse(readFileSync(join(p.dir, 'windows', '0001.json'), 'utf8')).stop_reason).toBe('failed');
      // Refusals are unchanged: no journal record, no receipt.
      const r = await plan(await migratedSource(1));
      await expect(run(r, { driver: { ...DRIVER, fingerprint: 'e'.repeat(64) } })).rejects.toMatchObject({ code: 'driver_changed' });
      expect(existsSync(join(r.dir, 'journal.jsonl'))).toBe(false);
      expect(existsSync(join(r.dir, 'windows'))).toBe(false);
    });

    test('a window-start failure while another run holds the state directory records nothing and says so', async () => {
      const p = await plan(await migratedSource(1));
      writeFileSync(join(p.dir, 'run.lock'), '{"pid":1}\n');
      const identity = faultStatements(IDENTITY_SQL, '57014', 1);
      let failed: unknown;
      try { failed = await run(p).then(() => null, e => e); } finally { identity.restore(); rmSync(join(p.dir, 'run.lock')); }
      expect(failed).toBeInstanceOf(WindowFailedError);
      expect((failed as WindowFailedError).receiptPath).toBeNull();
      expect((failed as WindowFailedError).unrecorded).toContain('state_locked');
      expect(existsSync(join(p.dir, 'journal.jsonl'))).toBe(false);
    });

    test('a run whose engine connect failed journals window_failed with the connect step and prints it', async () => {
      const p = await plan(await migratedSource(1));
      const writes: string[] = [];
      const origErr = console.error; console.error = (...a: unknown[]) => { writes.push(a.join(' ')); };
      let handled = false;
      try {
        const err = Object.assign(new Error('deadlock detected'), { code: '40P01', gbrainStartupStep: 'writer_guard_install' });
        handled = await reportRebuildConnectFailure(['run', '--state-dir', p.dir, '--plan-sha256', p.sha256, '--max-usd', '1', '--max-minutes', '5', '--allow-dirty'], err);
        expect(await reportRebuildConnectFailure(['status', '--state-dir', p.dir], err)).toBe(false);
      } finally { console.error = origErr; _resetCliExitVerdictForTests(); process.exitCode = 0; }
      expect(handled).toBe(true);
      expect(writes.join('\n')).toContain('window failed at connect.writer_guard_install (SQLSTATE 40P01): deadlock detected');
      const rec = loadJournal(p.dir, p.sha256).records;
      expect(rec).toHaveLength(1);
      expect(rec[0]).toMatchObject({ kind: 'window_failed', window: 1, step: 'connect.writer_guard_install', sqlstate: '40P01' });
      const receipt = JSON.parse(readFileSync(join(p.dir, 'windows', '0001.json'), 'utf8'));
      expect(receipt).toMatchObject({ stop_reason: 'failed', counts: { startup_retries: 0, transient_retries: 0 }, spend: { cap_usd: 1 } });
    });

    test('a journal-installed page is still subject to an operator quarantine', async () => {
      const { p } = await partlyInstalled(3, 2);
      const q = await run(p, { quarantine: ['page-0'] });
      expect(q.receipt.counts).toMatchObject({ quarantined: 1, journal_installed_skipped: 1, installed: 1 });
    });

    test('a journal-installed page with a later open reservation is never passed over (crash-carried, no open record)', async () => {
      const { sourceId, p } = await partlyInstalled(3, 2);
      const col = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
      await engine.executeRaw(`UPDATE content_chunks SET ${col}=NULL,embedded_at=NULL WHERE page_id=(SELECT id FROM pages WHERE source_id=$1 AND slug='page-0')`, [sourceId]);
      // page-2 (pending) is reserved and installed; page-0 is re-proven, found regressed, reserved, then the process dies.
      let reserves = 0;
      await expect(run(p, { boundary: name => { if (name === 'after_reserve' && ++reserves === 2) throw new Error('synthetic crash after reserve'); } }))
        .rejects.toThrow('synthetic crash after reserve');
      const page0 = p.built.targets.find(t => t[1] === 'page-0')![2];
      expect(openReservations(loadJournal(p.dir, p.sha256)).map(r => r.page_id)).toEqual([page0]);
      const before = calls;
      const next = await run(p);
      expect(calls).toBe(before);
      // page-1 and page-2 are passed over; page-0 is visited and held as ambiguous (no operator retry); no completion, no re-proof.
      expect(next.receipt.counts).toMatchObject({ journal_installed_skipped: 2, ambiguous_attempt: 1, journal_installed_reverified: 0 });
      expect(next.completion).toBeNull();
      const resolved = await run(p, { retryAmbiguous: true });
      expect(resolved.receipt.counts).toMatchObject({ journal_installed_skipped: 2, installed: 1, ambiguous_retried: 1, journal_installed_reverified: 2, journal_installed_regressed: 0 });
      expect(resolved.completion).not.toBeNull();
    });

    test('retries stop at the time budget before an unpaid re-run, and on abort before a paid re-install (reservation kept open)', async () => {
      const a = await plan(await migratedSource(2));
      let clock = 0;
      const seal = faultTransactions(inStack('installPageProjection'), '40P01', 1);
      let timed;
      try { timed = await run(a, { now: () => clock, maxMinutes: 1, transientRetry: { sleep: async () => { clock = 120_000; }, random: () => 0 } }); }
      finally { seal.restore(); }
      expect(timed.stopReason).toBe('time_budget');
      expect(timed.receipt.counts).toMatchObject({ transient_retries: 1, installed: 0 });
      expect(calls).toBe(0);
      const b = await plan(await migratedSource(1));
      const abort = new AbortController();
      const install = faultTransactions(inStack('installPageEmbeddings'), '40P01', 1);
      let aborted;
      try { aborted = await run(b, { signal: abort.signal, transientRetry: { sleep: async () => { abort.abort(new Error('operator')); }, random: () => 0 } }); }
      finally { install.restore(); }
      expect(aborted.stopReason).toBe('aborted');
      expect(calls).toBe(1);
      const open = openReservations(loadJournal(b.dir, b.sha256));
      expect(open).toHaveLength(1);
      expect(open[0].error_class).toBe('cancelled');
    });
  });
}

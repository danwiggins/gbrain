/**
 * 0.51.0.9003 retrieval-rebuild windows, end to end, on PostgreSQL behind
 * PgBouncer in transaction mode: transient-contention retry and O(pending)
 * resume through the REAL CLI (`bun src/cli.ts retrieval-rebuild ...`).
 *
 * Runs ONLY inside the root-owner sandbox (same gate as
 * operator-paths-sandbox.test.ts). Runner:
 *   test/e2e/operator-paths-sandbox.run.sh <dir> test/e2e/rebuild-resume-sandbox.test.ts
 *
 * Faults are real server errors raised by a test-only trigger on `pages` for the
 * fixture source (SQLSTATE 40P01 via RAISE ... USING ERRCODE; attempt counts in
 * sequences, which a rollback does not undo):
 *  window 1: the first two page UPDATEs (iv-0's seal) lose a deadlock and are
 *            re-run; every signature install of iv-1 (after its paid dispatch)
 *            loses, so iv-1 is skipped with a recorded reason and the window
 *            continues to iv-2..iv-4 (window_ended, no completion);
 *  window 2: a NON-transient error on iv-1's install is not retried (one
 *            attempt) and ends the window like 0.51.0.9002 did, leaving an
 *            ambiguous reservation (the production seq-4658 shape);
 *  window 3: faults off, --retry-ambiguous: the four installed pages are passed
 *            over without per-page reads, re-proven in bulk before completion,
 *            iv-1 is re-sent and installed; completion receipt written.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createEngine, createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { BrainEngine } from '../../src/core/engine.ts';
import { configureGateway } from '../../src/core/ai/gateway.ts';
import { installPageProjection, projectionChunkInputs, readProjectionSnapshot } from '../../src/core/page-state/projections.ts';

const url = process.env.GBRAIN_TEST_PROTECTED_PG_URL ?? '';
const SANDBOX = process.env.GBRAIN_TEST_OPERATOR_PATHS_SANDBOX === '1' && process.getuid?.() === 0
  && /^postgres(ql)?:\/\/[^@]+@(127\.0\.0\.1|localhost)[:/]/.test(url) && existsSync('/etc/gbrain') && !!process.env.GBRAIN_HOME;
const describeSandbox = SANDBOX ? describe : describe.skip;
const MODEL = 'openai:text-embedding-3-small';
const DIMS = 1536;
const root = join(import.meta.dir, '..', '..');
const transcripts = process.env.GBRAIN_TEST_TRANSCRIPT_DIR ?? mkdtempSync('/tmp/rebuild-resume-');
const home = process.env.GBRAIN_HOME ?? '';
const source = `rr-iv-${randomUUID().replaceAll('-', '').slice(0, 10)}`;
const SLUGS = ['iv-0', 'iv-1', 'iv-2', 'iv-3', 'iv-4'];

let op: BrainEngine; let server: ReturnType<typeof Bun.serve> | undefined; let embeddingRequests = 0;

function writeConfig(): void {
  mkdirSync(join(home, '.gbrain'), { recursive: true });
  writeFileSync(join(home, '.gbrain', 'config.json'), JSON.stringify({ engine: 'postgres', database_url: url,
    embedding_model: MODEL, embedding_dimensions: DIMS,
    autopilot: { pause: { paused: true, reason: 'rebuild-resume-e2e', since: '2026-11-05T10:00:00Z', allow_phases: [] } } }));
}
const env = () => ({ PATH: process.env.PATH!, HOME: home, GBRAIN_HOME: home, TMPDIR: '/tmp', LANG: 'C.UTF-8',
  GBRAIN_SELF_UPGRADE_MODE: 'off', OPENAI_API_KEY: 'synthetic-no-vendor', OPENAI_BASE_URL: `http://127.0.0.1:${server!.port}/v1` });
async function cli(name: string, args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
  const child = Bun.spawn(['bun', join(root, 'src/cli.ts'), ...args], { cwd: root, stdout: 'pipe', stderr: 'pipe', env: env() });
  const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  writeFileSync(join(transcripts, `${name}.txt`), `$ gbrain ${args.join(' ')}\nexit=${code}\n--- stdout ---\n${stdout}\n--- stderr ---\n${stderr}\n`);
  return { code, stdout, stderr };
}
const json = (text: string) => JSON.parse(text.slice(text.indexOf('{')));

/** One page re-opened exactly like the protocol migration (unsealed, activation job). */
async function seedActivationPage(slug: string): Promise<void> {
  const body = `Synthetic rebuild-resume content for ${slug}: enzyme kinetics, assay design and controls.`;
  await op.putPage(slug, { type: 'note', title: 'Rebuild resume fixture', compiled_truth: body, timeline: 'Fixture timeline', frontmatter: {} }, { sourceId: source });
  const snapshot = (await readProjectionSnapshot(op, slug, source, { allowUnsealed: true }))!;
  await installPageProjection(op, snapshot, projectionChunkInputs(snapshot.snapshot.page, snapshot.maxChunkTokens), { seal: true });
  await op.executeRaw('UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id=$1 AND slug=$2', [source, slug]);
  await op.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason) SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation'
    FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1 AND p.slug=$2
    ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation',revision=EXCLUDED.revision`, [source, slug]);
}
const seq = async (name: string) => Number((await op.executeRaw<{ v: string }>(`SELECT CASE WHEN is_called THEN last_value ELSE 0 END::text AS v FROM ${name}`))[0].v);
const faults = async (rows: Array<[string, string | null]>) => {
  await op.executeRaw('DELETE FROM e2e_x21_fault');
  for (const [mode, slug] of rows) await op.executeRaw('INSERT INTO e2e_x21_fault(mode,slug) VALUES($1,$2)', [mode, slug]);
};
const journal = (state: string) => readFileSync(join(state, 'journal.jsonl'), 'utf8').split('\n').filter(Boolean).map(l => JSON.parse(l));

describeSandbox('retrieval-rebuild transient retry + O(pending) resume on PostgreSQL behind a transaction pooler', () => {
  beforeAll(async () => {
    configureGateway({ embedding_model: MODEL, embedding_dimensions: DIMS, env: { OPENAI_API_KEY: 'synthetic-no-vendor' } });
    writeConfig();
    op = await createOperatorEngine({ engine: 'postgres', database_url: url });
    await op.connect({ engine: 'postgres', database_url: url }); await op.initSchema();
    await op.setConfig('sync.write_through', 'false');
    await op.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1) ON CONFLICT (id) DO NOTHING', [source]);
    for (const slug of SLUGS) await seedActivationPage(slug);
    server = Bun.serve({ hostname: '127.0.0.1', port: 0, async fetch(request) {
      if (request.method !== 'POST' || !new URL(request.url).pathname.endsWith('/embeddings')) return new Response('not found', { status: 404 });
      embeddingRequests++;
      const body = await request.json() as { input: string[] | string };
      const inputs = Array.isArray(body.input) ? body.input : [body.input];
      return Response.json({ object: 'list', model: MODEL.split(':')[1],
        data: inputs.map((_, index) => ({ object: 'embedding', index, embedding: Array.from({ length: DIMS }, (_, i) => i === index % DIMS ? 1 : 0) })),
        usage: { prompt_tokens: inputs.length, total_tokens: inputs.length } });
    } });
    // First runtime connect installs deployment_writer_guard: windows run under it, as in production.
    const facade = await createEngine({ engine: 'postgres', database_url: url });
    await facade.connect({ engine: 'postgres', database_url: url });
    await facade.disconnect();
    // Test-only fault injector (real server errors; sequences count attempts across rollbacks).
    await op.executeRaw(`CREATE TABLE IF NOT EXISTS e2e_x21_fault(mode text NOT NULL, slug text)`);
    for (const s of ['e2e_x21_twice', 'e2e_x21_sig', 'e2e_x21_crash']) await op.executeRaw(`CREATE SEQUENCE IF NOT EXISTS ${s}`);
    await op.executeRaw(`CREATE OR REPLACE FUNCTION e2e_x21_fault() RETURNS trigger LANGUAGE plpgsql AS $fn$
      DECLARE f record;
      BEGIN
        IF NEW.source_id <> '${source}' THEN RETURN NEW; END IF;
        FOR f IN SELECT mode, slug FROM e2e_x21_fault LOOP
          IF f.mode = 'deadlock-twice' AND nextval('e2e_x21_twice') <= 2 THEN
            RAISE EXCEPTION 'deadlock detected' USING ERRCODE = '40P01';
          END IF;
          IF f.mode = 'deadlock-signature' AND NEW.slug = f.slug AND NEW.embedding_signature IS NOT NULL
             AND NEW.embedding_signature IS DISTINCT FROM OLD.embedding_signature THEN
            PERFORM nextval('e2e_x21_sig');
            RAISE EXCEPTION 'deadlock detected' USING ERRCODE = '40P01';
          END IF;
          IF f.mode = 'crash' AND NEW.slug = f.slug THEN
            PERFORM nextval('e2e_x21_crash');
            RAISE EXCEPTION 'e2e non-transient fault' USING ERRCODE = 'P0001';
          END IF;
        END LOOP;
        RETURN NEW;
      END $fn$`);
    await op.executeRaw('DROP TRIGGER IF EXISTS e2e_x21_fault ON pages');
    await op.executeRaw('CREATE TRIGGER e2e_x21_fault BEFORE UPDATE ON pages FOR EACH ROW EXECUTE FUNCTION e2e_x21_fault()');
  }, 240_000);

  afterAll(async () => {
    server?.stop(true);
    await op?.disconnect();
  }, 60_000);

  test('retry, skip-and-continue, non-transient stop, then an O(pending) resume to completion', async () => {
    const dir = mkdtempSync('/tmp/rebuild-iv-'); const state = join(dir, 'state'); mkdirSync(state);
    const plan = await cli('iv-1-plan', ['retrieval-rebuild', 'plan', '--state-dir', state, '--sources', source, '--allow-dirty']);
    expect(plan.code).toBe(0);
    const planned = json(plan.stdout);
    expect(planned.totals.targets).toBe(5);
    const runArgs = ['retrieval-rebuild', 'run', '--state-dir', state, '--plan-sha256', planned.plan_sha256, '--max-usd', '0.01', '--max-minutes', '5', '--allow-dirty'];

    // Window 1: iv-0's seal loses twice (re-run), iv-1's install always loses (skipped), the rest install.
    await faults([['deadlock-twice', null], ['deadlock-signature', 'iv-1']]);
    const w1 = await cli('iv-2-run-window-1', runArgs);
    expect(w1.code).toBe(0);
    const r1 = json(w1.stdout);
    expect(r1.status).toBe('window_ended');
    expect(r1.stop_reason).toBe('targets_exhausted');
    expect(r1.completion).toBeNull();
    expect(r1.receipt.counts).toMatchObject({ installed: 4, transient_skipped: 1, transient_retried_pages: 2, transient_retries: 6, journal_installed_skipped: 0 });
    expect(r1.receipt.transient_skipped_pages).toHaveLength(1);
    expect(r1.receipt.transient_skipped_pages[0]).toMatchObject({ slug: 'iv-1', source_id: source, step: 'embedding_install', sqlstate: '40P01', attempts: 5 });
    expect(await seq('e2e_x21_twice')).toBeGreaterThanOrEqual(3); // two losses, then the passing attempt
    expect(await seq('e2e_x21_sig')).toBe(5);
    const j1 = journal(state);
    const settle1 = j1.find(r => r.kind === 'settle' && r.error === 'transient_40P01');
    expect(settle1?.installed).toBe(false);
    expect(j1.filter(r => r.kind === 'page' && r.outcome === 'transient_skipped')).toHaveLength(1);
    const st1 = json((await cli('iv-3-status-after-window-1', ['retrieval-rebuild', 'status', '--state-dir', state])).stdout);
    expect(st1).toMatchObject({ completion: false, pages_installed: 4, unsettled_reservations: 0,
      last_window: { window: 1, stop_reason: 'targets_exhausted', transient_retried_pages: 2, transient_skipped: 1, journal_installed_skipped: 0 } });

    // Window 2: a non-transient error on iv-1's paid install is not retried; the window ends as in 0.51.0.9002.
    await faults([['crash', 'iv-1']]);
    const w2 = await cli('iv-4-run-window-2-non-transient', runArgs);
    expect(w2.code).toBe(1);
    expect(json(w2.stderr)).toMatchObject({ status: 'refused', code: 'error' });
    expect(w2.stderr).toContain('e2e non-transient fault');
    expect(await seq('e2e_x21_crash')).toBe(1);
    const j2 = journal(state);
    const start2 = j2.findIndex(r => r.kind === 'window_start' && r.window === 2);
    // The four installed pages leave no trace: the first record after window_start is iv-1's reservation.
    expect(j2[start2 + 1]).toMatchObject({ kind: 'reserve', window: 2 });
    expect(j2.slice(start2 + 1).some(r => r.kind === 'settle')).toBe(false);

    // Window 3: faults off; the ambiguous reservation is re-sent only because the operator asks.
    await faults([]);
    const before = embeddingRequests;
    const w3 = await cli('iv-5-run-window-3-resume', [...runArgs, '--retry-ambiguous']);
    expect(w3.code).toBe(0);
    const r3 = json(w3.stdout);
    expect(r3.status).toBe('complete');
    expect(r3.receipt.counts).toMatchObject({ installed: 1, ambiguous_retried: 1, journal_installed_skipped: 4,
      journal_installed_reverified: 4, journal_installed_regressed: 0, transient_skipped: 0, provider_dispatches: 1 });
    expect(embeddingRequests - before).toBe(1);
    const st3 = json((await cli('iv-6-status-complete', ['retrieval-rebuild', 'status', '--state-dir', state])).stdout);
    expect(st3).toMatchObject({ completion: true, pages_installed: 5, unsettled_reservations: 0,
      last_window: { window: 3, journal_installed_skipped: 4, transient_skipped: 0 } });
    expect(st3.readiness.ready).toBe(true);
    const [sealed] = await op.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages WHERE source_id=$1
      AND text_projection_revision=knowledge_revision AND embedding_signature IS NOT NULL`, [source]);
    expect(sealed.n).toBe(5);
    writeFileSync(join(transcripts, 'iv-7-journal.jsonl'), readFileSync(join(state, 'journal.jsonl')));
  }, 300_000);
});

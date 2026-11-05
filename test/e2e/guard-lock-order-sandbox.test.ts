/**
 * Root cause of the H1b/H1c `deadlock detected` windows, reproduced on
 * PostgreSQL behind PgBouncer (transaction mode), through the REAL CLI.
 *
 * Every page transaction locks `sources` (FOR SHARE, lockPageKeys) and then
 * `pages`. Up to 0.51.0.9003, every process connect on the deployment runtime
 * re-ran the writer-guard DDL, which takes ACCESS EXCLUSIVE on `pages` first
 * and on `sources` later: the opposite order. A page transaction that holds
 * `sources` while a connecting process holds `pages` is a lock cycle.
 *
 * This suite holds exactly that page-transaction prefix while a CLI process
 * connects to a brain whose guard needs (re)arming, then asks for `pages`.
 * 0.51.0.9004 locks `sources` first (and skips the DDL when armed), so the
 * page transaction proceeds and the connect completes after it commits.
 * Run against 0.51.0.9003 this suite is the control: one side gets 40P01.
 *
 * Runner: test/e2e/operator-paths-sandbox.run.sh <dir> test/e2e/guard-lock-order-sandbox.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createEngine, createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { BrainEngine } from '../../src/core/engine.ts';

const url = process.env.GBRAIN_TEST_PROTECTED_PG_URL ?? '';
const SANDBOX = process.env.GBRAIN_TEST_OPERATOR_PATHS_SANDBOX === '1' && process.getuid?.() === 0
  && /^postgres(ql)?:\/\/[^@]+@(127\.0\.0\.1|localhost)[:/]/.test(url) && existsSync('/etc/gbrain') && !!process.env.GBRAIN_HOME;
const describeSandbox = SANDBOX ? describe : describe.skip;
const root = join(import.meta.dir, '..', '..');
const transcripts = process.env.GBRAIN_TEST_TRANSCRIPT_DIR ?? mkdtempSync('/tmp/guard-lock-order-');
const home = process.env.GBRAIN_HOME ?? '';
let op: BrainEngine;

describeSandbox('writer-guard install vs the page-transaction lock order (real CLI, PgBouncer transaction mode)', () => {
  beforeAll(async () => {
    mkdirSync(join(home, '.gbrain'), { recursive: true });
    writeFileSync(join(home, '.gbrain', 'config.json'), JSON.stringify({ engine: 'postgres', database_url: url,
      embedding_model: 'openai:text-embedding-3-small', embedding_dimensions: 1536,
      autopilot: { pause: { paused: true, reason: 'guard-lock-order-e2e', since: '2026-11-05T10:00:00Z', allow_phases: [] } } }));
    op = await createOperatorEngine({ engine: 'postgres', database_url: url });
    await op.connect({ engine: 'postgres', database_url: url }); await op.initSchema();
    await op.setConfig('sync.write_through', 'false');
    await op.putPage('lock-order/probe', { type: 'note', title: 'Lock order probe', compiled_truth: 'Probe body.', timeline: '', frontmatter: {} }, { sourceId: 'default' });
    const facade = await createEngine({ engine: 'postgres', database_url: url }); // arms the guard
    await facade.connect({ engine: 'postgres', database_url: url }); await facade.disconnect();
  }, 240_000);
  afterAll(async () => { await op?.disconnect(); }, 60_000);

  test('a connecting process that must re-arm the guard does not deadlock with a page transaction holding sources', async () => {
    await op.executeRaw('DROP TRIGGER deployment_writer_guard ON links'); // drift: the next connect must install
    const env = { PATH: process.env.PATH!, HOME: home, GBRAIN_HOME: home, TMPDIR: '/tmp', LANG: 'C.UTF-8', GBRAIN_SELF_UPGRADE_MODE: 'off' };
    let child: ReturnType<typeof Bun.spawn> | undefined;
    let txError: unknown = null;
    const events: string[] = [];
    try {
      await op.transaction(async tx => {
        // The page-transaction prefix (lockPageKeys): the source row FOR SHARE.
        await tx.executeRaw("SELECT incarnation FROM sources WHERE id='default' FOR SHARE");
        events.push('tx: sources FOR SHARE held');
        child = Bun.spawn(['bun', join(root, 'src/cli.ts'), 'config', 'get', 'sync.write_through'], { cwd: root, stdout: 'pipe', stderr: 'pipe', env });
        // Wait until the connecting process is queued for an ACCESS EXCLUSIVE lock.
        const until = Date.now() + 20_000; let waiting = 0;
        while (Date.now() < until) {
          // The connecting process, waiting for ACCESS EXCLUSIVE on `sources` behind this transaction's FOR SHARE (9004: sources first)
          // or on a later table while holding `pages` (9003): either way a waiter on a guarded relation.
          const [w] = await op.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
            WHERE NOT l.granted AND l.mode='AccessExclusiveLock' AND l.relation IN ('sources'::regclass,'pages'::regclass,'links'::regclass,'files'::regclass,
              'page_versions'::regclass,'raw_data'::regclass,'timeline_entries'::regclass,'takes'::regclass,'facts'::regclass,'page_aliases'::regclass,
              'slug_aliases'::regclass,'tags'::regclass) AND a.pid<>pg_backend_pid()`);
          waiting = w.n; if (waiting > 0) break; await Bun.sleep(100);
        }
        events.push(`connect queued for ACCESS EXCLUSIVE: ${waiting > 0}`);
        expect(waiting).toBeGreaterThan(0);
        // The page-transaction continuation: the page row FOR UPDATE (pages).
        await tx.executeRaw("SELECT id FROM pages WHERE source_id='default' AND slug='lock-order/probe' FOR UPDATE");
        events.push('tx: pages FOR UPDATE granted');
      });
    } catch (error) { txError = error; events.push(`tx error: ${(error as { code?: string }).code} ${(error as Error).message}`); }
    const [stdout, stderr, code] = await Promise.all([new Response(child!.stdout as ReadableStream<Uint8Array>).text(), new Response(child!.stderr as ReadableStream<Uint8Array>).text(), child!.exited]);
    events.push(`cli exit=${code}`);
    writeFileSync(join(transcripts, 'vi-lock-order.txt'), `${events.join('\n')}\n--- cli stdout ---\n${stdout}\n--- cli stderr ---\n${stderr}\n`);
    expect(txError).toBeNull();
    expect(stderr).not.toContain('deadlock detected');
    expect(code).toBe(0);
    const [armed] = await op.executeRaw<{ n: number }>("SELECT count(*)::int AS n FROM pg_trigger WHERE tgname='deployment_writer_guard' AND tgrelid='links'::regclass");
    expect(armed.n).toBe(1);
  }, 180_000);
});

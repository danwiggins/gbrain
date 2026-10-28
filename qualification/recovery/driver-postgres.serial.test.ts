/** Explicit isolated direct-PostgreSQL qualification of the `gbrain recovery`
 * operator driver: identify -> capture (snapshot-bound pg_dump + roles) ->
 * restore-verify (fresh separate-cluster pg_restore) -> overlay-auth ->
 * reconcile, plus the live cluster fences. Requires the reviewed launcher's
 * two disposable synthetic clusters. Never a unit suite. */
import { afterAll, expect, test } from 'bun:test';
import { readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import { sha256 } from '../../src/core/persistence/digest.ts';
import { runRecoveryCli } from '../../src/commands/recovery.ts';
import { arrangeSource, currentOverlay, N_POST_CAPTURE, postCaptureWrites, privateRoot, scenarioRoots } from './restore-scenario.ts';

const env = process.env, sourceCommit = env.GBRAIN_TEST_RECOVERY_SOURCE_COMMIT, archiveSha = env.GBRAIN_TEST_RECOVERY_SOURCE_ARCHIVE_SHA256;
const SOURCE = env.GBRAIN_TEST_RECOVERY_PG_SOURCE, SOURCE_ADMIN = env.GBRAIN_TEST_RECOVERY_PG_SOURCE_ADMIN;
const TARGET_ADMIN = env.GBRAIN_TEST_RECOVERY_PG_TARGET_ADMIN;
if (process.platform !== 'linux' || env.HOME !== '/home/qualification' || env.GBRAIN_HOME !== '/tmp/brain' || env.DATABASE_URL
  || !sourceCommit || !/^[a-f0-9]{40}$/.test(sourceCommit) || !archiveSha || !/^[a-f0-9]{64}$/.test(archiveSha)
  || !SOURCE || !SOURCE_ADMIN || !TARGET_ADMIN
  || ![SOURCE, SOURCE_ADMIN, TARGET_ADMIN].every(url => /^postgres:\/\/postgres:[^@]+@orgbrain-recovery-pg-(source|target)-[a-f0-9]{12}:5432\/[a-z_]+$/.test(url))) {
  throw new Error('This fixture requires the reviewed isolated PostgreSQL launcher, exact source commit and source archive digest.');
}
const ACK = '--i-understand-this-is-not-production';
const dbUrl = (admin: string, name: string) => admin.replace(/\/postgres$/, '/' + name);
async function psql(url: string, sql: string): Promise<string> {
  const child = Bun.spawn(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-At', '-d', url, '-c', sql], { stdout: 'pipe', stderr: 'pipe', stdin: 'ignore' });
  const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  if (code !== 0) throw new Error(`psql failed: ${err.slice(-1000)}`);
  return out;
}
async function run(args: string[]): Promise<{ code: number; r: any }> {
  let out = '';
  const code = await runRecoveryCli(args, t => { out += t; });
  return { code, r: JSON.parse(out) };
}
afterAll(() => {
  for (const root of scenarioRoots()) {
    if (!root.startsWith(join(tmpdir(), 'gbrain-recovery-restore-'))) throw new Error('Unexpected fixture cleanup root.');
    rmSync(root, { recursive: true, force: true });
  }
});

test('PostgreSQL: recovery driver chain on a separate fenced cluster, with live cluster fences', async () => {
  const root = privateRoot(), ev = privateRoot();
  // The executing artifact here is the image's bun running the launcher's exact
  // staged source archive: bind both, honestly labelled bun-source-archive.
  const manifest = join(root, 'MANIFEST.json');
  writeFileSync(manifest, JSON.stringify({ build: { runtime: 'bun-source-archive', artifact_sha256: sha256(readFileSync(process.execPath)) },
    gbrain: { source_commit: sourceCommit, source_archive_sha256: archiveSha } }), { mode: 0o600 });
  const source = await createOperatorEngine({ engine: 'postgres', database_url: SOURCE });
  await source.connect({ engine: 'postgres', database_url: SOURCE }); await source.initSchema();
  await source.executeRaw('CREATE ROLE gbrain_recovery_reader NOLOGIN');
  await source.executeRaw('GRANT SELECT ON pages TO gbrain_recovery_reader');
  const arranged = await arrangeSource(source);
  const post = await postCaptureWrites(source, arranged);
  await source.disconnect();  // producer quiescence (single synthetic writer)
  const overlay = join(root, 'overlay.json'), surviving = join(root, 'surviving.json');
  writeFileSync(overlay, JSON.stringify(currentOverlay(arranged)), { mode: 0o600 });
  writeFileSync(surviving, JSON.stringify({ acknowledged: post.acknowledged,
    rowImages: [{ schema: 'public', table: 'op_checkpoints', image: post.cursorImage }] }), { mode: 0o600 });

  const target = dbUrl(TARGET_ADMIN!, 'recovery_driver_t1');
  const common = (out: string, t = target) => ['--engine', 'postgres', '--source', SOURCE!, '--fenced-target', t,
    '--out', join(ev, out), '--driver-manifest', manifest, ACK];
  const fenced = (r: any) => { expect(r.servingActivated).toBe(false); expect(r.production_gates_passed).toEqual([]); };

  const same = await run(['identify', ...common('r-same', SOURCE!)]);
  expect(same.r.refusal.code).toBe('target_is_source');
  const id = await run(['identify', ...common('00-identify')]);
  expect(id.code).toBe(0); fenced(id.r);
  expect(id.r.driver).toMatchObject({ basis: 'toolchain-manifest', runtime: 'bun-source-archive', source_commit: sourceCommit,
    source_archive_sha256: archiveSha });
  expect(id.r.unproven_boundaries).toContain('driver-not-compiled-manifest-bound');
  expect(id.r.source.live.system_identifier).toMatch(/^[0-9]+$/);
  const cap = await run(['capture', ...common('01-capture'), '--expected-brain-id', id.r.result.brain_id,
    '--expected-schema-sha256', id.r.result.schema_sha256, '--producer-source', sourceCommit!, '--producer-artifact-sha256', id.r.driver.executable_sha256]);
  expect(cap.code).toBe(0); fenced(cap.r);
  expect(cap.r.capture.native_dump).toMatchObject({ format: 'pg_dump-custom', file: 'native.dump' });
  expect(cap.r.capture.native_dump.snapshot).toMatch(/^[0-9A-F]+-[0-9A-F]+-[0-9]+$/);
  expect(cap.r.capture.roles.file).toBe('roles.sql');

  // Live fence: a fresh database on the SOURCE cluster is refused even though its name differs.
  await psql(SOURCE_ADMIN!, 'CREATE DATABASE recovery_driver_same_cluster TEMPLATE template0');
  await psql(SOURCE_ADMIN!, 'REVOKE CONNECT, TEMPORARY ON DATABASE recovery_driver_same_cluster FROM PUBLIC');
  const sameCluster = await run(['restore-verify', ...common('r-cluster', dbUrl(SOURCE_ADMIN!, 'recovery_driver_same_cluster')),
    '--capture', join(ev, '01-capture'), '--sequences', 'strict', '--target-state', 'fresh']);
  expect(sameCluster.r.refusal.code).toBe('target_shares_source_cluster');
  // Fence: PUBLIC CONNECT must be revoked before anything is restored.
  await psql(TARGET_ADMIN!, 'CREATE DATABASE recovery_driver_open TEMPLATE template0');
  const open = await run(['restore-verify', ...common('r-open', dbUrl(TARGET_ADMIN!, 'recovery_driver_open')),
    '--capture', join(ev, '01-capture'), '--sequences', 'strict', '--target-state', 'fresh']);
  expect(open.r.refusal.code).toBe('target_not_fenced');
  expect(await psql(dbUrl(TARGET_ADMIN!, 'recovery_driver_open'), "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'")).toBe('0\n');

  await psql(TARGET_ADMIN!, 'CREATE DATABASE recovery_driver_t1 TEMPLATE template0');
  await psql(TARGET_ADMIN!, 'REVOKE CONNECT, TEMPORARY ON DATABASE recovery_driver_t1 FROM PUBLIC');
  const verify = await run(['restore-verify', ...common('02-verify'), '--capture', join(ev, '01-capture'), '--sequences', 'strict', '--target-state', 'fresh']);
  expect(verify.r.refusal).toBeNull();
  expect(verify.code).toBe(0); fenced(verify.r);
  expect(verify.r.result.comparison).toMatchObject({ equal: true, rolesEqual: true, membershipsEqual: true });
  expect(verify.r.result.restore.method).toBe('pg_restore-single-transaction');
  expect(verify.r.target.live.system_identifier).not.toBe(cap.r.source.live.system_identifier);

  const applied = await run(['overlay-auth', ...common('03-overlay'), '--prior', join(ev, '02-verify'), '--overlay', overlay]);
  expect(applied.code).toBe(0); fenced(applied.r);
  expect(applied.r.result.overlay_delta.changedTables).toEqual(['public.access_tokens', 'public.config', 'public.oauth_clients',
    'public.oauth_tokens', 'public.persistence_local_writers']);
  const done = await run(['reconcile', ...common('04-reconcile'), '--prior', join(ev, '03-overlay'), '--surviving', surviving]);
  expect(done.r.refusal).toBeNull();
  expect(done.code).toBe(0); fenced(done.r);
  expect(done.r.result.reconciliation.acknowledgedPresent).toBe(N_POST_CAPTURE);
  expect(done.r.result.decision.status).toBe('verified_fenced');
  for (const c of done.r.result.consumer.completed) expect(c.after).toBe('committed');
  const tools = verify.r.result.restore.tools;
  console.log('RECOVERY_DRIVER_POSTGRES ' + JSON.stringify({ source: sourceCommit, capture_sha256: cap.r.receipt_sha256,
    verify_sha256: verify.r.receipt_sha256, overlay_sha256: applied.r.receipt_sha256, reconcile_sha256: done.r.receipt_sha256,
    tables: verify.r.result.comparison.tables, rows: verify.r.result.comparison.rows, pending_completed: done.r.result.consumer.completed.length,
    tools, serving_activated: false, production_gates_passed: [] }));
}, 300_000);

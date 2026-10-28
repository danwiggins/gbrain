/**
 * `gbrain recovery` operator driver on native PGLite (synthetic fixture only).
 * Reuses the G5 lane's post-cutover scenario (qualification/recovery/restore-scenario.ts):
 * a file-backed source with acknowledged writes, a stale claim, two queued
 * requests and an advanced cursor; then identify -> capture -> restore-verify
 * -> overlay-auth (x2, idempotent) -> reconcile, plus every fence and
 * identity refusal the driver owns (review round 1 included). No network,
 * credentials or live brain; GBRAIN_HOME is the scrubbed throwaway home.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import { configDir } from '../src/core/config.ts';
import { hashFile } from '../src/core/backup/archive.ts';
import { sha256 } from '../src/core/persistence/digest.ts';
import { applySequencePolicy, compareNativeRecoveryEvidence, restoreNativePgliteDump, type NativeRecoveryEvidence } from '../src/core/persistence/recovery-restore.ts';
import { assertFencedTarget, assertLiveFence, assertSingleDestination, canonicalPgUrl, engineUrl, filterExistingRoles, identityGuardSql,
  nativeToolEnv, parsePgConnection, parseRecoveryLocator, pinnedAddress, RecoveryDriverRefusal, routingEnvironment, treeDigest,
  type LiveIdentity } from '../src/core/persistence/recovery-fence.ts';
import { driverFingerprint, driverIdentity, gitCheckoutIdentity, verifyExecutingSourceArchive } from '../src/core/persistence/recovery-driver-identity.ts';
import { runRecoveryCli } from '../src/commands/recovery.ts';
import { arrangeSource, currentOverlay, N_POST_CAPTURE, postCaptureWrites, type PostCutover } from '../qualification/recovery/restore-scenario.ts';

const ACK = '--i-understand-this-is-not-production';
const REPO = new URL('..', import.meta.url).pathname;
let root: string, src: string, ev: string, fenced: string, post: PostCutover, overlayFile: string, survivingFile: string, sourceDigest: string;
const EXE_SHA = sha256(readFileSync(process.execPath));
const refusalCode = (fn: () => unknown) => { try { fn(); } catch (e) { return (e as RecoveryDriverRefusal).code; } return null; };

async function run(args: string[]): Promise<{ code: number; r: any }> {
  let out = '';
  const code = await runRecoveryCli(args, t => { out += t; });
  return { code, r: JSON.parse(out) };
}
// --allow-dirty: these tests also run on an uncommitted tree; the receipt records it.
const common = (out: string, target = join(fenced, 't1')) =>
  ['--engine', 'pglite', '--source', src, '--fenced-target', target, '--out', join(ev, out), ACK, '--allow-dirty'];
function expectFenced(r: any) {
  expect(r.format).toBe('gbrain-recovery-driver-receipt-v1');
  expect(r.servingFenced).toBe(true);
  expect(r.servingActivated).toBe(false);
  expect(r.production_gates_passed).toEqual([]);
  expect(r.unproven_boundaries).toContain('pitr-restore');
}
const configFile = () => join(configDir(), 'config.json');
function withConfig(config: Record<string, unknown> | null) {
  if (config === null) { rmSync(configFile(), { force: true }); return; }
  mkdirSync(configDir(), { recursive: true, mode: 0o700 }); writeFileSync(configFile(), JSON.stringify(config), { mode: 0o600 });
}

beforeAll(async () => {
  root = mkdtempSync(join(tmpdir(), 'gbrain-recovery-driver-')); chmodSync(root, 0o700);
  src = join(root, 'source.pglite'); ev = join(root, 'evidence'); fenced = join(root, 'fenced');
  for (const dir of [ev, fenced]) mkdirSync(dir, { mode: 0o700 });
  const source = await createOperatorEngine({ engine: 'pglite', database_path: src });
  await source.connect({ engine: 'pglite', database_path: src }); await source.initSchema();
  const arranged = await arrangeSource(source);
  post = await postCaptureWrites(source, arranged);  // acknowledged writes, stale claim, 2 queued, newer cursor
  await source.disconnect();                         // producer quiescence
  sourceDigest = treeDigest(src, hashFile);
  overlayFile = join(root, 'overlay.json'); writeFileSync(overlayFile, JSON.stringify(currentOverlay(arranged)), { mode: 0o600 });
  survivingFile = join(root, 'surviving.json');
  writeFileSync(survivingFile, JSON.stringify({ acknowledged: post.acknowledged,
    rowImages: [{ schema: 'public', table: 'op_checkpoints', image: post.cursorImage }] }), { mode: 0o600 });
}, 120_000);
afterAll(() => {
  withConfig(null);
  if (root?.startsWith(join(tmpdir(), 'gbrain-recovery-driver-'))) rmSync(root, { recursive: true, force: true });
});

describe('fence primitives (pure)', () => {
  test('sequence policy: no default; ahead-only accepts only forward drift and records it; behind/missing refuse', () => {
    const image = (seqs: Array<[string, string, boolean]>) => ({ catalog: { brainId: 'b', schema: '159', roles: [], memberships: [], relations: [] },
      tables: [], journal: { first: '1', last: '1', count: '1' },
      sequences: seqs.map(([name, lastValue, isCalled]) => ({ schema: 'public', name, lastValue, isCalled })) }) as unknown as NativeRecoveryEvidence;
    const base = image([['a', '7', true], ['b', '3', true], ['c', '5', false]]);
    const target = image([['a', '39', true], ['b', '2', true], ['c', '4', true]]);
    const c = compareNativeRecoveryEvidence(base, target);
    expect(() => applySequencePolicy(base, target, c, undefined)).toThrow();
    expect(() => applySequencePolicy(base, target, c, 'lenient')).toThrow();
    expect(applySequencePolicy(base, target, c, 'strict').comparison.mismatches).toEqual(c.mismatches);
    const ahead = applySequencePolicy(base, target, c, 'ahead-only');
    expect(ahead.sequenceDeltas).toEqual([{ sequence: 'public.a', captured: '7/true', restored: '39/true', delta: '32' },
      { sequence: 'public.c', captured: '5/false', restored: '4/true', delta: '0' }]);
    expect(ahead.comparison.mismatches).toEqual(['sequence_changed:public.b:3/true->2/true']);
    const lost = image([['a', '39', true], ['c', '5', false]]);
    expect(applySequencePolicy(base, lost, compareNativeRecoveryEvidence(base, lost), 'ahead-only').comparison.mismatches)
      .toEqual(['sequence_changed:public.b:3/true->missing']);
  });

  test('PostgreSQL URIs: only a strict libpq subset; routing parameters refuse; tools get discrete PG* env', () => {
    const ok = parsePgConnection('postgres://u:p%40ss@db.example:6432/brain?sslmode=require&application_name=g5', 'target');
    expect(ok).toMatchObject({ host: 'db.example', port: '6432', database: 'brain', user: 'u', password: 'p@ss', sslmode: 'require' });
    expect(canonicalPgUrl(ok)).toBe('postgres://u:p%40ss@db.example:6432/brain?sslmode=require&application_name=g5');
    const env = nativeToolEnv(ok, '/nonexistent-empty');
    expect(env).toMatchObject({ PGHOST: 'db.example', PGPORT: '6432', PGDATABASE: 'brain', PGUSER: 'u', PGPASSWORD: 'p@ss',
      PGSSLMODE: 'require', PGSERVICEFILE: '/dev/null', PGPASSFILE: '/dev/null', PGOPTIONS: '' });
    expect(Object.values(env).some(v => v.includes('postgres://'))).toBe(false);
    expect(nativeToolEnv(ok, '/e', '192.0.2.7')).toMatchObject({ PGHOST: 'db.example', PGHOSTADDR: '192.0.2.7' });
    // sslrootcert: an existing absolute file, passed to native tools only, never to the engine.
    const cert = join(root, 'root.crt'); writeFileSync(cert, 'x');
    const tls = parsePgConnection(`postgres://u@db.example/brain?sslmode=verify-full&sslrootcert=${cert}`, 'target');
    expect(nativeToolEnv(tls, '/e').PGSSLROOTCERT).toBe(cert);
    expect(engineUrl(tls)).not.toContain('sslrootcert');
    expect(refusalCode(() => parsePgConnection('postgres://u@db.example/brain?sslrootcert=relative.crt', 'target'))).toBe('locator_invalid');
    for (const query of ['options=-csearch_path%3Dshadow', 'host=prod', 'hostaddr=10.0.0.1', 'dbname=brain', 'service=prod',
      'passfile=/tmp/x', 'port=5433', 'target_session_attrs=read-write']) {
      expect(refusalCode(() => parsePgConnection(`postgres://u@fenced:5432/t1?${query}`, 'target'))).toBe('locator_query_parameter_refused');
    }
    for (const bad of ['postgres://u@h1,h2:5432/db', 'postgres://u@%2Ftmp/db', 'host=fenced dbname=t1', 'postgres://@h/db',
      'postgres://u@h/', 'postgres://u@h/db#x', 'postgres://u@h/db?sslmode=require&sslmode=disable', 'mysql://u@h/db']) {
      expect(refusalCode(() => parsePgConnection(bad, 'target'))).not.toBeNull();
    }
  });

  test('native tools are pinned to exactly one resolved address', async () => {
    const c = parsePgConnection('postgres://u@db-fenced:5432/t1', 'target');
    const code = async (p: Promise<unknown>) => { try { await p; return null; } catch (e) { return (e as RecoveryDriverRefusal).code; } };
    expect(await pinnedAddress(c, async () => [{ address: '10.1.2.3' }, { address: '10.1.2.3' }])).toBe('10.1.2.3');
    expect(await code(pinnedAddress(c, async () => [{ address: '10.1.2.3' }, { address: '10.9.9.9' }]))).toBe('ambiguous_host_resolution');
    expect(await code(pinnedAddress(parsePgConnection('postgres://u@localhost:5432/t1', 'target'), async () => [{ address: '::1' }, { address: '127.0.0.1' }]))).toBe('ambiguous_host_resolution');
    expect(await code(pinnedAddress(c, async () => { throw new Error('nxdomain'); }))).toBe('host_unresolved');
    expect(await pinnedAddress(parsePgConnection('postgres://u@192.0.2.5:5432/t1', 'target'), async () => { throw new Error('unused'); })).toBe('192.0.2.5');
    expect(await pinnedAddress(parsePgConnection('postgres://u@[::1]:5432/t1', 'target'), async () => { throw new Error('unused'); })).toBe('::1');
  });

  test('roles filter drops only CREATE ROLE for existing roles, quoted or not; ALTER/GRANT kept', () => {
    const sql = ['CREATE ROLE postgres;', 'ALTER ROLE postgres WITH SUPERUSER;', 'CREATE ROLE "Admin";', 'ALTER ROLE "Admin" WITH NOLOGIN;',
      'CREATE ROLE "we""ird";', 'CREATE ROLE fresh;', 'GRANT reader TO "Admin";'].join('\n');
    expect(filterExistingRoles(sql, new Set(['postgres', 'Admin', 'we"ird'])).split('\n')).toEqual(['ALTER ROLE postgres WITH SUPERUSER;',
      'ALTER ROLE "Admin" WITH NOLOGIN;', 'CREATE ROLE fresh;', 'GRANT reader TO "Admin";']);
  });

  test('live fence is by database identity: address aliases of one database refuse; unknown refuses', () => {
    const live = (patch: Partial<LiveIdentity>): LiveIdentity => ({ system_identifier: '7000000000000000001', database: 'brain', database_oid: '16384',
      server_addr: '127.0.0.1', server_port: '5432', server_version: '160015', cluster_name: '', postmaster_started: 't0', timeline_id: '1',
      recovery_fence: '', ...patch });
    const source = live({});
    for (const alias of [live({ server_addr: '::1' }), live({ server_addr: null }), live({ server_port: '6543' }), live({ server_addr: '192.0.2.10' })]) {
      for (const mode of ['fresh-logical', 'pre-restored'] as const) expect(refusalCode(() => assertLiveFence(source, alias, mode))).toBe('target_is_source');
    }
    expect(refusalCode(() => assertLiveFence(source, live({ database: 'other', database_oid: '16999' }), 'pre-restored'))).toBe('target_shares_source_cluster');
    expect(refusalCode(() => assertLiveFence(source, live({ database: 'other', database_oid: '16999' }), 'fresh-logical'))).toBe('target_shares_source_cluster');
    expect(refusalCode(() => assertLiveFence(source, live({ system_identifier: '7000000000000000002' }), 'fresh-logical'))).toBeNull();
    expect(refusalCode(() => assertLiveFence(source, live({ system_identifier: null }), 'fresh-logical'))).toBe('cluster_identity_unknown');
    expect(refusalCode(() => assertLiveFence(undefined, live({}), 'fresh-logical'))).toBe('cluster_identity_unknown');
    // Physical/PITR clone: same identity by construction. Only LIVE target-only evidence passes:
    // expected cluster_name (distinct from the source's), the capture-sha fence marker, a later timeline.
    const marker = 'c'.repeat(64), expect_ = { clusterName: 'gbrain-fenced-t1', fenceMarker: marker };
    const clone = live({ cluster_name: 'gbrain-fenced-t1', recovery_fence: marker, timeline_id: '2', server_addr: '10.0.0.9' });
    expect(refusalCode(() => assertLiveFence(source, clone, 'physical-clone', expect_))).toBeNull();
    expect(refusalCode(() => assertLiveFence(source, clone, 'physical-clone'))).toBe('physical_clone_unproven');  // no expectation
    // The witness: the SOURCE itself renamed (cluster_name changed after capture) — no fence marker, same timeline.
    expect(refusalCode(() => assertLiveFence(source, live({ cluster_name: 'gbrain-fenced-t1' }), 'physical-clone', expect_))).toBe('physical_clone_unproven');
    expect(refusalCode(() => assertLiveFence(source, { ...clone, cluster_name: 'other' }, 'physical-clone', expect_))).toBe('physical_clone_unproven');
    expect(refusalCode(() => assertLiveFence(source, { ...clone, recovery_fence: 'd'.repeat(64) }, 'physical-clone', expect_))).toBe('physical_clone_unproven');
    expect(refusalCode(() => assertLiveFence(source, { ...clone, timeline_id: '1' }, 'physical-clone', expect_))).toBe('physical_clone_unproven');
    expect(refusalCode(() => assertLiveFence(source, { ...clone, timeline_id: null }, 'physical-clone', expect_))).toBe('physical_clone_unproven');
    expect(refusalCode(() => assertLiveFence(live({ cluster_name: 'gbrain-fenced-t1' }), clone, 'physical-clone', expect_))).toBe('physical_clone_unproven');
    // In-session identity guard SQL binds the fenced identity and refuses unknown identity.
    expect(identityGuardSql(source)).toContain("'7000000000000000001'"); expect(identityGuardSql(source)).toContain("'16384'");
    expect(refusalCode(() => identityGuardSql(live({ system_identifier: null })))).toBe('cluster_identity_unknown');
  });

  test('PostgreSQL: routing environment and any configured PostgreSQL brain refuse before connecting', () => {
    const s = parseRecoveryLocator('postgres', 'postgres://u@source:5432/brain', 'source');
    const t = parseRecoveryLocator('postgres', 'postgres://u@fenced:5432/brain', 'target');
    for (const env of [{ PGHOST: 'source' }, { PGSERVICE: 'prod' }, { PGOPTIONS: '-c search_path=x' }, { DATABASE_URL: 'postgres://u@prod/brain' },
      { GBRAIN_DIRECT_DATABASE_URL: 'postgres://u@source:5432/brain' }, { GBRAIN_DATABASE_URL: 'postgres://u@prod-alias/brain' }]) {
      expect(routingEnvironment(env)).toEqual(Object.keys(env));
      expect(refusalCode(() => assertFencedTarget(s, t, env))).toBe('routing_environment_present');
    }
    expect(routingEnvironment({ PGDATA: '/var/lib/postgresql/data', PG_MAJOR: '16', PATH: '/bin' })).toEqual([]);  // server-only / image metadata
    expect(routingEnvironment({ PGDATA: '/x', PGHOSTADDR: '10.0.0.1' })).toEqual(['PGHOSTADDR']);
    withConfig({ engine: 'postgres', database_url: 'postgres://u@prod-alias:5432/brain' });
    try { expect(refusalCode(() => assertFencedTarget(s, t, {}))).toBe('configured_brain_present'); }
    finally { withConfig(null); }
    expect(refusalCode(() => assertFencedTarget(s, t, {}))).toBeNull();
  });

  test('driver identity: enclosing repo must be the source root; dirt is recorded; archives must match the executed tree', () => {
    const scratch = mkdtempSync(join(tmpdir(), 'gbrain-recovery-identity-'));
    try {
      const git = (cwd: string, ...a: string[]) => spawnSync('git', ['-C', cwd, '-c', 'user.email=t@example.invalid', '-c', 'user.name=t', ...a]);
      const repo = join(scratch, 'repo'); mkdirSync(join(repo, 'sub'), { recursive: true });
      writeFileSync(join(repo, 'a.txt'), 'a'); git(repo, 'init', '-q'); git(repo, 'add', '.'); git(repo, 'commit', '-qm', 'x');
      expect(refusalCode(() => gitCheckoutIdentity(join(repo, 'sub')))).toBe('driver_identity_wrong_repo');
      expect(gitCheckoutIdentity(repo)).toMatchObject({ source_tree_clean: true, dirt: null });
      writeFileSync(join(repo, 'a.txt'), 'changed'); writeFileSync(join(repo, 'new.txt'), 'n');
      const dirty = gitCheckoutIdentity(repo);
      expect(dirty.source_tree_clean).toBe(false);
      expect(dirty.dirt!.porcelain.length).toBe(2);
      expect(dirty.dirt!.untracked).toEqual([{ path: 'new.txt', sha256: sha256('n') }]);

      const tree = join(scratch, 'tree'); mkdirSync(join(tree, 'src', 'deep'), { recursive: true });
      writeFileSync(join(tree, 'package.json'), '{}'); writeFileSync(join(tree, 'src', 'x.ts'), 'export {}');
      writeFileSync(join(tree, 'src', 'deep', 'run.sh'), '#!/bin/sh\n'); chmodSync(join(tree, 'src', 'deep', 'run.sh'), 0o755);
      git(tree, 'init', '-q'); git(tree, 'add', '.'); git(tree, 'commit', '-qm', 'x');
      const archive = join(scratch, 'source.tar');
      expect(spawnSync('git', ['-C', tree, 'archive', '--format=tar', '-o', archive, 'HEAD']).status).toBe(0);
      const sha = hashFile(archive).sha256;
      const gitTree = String(spawnSync('git', ['-C', tree, 'rev-parse', 'HEAD^{tree}']).stdout).trim();
      // The archive's content identity is recomputed in git terms and equals the commit's tree.
      expect(verifyExecutingSourceArchive(archive, sha, tree)).toEqual({ files: 3, tree: gitTree });
      expect(refusalCode(() => verifyExecutingSourceArchive(archive, '0'.repeat(64), tree))).toBe('driver_source_archive_mismatch');
      writeFileSync(join(tree, 'src', 'extra.ts'), '');
      expect(refusalCode(() => verifyExecutingSourceArchive(archive, sha, tree))).toBe('driver_source_not_archive');
      rmSync(join(tree, 'src', 'extra.ts')); writeFileSync(join(tree, 'src', 'x.ts'), 'export const changed = 1');
      expect(refusalCode(() => verifyExecutingSourceArchive(archive, sha, tree))).toBe('driver_source_not_archive');
      // A manifest naming bun-source-archive must be accompanied by the executed archive.
      const manifest = join(scratch, 'MANIFEST.json');
      writeFileSync(manifest, JSON.stringify({ build: { runtime: 'bun-source-archive', artifact_sha256: EXE_SHA },
        gbrain: { source_commit: 'a'.repeat(40), source_archive_sha256: sha } }));
      expect(refusalCode(() => driverIdentity({ manifest }))).toBe('driver_source_archive_required');
      expect(refusalCode(() => driverIdentity({ manifest, sourceArchive: archive }))).toBe('driver_source_not_archive');  // running tree != archive
      writeFileSync(manifest, JSON.stringify({ build: { runtime: 'bun-compiled', artifact_sha256: '0'.repeat(64) },
        gbrain: { source_commit: 'a'.repeat(40), source_archive_sha256: sha } }));
      expect(refusalCode(() => driverIdentity({ manifest }))).toBe('driver_artifact_mismatch');
      // A bun-compiled claim with bun's own hash, from a non-compiled run, is refused (runtime is proven, not read).
      writeFileSync(manifest, JSON.stringify({ build: { runtime: 'bun-compiled', artifact_sha256: EXE_SHA },
        gbrain: { source_commit: 'a'.repeat(40), source_archive_sha256: sha } }));
      expect(refusalCode(() => driverIdentity({ manifest }))).toBe('driver_not_compiled');
      // Chain binding: any driver change changes the fingerprint.
      const me = driverIdentity({});
      expect(driverFingerprint(me)).toBe(driverFingerprint(driverIdentity({})));
      expect(driverFingerprint({ ...me, executable_sha256: '0'.repeat(64) })).not.toBe(driverFingerprint(me));
      expect(driverFingerprint({ ...me, source_commit: 'b'.repeat(40) })).not.toBe(driverFingerprint(me));
      expect(me.dependencies).toMatchObject({ installed_tree: 'unbound' });
      expect(me.dependencies.bun_lock_sha256).toMatch(/^[a-f0-9]{64}$/);
    } finally { rmSync(scratch, { recursive: true, force: true }); }
  });
});

describe('gbrain recovery driver (PGLite)', () => {
  let identity: any, capSha: string, verifySha: string, overlaySha: string;

  test('refusals write receipts (when --out is safe) and never touch datastores', async () => {
    const noAck = await run(['identify', ...common('r-noack').filter(a => a !== ACK)]);
    expect(noAck.code).toBe(2); expect(noAck.r.refusal.code).toBe('acknowledgement_required'); expectFenced(noAck.r);
    expect(noAck.r.receipt_sha256).toBe(sha256(readFileSync(join(ev, 'r-noack', 'receipt.json'))));  // early refusal is durable
    expect(noAck.r.driver.executable_sha256).toBe(EXE_SHA);
    const same = await run(['identify', ...common('r-same', src)]);
    expect(same.r.refusal.code).toBe('target_is_source');
    if (process.platform === 'darwin') {  // case-insensitive APFS alias of the same directory
      const alias = await run(['identify', ...common('r-case', src.replace('source.pglite', 'SOURCE.PGLITE'))]);
      expect(alias.r.refusal.code).toBe('target_is_source');
    }
    const nested = await run(['identify', ...common('r-nested', join(src, 'inner'))]);
    expect(nested.r.refusal.code).toBe('target_overlaps_source');
    const home = await run(['identify', ...common('r-home', join(configDir(), 'fenced'))]);
    expect(home.r.refusal.code).toBe('target_in_gbrain_home');
    withConfig({ engine: 'pglite', database_path: join(fenced, 'configured') });
    try {
      const configured = await run(['identify', ...common('r-configured', join(fenced, 'configured'))]);
      expect(configured.r.refusal.code).toBe('target_is_configured_brain');
    } finally { withConfig(null); }
    const outInSource = await run(['identify', ...common('r-x').map(a => a === join(ev, 'r-x') ? join(src, 'evidence') : a)]);
    expect(outInSource.code).toBe(2); expect(outInSource.r.refusal.code).toBe('out_overlaps_datastore');
    expect(outInSource.r.receipt_path).toBeNull(); expect(existsSync(join(src, 'evidence'))).toBe(false);
    // Codex round 2 witness: a duplicate flag stops strict parsing before --source; --out is still never created in the source.
    const dup = await run(['identify', '--out', join(src, 'evidence2'), '--engine', 'pglite', '--engine', 'pglite', '--source', src,
      '--fenced-target', join(fenced, 't1'), ACK, '--allow-dirty']);
    expect(dup.code).toBe(2); expect(dup.r.receipt_path).toBeNull(); expect(existsSync(join(src, 'evidence2'))).toBe(false);
    expect(dup.r.refusal.code).toBe('duplicate_flag');  // first error reported; the overlap still blocked the directory
    const twoOuts = await run(['identify', ...common('r-two'), '--out', join(ev, 'r-two-b')]);
    expect(twoOuts.r.refusal.code).toBe('duplicate_flag'); expect(existsSync(join(ev, 'r-two'))).toBe(false);
    // A source that cannot be opened leaves no copy behind.
    const junk = join(root, 'junk.pglite'); mkdirSync(junk); writeFileSync(join(junk, 'PG_VERSION'), '17\n'); writeFileSync(join(junk, 'garbage'), 'x');
    const broken = await run(['identify', '--engine', 'pglite', '--source', junk, '--fenced-target', join(fenced, 'j'), '--out', join(ev, 'r-junk'), ACK, '--allow-dirty']);
    expect(broken.code).toBe(2); expect(existsSync(join(ev, 'r-junk', 'source-copy'))).toBe(false);
    expect(existsSync(join(ev, 'r-junk', 'receipt.json'))).toBe(true);
    const noEngine = await run(['identify', ...common('r-engine').slice(2)]);
    expect(noEngine.r.refusal.code).toBe('engine_required');
    const unknown = await run(['identify', ...common('r-flag'), '--sequences', 'strict']);
    expect(unknown.r.refusal.code).toBe('unknown_flag');
    expect(treeDigest(src, hashFile)).toBe(sourceDigest);
  }, 60_000);

  test('a session search_path that shadows engine tables refuses (PGLite ignores role/db defaults; PG fixture covers those)', async () => {
    const shadow = join(root, 'shadow.pglite');
    const e = await createOperatorEngine({ engine: 'pglite', database_path: shadow });
    await e.connect({ engine: 'pglite', database_path: shadow }); await e.initSchema();
    try {
      expect((await assertSingleDestination(e)).database).toBeTruthy();
      await e.executeRaw('CREATE SCHEMA shadow');
      await e.executeRaw('CREATE TABLE shadow.access_tokens (LIKE public.access_tokens INCLUDING ALL)');
      await e.executeRaw('SET search_path = shadow, public');
      let caught: unknown;
      try { await assertSingleDestination(e); } catch (error) { caught = error; }
      expect((caught as RecoveryDriverRefusal).code).toBe('search_path_shadowed');
      expect((caught as RecoveryDriverRefusal).details).toEqual(['access_tokens']);
    } finally { await e.disconnect(); }
  }, 60_000);

  test('identify + capture copy the quiescent source, bind the driver and the pinned producer identity', async () => {
    const id = await run(['identify', ...common('00-identify')]);
    expect(id.code).toBe(0); expect(id.r.status).toBe('identified'); expectFenced(id.r);
    identity = id.r.result;
    expect(identity.schema).toBe('159');
    expect(id.r.driver).toMatchObject({ executable: process.execPath, executable_sha256: EXE_SHA, basis: 'git-checkout', runtime: 'bun-git-checkout' });
    expect(id.r.driver.source_root).toBe(require('node:fs').realpathSync.native(REPO));
    expect(id.r.driver.source_commit).toMatch(/^[a-f0-9]{40}$/);
    expect(typeof id.r.driver.source_tree_clean).toBe('boolean');
    if (id.r.driver.source_tree_clean === false) { expect(id.r.unproven_boundaries).toContain('driver-source-uncommitted'); expect(id.r.driver.dirt).not.toBeNull(); }
    expect(id.r.unproven_boundaries).toContain('driver-not-compiled-manifest-bound');
    expect(id.r.source.path_identity).toMatchObject({ tree_sha256: sourceDigest });
    expect(existsSync(join(ev, '00-identify', 'source-copy'))).toBe(false);  // the private copy is removed

    const wrongPin = await run(['capture', ...common('r-pin'), '--expected-brain-id', identity.brain_id,
      '--expected-schema-sha256', '0'.repeat(64), '--producer-source', id.r.driver.source_commit, '--producer-artifact-sha256', EXE_SHA]);
    expect(wrongPin.code).toBe(2); expect(wrongPin.r.refusal.code).toBe('recovery_unqualified');
    const cap = await run(['capture', ...common('01-capture'), '--expected-brain-id', identity.brain_id,
      '--expected-schema-sha256', identity.schema_sha256, '--producer-source', id.r.driver.source_commit, '--producer-artifact-sha256', EXE_SHA]);
    expect(cap.code).toBe(0); expect(cap.r.status).toBe('captured'); expectFenced(cap.r);
    expect(cap.r.capture.native_dump).toMatchObject({ format: 'pglite-dumpDataDir', file: 'native-pglite.tar', of: 'quiescent-source-copy' });
    capSha = cap.r.receipt_sha256;
    expect(treeDigest(src, hashFile)).toBe(sourceDigest);  // the source was never opened
  }, 120_000);

  test('restore-verify: pinned capture sha; --sequences has no default; strict vs ahead-only', async () => {
    const capture = join(ev, '01-capture');
    const pin = ['--capture', capture, '--capture-sha256', capSha];
    const missing = await run(['restore-verify', ...common('r-seq'), ...pin, '--target-state', 'fresh']);
    expect(missing.r.refusal.code).toBe('sequence_policy_required');
    const unpinned = await run(['restore-verify', ...common('r-unpinned'), '--capture', capture, '--capture-sha256', '0'.repeat(64),
      '--sequences', 'strict', '--target-state', 'fresh']);
    expect(unpinned.r.refusal.code).toBe('prior_receipt_changed');
    expect(existsSync(join(fenced, 't1'))).toBe(false);

    const capReceipt = JSON.parse(readFileSync(join(capture, 'receipt.json'), 'utf8'));
    const ahead = join(fenced, 'ahead');
    restoreNativePgliteDump(join(capture, capReceipt.capture.native_dump.file), capReceipt.capture.native_dump, ahead);
    const engine = await createOperatorEngine({ engine: 'pglite', database_path: ahead });
    await engine.connect({ engine: 'pglite', database_path: ahead });
    await engine.executeRaw(`SELECT nextval('public.persistence_requests_sequence_seq')`);
    await engine.disconnect();
    const strict = await run(['restore-verify', ...common('r-strict', ahead), ...pin, '--sequences', 'strict', '--target-state', 'pre-restored']);
    expect(strict.code).toBe(2); expect(strict.r.refusal.code).toBe('restore_not_exact');
    expect(strict.r.result.comparison.mismatches.some((m: string) => m.startsWith('sequence_changed:public.persistence_requests_sequence_seq:'))).toBe(true);
    const aheadOnly = await run(['restore-verify', ...common('r-ahead', ahead), ...pin, '--sequences', 'ahead-only', '--target-state', 'pre-restored']);
    expect(aheadOnly.code).toBe(0); expect(aheadOnly.r.status).toBe('verified');
    const delta = aheadOnly.r.result.sequence_deltas.find((d: any) => d.sequence === 'public.persistence_requests_sequence_seq');
    expect(BigInt(delta.delta)).toBeGreaterThanOrEqual(1n);
    expect(aheadOnly.r.result.comparison.mismatches).toEqual([]);

    const fresh = await run(['restore-verify', ...common('02-verify'), ...pin, '--sequences', 'strict', '--target-state', 'fresh']);
    expect(fresh.code).toBe(0); expect(fresh.r.status).toBe('verified'); expectFenced(fresh.r);
    expect(fresh.r.result.comparison).toMatchObject({ equal: true, mismatches: [], rolesEqual: true, membershipsEqual: true });
    expect(fresh.r.target.path_identity.dev_ino).toMatch(/^\d+:\d+$/);
    verifySha = fresh.r.receipt_sha256;
    const again = await run(['restore-verify', ...common('r-again'), ...pin, '--sequences', 'strict', '--target-state', 'fresh']);
    expect(again.r.refusal.code).toBe('recovery_unqualified');  // never restores over an existing target
  }, 180_000);

  test('overlay-auth applies only auth/config, a second application is a no-op, and the chain is pinned', async () => {
    const prior = ['--prior', join(ev, '02-verify'), '--prior-sha256'];
    const forged = await run(['overlay-auth', ...common('r-forged-prior'), ...prior, '1'.repeat(64), '--overlay', overlayFile]);
    expect(forged.r.refusal.code).toBe('prior_receipt_changed');
    const first = await run(['overlay-auth', ...common('03-overlay'), ...prior, verifySha, '--overlay', overlayFile]);
    expect(first.code).toBe(0); expect(first.r.status).toBe('applied'); expectFenced(first.r);
    expect(first.r.result.overlay_delta.changedTables).toEqual(['public.access_tokens', 'public.config', 'public.oauth_clients',
      'public.oauth_tokens', 'public.persistence_local_writers']);
    expect(first.r.result.reapplied_noop).toBe(false);
    const second = await run(['overlay-auth', ...common('04-overlay-again'), ...prior, verifySha, '--overlay', overlayFile]);
    expect(second.code).toBe(0); expect(second.r.result.reapplied_noop).toBe(true);
    overlaySha = second.r.receipt_sha256;
    const lineage = await run(['overlay-auth', ...common('r-lineage', join(fenced, 'other')), ...prior, verifySha, '--overlay', overlayFile]);
    expect(lineage.r.refusal.code).toBe('target_lineage_mismatch');
  }, 120_000);

  test('reconcile: forged acks refuse without running; then completes under original ids, hermetically, source untouched', async () => {
    const prior = ['--prior', join(ev, '04-overlay-again'), '--prior-sha256', overlaySha];
    const forgedFile = join(root, 'forged.json');
    const fake = { ...post.acknowledged[0], id: '00000000-0000-4000-8000-00000000abcd' };
    writeFileSync(forgedFile, JSON.stringify({ acknowledged: [...post.acknowledged, fake], rowImages: [] }), { mode: 0o600 });
    const refused = await run(['reconcile', ...common('r-forged'), ...prior, '--surviving', forgedFile]);
    expect(refused.code).toBe(2); expect(refused.r.refusal.code).toBe('journal_unreconciled'); expect(refused.r.result.consumer).toBeNull();

    // A configured brain pointing at the SOURCE must be unreachable from the consumer.
    withConfig({ engine: 'pglite', database_path: src });
    const homeBefore = process.env.GBRAIN_HOME;
    let done: { code: number; r: any };
    try { done = await run(['reconcile', ...common('05-reconcile'), ...prior, '--surviving', survivingFile]); }
    finally { withConfig(null); }
    expect(process.env.GBRAIN_HOME).toBe(homeBefore);  // hermetic environment restored
    expect(done.r.refusal).toBeNull();
    expect(done.code).toBe(0); expect(done.r.status).toBe('reconciled'); expectFenced(done.r);
    expect(done.r.fence.configured_brain.database_path).toBe(src);
    expect(done.r.result.consumer).toMatchObject({ mode: 'publication-only', hermetic_environment: true });
    expect(done.r.result.reconciliation).toMatchObject({ status: 'reconciled', acknowledgedPresent: N_POST_CAPTURE, rowImagesPresent: 1 });
    expect(done.r.result.decision).toMatchObject({ status: 'verified_fenced', servingActivated: false, production_gates_passed: [] });
    const completed = done.r.result.consumer.completed;
    expect(completed.map((c: any) => c.id)).toEqual([post.runningId, ...post.pendingIds]);
    for (const c of completed) expect(c.after).toBe('committed');
    expect(done.r.result.final_reconciliation).toMatchObject({ refusals: [], pending: [] });
    expect(treeDigest(src, hashFile)).toBe(sourceDigest);  // never opened, never written, across the whole chain
    const rerun = await run(['reconcile', ...common('r-rerun'), ...prior, '--surviving', survivingFile]);
    expect(rerun.r.refusal.code).toBe('target_drifted_since_overlay');
  }, 180_000);

  test('reconcile refuses, without running anything, when a pending request is not provably target-only', async () => {
    const src2 = join(root, 'source2.pglite');
    require('node:fs').cpSync(src, src2, { recursive: true });
    const e = await createOperatorEngine({ engine: 'pglite', database_path: src2 });
    await e.connect({ engine: 'pglite', database_path: src2 });
    await e.executeRaw(`UPDATE public.persistence_requests SET operation='submit_job' WHERE id=$1::uuid`, [post.pendingIds[1]]);
    await e.disconnect();
    const c2 = (out: string) => ['--engine', 'pglite', '--source', src2, '--fenced-target', join(fenced, 'u1'), '--out', join(ev, out), ACK, '--allow-dirty'];
    const id = (await run(['identify', ...c2('u-00')])).r;
    const cap = (await run(['capture', ...c2('u-01'), '--expected-brain-id', id.result.brain_id, '--expected-schema-sha256', id.result.schema_sha256,
      '--producer-source', id.driver.source_commit, '--producer-artifact-sha256', EXE_SHA])).r;
    const ver = (await run(['restore-verify', ...c2('u-02'), '--capture', join(ev, 'u-01'), '--capture-sha256', cap.receipt_sha256,
      '--sequences', 'strict', '--target-state', 'fresh'])).r;
    const ovl = (await run(['overlay-auth', ...c2('u-03'), '--prior', join(ev, 'u-02'), '--prior-sha256', ver.receipt_sha256, '--overlay', overlayFile])).r;
    expect(ovl.status).toBe('applied');
    const rec = await run(['reconcile', ...c2('u-04'), '--prior', join(ev, 'u-03'), '--prior-sha256', ovl.receipt_sha256, '--surviving', survivingFile]);
    expect(rec.code).toBe(2); expect(rec.r.refusal.code).toBe('pending_not_target_only');
    expect(rec.r.refusal.details).toEqual([{ id: post.pendingIds[1], operation: 'submit_job', worktree: false, local_path: false }]);
    expect(rec.r.result.consumer).toBeNull();
    const t = await createOperatorEngine({ engine: 'pglite', database_path: join(fenced, 'u1') });
    await t.connect({ engine: 'pglite', database_path: join(fenced, 'u1') });
    const [{ open }] = await t.executeRaw<{ open: string }>(`SELECT count(*)::text AS open FROM public.persistence_requests WHERE state IN ('queued','running')`);
    await t.disconnect();
    expect(open).toBe('3');  // untouched: still the three pending requests
  }, 180_000);

  test('the CLI dispatches `recovery` engine-free and accepts its flags', async () => {
    const env: Record<string, string | undefined> = { ...process.env, GBRAIN_HOME: mkdtempSync(join(tmpdir(), 'gbrain-recovery-nobrain-')) };
    delete env.DATABASE_URL; delete env.GBRAIN_DATABASE_URL;
    const spawn = async (args: string[]) => {
      const p = Bun.spawn(['bun', '--no-env-file', 'run', 'src/cli.ts', 'recovery', ...args], { cwd: REPO, env, stdout: 'pipe', stderr: 'pipe' });
      const [out, err] = await Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text()]);
      return { code: await p.exited, out, err };
    };
    const help = await spawn(['--help']);
    expect(help.code).toBe(0); expect(help.out).toContain('restore-verify'); expect(help.out).toContain('--sequences strict|ahead-only');
    const refusal = await spawn(['restore-verify', '--engine', 'pglite', '--source', src, '--fenced-target', join(fenced, 'cli'),
      '--out', join(ev, 'r-cli'), '--capture', join(ev, '01-capture'), '--capture-sha256', capSha, '--target-state', 'fresh', ACK, '--allow-dirty']);
    expect(refusal.code).toBe(2);
    expect(JSON.parse(refusal.out).refusal.code).toBe('sequence_policy_required');
    // Unknown flags reach the driver (exempt from the global validator) and leave a durable receipt.
    const bogus = await spawn(['identify', '--engine', 'pglite', '--source', src, '--fenced-target', join(fenced, 'cli'),
      '--out', join(ev, 'r-cli-bogus'), '--bogus', 'x', ACK, '--allow-dirty']);
    expect(bogus.code).toBe(2); expect(JSON.parse(bogus.out).refusal.code).toBe('unknown_flag');
    expect(existsSync(join(ev, 'r-cli-bogus', 'receipt.json'))).toBe(true);
  }, 60_000);
});

/**
 * `gbrain recovery` operator driver on native PGLite (synthetic fixture only).
 * Reuses the G5 lane's post-cutover scenario (qualification/recovery/restore-scenario.ts):
 * a file-backed source with acknowledged writes, a stale claim, two queued
 * requests and an advanced cursor; then identify -> capture -> restore-verify
 * -> overlay-auth (x2, idempotent) -> reconcile, plus every refusal the driver
 * owns. No network, credentials or live brain.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import { configDir } from '../src/core/config.ts';
import { sha256 } from '../src/core/persistence/digest.ts';
import { applySequencePolicy, compareNativeRecoveryEvidence, restoreNativePgliteDump, type NativeRecoveryEvidence } from '../src/core/persistence/recovery-restore.ts';
import { runRecoveryCli } from '../src/commands/recovery.ts';
import { arrangeSource, currentOverlay, N_POST_CAPTURE, postCaptureWrites, type PostCutover } from '../qualification/recovery/restore-scenario.ts';

const ACK = '--i-understand-this-is-not-production';
const REPO = new URL('..', import.meta.url).pathname;
let root: string, src: string, ev: string, fenced: string, post: PostCutover, overlayFile: string, survivingFile: string;
const EXE_SHA = sha256(readFileSync(process.execPath));

async function run(args: string[]): Promise<{ code: number; r: any }> {
  let out = '';
  const code = await runRecoveryCli(args, t => { out += t; });
  return { code, r: JSON.parse(out) };
}
const common = (out: string, target = join(fenced, 't1')) =>
  ['--engine', 'pglite', '--source', src, '--fenced-target', target, '--out', join(ev, out), ACK];
function expectFenced(r: any) {
  expect(r.format).toBe('gbrain-recovery-driver-receipt-v1');
  expect(r.servingFenced).toBe(true);
  expect(r.servingActivated).toBe(false);
  expect(r.production_gates_passed).toEqual([]);
  expect(r.unproven_boundaries).toContain('pitr-restore');
}

beforeAll(async () => {
  root = mkdtempSync(join(tmpdir(), 'gbrain-recovery-driver-')); chmodSync(root, 0o700);
  src = join(root, 'source.pglite'); ev = join(root, 'evidence'); fenced = join(root, 'fenced');
  for (const dir of [ev, fenced]) mkdirSync(dir, { mode: 0o700 });
  const source = await createOperatorEngine({ engine: 'pglite', database_path: src });
  await source.connect({ engine: 'pglite', database_path: src }); await source.initSchema();
  const arranged = await arrangeSource(source);
  post = await postCaptureWrites(source, arranged);  // acknowledged writes, stale claim, 2 queued, newer cursor
  await source.disconnect();                         // producer quiescence: the driver must take the lock
  overlayFile = join(root, 'overlay.json'); writeFileSync(overlayFile, JSON.stringify(currentOverlay(arranged)), { mode: 0o600 });
  survivingFile = join(root, 'surviving.json');
  writeFileSync(survivingFile, JSON.stringify({ acknowledged: post.acknowledged,
    rowImages: [{ schema: 'public', table: 'op_checkpoints', image: post.cursorImage }] }), { mode: 0o600 });
}, 120_000);
afterAll(() => { if (root?.startsWith(join(tmpdir(), 'gbrain-recovery-driver-'))) rmSync(root, { recursive: true, force: true }); });

test('sequence policy (pure): no default; ahead-only accepts only forward drift and records it; behind/missing always refuse', () => {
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
  // a: next 8 -> 40 (delta 32, accepted); b: next 4 -> 3 (behind, refused); c: next 5 -> 5 (same next value, delta 0, accepted)
  expect(ahead.sequenceDeltas).toEqual([{ sequence: 'public.a', captured: '7/true', restored: '39/true', delta: '32' },
    { sequence: 'public.c', captured: '5/false', restored: '4/true', delta: '0' }]);
  expect(ahead.comparison.equal).toBe(false);
  expect(ahead.comparison.mismatches).toEqual(['sequence_changed:public.b:3/true->2/true']);
  const lost = image([['a', '39', true], ['c', '5', false]]);
  const missing = applySequencePolicy(base, lost, compareNativeRecoveryEvidence(base, lost), 'ahead-only');
  expect(missing.comparison.mismatches).toEqual(['sequence_changed:public.b:3/true->missing']);
});

describe('gbrain recovery driver (PGLite)', () => {
  let identity: any;

  test('refusals: missing acknowledgement, source==target, target in GBRAIN_HOME, no engine default', async () => {
    const noAck = await run(['identify', ...common('r-noack').filter(a => a !== ACK)]);
    expect(noAck.code).toBe(2); expect(noAck.r.refusal.code).toBe('acknowledgement_required'); expectFenced(noAck.r);
    expect(existsSync(join(ev, 'r-noack'))).toBe(false);
    const same = await run(['identify', ...common('r-same', src)]);
    expect(same.code).toBe(2); expect(same.r.refusal.code).toBe('target_is_source');
    const nested = await run(['identify', ...common('r-nested', join(src, 'inner'))]);
    expect(nested.r.refusal.code).toBe('target_overlaps_source');
    const home = await run(['identify', ...common('r-home', join(configDir(), 'fenced'))]);
    expect(home.code).toBe(2); expect(home.r.refusal.code).toBe('target_in_gbrain_home');
    const noEngine = await run(['identify', ...common('r-engine').slice(2)]);
    expect(noEngine.r.refusal.code).toBe('engine_required');
    const unknown = await run(['identify', ...common('r-flag'), '--sequences', 'strict']);
    expect(unknown.r.refusal.code).toBe('unknown_flag');
  }, 60_000);

  test('identify + capture bind the executing driver and the pinned producer identity', async () => {
    const id = await run(['identify', ...common('00-identify')]);
    expect(id.code).toBe(0); expect(id.r.status).toBe('identified'); expectFenced(id.r);
    identity = id.r.result;
    expect(identity.schema).toBe('159');
    expect(id.r.driver).toMatchObject({ executable: process.execPath, executable_sha256: EXE_SHA, basis: 'git-checkout', runtime: 'bun-git-checkout' });
    expect(id.r.unproven_boundaries).toContain('driver-not-compiled-manifest-bound');
    expect(id.r.driver.source_commit).toMatch(/^[a-f0-9]{40}$/);
    expect(id.r.driver.source_tree).toMatch(/^[a-f0-9]{40}$/);
    expect(typeof id.r.driver.source_tree_clean).toBe('boolean');
    expect(id.r.receipt_sha256).toBe(sha256(readFileSync(join(ev, '00-identify', 'receipt.json'))));

    const wrongPin = await run(['capture', ...common('r-pin'), '--expected-brain-id', identity.brain_id,
      '--expected-schema-sha256', '0'.repeat(64), '--producer-source', id.r.driver.source_commit, '--producer-artifact-sha256', EXE_SHA]);
    expect(wrongPin.code).toBe(2); expect(wrongPin.r.refusal.code).toBe('recovery_unqualified');
    expect(existsSync(join(ev, 'r-pin', 'receipt.json'))).toBe(true);  // refused evidence is retained

    const cap = await run(['capture', ...common('01-capture'), '--expected-brain-id', identity.brain_id,
      '--expected-schema-sha256', identity.schema_sha256, '--producer-source', id.r.driver.source_commit, '--producer-artifact-sha256', EXE_SHA]);
    expect(cap.code).toBe(0); expect(cap.r.status).toBe('captured'); expectFenced(cap.r);
    expect(cap.r.capture.expected).toMatchObject({ brainId: identity.brain_id, schemaSha256: identity.schema_sha256, producerArtifactSha256: EXE_SHA });
    expect(cap.r.capture.native_dump).toMatchObject({ format: 'pglite-dumpDataDir', file: 'native-pglite.tar' });
    expect(cap.r.capture.archive.sha256).toBe(sha256(readFileSync(join(ev, '01-capture', cap.r.capture.archive.file))));
    expect(cap.r.driver.executable_sha256).toBe(EXE_SHA);
  }, 120_000);

  test('restore-verify: --sequences has no default; strict refuses an ahead sequence; ahead-only records the delta', async () => {
    const capture = join(ev, '01-capture');
    const missing = await run(['restore-verify', ...common('r-seq'), '--capture', capture, '--target-state', 'fresh']);
    expect(missing.code).toBe(2); expect(missing.r.refusal.code).toBe('sequence_policy_required');
    expect(existsSync(join(fenced, 't1'))).toBe(false);

    // A physical restore that replayed WAL past the capture point (PITR-shaped).
    const capReceipt = JSON.parse(readFileSync(join(capture, 'receipt.json'), 'utf8'));
    const ahead = join(fenced, 'ahead');
    restoreNativePgliteDump(join(capture, capReceipt.capture.native_dump.file), capReceipt.capture.native_dump, ahead);
    const engine = await createOperatorEngine({ engine: 'pglite', database_path: ahead });
    await engine.connect({ engine: 'pglite', database_path: ahead });
    await engine.executeRaw(`SELECT nextval('public.persistence_requests_sequence_seq')`);
    await engine.disconnect();
    const strict = await run(['restore-verify', ...common('r-strict', ahead), '--capture', capture, '--sequences', 'strict', '--target-state', 'pre-restored']);
    expect(strict.code).toBe(2); expect(strict.r.status).toBe('refused'); expectFenced(strict.r);
    expect(strict.r.refusal.code).toBe('restore_not_exact');
    expect(strict.r.result.comparison.mismatches.some((m: string) => m.startsWith('sequence_changed:public.persistence_requests_sequence_seq:'))).toBe(true);
    const aheadOnly = await run(['restore-verify', ...common('r-ahead', ahead), '--capture', capture, '--sequences', 'ahead-only', '--target-state', 'pre-restored']);
    expect(aheadOnly.code).toBe(0); expect(aheadOnly.r.status).toBe('verified'); expect(aheadOnly.r.sequence_policy).toBe('ahead-only');
    expect(aheadOnly.r.result.restore.performed_by).toBe('external');
    const delta = aheadOnly.r.result.sequence_deltas.find((d: any) => d.sequence === 'public.persistence_requests_sequence_seq');
    expect(delta).toBeDefined(); expect(BigInt(delta.delta)).toBeGreaterThanOrEqual(1n);
    expect(aheadOnly.r.result.raw_mismatches.length).toBeGreaterThan(0);
    expect(aheadOnly.r.result.comparison.mismatches).toEqual([]);

    const fresh = await run(['restore-verify', ...common('02-verify'), '--capture', capture, '--sequences', 'strict', '--target-state', 'fresh']);
    expect(fresh.code).toBe(0); expect(fresh.r.status).toBe('verified'); expectFenced(fresh.r);
    expect(fresh.r.result.comparison).toMatchObject({ equal: true, mismatches: [], rolesEqual: true, membershipsEqual: true });
    expect(fresh.r.result.sequence_deltas).toEqual([]);
    expect(fresh.r.prior).toMatchObject({ subcommand: 'capture', receipt_sha256: sha256(readFileSync(join(capture, 'receipt.json'))) });
    const again = await run(['restore-verify', ...common('r-again'), '--capture', capture, '--sequences', 'strict', '--target-state', 'fresh']);
    expect(again.r.refusal.code).toBe('recovery_unqualified');  // never restores over an existing target
  }, 180_000);

  test('overlay-auth applies only auth/config, and a second application is a no-op', async () => {
    const first = await run(['overlay-auth', ...common('03-overlay'), '--prior', join(ev, '02-verify'), '--overlay', overlayFile]);
    expect(first.code).toBe(0); expect(first.r.status).toBe('applied'); expectFenced(first.r);
    expect(first.r.result.overlay_delta.changedTables).toEqual(['public.access_tokens', 'public.config', 'public.oauth_clients',
      'public.oauth_tokens', 'public.persistence_local_writers']);
    expect(first.r.result.reapplied_noop).toBe(false);
    const second = await run(['overlay-auth', ...common('04-overlay-again'), '--prior', join(ev, '02-verify'), '--overlay', overlayFile]);
    expect(second.code).toBe(0); expect(second.r.result.reapplied_noop).toBe(true);
    const lineage = await run(['overlay-auth', ...common('r-lineage', join(fenced, 'other')), '--prior', join(ev, '02-verify'), '--overlay', overlayFile]);
    expect(lineage.r.refusal.code).toBe('target_lineage_mismatch');
  }, 120_000);

  test('reconcile refuses forged acknowledgements without running pending work, then completes under original ids', async () => {
    const forged = join(root, 'forged.json');
    const fake = { ...post.acknowledged[0], id: '00000000-0000-4000-8000-00000000abcd' };
    writeFileSync(forged, JSON.stringify({ acknowledged: [...post.acknowledged, fake], rowImages: [] }), { mode: 0o600 });
    const refused = await run(['reconcile', ...common('r-forged'), '--prior', join(ev, '04-overlay-again'), '--surviving', forged]);
    expect(refused.code).toBe(2); expect(refused.r.refusal.code).toBe('journal_unreconciled'); expectFenced(refused.r);
    expect(refused.r.result.consumer).toBeNull();
    expect(refused.r.result.decision).toMatchObject({ status: 'refused', servingActivated: false, production_gates_passed: [] });

    const done = await run(['reconcile', ...common('05-reconcile'), '--prior', join(ev, '04-overlay-again'), '--surviving', survivingFile]);
    expect(done.r.refusal).toBeNull();
    expect(done.code).toBe(0); expect(done.r.status).toBe('reconciled'); expectFenced(done.r);
    expect(done.r.result.reconciliation).toMatchObject({ status: 'reconciled', acknowledgedPresent: N_POST_CAPTURE, rowImagesPresent: 1 });
    expect(done.r.result.decision).toMatchObject({ status: 'verified_fenced', servingActivated: false, production_gates_passed: [] });
    const completed = done.r.result.consumer.completed;
    expect(completed.map((c: any) => c.id)).toEqual([post.runningId, ...post.pendingIds]);
    for (const c of completed) expect(c.after).toBe('committed');
    expect(done.r.result.final_reconciliation).toMatchObject({ refusals: [], pending: [] });
    // Rerunning against the now-completed target is drift, not a silent pass.
    const rerun = await run(['reconcile', ...common('r-rerun'), '--prior', join(ev, '04-overlay-again'), '--surviving', survivingFile]);
    expect(rerun.r.refusal.code).toBe('target_drifted_since_overlay');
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
      '--out', join(ev, 'r-cli'), '--capture', join(ev, '01-capture'), '--target-state', 'fresh', ACK]);
    expect(refusal.code).toBe(2);
    expect(JSON.parse(refusal.out).refusal.code).toBe('sequence_policy_required');
  }, 60_000);
});

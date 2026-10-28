/**
 * Artifact-bound G5 recovery operator driver (`gbrain recovery ...`).
 *
 * Composes the fenced recovery library (recovery-export/-restore) into
 * operator steps that each write one JSON receipt into a NEW private evidence
 * directory: identify -> capture -> restore-verify -> overlay-auth ->
 * reconcile. Each later step names the earlier step's directory AND its
 * receipt sha256 (printed by that step), so a substituted or edited receipt
 * refuses.
 *
 * Fencing (recovery-fence.ts) is by identity, never by spelling. A PGLite
 * source is never opened in place: it is copied under a stable tree digest
 * and the copy is opened. The executing driver is bound by
 * recovery-driver-identity.ts. servingFenced: true, servingActivated: false,
 * production_gates_passed: [] on every receipt. Nothing here changes routing,
 * resubmits a request or mints a request identity. Unknown is never pass.
 */
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { chmodSync, closeSync, cpSync, existsSync, fsyncSync, mkdirSync, mkdtempSync, openSync, readFileSync, realpathSync, rmSync,
  writeFileSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, relative } from 'node:path';
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { loadConfigFileOnly } from '../config.ts';
import { createOperatorEngine } from '../engine-factory.ts';
import { hashFile } from '../backup/archive.ts';
import { peekLock } from '../pglite-lock.ts';
import { sha256 } from './digest.ts';
import { PersistenceConsumer } from './consumer.ts';
import { preparePersistenceMutation } from './service.ts';
import { captureNativeRecoveryCatalog, recoveryCatalogFingerprint } from './recovery-catalog.ts';
import { createNativeRecoveryCapture, type NativeDumpReceipt } from './recovery-export.ts';
import { assertRecoveryIdentity, NATIVE_RECOVERY_FORMAT, NATIVE_RECOVERY_SCHEMA, NativeRecoveryUnqualified,
  type RecoveryEngine, type RecoveryIdentity } from './recovery-inventory.ts';
import { applyCurrentAuthOverlay, applySequencePolicy, assertOverlayOnlyDelta, compareNativeRecoveryEvidence,
  createNativePgliteDump, evidenceRowImages, G5_UNPROVEN_BOUNDARIES, nativeRecoveryDecision, parseCurrentAuthOverlay,
  readNativeRecoveryEvidence, reconcileRecoveredJournal, restoreNativePgliteDump, SEQUENCE_POLICIES,
  type NativeRecoveryComparison, type SequencePolicy, type SurvivingRecoveryEvidence,
} from './recovery-restore.ts';
import { assertFencedTarget, assertLiveFence, assertPublicConnectRevoked, assertSingleDestination, filterExistingRoles, identityGuardSql,
  nativeToolEnv, pathIdentity, pathRelation, pinnedAddress, RecoveryDriverRefusal, refuse, routingEnvironment, treeDigest,
  type ConfiguredBrain, type FenceMode, type LiveIdentity, type PathIdentity, type PgConnection, type PhysicalCloneExpectation,
  type RecoveryLocator } from './recovery-fence.ts';
import { driverFingerprint, type DriverIdentity } from './recovery-driver-identity.ts';

export { parseRecoveryLocator, RecoveryDriverRefusal } from './recovery-fence.ts';
export { driverIdentity } from './recovery-driver-identity.ts';
export { SEQUENCE_POLICIES };
export const RECOVERY_RECEIPT_FORMAT = 'gbrain-recovery-driver-receipt-v1' as const;
export const RECOVERY_SUBCOMMANDS = Object.freeze(['identify', 'capture', 'restore-verify', 'overlay-auth', 'reconcile'] as const);
export type RecoverySubcommand = typeof RECOVERY_SUBCOMMANDS[number];
export const NOT_PRODUCTION_ACK = '--i-understand-this-is-not-production';
/** Operations whose preparer touches only the target database (no provider,
 * filesystem or config), when the request has no worktree. Others refuse. */
export const TARGET_ONLY_OPERATIONS = Object.freeze(['put_page', 'delete_page', 'restore_page', 'add_tag', 'remove_tag', 'add_timeline_entry']);

// ---------------------------------------------------------------------------
// Receipts and evidence directories

export interface RecoveryReceipt {
  format: typeof RECOVERY_RECEIPT_FORMAT;
  subcommand: RecoverySubcommand | 'unknown';
  status: string;
  generated_at: string;
  driver: DriverIdentity | null;
  fence: Record<string, unknown> | null;
  source: Record<string, unknown> | null;
  target: Record<string, unknown> | null;
  capture: Record<string, unknown> | null;
  prior: { dir: string; subcommand: string; receipt_sha256: string } | null;
  sequence_policy: SequencePolicy | null;
  result: Record<string, unknown> | null;
  refusal: { code: string; message: string; details?: unknown } | null;
  servingFenced: true;
  servingActivated: false;
  production_gates_passed: [];
  unproven_boundaries: string[];
}
export function emptyReceipt(subcommand: RecoveryReceipt['subcommand']): RecoveryReceipt {
  return { format: RECOVERY_RECEIPT_FORMAT, subcommand, status: 'refused', generated_at: new Date().toISOString(), driver: null, fence: null,
    source: null, target: null, capture: null, prior: null, sequence_policy: null, result: null, refusal: null,
    servingFenced: true, servingActivated: false, production_gates_passed: [], unproven_boundaries: [...G5_UNPROVEN_BOUNDARIES] };
}
/** Validated BEFORE anything is created: never inside a datastore. */
export function createEvidenceDir(path: unknown, datastores: Array<string | null | undefined>): string {
  if (typeof path !== 'string' || !isAbsolute(path)) refuse('out_invalid', '--out must be a new absolute directory path.');
  for (const store of datastores) {
    if (store && isAbsolute(store) && pathRelation(path, store)) refuse('out_overlaps_datastore', '--out overlaps a datastore directory.');
  }
  if (existsSync(path)) refuse('out_exists', '--out must not exist; evidence is never overwritten.');
  if (!existsSync(dirname(path))) refuse('out_parent_missing', 'The parent of --out must exist.');
  mkdirSync(path, { mode: 0o700 }); chmodSync(path, 0o700);
  return realpathSync.native(path);
}
function privateDir(parent: string, name: string): string {
  const path = join(parent, name); mkdirSync(path, { mode: 0o700 }); chmodSync(path, 0o700); return path;
}
export function writeReceipt(dir: string, receipt: RecoveryReceipt): string {
  const bytes = Buffer.from(JSON.stringify(receipt, null, 2) + '\n', 'utf8');
  const fd = openSync(join(dir, 'receipt.json'), 'wx', 0o600);
  try { for (let o = 0; o < bytes.length;) o += writeSync(fd, bytes, o, bytes.length - o); fsyncSync(fd); } finally { closeSync(fd); }
  return sha256(bytes);
}
interface Prior { dir: string; receipt: RecoveryReceipt; sha256: string }
/** A prior receipt is accepted only at the sha256 the operator pinned. */
function loadPrior(dir: unknown, subcommand: RecoverySubcommand, status: string, expectedSha: unknown, driver: DriverIdentity): Prior {
  if (typeof dir !== 'string' || !isAbsolute(dir)) refuse('prior_invalid', `A ${subcommand} evidence directory (absolute) is required.`);
  if (typeof expectedSha !== 'string' || !/^[a-f0-9]{64}$/.test(expectedSha)) refuse('prior_sha256_required', `The pinned ${subcommand} receipt sha256 is required.`);
  const root = realpathSync.native(dir);
  const bytes = readFileSync(join(root, 'receipt.json'));
  if (sha256(bytes) !== expectedSha) refuse('prior_receipt_changed', `The ${subcommand} receipt does not match its pinned sha256.`);
  const receipt = JSON.parse(bytes.toString('utf8')) as RecoveryReceipt;
  if (receipt?.format !== RECOVERY_RECEIPT_FORMAT || receipt.subcommand !== subcommand || receipt.status !== status
    || receipt.servingActivated !== false) refuse('prior_not_accepted', `The prior evidence is not an accepted ${subcommand} receipt.`);
  if (driverFingerprint(receipt.driver) !== driverFingerprint(driver)) {
    refuse('driver_changed_across_chain', `The ${subcommand} step ran under a different driver executable/source.`,
      { prior: receipt.driver?.executable_sha256, current: driver.executable_sha256 });
  }
  return { dir: root, receipt, sha256: expectedSha };
}
function boundFile(dir: string, entry: unknown): string {
  const e = entry as { file?: unknown; sha256?: unknown; size?: unknown };
  if (!e || typeof e.file !== 'string' || e.file.split('/').includes('..') || isAbsolute(e.file)) refuse('evidence_invalid', 'Malformed evidence file binding.');
  const file = join(dir, e.file), actual = hashFile(file);
  if (actual.sha256 !== e.sha256 || actual.size !== e.size) refuse('evidence_changed', `Evidence file changed after its receipt: ${e.file}`);
  return file;
}
const fileEntry = (dir: string, file: string) => ({ file: relative(dir, file), ...hashFile(file) });

// ---------------------------------------------------------------------------
// Engines and native tools

async function openEngine(locator: RecoveryLocator, path?: string): Promise<{ engine: BrainEngine; live: LiveIdentity }> {
  const datastore = path ?? locator.path;
  if (locator.engine === 'pglite' && !existsSync(join(datastore!, 'PG_VERSION'))) {
    refuse('pglite_datastore_missing', 'PGLite datastore does not exist (no PG_VERSION); refusing to create one.');
  }
  const config = locator.engine === 'pglite' ? { engine: 'pglite' as const, database_path: datastore }
    : { engine: 'postgres' as const, database_url: locator.url };
  const engine = await createOperatorEngine(config);
  await engine.connect(config);  // no initSchema, migration, worker or provider
  try { return { engine, live: await assertSingleDestination(engine) }; }
  catch (error) { await engine.disconnect(); throw error; }
}
async function runTool(tool: string, args: string[], pg: { conn: PgConnection; hostaddr: string } | null, work: string): Promise<string> {
  const scratch = mkdtempSync(join(work, '.tool-'));
  const env = pg ? nativeToolEnv(pg.conn, scratch, pg.hostaddr) : { PATH: process.env.PATH ?? '/usr/bin:/bin', LANG: 'C.UTF-8', HOME: scratch };
  try {
    const child = spawn(tool, args, { env, stdio: ['ignore', 'pipe', 'pipe'] });
    const out: Buffer[] = [], err: Buffer[] = [];
    child.stdout.on('data', chunk => out.push(chunk)); child.stderr.on('data', chunk => err.push(chunk));
    const code = await new Promise<number | null>((done, fail) => { child.on('error', fail); child.on('close', done); })
      .catch(error => refuse('native_tool_failed', `${tool} could not start: ${(error as Error).message}`));
    if (code !== 0) refuse('native_tool_failed', `${tool} exited ${code}: ${Buffer.concat(err).toString('utf8').slice(-2000)}`);
    return Buffer.concat(out).toString('utf8');
  } finally { rmSync(scratch, { recursive: true, force: true }); }
}
const toolVersion = async (tool: string, work: string) => (await runTool(tool, ['--version'], null, work)).trim();
async function captureEvidence(engine: BrainEngine, expected: RecoveryIdentity, dir: string, name: string) {
  const capture = await createNativeRecoveryCapture(engine, { directory: privateDir(dir, name + '-capture'), expected });
  const evidence = readNativeRecoveryEvidence(capture.archive, privateDir(dir, name + '-evidence'));
  return { evidence, archive: fileEntry(dir, capture.archive) };
}
/** A PGLite source is never opened in place (open runs recovery and takes the
 * lock; a dump CHECKPOINTs). It is copied while no holder is live, and the
 * copy is accepted only if the source tree digest is identical before and
 * after and equals the copy's. */
function snapshotPgliteSource(source: RecoveryLocator, out: string): { copy: string; identity: PathIdentity & { tree_sha256: string } } {
  const path = source.path!;
  if (!existsSync(join(path, 'PG_VERSION'))) refuse('pglite_datastore_missing', 'PGLite source does not exist (no PG_VERSION).');
  if (peekLock(path).held) refuse('source_in_use', 'A live process holds the PGLite source; quiesce it first.');
  const before = treeDigest(path, hashFile);
  const copy = join(out, 'source-copy');
  try {
    cpSync(path, copy, { recursive: true, errorOnExist: true, force: false, preserveTimestamps: true });
    chmodSync(copy, 0o700);
    const after = treeDigest(path, hashFile), copied = treeDigest(copy, hashFile);
    if (before !== after || before !== copied) refuse('source_changed_during_copy', 'The PGLite source changed while it was copied (not quiescent).');
  } catch (error) { rmSync(copy, { recursive: true, force: true }); throw error; }
  return { copy, identity: { ...pathIdentity(path), tree_sha256: before } };
}
async function openSource(o: RecoveryDriverOptions, out: string) {
  if (o.engine === 'postgres') { const opened = await openEngine(o.source); return { ...opened, cleanup: () => {}, sourceIdentity: { live: opened.live } }; }
  const snap = snapshotPgliteSource(o.source, out);
  const cleanup = () => rmSync(snap.copy, { recursive: true, force: true });
  try {
    const opened = await openEngine(o.source, snap.copy);
    return { ...opened, cleanup, sourceIdentity: { path_identity: snap.identity, live: opened.live } };
  } catch (error) { cleanup(); throw error; }  // never leave a source copy behind
}

// ---------------------------------------------------------------------------
// Subcommands

export interface RecoveryDriverOptions {
  subcommand: RecoverySubcommand;
  engine: RecoveryEngine;
  source: RecoveryLocator;
  target: RecoveryLocator;
  values: Record<string, string>;
  flags: Set<string>;
  driver: DriverIdentity;
}
type Run = (o: RecoveryDriverOptions, receipt: RecoveryReceipt, out: string) => Promise<void>;

const identify: Run = async (o, receipt, out) => {
  const { engine, sourceIdentity, cleanup } = await openSource(o, out);
  try {
    receipt.source = { ...receipt.source, ...sourceIdentity };
    const catalog = await engine.transactionDirect(async tx => {
      await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
      return captureNativeRecoveryCatalog(tx);
    });
    receipt.result = { brain_id: catalog.brainId, schema: catalog.schema, schema_sha256: recoveryCatalogFingerprint(catalog),
      relations: catalog.relations.length, snapshot: catalog.snapshot };
    receipt.status = 'identified';
  } finally { await engine.disconnect(); cleanup(); }
};

const capture: Run = async (o, receipt, out) => {
  const v = o.values;
  const expected: RecoveryIdentity = { format: NATIVE_RECOVERY_FORMAT, schema: NATIVE_RECOVERY_SCHEMA, engine: o.engine,
    brainId: v['expected-brain-id'], producerSource: v['producer-source'], producerArtifactSha256: v['producer-artifact-sha256'],
    schemaSha256: v['expected-schema-sha256'] };
  try { assertRecoveryIdentity(expected, expected); }
  catch { refuse('expected_identity_invalid', 'Pin --expected-brain-id, --expected-schema-sha256 (from identify), --producer-source and --producer-artifact-sha256.'); }
  const { engine, sourceIdentity, cleanup } = await openSource(o, out);
  try {
    receipt.source = { ...receipt.source, ...sourceIdentity };
    const staging = privateDir(out, 'capture');
    let nativeDump: Record<string, unknown>, roles: Record<string, unknown> | null = null, tools: Record<string, string> = {};
    let result: Awaited<ReturnType<typeof createNativeRecoveryCapture>>;
    if (o.engine === 'postgres') {
      // One resolved address, the one the engine reached; the snapshot id binds pg_dump to this capture's server.
      const hostaddr = await pinnedAddress(o.source.pg!);
      const pg = { conn: o.source.pg!, hostaddr };
      receipt.source = { ...receipt.source, tool_hostaddr: hostaddr };
      tools = { pg_dump: await toolVersion('pg_dump', out), pg_dumpall: await toolVersion('pg_dumpall', out) };
      const dumpFile = join(out, 'native.dump');
      result = await createNativeRecoveryCapture(engine, { directory: staging, expected,
        bindNativeDump: async (snapshot): Promise<NativeDumpReceipt> => {
          await runTool('pg_dump', ['--format=custom', '--no-password', `--snapshot=${snapshot}`, '--file', dumpFile], pg, out);
          chmodSync(dumpFile, 0o600);
          return { format: 'pg_dump-custom', snapshot, ...hashFile(dumpFile) };
        } });
      nativeDump = { format: 'pg_dump-custom', snapshot: result.nativeDump!.snapshot, ...fileEntry(out, dumpFile) };
      const rolesFile = join(out, 'roles.sql');
      writeFileSync(rolesFile, await runTool('pg_dumpall', ['--roles-only', '--no-role-passwords', '--no-password'], pg, out), { mode: 0o600, flag: 'wx' });
      // pg_dumpall cannot join an exported snapshot. Roles/memberships inside the
      // snapshot are in the catalog, and restore-verify compares them exactly.
      roles = { ...fileEntry(out, rolesFile), snapshot_bound: false };
      receipt.unproven_boundaries.push('roles-dump-not-snapshot-bound');
    } else {
      result = await createNativeRecoveryCapture(engine, { directory: staging, expected });
      // The copy is private to this process: nothing writes between the capture
      // transaction and its CHECKPOINTed physical image.
      const dump = await createNativePgliteDump(engine, join(out, 'native-pglite.tar'));
      nativeDump = { format: 'pglite-dumpDataDir', snapshot: null, ...fileEntry(out, dump.file), of: 'quiescent-source-copy' };
    }
    receipt.capture = { expected, archive: fileEntry(out, result.archive), native_dump: nativeDump, roles, tools,
      archive_manifest: { schema: result.manifest.schema, brain_id: result.manifest.brain_id, entries: result.manifest.entries.length } };
    receipt.result = { servingFenced: result.servingFenced };
    receipt.status = 'captured';
  } finally { await engine.disconnect(); cleanup(); }
};

async function pgRestoreFresh(o: RecoveryDriverOptions, captureDir: string, cap: Record<string, any>, out: string, sourceLive?: LiveIdentity) {
  const hostaddr = await pinnedAddress(o.target.pg!);
  const pg = { conn: o.target.pg!, hostaddr };
  const probe = await openEngine(o.target);
  let live: LiveIdentity;
  try {
    live = probe.live;
    assertLiveFence(sourceLive, live, 'fresh-logical');
    const [{ relations }] = await probe.engine.executeRaw<{ relations: string }>(`SELECT pg_catalog.count(*)::text AS relations FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace WHERE n.nspname OPERATOR(pg_catalog.=) 'public'`);
    if (relations !== '0') refuse('target_not_fresh', 'The fenced target database is not empty.');
    await assertPublicConnectRevoked(probe.engine);
  } finally { await probe.engine.disconnect(); }
  // Every writing tool session starts with the identity guard and runs as ONE
  // transaction (psql -1): if the pinned address reaches any other database,
  // the guard raises before a single statement applies.
  const guard = identityGuardSql(live);
  const existing = new Set((await runTool('psql', ['-X', '-At', '--no-password', '-c', 'SELECT rolname FROM pg_catalog.pg_roles'], pg, out)).trim().split('\n'));
  const rolesFile = join(out, 'roles-applied.sql');
  writeFileSync(rolesFile, guard + filterExistingRoles(readFileSync(boundFile(captureDir, cap.roles), 'utf8'), existing), { mode: 0o600, flag: 'wx' });
  await runTool('psql', ['-X', '-1', '-v', 'ON_ERROR_STOP=1', '-q', '--no-password', '-f', rolesFile], pg, out);
  // Existing native restore, streamed through a guarded session: pg_restore
  // renders the dump (data before post-data triggers, as a direct restore),
  // psql applies it in one transaction after the guard.
  const script = join(out, 'restore.sql');
  writeFileSync(script, guard, { mode: 0o600, flag: 'wx' });
  const rendered = join(out, 'restore-rendered.sql');
  await runTool('pg_restore', ['--exit-on-error', '--no-password', '--file', rendered, boundFile(captureDir, cap.native_dump)], null, out);
  writeFileSync(script, readFileSync(rendered), { flag: 'a' }); rmSync(rendered);
  await runTool('psql', ['-X', '-1', '-v', 'ON_ERROR_STOP=1', '-q', '--no-password', '-f', script], pg, out);
  return { tool_hostaddr: hostaddr, identity_guard: 'in-session, single transaction', roles_applied: { ...fileEntry(out, rolesFile), mutates_target_cluster_roles: true },
    restore_script: fileEntry(out, script), tools: { psql: await toolVersion('psql', out), pg_restore: await toolVersion('pg_restore', out) } };
}

function captureSourceLive(cap: RecoveryReceipt): LiveIdentity | undefined {
  return (cap.source as { live?: LiveIdentity } | null)?.live;
}
/** Every step that touches the target re-proves the fence and that the target
 * is the database that was verified. */
async function fencedTarget(o: RecoveryDriverOptions, cap: Prior, mode: FenceMode, verified: RecoveryReceipt | null, clone?: PhysicalCloneExpectation) {
  const opened = await openEngine(o.target);
  try {
    if (o.engine === 'postgres') {
      assertLiveFence(captureSourceLive(cap.receipt), opened.live, mode, clone);
      await assertPublicConnectRevoked(opened.engine);
      const was = (verified?.target as { live?: LiveIdentity } | null)?.live;
      if (verified && (!was || was.system_identifier !== opened.live.system_identifier || was.database_oid !== opened.live.database_oid
        || was.database !== opened.live.database || was.cluster_name !== opened.live.cluster_name)) {
        refuse('target_identity_changed', 'The fenced target is not the database that was verified.');
      }
    } else {
      const now = pathIdentity(o.target.path!);
      const sourceId = (cap.receipt.source as { path_identity?: PathIdentity } | null)?.path_identity;
      if (!now.dev_ino || (sourceId?.dev_ino && sourceId.dev_ino === now.dev_ino)) refuse('target_is_source', 'The fenced target is the source datastore.');
      const was = (verified?.target as { path_identity?: PathIdentity } | null)?.path_identity;
      if (verified && was?.dev_ino !== now.dev_ino) refuse('target_identity_changed', 'The fenced target is not the datastore that was verified.');
    }
    return opened;
  } catch (error) { await opened.engine.disconnect(); throw error; }
}
const targetRecord = (o: RecoveryDriverOptions, live: LiveIdentity) =>
  o.engine === 'pglite' ? { live, path_identity: pathIdentity(o.target.path!) } : { live };

const restoreVerify: Run = async (o, receipt, out) => {
  const policy = o.values.sequences as SequencePolicy;
  const state = o.values['target-state'];
  const physical = o.flags.has('physical-clone');
  if (physical && (state !== 'pre-restored' || o.engine !== 'postgres')) refuse('physical_clone_invalid', '--physical-clone applies only to a PostgreSQL --target-state pre-restored target.');
  if (physical !== !!o.values['expect-cluster-name']) refuse('physical_clone_invalid', '--physical-clone and --expect-cluster-name go together.');
  const mode: FenceMode = state === 'fresh' ? 'fresh-logical' : physical ? 'physical-clone' : 'pre-restored';
  const cap = loadPrior(o.values.capture, 'capture', 'captured', o.values['capture-sha256'], o.driver);
  const clone = physical ? { clusterName: o.values['expect-cluster-name'], fenceMarker: cap.sha256 } : undefined;
  assertSameLineage(o, cap.receipt);
  receipt.prior = { dir: cap.dir, subcommand: 'capture', receipt_sha256: cap.sha256 };
  receipt.capture = { ...cap.receipt.capture, receipt_sha256: cap.sha256 };
  receipt.fence = { ...receipt.fence, mode, ...(clone ? { physical_clone: clone } : {}) };
  const c = cap.receipt.capture as Record<string, any>;
  const sourceEvidence = readNativeRecoveryEvidence(boundFile(cap.dir, c.archive), privateDir(out, 'source-evidence'));
  let restore: Record<string, unknown> = { performed_by: state === 'fresh' ? 'driver' : 'external' };
  if (state === 'fresh' && o.engine === 'pglite') {
    restoreNativePgliteDump(boundFile(cap.dir, c.native_dump), { size: c.native_dump.size, sha256: c.native_dump.sha256 }, o.target.path!);
    restore = { ...restore, method: 'pglite-physical-image' };
  } else if (state === 'fresh') {
    restore = { ...restore, method: 'pg_restore-single-transaction', ...(await pgRestoreFresh(o, cap.dir, c, out, captureSourceLive(cap.receipt))) };
  }
  const { engine, live } = await fencedTarget(o, cap, mode, null, clone);
  try {
    receipt.target = { ...receipt.target, ...targetRecord(o, live) };
    const target = await captureEvidence(engine, c.expected as RecoveryIdentity, out, 'target');
    const raw = compareNativeRecoveryEvidence(sourceEvidence, target.evidence);
    const { comparison, sequenceDeltas } = applySequencePolicy(sourceEvidence, target.evidence, raw, policy);
    receipt.result = { target_state: state, restore, comparison: { ...comparison }, raw_mismatches: raw.mismatches,
      sequence_deltas: sequenceDeltas, target_capture: target.archive };
    receipt.status = comparison.equal ? 'verified' : 'refused';
    if (!comparison.equal) receipt.refusal = { code: 'restore_not_exact', message: 'Restored target differs from the native capture.', details: comparison.mismatches };
  } finally { await engine.disconnect(); }
};

function assertSameLineage(o: RecoveryDriverOptions, prior: RecoveryReceipt): void {
  const s = prior.source as { key?: string } | null, t = prior.target as { key?: string } | null;
  if (s?.key !== o.source.key || prior.capture === null) refuse('source_lineage_mismatch', '--source differs from the bound capture source.');
  if (prior.subcommand !== 'capture' && t?.key !== o.target.key) refuse('target_lineage_mismatch', '--fenced-target differs from the verified target.');
}
/** overlay-auth and reconcile re-authenticate the whole chain back to capture. */
function verifiedChain(o: RecoveryDriverOptions, verifyDir: unknown, verifySha: unknown) {
  const verified = loadPrior(verifyDir, 'restore-verify', 'verified', verifySha, o.driver);
  const cap = loadPrior(verified.receipt.prior?.dir, 'capture', 'captured', verified.receipt.prior?.receipt_sha256, o.driver);
  assertSameLineage(o, verified.receipt); assertSameLineage(o, cap.receipt);
  const fence = verified.receipt.fence as { mode?: FenceMode; physical_clone?: PhysicalCloneExpectation } | null;
  const mode = (fence?.mode ?? 'pre-restored') as FenceMode;
  if (mode === 'physical-clone' && fence?.physical_clone?.fenceMarker !== cap.sha256) refuse('physical_clone_unproven', 'The verified clone expectation does not bind this capture.');
  return { verified, cap, mode, clone: mode === 'physical-clone' ? fence!.physical_clone : undefined };
}

const overlayAuth: Run = async (o, receipt, out) => {
  const { verified, cap, mode, clone } = verifiedChain(o, o.values.prior, o.values['prior-sha256']);
  receipt.prior = { dir: verified.dir, subcommand: 'restore-verify', receipt_sha256: verified.sha256 };
  receipt.capture = verified.receipt.capture; receipt.sequence_policy = verified.receipt.sequence_policy;
  receipt.fence = { ...receipt.fence, mode };
  const overlayBytes = readFileSync(o.values.overlay);
  let overlayInput: unknown;
  try { overlayInput = JSON.parse(overlayBytes.toString('utf8')); } catch { refuse('overlay_invalid', 'Overlay is not JSON.'); }
  const overlay = parseCurrentAuthOverlay(overlayInput);
  const expected = (cap.receipt.capture as { expected: RecoveryIdentity }).expected;
  const baseline = readNativeRecoveryEvidence(boundFile(verified.dir, (verified.receipt.result as any).target_capture), privateDir(out, 'verified-evidence'));
  const { engine, live } = await fencedTarget(o, cap, mode, verified.receipt, clone);
  try {
    receipt.target = { ...receipt.target, ...targetRecord(o, live) };
    const before = await captureEvidence(engine, expected, out, 'before');
    try { assertOverlayOnlyDelta(compareNativeRecoveryEvidence(baseline, before.evidence)); }
    catch (error) { refuse('target_drifted_since_verification', 'The fenced target changed outside auth/config tables since restore-verify.', (error as { details?: unknown }).details); }
    // Identity is re-proven inside the overlay's own transaction.
    const applied = await applyCurrentAuthOverlay(engine, overlay, { guard: o.engine === 'postgres'
      ? async tx => { await tx.executeRaw(identityGuardSql(live)); } : undefined });
    const after = await captureEvidence(engine, expected, out, 'after');
    const delta = compareNativeRecoveryEvidence(baseline, after.evidence);
    assertOverlayOnlyDelta(delta);
    receipt.result = { overlay: { sha256: sha256(overlayBytes), epoch: overlay.epoch, captured_at: overlay.capturedAt }, applied,
      overlay_delta: { ...delta }, reapplied_noop: compareNativeRecoveryEvidence(before.evidence, after.evidence).equal,
      before_capture: before.archive, after_capture: after.archive };
    receipt.status = 'applied';
  } finally { await engine.disconnect(); }
};

const reconcile: Run = async (o, receipt, out) => {
  const overlaid = loadPrior(o.values.prior, 'overlay-auth', 'applied', o.values['prior-sha256'], o.driver);
  const { verified, cap, mode, clone } = verifiedChain(o, overlaid.receipt.prior?.dir, overlaid.receipt.prior?.receipt_sha256);
  assertSameLineage(o, overlaid.receipt);
  receipt.prior = { dir: overlaid.dir, subcommand: 'overlay-auth', receipt_sha256: overlaid.sha256 };
  receipt.capture = overlaid.receipt.capture; receipt.sequence_policy = verified.receipt.sequence_policy;
  receipt.fence = { ...receipt.fence, mode };
  const survivingBytes = readFileSync(o.values.surviving);
  let surviving: SurvivingRecoveryEvidence;
  try { surviving = JSON.parse(survivingBytes.toString('utf8')); } catch { refuse('surviving_invalid', 'Surviving evidence is not JSON.'); }
  const maxWait = Number(o.values['max-wait-seconds'] ?? '30');
  if (!Number.isSafeInteger(maxWait) || maxWait < 1 || maxWait > 86_400) refuse('max_wait_invalid', '--max-wait-seconds must be 1..86400.');
  const expected = (cap.receipt.capture as { expected: RecoveryIdentity }).expected;
  const overlayResult = overlaid.receipt.result as Record<string, any>;
  const baseline = readNativeRecoveryEvidence(boundFile(overlaid.dir, overlayResult.after_capture), privateDir(out, 'overlaid-evidence'));
  const { engine, live } = await fencedTarget(o, cap, mode, verified.receipt, clone);
  try {
    receipt.target = { ...receipt.target, ...targetRecord(o, live) };
    const current = await captureEvidence(engine, expected, out, 'current');
    const drift = compareNativeRecoveryEvidence(baseline, current.evidence);
    if (!drift.equal) refuse('target_drifted_since_overlay', 'The fenced target changed since overlay-auth.', drift.mismatches);
    const initial = reconcileRecoveredJournal(current.evidence, surviving);
    const restore = (verified.receipt.result as { comparison: NativeRecoveryComparison }).comparison;
    const decide = (reconciliation: typeof initial) => nativeRecoveryDecision({ restore, reconciliation,
      overlay: { epoch: overlayResult.overlay.epoch }, overlayDelta: overlayResult.overlay_delta as NativeRecoveryComparison });
    const surv = { sha256: sha256(survivingBytes), acknowledged: surviving.acknowledged.length, row_images: surviving.rowImages.length };
    if (initial.status !== 'reconciled') {
      receipt.result = { surviving: surv, reconciliation: initial, consumer: null, decision: decide(initial), current_capture: current.archive };
      receipt.refusal = { code: 'journal_unreconciled', message: 'Surviving acknowledged evidence does not reconcile; pending work was not run.', details: initial.refusals };
      return;
    }
    // The gate covers the consumer's ENTIRE claim domain (every non-terminal
    // request), which must equal the reconciled pending set; the consumer is
    // then confined to exactly these ids (claimOnly).
    const ids = initial.pending.map(p => p.id);
    const pendingRows = await engine.executeRaw<{ id: string; operation: string; worktree: string | null; local_path: string | null }>(
      `SELECT r.id::text AS id, r.operation, r.worktree_id::text AS worktree, s.local_path FROM public.persistence_requests r
        LEFT JOIN public.sources s ON s.id=r.source_id WHERE r.state NOT IN ('committed','conflict','failed','cancelled')`);
    const gated = new Set(pendingRows.map(r => r.id));
    if (gated.size !== ids.length || ids.some(id => !gated.has(id))) {
      refuse('pending_set_mismatch', 'The non-terminal requests differ from the reconciled pending set.', { reconciled: ids, claimable: [...gated] });
    }
    const unsafe = pendingRows.filter(r => r.worktree !== null || r.local_path !== null || !TARGET_ONLY_OPERATIONS.includes(r.operation));
    if (unsafe.length) {
      receipt.result = { surviving: surv, reconciliation: initial, consumer: null, decision: decide(initial), current_capture: current.archive };
      receipt.refusal = { code: 'pending_not_target_only', message: 'A pending request could reach beyond the fenced target; nothing was run.',
        details: unsafe.map(r => ({ id: r.id, operation: r.operation, worktree: r.worktree !== null, local_path: r.local_path !== null })) };
      return;
    }
    const consumer = await completePending(engine, o, maxWait, ids);
    const final = await captureEvidence(engine, expected, out, 'final');
    const after = reconcileRecoveredJournal(final.evidence, surviving);
    const problems: string[] = [...after.refusals.map(r => 'refusal:' + r.code), ...after.pending.map(p => 'still_pending:' + p.id)];
    if (evidenceRowImages(final.evidence, 'public', 'persistence_requests').length !== evidenceRowImages(current.evidence, 'public', 'persistence_requests').length) problems.push('request_rows_changed');
    const rows = ids.length ? await engine.executeRaw<{ id: string; request_id: string; sequence: string; state: string; blocked_reason: string | null; error_code: string | null }>(
      `SELECT id::text,request_id::text,sequence::text,state,blocked_reason,error_code FROM public.persistence_requests WHERE id = ANY($1::uuid[])`, [ids]) : [];
    const completed = initial.pending.map(p => {
      const row = rows.find(r => r.id === p.id);
      if (!row || row.request_id !== p.requestId || row.sequence !== p.sequence) problems.push('identity_changed:' + p.id);
      return { id: p.id, request_id: p.requestId, sequence: p.sequence, decision: p.decision, before: p.state, after: row?.state ?? null,
        blocked_reason: row?.blocked_reason ?? null, error_code: row?.error_code ?? null };
    });
    const decision = decide(initial);
    receipt.result = { surviving: surv, reconciliation: initial, consumer: { ...consumer, completed },
      completion_delta: compareNativeRecoveryEvidence(current.evidence, final.evidence).changedTables, final_reconciliation: after,
      decision, current_capture: current.archive, final_capture: final.archive };
    if (problems.length || decision.status !== 'verified_fenced') {
      receipt.refusal = { code: problems.length ? 'pending_incomplete' : 'decision_refused', message: 'Recovery did not reach a verified fenced state.',
        details: problems.length ? problems : decision.reasons };
      return;
    }
    receipt.status = 'reconciled';
  } finally { await engine.disconnect(); }
};
/** Existing native consumer in publication-only mode (no root registration,
 * effects, topology, compaction or projection workers), under a fresh host
 * identity that owns no worktree, inside a hermetic process environment
 * (empty private HOME/GBRAIN_HOME, no credentials, no routing variables): the
 * only reachable database is the injected fenced target. */
async function completePending(engine: BrainEngine, o: RecoveryDriverOptions, maxWaitSeconds: number, claimOnly: readonly string[]) {
  const hostId = randomUUID(), errors: string[] = [];
  const config = { engine: o.engine, ...(o.engine === 'pglite' ? { database_path: o.target.path } : { database_url: o.target.url }) } as GBrainConfig;
  const saved = { ...process.env }, home = mkdtempSync(join(tmpdir(), 'gbrain-recovery-hermetic-'));
  for (const key of Object.keys(process.env)) if (!['PATH', 'LANG', 'TZ', 'TMPDIR'].includes(key)) delete process.env[key];
  Object.assign(process.env, { HOME: home, GBRAIN_HOME: home });
  const started = Date.now();
  let open = '';
  try {
    if (loadConfigFileOnly() !== null || routingEnvironment().length) refuse('hermetic_context_failed', 'A brain configuration remained resolvable.');
    const consumer = new PersistenceConsumer(engine, config, preparePersistenceMutation, { hostId, concurrency: 1, pollMs: 100,
      publicationOnly: true, claimOnly, onError: error => { errors.push(String((error as { code?: unknown })?.code ?? 'error')); } });
    consumer.start();
    try {
      while (Date.now() - started < maxWaitSeconds * 1000) {
        await new Promise(done => setTimeout(done, 250));
        [{ open }] = await engine.executeRaw<{ open: string }>(
          `SELECT count(*)::text AS open FROM public.persistence_requests WHERE state NOT IN ('committed','conflict','failed','cancelled')`);
        if (open === '0') break;
      }
    } finally { await consumer.stop(); }  // mandatory barrier before the engine closes
  } finally {
    for (const key of Object.keys(process.env)) if (!(key in saved)) delete process.env[key];
    Object.assign(process.env, saved);
    rmSync(home, { recursive: true, force: true });
  }
  return { host_id: hostId, mode: 'publication-only', claim_only: [...claimOnly], hermetic_environment: true, waited_ms: Date.now() - started, open_after: open, errors };
}

const RUNS: Record<RecoverySubcommand, Run> = { identify, capture, 'restore-verify': restoreVerify, 'overlay-auth': overlayAuth, reconcile };

/** Execute one validated subcommand into an already-created evidence dir. */
export async function runRecoveryDriver(o: RecoveryDriverOptions, receipt: RecoveryReceipt, out: string, configured: ConfiguredBrain): Promise<void> {
  receipt.fence = { configured_brain: { home: configured.home, database_path: configured.databasePath,
    database_url_configured: configured.databaseUrlConfigured }, routing_environment: routingEnvironment() };
  try {
    await RUNS[o.subcommand](o, receipt, out);
  } catch (error) {
    receipt.status = 'refused';
    receipt.refusal = error instanceof RecoveryDriverRefusal ? { code: error.code, message: error.message, details: error.details }
      : error instanceof NativeRecoveryUnqualified ? { code: 'recovery_unqualified', message: error.message, details: (error as { details?: unknown }).details }
      : { code: 'error', message: String((error as Error)?.message ?? error).slice(0, 2000) };
  }
  if (receipt.status === 'refused' && !receipt.refusal) receipt.refusal = { code: 'refused', message: 'Refused.' };
}
export { assertFencedTarget };

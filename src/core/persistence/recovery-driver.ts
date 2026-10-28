/**
 * Artifact-bound G5 recovery operator driver (`gbrain recovery ...`).
 *
 * Composes the existing fenced recovery library (recovery-export/-restore)
 * into operator steps that each write one JSON receipt into a NEW private
 * evidence directory: identify -> capture -> restore-verify -> overlay-auth
 * -> reconcile. Each later step names the earlier step's directory and binds
 * that receipt's sha256, so the chain is checkable after the fact.
 *
 * Invariants (every subcommand):
 * - explicit --engine, --source, --fenced-target and the not-production
 *   acknowledgement; a target equal to / overlapping the source, inside the
 *   operator's GBRAIN_HOME, or equal to the configured DATABASE_URL refuses;
 * - the executing binary is hashed (process.execPath) and bound to a source
 *   identity (compiled toolchain MANIFEST.json or a git checkout); unknown
 *   driver identity refuses;
 * - servingFenced: true, servingActivated: false, production_gates_passed: [].
 *   The driver never changes routing, resubmits a request or mints a request
 *   identity. Unknown is never pass: any thrown error is a non-zero receipt.
 */
import { spawn, spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { chmodSync, closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, realpathSync, writeFileSync, writeSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, relative, resolve } from 'node:path';
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { configDir } from '../config.ts';
import { createOperatorEngine } from '../engine-factory.ts';
import { hashFile } from '../backup/archive.ts';
import { redactPgUrl } from '../url-redact.ts';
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
  type NativeRecoveryComparison, type NativeRecoveryEvidence, type SequencePolicy, type SurvivingRecoveryEvidence,
} from './recovery-restore.ts';

export const RECOVERY_RECEIPT_FORMAT = 'gbrain-recovery-driver-receipt-v1' as const;
export const RECOVERY_SUBCOMMANDS = Object.freeze(['identify', 'capture', 'restore-verify', 'overlay-auth', 'reconcile'] as const);
export type RecoverySubcommand = typeof RECOVERY_SUBCOMMANDS[number];
export const NOT_PRODUCTION_ACK = '--i-understand-this-is-not-production';

export class RecoveryDriverRefusal extends Error {
  constructor(readonly code: string, message: string, readonly details?: unknown) { super(message); this.name = 'RecoveryDriverRefusal'; }
}
function refuse(code: string, message: string, details?: unknown): never { throw new RecoveryDriverRefusal(code, message, details); }

// ---------------------------------------------------------------------------
// Locators and fencing

export interface RecoveryLocator { engine: RecoveryEngine; key: string; display: string; path?: string; url?: string }
export function parseRecoveryLocator(engine: RecoveryEngine, raw: unknown, role: 'source' | 'target'): RecoveryLocator {
  if (typeof raw !== 'string' || !raw) refuse('locator_required', `--${role === 'source' ? 'source' : 'fenced-target'} is required.`);
  if (engine === 'pglite') {
    if (!isAbsolute(raw) || /^[a-z]+:\/\//i.test(raw)) refuse('locator_invalid', `PGLite ${role} must be an absolute directory path.`);
    const path = canonicalPath(raw);
    return { engine, key: 'pglite:' + path, display: path, path };
  }
  let url: URL;
  try { url = new URL(raw); } catch { refuse('locator_invalid', `PostgreSQL ${role} must be a postgres:// connection string.`); }
  if (url.protocol !== 'postgres:' && url.protocol !== 'postgresql:') refuse('locator_invalid', `PostgreSQL ${role} must be a postgres:// connection string.`);
  const database = decodeURIComponent(url.pathname.replace(/^\//, ''));
  if (!url.hostname || !database) refuse('locator_invalid', `PostgreSQL ${role} must name a host and a database.`);
  return { engine, key: `postgres://${url.hostname.toLowerCase()}:${url.port || '5432'}/${database}`, display: redactPgUrl(raw), url: raw };
}
/** Resolve symlinks of the longest existing prefix, so a not-yet-created
 * target cannot alias the source through a symlinked parent. */
function canonicalPath(path: string): string {
  const absolute = resolve(path);
  let existing = absolute, rest: string[] = [];
  while (!existsSync(existing) && dirname(existing) !== existing) { rest.unshift(basename(existing)); existing = dirname(existing); }
  return join(realpathSync(existing), ...rest);
}
const within = (child: string, parent: string) => { const r = relative(parent, child); return r === '' || (!r.startsWith('..') && !isAbsolute(r)); };

/** Lexical fence. Live server identity is checked separately once connected. */
export function assertFencedTarget(source: RecoveryLocator, target: RecoveryLocator, env: NodeJS.ProcessEnv = process.env): void {
  if (source.engine !== target.engine) refuse('engine_mismatch', 'Source and fenced target must use the same engine.');
  if (source.key === target.key) refuse('target_is_source', 'The fenced target is the source.');
  if (target.engine === 'pglite') {
    if (within(target.path!, source.path!) || within(source.path!, target.path!)) refuse('target_overlaps_source', 'The fenced target overlaps the source directory.');
    let home: string;
    try { home = canonicalPath(configDir()); } catch (error) { refuse('gbrain_home_invalid', String((error as Error).message)); }
    if (within(target.path!, home) || within(home, target.path!)) refuse('target_in_gbrain_home', 'The fenced target is inside (or contains) the operator GBRAIN_HOME.');
  }
  for (const name of ['DATABASE_URL', 'GBRAIN_DATABASE_URL']) {
    const value = env[name];
    if (!value) continue;
    if (target.engine === 'postgres') {
      let configured: RecoveryLocator | null = null;
      try { configured = parseRecoveryLocator('postgres', value, 'target'); } catch { /* unparseable: still refuse below */ }
      if (!configured || configured.key === target.key) refuse('target_is_configured_brain', `The fenced target matches ${name}.`);
    }
  }
}

// ---------------------------------------------------------------------------
// Executing driver identity

export interface DriverIdentity {
  executable: string; executable_sha256: string; executable_size: number;
  basis: 'toolchain-manifest' | 'git-checkout';
  /** bun-compiled: the executable IS the artifact. bun-source-archive: the
   * executable is the bun runtime running an exact staged source archive. */
  runtime: 'bun-compiled' | 'bun-source-archive' | 'bun-git-checkout';
  source_commit: string; source_tree: string | null; source_tree_clean: boolean | null;
  source_archive_sha256: string | null; manifest: { path: string; sha256: string } | null;
}
export function driverIdentity(manifestPath?: string): DriverIdentity {
  const executable = process.execPath;
  const exe = hashFile(executable);
  const base = { executable, executable_sha256: exe.sha256, executable_size: exe.size };
  if (manifestPath) {
    if (!isAbsolute(manifestPath)) refuse('driver_manifest_invalid', '--driver-manifest must be an absolute path.');
    const bytes = readFileSync(manifestPath);
    let manifest: { build?: Record<string, unknown>; gbrain?: Record<string, unknown> };
    try { manifest = JSON.parse(bytes.toString('utf8')); } catch { refuse('driver_manifest_invalid', 'Driver manifest is not JSON.'); }
    const build = manifest?.build, gbrain = manifest?.gbrain;
    if (!build || (build.runtime !== 'bun-compiled' && build.runtime !== 'bun-source-archive') || typeof gbrain?.source_commit !== 'string' || !/^[a-f0-9]{40}$/.test(gbrain.source_commit)
      || typeof gbrain.source_archive_sha256 !== 'string' || !/^[a-f0-9]{64}$/.test(gbrain.source_archive_sha256)) {
      refuse('driver_manifest_invalid', 'Driver manifest lacks compiled build provenance.');
    }
    if (build.artifact_sha256 !== exe.sha256) refuse('driver_artifact_mismatch', 'The executing binary is not the manifest artifact.');
    return { ...base, basis: 'toolchain-manifest', runtime: build.runtime as 'bun-compiled' | 'bun-source-archive',
      source_commit: gbrain.source_commit, source_tree: null, source_tree_clean: null,
      source_archive_sha256: gbrain.source_archive_sha256, manifest: { path: manifestPath, sha256: sha256(bytes) } };
  }
  const root = resolve(import.meta.dir, '..', '..', '..');
  const git = (args: string[]) => existsSync(root) ? spawnSync('git', ['-C', root, ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }) : null;
  const head = git(['rev-parse', 'HEAD', 'HEAD^{tree}']);
  const status = git(['status', '--porcelain']);
  const [commit, tree] = head?.status === 0 ? head.stdout.trim().split('\n') : [];
  if (!commit || !/^[a-f0-9]{40}$/.test(commit) || !tree || !/^[a-f0-9]{40}$/.test(tree) || status?.status !== 0) {
    refuse('driver_identity_unknown', 'Executing driver source identity is unknown; pass --driver-manifest <toolchain MANIFEST.json>.');
  }
  return { ...base, basis: 'git-checkout', runtime: 'bun-git-checkout', source_commit: commit, source_tree: tree, source_tree_clean: status!.stdout.trim() === '',
    source_archive_sha256: null, manifest: null };
}

// ---------------------------------------------------------------------------
// Receipts and evidence directories

export interface RecoveryReceipt {
  format: typeof RECOVERY_RECEIPT_FORMAT;
  subcommand: RecoverySubcommand | 'unknown';
  status: string;
  generated_at: string;
  driver: DriverIdentity | null;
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
  unproven_boundaries: readonly string[];
}
export function emptyReceipt(subcommand: RecoveryReceipt['subcommand']): RecoveryReceipt {
  return { format: RECOVERY_RECEIPT_FORMAT, subcommand, status: 'refused', generated_at: new Date().toISOString(), driver: null,
    source: null, target: null, capture: null, prior: null, sequence_policy: null, result: null, refusal: null,
    servingFenced: true, servingActivated: false, production_gates_passed: [], unproven_boundaries: G5_UNPROVEN_BOUNDARIES };
}
function createEvidenceDir(path: unknown): string {
  if (typeof path !== 'string' || !isAbsolute(path)) refuse('out_invalid', '--out must be a new absolute directory path.');
  if (existsSync(path)) refuse('out_exists', '--out must not exist; evidence is never overwritten.');
  if (!existsSync(dirname(path))) refuse('out_parent_missing', 'The parent of --out must exist.');
  mkdirSync(path, { mode: 0o700 }); chmodSync(path, 0o700);
  return realpathSync(path);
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
function loadPrior(dir: unknown, subcommand: RecoverySubcommand, status: string, expectedSha?: string): Prior {
  if (typeof dir !== 'string' || !isAbsolute(dir)) refuse('prior_invalid', `A ${subcommand} evidence directory (absolute) is required.`);
  const root = realpathSync(dir);
  const bytes = readFileSync(join(root, 'receipt.json'));
  const receipt = JSON.parse(bytes.toString('utf8')) as RecoveryReceipt;
  const digest = sha256(bytes);
  if (expectedSha && digest !== expectedSha) refuse('prior_receipt_changed', `The ${subcommand} receipt changed after it was bound.`);
  if (receipt?.format !== RECOVERY_RECEIPT_FORMAT || receipt.subcommand !== subcommand || receipt.status !== status
    || receipt.servingActivated !== false) refuse('prior_not_accepted', `The prior evidence is not an accepted ${subcommand} receipt.`);
  return { dir: root, receipt, sha256: digest };
}
function boundFile(dir: string, entry: unknown): string {
  const e = entry as { file?: unknown; sha256?: unknown; size?: unknown };
  if (!e || typeof e.file !== 'string' || e.file.includes('..') || isAbsolute(e.file)) refuse('evidence_invalid', 'Malformed evidence file binding.');
  const file = join(dir, e.file), actual = hashFile(file);
  if (actual.sha256 !== e.sha256 || actual.size !== e.size) refuse('evidence_changed', `Evidence file changed after its receipt: ${e.file}`);
  return file;
}
const fileEntry = (dir: string, file: string) => ({ file: relative(dir, file), ...hashFile(file) });

// ---------------------------------------------------------------------------
// Engines, live identity and native tools

async function openEngine(locator: RecoveryLocator, mustExist: boolean): Promise<BrainEngine> {
  if (locator.engine === 'pglite' && mustExist && !existsSync(join(locator.path!, 'PG_VERSION'))) {
    refuse('pglite_datastore_missing', 'PGLite datastore does not exist (no PG_VERSION); refusing to create one.');
  }
  const config = locator.engine === 'pglite' ? { engine: 'pglite' as const, database_path: locator.path }
    : { engine: 'postgres' as const, database_url: locator.url };
  const engine = await createOperatorEngine(config);
  await engine.connect(config);  // no initSchema, migration, worker or provider
  return engine;
}
export interface LiveIdentity { system_identifier: string | null; database: string; server_addr: string | null; server_port: string | null; server_version: string }
async function liveIdentity(engine: BrainEngine): Promise<LiveIdentity> {
  const [row] = await engine.executeRaw<{ database: string; version: string; addr: string | null; port: string | null }>(
    `SELECT current_database() AS database, current_setting('server_version_num') AS version,
      inet_server_addr()::text AS addr, inet_server_port()::text AS port`);
  let system: string | null = null;
  try { system = (await engine.executeRaw<{ id: string }>('SELECT system_identifier::text AS id FROM pg_control_system()'))[0]?.id ?? null; }
  catch { system = null; }
  return { system_identifier: system, database: row.database, server_addr: row.addr, server_port: row.port, server_version: row.version };
}
/** Live PostgreSQL fence: the target must be a different database; a fresh
 * logical restore must also be a different cluster. Unknown refuses. */
function assertLiveFence(source: LiveIdentity | undefined, target: LiveIdentity, engine: RecoveryEngine, freshLogical: boolean): void {
  if (engine !== 'postgres') return;
  if (!source?.system_identifier || !target.system_identifier) refuse('cluster_identity_unknown', 'Cannot prove the target is not the source cluster (pg_control_system unavailable).');
  const sameCluster = source.system_identifier === target.system_identifier;
  if (sameCluster && source.database === target.database && source.server_addr === target.server_addr && source.server_port === target.server_port) {
    refuse('target_is_source', 'The fenced target is the source database.');
  }
  if (freshLogical && sameCluster) refuse('target_shares_source_cluster', 'A fresh fenced target must be a separate cluster.');
}
function credentialFreeUrl(raw: string): { url: string; password: string | null } {
  const url = new URL(raw); const password = url.password ? decodeURIComponent(url.password) : null; url.password = '';
  return { url: url.toString(), password };
}
async function runTool(tool: string, args: string[], password: string | null): Promise<string> {
  const env: Record<string, string> = { PATH: process.env.PATH ?? '/usr/bin:/bin', LANG: 'C.UTF-8' };
  if (password) env.PGPASSWORD = password;
  const child = spawn(tool, args, { env, stdio: ['ignore', 'pipe', 'pipe'] });
  const out: Buffer[] = [], err: Buffer[] = [];
  child.stdout.on('data', chunk => out.push(chunk)); child.stderr.on('data', chunk => err.push(chunk));
  const code = await new Promise<number | null>((done, fail) => { child.on('error', fail); child.on('close', done); })
    .catch(error => refuse('native_tool_failed', `${tool} could not start: ${(error as Error).message}`));
  if (code !== 0) refuse('native_tool_failed', `${tool} exited ${code}: ${Buffer.concat(err).toString('utf8').slice(-2000)}`);
  return Buffer.concat(out).toString('utf8');
}
async function toolVersion(tool: string): Promise<string> { return (await runTool(tool, ['--version'], null)).trim(); }
async function captureEvidence(engine: BrainEngine, expected: RecoveryIdentity, dir: string, name: string) {
  const capture = await createNativeRecoveryCapture(engine, { directory: privateDir(dir, name + '-capture'), expected });
  const evidence = readNativeRecoveryEvidence(capture.archive, privateDir(dir, name + '-evidence'));
  return { evidence, archive: fileEntry(dir, capture.archive) };
}
const comparisonRecord = (c: NativeRecoveryComparison) => ({ ...c });

// ---------------------------------------------------------------------------
// Subcommands

export interface RecoveryDriverOptions {
  subcommand: RecoverySubcommand;
  engine: RecoveryEngine;
  source: RecoveryLocator;
  target: RecoveryLocator;
  out: string;
  values: Record<string, string>;
}
type Run = (o: RecoveryDriverOptions, receipt: RecoveryReceipt, out: string) => Promise<void>;

const identify: Run = async (o, receipt) => {
  const engine = await openEngine(o.source, true);
  try {
    receipt.source = { ...receipt.source, live: await liveIdentity(engine) };
    const catalog = await engine.transactionDirect(async tx => {
      await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
      return captureNativeRecoveryCatalog(tx);
    });
    receipt.result = { brain_id: catalog.brainId, schema: catalog.schema, schema_sha256: recoveryCatalogFingerprint(catalog),
      relations: catalog.relations.length, snapshot: catalog.snapshot };
    receipt.status = 'identified';
  } finally { await engine.disconnect(); }
};

const capture: Run = async (o, receipt, out) => {
  const v = o.values;
  const expected: RecoveryIdentity = { format: NATIVE_RECOVERY_FORMAT, schema: NATIVE_RECOVERY_SCHEMA, engine: o.engine,
    brainId: v['expected-brain-id'], producerSource: v['producer-source'], producerArtifactSha256: v['producer-artifact-sha256'],
    schemaSha256: v['expected-schema-sha256'] };
  try { assertRecoveryIdentity(expected, expected); }
  catch { refuse('expected_identity_invalid', 'Pin --expected-brain-id, --expected-schema-sha256 (from identify), --producer-source and --producer-artifact-sha256.'); }
  const engine = await openEngine(o.source, true);
  try {
    receipt.source = { ...receipt.source, live: await liveIdentity(engine) };
    const staging = privateDir(out, 'capture');
    let nativeDump: Record<string, unknown>, roles: Record<string, unknown> | null = null, tools: Record<string, string> = {};
    let result: Awaited<ReturnType<typeof createNativeRecoveryCapture>>;
    if (o.engine === 'postgres') {
      const { url, password } = credentialFreeUrl(o.source.url!);
      tools = { pg_dump: await toolVersion('pg_dump'), pg_dumpall: await toolVersion('pg_dumpall') };
      const dumpFile = join(out, 'native.dump');
      result = await createNativeRecoveryCapture(engine, { directory: staging, expected,
        bindNativeDump: async (snapshot): Promise<NativeDumpReceipt> => {
          await runTool('pg_dump', ['--format=custom', '--no-password', `--snapshot=${snapshot}`, '--file', dumpFile, '--dbname', url], password);
          chmodSync(dumpFile, 0o600);
          return { format: 'pg_dump-custom', snapshot, ...hashFile(dumpFile) };
        } });
      nativeDump = { format: 'pg_dump-custom', snapshot: result.nativeDump!.snapshot, ...fileEntry(out, dumpFile) };
      const rolesFile = join(out, 'roles.sql');
      writeFileSync(rolesFile, await runTool('pg_dumpall', ['--roles-only', '--no-role-passwords', '--no-password', '--dbname', url], password), { mode: 0o600, flag: 'wx' });
      roles = fileEntry(out, rolesFile);
    } else {
      result = await createNativeRecoveryCapture(engine, { directory: staging, expected });
      // This process holds the PGLite datastore lock: no other writer can run
      // between the capture transaction and the CHECKPOINTed physical image.
      const dump = await createNativePgliteDump(engine, join(out, 'native-pglite.tar'));
      nativeDump = { format: 'pglite-dumpDataDir', snapshot: null, ...fileEntry(out, dump.file) };
    }
    receipt.capture = { expected, archive: fileEntry(out, result.archive), native_dump: nativeDump, roles, tools,
      archive_manifest: { schema: result.manifest.schema, brain_id: result.manifest.brain_id, entries: result.manifest.entries.length } };
    receipt.result = { servingFenced: result.servingFenced };
    receipt.status = 'captured';
  } finally { await engine.disconnect(); }
};

async function assertPublicConnectRevoked(engine: BrainEngine): Promise<void> {
  const [{ open }] = await engine.executeRaw<{ open: boolean }>(`SELECT has_database_privilege('public', current_database(), 'CONNECT') AS open`);
  if (open !== false) refuse('target_not_fenced', 'PUBLIC can CONNECT to the fenced target; REVOKE CONNECT, TEMPORARY ... FROM PUBLIC first.');
}
async function pgRestoreFresh(o: RecoveryDriverOptions, captureDir: string, cap: Record<string, any>, out: string, sourceLive?: LiveIdentity) {
  const { url, password } = credentialFreeUrl(o.target.url!);
  const probe = await openEngine(o.target, true);
  let live: LiveIdentity;
  try {
    live = await liveIdentity(probe);
    assertLiveFence(sourceLive, live, 'postgres', true);
    const [{ relations }] = await probe.executeRaw<{ relations: string }>(`SELECT count(*)::text AS relations FROM pg_class c
      JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'`);
    if (relations !== '0') refuse('target_not_fresh', 'The fenced target database is not empty.');
    await assertPublicConnectRevoked(probe);
  } finally { await probe.disconnect(); }
  const existing = new Set((await runTool('psql', ['-X', '-At', '--no-password', '-d', url, '-c', 'SELECT rolname FROM pg_roles'], password)).trim().split('\n'));
  const rolesSql = readFileSync(boundFile(captureDir, cap.roles), 'utf8').split('\n')
    .filter(line => { const m = /^CREATE ROLE ([a-z_][a-z0-9_]*);$/.exec(line); return !(m && existing.has(m[1])); });
  const rolesFile = join(out, 'roles-applied.sql'); writeFileSync(rolesFile, rolesSql.join('\n'), { mode: 0o600, flag: 'wx' });
  await runTool('psql', ['-X', '-v', 'ON_ERROR_STOP=1', '-q', '--no-password', '-d', url, '-f', rolesFile], password);
  // Existing native restore: data loads before post-data triggers exist.
  await runTool('pg_restore', ['--exit-on-error', '--single-transaction', '--no-password', '--dbname', url, boundFile(captureDir, cap.native_dump)], password);
  return { roles_applied: fileEntry(out, rolesFile), tools: { psql: await toolVersion('psql'), pg_restore: await toolVersion('pg_restore') } };
}

const restoreVerify: Run = async (o, receipt, out) => {
  const policy = o.values.sequences as SequencePolicy;
  const state = o.values['target-state'];
  const cap = loadPrior(o.values.capture, 'capture', 'captured');
  assertSameLineage(o, cap.receipt);
  receipt.prior = { dir: cap.dir, subcommand: 'capture', receipt_sha256: cap.sha256 };
  receipt.capture = { ...cap.receipt.capture, receipt_sha256: cap.sha256 };
  const c = cap.receipt.capture as Record<string, any>;
  const sourceLive = (cap.receipt.source as { live?: LiveIdentity })?.live;
  const sourceEvidence = readNativeRecoveryEvidence(boundFile(cap.dir, c.archive), privateDir(out, 'source-evidence'));
  let restore: Record<string, unknown> = { performed_by: state === 'fresh' ? 'driver' : 'external' };
  if (state === 'fresh' && o.engine === 'pglite') {
    const dump = boundFile(cap.dir, c.native_dump);
    restoreNativePgliteDump(dump, { size: c.native_dump.size, sha256: c.native_dump.sha256 }, o.target.path!);
    restore = { ...restore, method: 'pglite-physical-image' };
  } else if (state === 'fresh') {
    restore = { ...restore, method: 'pg_restore-single-transaction', ...(await pgRestoreFresh(o, cap.dir, c, out, sourceLive)) };
  }
  const engine = await openEngine(o.target, true);
  try {
    const live = await liveIdentity(engine);
    assertLiveFence(sourceLive, live, o.engine, state === 'fresh' && o.engine === 'postgres');
    if (o.engine === 'postgres') await assertPublicConnectRevoked(engine);
    receipt.target = { ...receipt.target, live };
    const target = await captureEvidence(engine, c.expected as RecoveryIdentity, out, 'target');
    const raw = compareNativeRecoveryEvidence(sourceEvidence, target.evidence);
    const { comparison, sequenceDeltas } = applySequencePolicy(sourceEvidence, target.evidence, raw, policy);
    receipt.result = { target_state: state, restore, comparison: comparisonRecord(comparison), raw_mismatches: raw.mismatches,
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
function assertSameTarget(prior: RecoveryReceipt, live: LiveIdentity, engine: RecoveryEngine): void {
  if (engine !== 'postgres') return;
  const before = (prior.target as { live?: LiveIdentity })?.live;
  if (!before || before.system_identifier !== live.system_identifier || before.database !== live.database) {
    refuse('target_identity_changed', 'The fenced target is not the database that was verified.');
  }
}

const overlayAuth: Run = async (o, receipt, out) => {
  const verified = loadPrior(o.values.prior, 'restore-verify', 'verified');
  assertSameLineage(o, verified.receipt);
  receipt.prior = { dir: verified.dir, subcommand: 'restore-verify', receipt_sha256: verified.sha256 };
  receipt.capture = verified.receipt.capture; receipt.sequence_policy = verified.receipt.sequence_policy;
  const overlayBytes = readFileSync(o.values.overlay);
  let overlayInput: unknown;
  try { overlayInput = JSON.parse(overlayBytes.toString('utf8')); } catch { refuse('overlay_invalid', 'Overlay is not JSON.'); }
  const overlay = parseCurrentAuthOverlay(overlayInput);
  const expected = (verified.receipt.capture as { expected: RecoveryIdentity }).expected;
  const baseline = readNativeRecoveryEvidence(boundFile(verified.dir, (verified.receipt.result as any).target_capture), privateDir(out, 'verified-evidence'));
  const engine = await openEngine(o.target, true);
  try {
    const live = await liveIdentity(engine); assertSameTarget(verified.receipt, live, o.engine);
    receipt.target = { ...receipt.target, live };
    const before = await captureEvidence(engine, expected, out, 'before');
    try { assertOverlayOnlyDelta(compareNativeRecoveryEvidence(baseline, before.evidence)); }
    catch (error) { refuse('target_drifted_since_verification', 'The fenced target changed outside auth/config tables since restore-verify.', (error as { details?: unknown }).details); }
    const applied = await applyCurrentAuthOverlay(engine, overlay);
    const after = await captureEvidence(engine, expected, out, 'after');
    const delta = compareNativeRecoveryEvidence(baseline, after.evidence);
    assertOverlayOnlyDelta(delta);
    receipt.result = { overlay: { sha256: sha256(overlayBytes), epoch: overlay.epoch, captured_at: overlay.capturedAt }, applied,
      overlay_delta: comparisonRecord(delta), reapplied_noop: compareNativeRecoveryEvidence(before.evidence, after.evidence).equal,
      before_capture: before.archive, after_capture: after.archive };
    receipt.status = 'applied';
  } finally { await engine.disconnect(); }
};

const reconcile: Run = async (o, receipt, out) => {
  const overlaid = loadPrior(o.values.prior, 'overlay-auth', 'applied');
  const verified = loadPrior(overlaid.receipt.prior?.dir, 'restore-verify', 'verified', overlaid.receipt.prior?.receipt_sha256);
  assertSameLineage(o, overlaid.receipt); assertSameLineage(o, verified.receipt);
  receipt.prior = { dir: overlaid.dir, subcommand: 'overlay-auth', receipt_sha256: overlaid.sha256 };
  receipt.capture = overlaid.receipt.capture; receipt.sequence_policy = verified.receipt.sequence_policy;
  const survivingBytes = readFileSync(o.values.surviving);
  let surviving: SurvivingRecoveryEvidence;
  try { surviving = JSON.parse(survivingBytes.toString('utf8')); } catch { refuse('surviving_invalid', 'Surviving evidence is not JSON.'); }
  const maxWait = Number(o.values['max-wait-seconds'] ?? '30');
  if (!Number.isSafeInteger(maxWait) || maxWait < 1 || maxWait > 86_400) refuse('max_wait_invalid', '--max-wait-seconds must be 1..86400.');
  const expected = (overlaid.receipt.capture as { expected: RecoveryIdentity }).expected;
  const overlayResult = overlaid.receipt.result as Record<string, any>;
  const baseline = readNativeRecoveryEvidence(boundFile(overlaid.dir, overlayResult.after_capture), privateDir(out, 'overlaid-evidence'));
  const engine = await openEngine(o.target, true);
  try {
    const live = await liveIdentity(engine); assertSameTarget(verified.receipt, live, o.engine);
    receipt.target = { ...receipt.target, live };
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
    const consumer = await completePending(engine, o, maxWait);
    const final = await captureEvidence(engine, expected, out, 'final');
    const after = reconcileRecoveredJournal(final.evidence, surviving);
    const problems: string[] = [...after.refusals.map(r => 'refusal:' + r.code), ...after.pending.map(p => 'still_pending:' + p.id)];
    if (evidenceRowImages(final.evidence, 'public', 'persistence_requests').length !== evidenceRowImages(current.evidence, 'public', 'persistence_requests').length) problems.push('request_rows_changed');
    const ids = initial.pending.map(p => p.id);
    const rows = ids.length ? await engine.executeRaw<{ id: string; request_id: string; sequence: string; state: string; blocked_reason: string | null; error_code: string | null }>(
      `SELECT id::text,request_id::text,sequence::text,state,blocked_reason,error_code FROM persistence_requests WHERE id = ANY($1::uuid[])`, [ids]) : [];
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
/** Existing native consumer only, under a fresh host identity that owns no
 * worktree: worktree-bound requests are released (owner_unavailable), never
 * published to any filesystem. No request is resubmitted or re-identified. */
async function completePending(engine: BrainEngine, o: RecoveryDriverOptions, maxWaitSeconds: number) {
  const hostId = randomUUID(), errors: string[] = [];
  const config = { engine: o.engine, ...(o.engine === 'pglite' ? { database_path: o.target.path } : {}) } as GBrainConfig;
  const consumer = new PersistenceConsumer(engine, config, preparePersistenceMutation, { hostId, concurrency: 1, pollMs: 100,
    onError: error => { errors.push(String((error as { code?: unknown })?.code ?? 'error')); } });
  const started = Date.now();
  let open = '';
  consumer.start();
  try {
    while (Date.now() - started < maxWaitSeconds * 1000) {
      await new Promise(done => setTimeout(done, 250));
      [{ open }] = await engine.executeRaw<{ open: string }>(
        `SELECT count(*)::text AS open FROM persistence_requests WHERE state NOT IN ('committed','conflict','failed','cancelled')`);
      if (open === '0') break;
    }
  } finally { await consumer.stop(); }  // mandatory barrier before the engine closes
  return { host_id: hostId, waited_ms: Date.now() - started, open_after: open, errors };
}

const RUNS: Record<RecoverySubcommand, Run> = { identify, capture, 'restore-verify': restoreVerify, 'overlay-auth': overlayAuth, reconcile };

/** Execute one validated subcommand. Always returns a receipt; never throws. */
export async function runRecoveryDriver(o: RecoveryDriverOptions, receipt: RecoveryReceipt): Promise<{ receipt: RecoveryReceipt; dir: string | null }> {
  let dir: string | null = null;
  try {
    assertFencedTarget(o.source, o.target);
    dir = createEvidenceDir(o.out);
    for (const loc of [o.source, o.target]) {
      if (loc.path && (within(dir, loc.path) || within(loc.path, dir))) refuse('out_overlaps_datastore', '--out overlaps a datastore directory.');
    }
    await RUNS[o.subcommand](o, receipt, dir);
  } catch (error) {
    receipt.status = 'refused';
    receipt.refusal = error instanceof RecoveryDriverRefusal ? { code: error.code, message: error.message, details: error.details }
      : error instanceof NativeRecoveryUnqualified ? { code: 'recovery_unqualified', message: error.message, details: (error as { details?: unknown }).details }
      : { code: 'error', message: String((error as Error)?.message ?? error).slice(0, 2000) };
  }
  if (receipt.status === 'refused' && !receipt.refusal) receipt.refusal = { code: 'refused', message: 'Refused.' };
  return { receipt, dir };
}
export { SEQUENCE_POLICIES };

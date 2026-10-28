/**
 * Fencing for the G5 recovery operator driver. A fenced target is refused
 * unless it is provably NOT the source, the configured brain or the operator
 * home, by IDENTITY rather than spelling:
 * - PostgreSQL: live (system_identifier, database oid, datname) read through
 *   every route the engine uses (pooled and direct); connection strings are a
 *   strict libpq subset with no routing query parameters; native tools get
 *   discrete PG* environment, never a URL; route-influencing environment and
 *   any configured PostgreSQL brain refuse.
 * - PGLite: realpath.native, case-folded on Darwin, plus device/inode of the
 *   datastore and of every existing ancestor.
 * Unknown identity always refuses.
 */
import { createHash } from 'node:crypto';
import { isIP } from 'node:net';
import { lookup } from 'node:dns/promises';
import { existsSync, readdirSync, realpathSync, statSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, relative, resolve } from 'node:path';
import type { BrainEngine } from '../engine.ts';
import { configDir, loadConfigFileOnly } from '../config.ts';
import { redactPgUrl } from '../url-redact.ts';
import { RECOVERY_TABLES, type RecoveryEngine } from './recovery-inventory.ts';

export class RecoveryDriverRefusal extends Error {
  constructor(readonly code: string, message: string, readonly details?: unknown) { super(message); this.name = 'RecoveryDriverRefusal'; }
}
export function refuse(code: string, message: string, details?: unknown): never { throw new RecoveryDriverRefusal(code, message, details); }

// ---------------------------------------------------------------------------
// PostgreSQL connection strings: a strict subset of libpq URIs

const ALLOWED_QUERY = new Set(['sslmode', 'application_name', 'sslrootcert']);
const SSLMODES = new Set(['disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full']);
const SAFE_NAME = /^[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}$/;
export interface PgConnection { host: string; port: string; database: string; user: string; password: string | null; sslmode: string | null; applicationName: string | null;
  /** Native tools only (libpq PGSSLROOTCERT); never sent to the engine. */ sslrootcert: string | null }
export function parsePgConnection(raw: unknown, role: string): PgConnection {
  const bad = (why: string): never => refuse('locator_invalid', `PostgreSQL ${role}: ${why}`);
  if (typeof raw !== 'string' || !/^postgres(ql)?:\/\//.test(raw)) bad('must be a postgres:// URI (keyword/value strings are refused).');
  let url: URL;
  try { url = new URL(raw as string); } catch { return bad('unparseable URI.'); }
  if (url.hash) bad('fragments are refused.');
  const seen = new Set<string>();
  for (const [key] of url.searchParams) {
    if (!ALLOWED_QUERY.has(key)) refuse('locator_query_parameter_refused', `PostgreSQL ${role}: query parameter "${key}" is refused (allowed: sslmode, application_name, sslrootcert).`);
    if (seen.has(key)) bad(`duplicate query parameter "${key}".`);
    seen.add(key);
  }
  const host = url.hostname;
  // Multi-host lists, percent-encoded hosts and Unix-socket paths are refused:
  // libpq would resolve them differently from the fence.
  if (!host || /[,%/\\\s]/.test(host)) bad('exactly one plain TCP host is required.');
  const port = url.port || '5432';
  if (!/^[0-9]{1,5}$/.test(port) || Number(port) < 1 || Number(port) > 65535) bad('invalid port.');
  const database = (() => { try { return decodeURIComponent(url.pathname.replace(/^\//, '')); } catch { return ''; } })();
  if (!SAFE_NAME.test(database)) bad('database name must match [A-Za-z0-9_][A-Za-z0-9_.-]*.');
  const user = (() => { try { return decodeURIComponent(url.username); } catch { return ''; } })();
  if (!SAFE_NAME.test(user)) bad('an explicit user name is required.');
  const password = url.password ? decodeURIComponent(url.password) : null;
  const sslmode = url.searchParams.get('sslmode');
  if (sslmode !== null && !SSLMODES.has(sslmode)) bad('invalid sslmode.');
  const applicationName = url.searchParams.get('application_name');
  if (applicationName !== null && !SAFE_NAME.test(applicationName)) bad('invalid application_name.');
  const sslrootcert = url.searchParams.get('sslrootcert');
  if (sslrootcert !== null && (!isAbsolute(sslrootcert) || !existsSync(sslrootcert) || !statSync(sslrootcert).isFile())) bad('sslrootcert must be an existing absolute file.');
  return { host, port, database, user, password, sslmode, applicationName, sslrootcert };
}
/** Canonical URI rebuilt from the parsed fields: the only form an engine sees
 * (never logged; receipts carry redactPgUrl of it). */
export function canonicalPgUrl(c: PgConnection): string {
  const url = new URL('postgres://placeholder');
  url.hostname = c.host; url.port = c.port; url.pathname = '/' + encodeURIComponent(c.database);
  url.username = encodeURIComponent(c.user); if (c.password !== null) url.password = encodeURIComponent(c.password);
  if (c.sslmode !== null) url.searchParams.set('sslmode', c.sslmode);
  if (c.applicationName !== null) url.searchParams.set('application_name', c.applicationName);
  if (c.sslrootcert !== null) url.searchParams.set('sslrootcert', c.sslrootcert);
  const rebuilt = url.toString();
  // Round-trip: the canonical form must parse back to exactly these fields.
  const again = parsePgConnection(rebuilt, 'canonical');
  if (JSON.stringify(again) !== JSON.stringify(c)) refuse('locator_invalid', 'PostgreSQL URI does not round-trip canonically.');
  return rebuilt;
}
/** The URI an engine connects with: canonical, minus tool-only fields. */
export function engineUrl(c: PgConnection): string {
  const url = new URL(canonicalPgUrl(c)); url.searchParams.delete('sslrootcert'); return url.toString();
}
/** Resolve the host ONCE. Several addresses (round-robin, localhost -> ::1 and
 * 127.0.0.1) are ambiguous and refuse: the operator must name one address. */
export async function pinnedAddress(c: PgConnection,
  resolve: (host: string) => Promise<Array<{ address: string }>> = host => lookup(host, { all: true, verbatim: true })): Promise<string> {
  const host = c.host.replace(/^\[|\]$/g, '');
  if (isIP(host)) return host;
  let addresses: string[];
  try { addresses = [...new Set((await resolve(host)).map(a => a.address))]; } catch { refuse('host_unresolved', `Cannot resolve ${host}.`); }
  if (addresses.length !== 1) refuse('ambiguous_host_resolution', `${host} resolves to ${addresses.length} addresses; name exactly one (an IP literal).`, addresses);
  return addresses[0];
}
/** Discrete libpq environment for native tools: the host is pinned to one
 * address (PGHOSTADDR; PGHOST kept for TLS verification), service/password
 * files disabled. Every writing tool session re-proves identity in-session. */
export function nativeToolEnv(c: PgConnection, emptyDir: string, hostaddr?: string): Record<string, string> {
  return { PATH: process.env.PATH ?? '/usr/bin:/bin', LANG: 'C.UTF-8', PGHOST: c.host.replace(/^\[|\]$/g, ''), PGPORT: c.port,
    ...(hostaddr ? { PGHOSTADDR: hostaddr } : {}), ...(c.sslrootcert !== null ? { PGSSLROOTCERT: c.sslrootcert } : {}),
    PGDATABASE: c.database, PGUSER: c.user, ...(c.password !== null ? { PGPASSWORD: c.password } : {}),
    ...(c.sslmode !== null ? { PGSSLMODE: c.sslmode } : {}), PGAPPNAME: c.applicationName ?? 'gbrain-recovery',
    PGSERVICEFILE: '/dev/null', PGPASSFILE: '/dev/null', PGSYSCONFDIR: emptyDir, PGOPTIONS: '', HOME: emptyDir };
}

// ---------------------------------------------------------------------------
// Locators

export interface RecoveryLocator { engine: RecoveryEngine; key: string; display: string; path?: string; url?: string; pg?: PgConnection }
export function parseRecoveryLocator(engine: RecoveryEngine, raw: unknown, role: 'source' | 'target'): RecoveryLocator {
  if (typeof raw !== 'string' || !raw) refuse('locator_required', `--${role === 'source' ? 'source' : 'fenced-target'} is required.`);
  if (engine === 'pglite') {
    if (!isAbsolute(raw) || /^[a-z]+:\/\//i.test(raw)) refuse('locator_invalid', `PGLite ${role} must be an absolute directory path.`);
    const path = canonicalPath(raw);
    return { engine, key: 'pglite:' + foldCase(path), display: path, path };
  }
  const pg = parsePgConnection(raw, role);
  return { engine, key: `postgres://${pg.host.toLowerCase()}:${pg.port}/${pg.database}`, display: redactPgUrl(engineUrl(pg)),
    url: engineUrl(pg), pg };
}

// ---------------------------------------------------------------------------
// Filesystem identity

/** realpath.native of the longest existing prefix (symlinks and on-disk case resolved). */
export function canonicalPath(path: string): string {
  const absolute = resolve(path);
  let existing = absolute; const rest: string[] = [];
  while (!existsSync(existing) && dirname(existing) !== existing) { rest.unshift(basename(existing)); existing = dirname(existing); }
  return join(realpathSync.native(existing), ...rest);
}
const foldCase = (path: string) => process.platform === 'darwin' || process.platform === 'win32' ? path.toLowerCase() : path;
/** dev:ino of the path (if it exists) and every existing ancestor. */
function inodeChain(path: string): string[] {
  const chain: string[] = [];
  for (let p = canonicalPath(path); ; p = dirname(p)) {
    if (existsSync(p)) { const s = statSync(p); chain.push(`${s.dev}:${s.ino}`); }
    if (dirname(p) === p) break;
  }
  return chain;
}
function inodeOf(path: string): string | null {
  const p = canonicalPath(path);
  if (!existsSync(p)) return null;
  const s = statSync(p); return `${s.dev}:${s.ino}`;
}
/** 'same' | 'inside' (a in b) | 'contains' (b in a) | null, by case-folded
 * canonical path AND by inode chains (catches hard aliases and case folds). */
export function pathRelation(a: string, b: string): 'same' | 'inside' | 'contains' | null {
  const ca = foldCase(canonicalPath(a)), cb = foldCase(canonicalPath(b));
  const rel = (child: string, parent: string) => { const r = relative(parent, child); return r === '' ? 'same' : (!r.startsWith('..') && !isAbsolute(r)) ? 'in' : null; };
  if (rel(ca, cb) === 'same') return 'same';
  const ia = inodeOf(a), ib = inodeOf(b);
  if (ia && ib && ia === ib) return 'same';
  if (rel(ca, cb) === 'in' || (ib && inodeChain(a).includes(ib))) return 'inside';
  if (rel(cb, ca) === 'in' || (ia && inodeChain(b).includes(ia))) return 'contains';
  return null;
}
export interface PathIdentity { path: string; dev_ino: string | null }
export const pathIdentity = (path: string): PathIdentity => ({ path: canonicalPath(path), dev_ino: inodeOf(path) });

// ---------------------------------------------------------------------------
// Configured brain and route-influencing environment

/** Server-only variables that no client (libpq, postgres.js) reads. */
const SERVER_ONLY_PG_ENV = new Set(['PGDATA']);
/** Names of every environment variable that could route an engine or libpq
 * (deliberately broader than libpq's documented set). */
export function routingEnvironment(env: NodeJS.ProcessEnv = process.env): string[] {
  return Object.keys(env).filter(name => env[name] !== undefined && env[name] !== '' && !SERVER_ONLY_PG_ENV.has(name)
    && (/^PG[A-Z]/.test(name) || ['DATABASE_URL', 'GBRAIN_DATABASE_URL', 'GBRAIN_DIRECT_DATABASE_URL'].includes(name))).sort();
}
export interface ConfiguredBrain { home: string; databasePath: string | null; databaseUrlConfigured: boolean }
export function configuredBrain(): ConfiguredBrain {
  let home: string;
  try { home = canonicalPath(configDir()); } catch (error) { refuse('gbrain_home_invalid', String((error as Error).message)); }
  const file = loadConfigFileOnly() as { database_path?: unknown; database_url?: unknown } | null;
  return { home, databasePath: typeof file?.database_path === 'string' && file.database_path ? file.database_path : null,
    databaseUrlConfigured: typeof file?.database_url === 'string' && file.database_url !== '' };
}
/** Fence that needs no connection. Live identity is checked once connected. */
export function assertFencedTarget(source: RecoveryLocator, target: RecoveryLocator, env: NodeJS.ProcessEnv = process.env): ConfiguredBrain {
  if (source.engine !== target.engine) refuse('engine_mismatch', 'Source and fenced target must use the same engine.');
  const configured = configuredBrain();
  if (target.engine === 'postgres') {
    const routing = routingEnvironment(env);
    if (routing.length) refuse('routing_environment_present', 'Unset database-routing environment before running the driver.', routing);
    if (configured.databaseUrlConfigured) refuse('configured_brain_present', 'GBRAIN_HOME configures a PostgreSQL brain; run with a private empty GBRAIN_HOME.');
    if (source.key === target.key) refuse('target_is_source', 'The fenced target is the source.');
    return configured;
  }
  const relation = pathRelation(target.path!, source.path!);
  if (relation === 'same') refuse('target_is_source', 'The fenced target is the source.');
  if (relation) refuse('target_overlaps_source', 'The fenced target overlaps the source directory.');
  if (pathRelation(target.path!, configured.home)) refuse('target_in_gbrain_home', 'The fenced target is inside (or contains) the operator GBRAIN_HOME.');
  if (configured.databasePath && pathRelation(target.path!, configured.databasePath)) {
    refuse('target_is_configured_brain', 'The fenced target is (or overlaps) the configured brain database_path.');
  }
  return configured;
}

// ---------------------------------------------------------------------------
// Live PostgreSQL / PGLite identity

export interface LiveIdentity {
  system_identifier: string | null; database: string; database_oid: string; server_addr: string | null; server_port: string | null;
  server_version: string; cluster_name: string; postmaster_started: string | null;
  /** Control-file timeline (increments on PITR promotion); null if unreadable. */
  timeline_id: string | null;
  /** Target-only marker `gbrain.recovery_fence` (custom setting); '' when unset. */
  recovery_fence: string;
}
type Sql = Pick<BrainEngine, 'executeRaw'>;
async function identityVia(sql: Sql): Promise<LiveIdentity> {
  // Every function is pg_catalog-qualified: a search_path cannot shadow it.
  const [row] = await sql.executeRaw<{ database: string; oid: string; version: string; addr: string | null; port: string | null; cluster: string; started: string | null; fence: string | null }>(
    `SELECT pg_catalog.current_database() AS database,
      (SELECT d.oid::text FROM pg_catalog.pg_database d WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()) AS oid,
      pg_catalog.current_setting('server_version_num') AS version, pg_catalog.host(pg_catalog.inet_server_addr()) AS addr,
      pg_catalog.inet_server_port()::text AS port, pg_catalog.current_setting('cluster_name') AS cluster,
      pg_catalog.pg_postmaster_start_time()::text AS started, pg_catalog.current_setting('gbrain.recovery_fence', true) AS fence`);
  const control = async (q: string) => { try { return (await sql.executeRaw<{ v: string }>(q))[0]?.v ?? null; } catch { return null; } };
  return { system_identifier: await control('SELECT system_identifier::text AS v FROM pg_catalog.pg_control_system()'),
    database: row.database, database_oid: row.oid, server_addr: row.addr, server_port: row.port, server_version: row.version,
    cluster_name: row.cluster ?? '', postmaster_started: row.started, recovery_fence: row.fence ?? '',
    timeline_id: await control('SELECT timeline_id::text AS v FROM pg_catalog.pg_control_checkpoint()') };
}
/** Identity through BOTH the pooled and the direct route; they must agree, and
 * no engine table may resolve outside `public` (search_path shadowing). */
export async function assertSingleDestination(engine: BrainEngine): Promise<LiveIdentity> {
  const pooled = await identityVia(engine);
  const direct = await engine.transactionDirect(async tx => {
    await tx.executeRaw('SET TRANSACTION READ ONLY');
    return identityVia(tx);
  });
  for (const key of ['system_identifier', 'database', 'database_oid', 'server_addr', 'server_port', 'postmaster_started'] as const) {
    if (pooled[key] !== direct[key]) refuse('split_destination', 'The pooled and direct connections reach different databases.', { pooled, direct });
  }
  const names = RECOVERY_TABLES.map(t => t.table);
  const shadowed = await engine.executeRaw<{ name: string }>(`SELECT n AS name FROM pg_catalog.unnest($1::text[]) AS n
    WHERE pg_catalog.to_regclass(pg_catalog.quote_ident(n)) IS DISTINCT FROM pg_catalog.to_regclass('public.' OPERATOR(pg_catalog.||) pg_catalog.quote_ident(n))`, [names]);
  if (shadowed.length) refuse('search_path_shadowed', 'Engine tables resolve outside public under the session search_path.', shadowed.map(r => r.name));
  return pooled;
}
export type FenceMode = 'fresh-logical' | 'pre-restored' | 'physical-clone';
/** Operator expectations for --physical-clone, checked LIVE at every step. */
export interface PhysicalCloneExpectation { clusterName: string; fenceMarker: string }
/** Refuse unless the target is provably a different database (PostgreSQL). */
export function assertLiveFence(source: LiveIdentity | undefined, target: LiveIdentity, mode: FenceMode, clone?: PhysicalCloneExpectation): void {
  if (!source?.system_identifier || !target.system_identifier || !source.database_oid || !target.database_oid) {
    refuse('cluster_identity_unknown', 'Cannot prove the target is not the source (system identifier or database oid unavailable).');
  }
  if (mode === 'physical-clone') {
    // A physical/PITR clone shares system identifier, oid and name with its
    // source, so the clone must prove it is a DIFFERENT running server with
    // live, target-only evidence; a historical label is never enough:
    //  - its live cluster_name equals the operator's --expect-cluster-name,
    //    which differs from the source's captured cluster_name;
    //  - it carries gbrain.recovery_fence = the capture receipt sha256 (set on
    //    the clone only; the source cannot hold a digest computed after capture);
    //  - same system identifier => its timeline is strictly after the captured one.
    if (!clone || !clone.clusterName || clone.clusterName === source.cluster_name || target.cluster_name !== clone.clusterName) {
      refuse('physical_clone_unproven', 'The clone\'s live cluster_name must equal --expect-cluster-name, distinct from the source.');
    }
    if (!/^[a-f0-9]{64}$/.test(clone.fenceMarker) || target.recovery_fence !== clone.fenceMarker) {
      refuse('physical_clone_unproven', 'The clone must set gbrain.recovery_fence to the capture receipt sha256.');
    }
    if (source.system_identifier === target.system_identifier
      && (!source.timeline_id || !target.timeline_id || !(BigInt(target.timeline_id) > BigInt(source.timeline_id)))) {
      refuse('physical_clone_unproven', 'A clone sharing the source system identifier must be on a later timeline.');
    }
    return;
  }
  if (source.system_identifier !== target.system_identifier) return;
  const sameDatabase = source.database_oid === target.database_oid || source.database === target.database;
  if (sameDatabase) refuse('target_is_source', 'The fenced target is the source database (same cluster and database identity).');
  refuse('target_shares_source_cluster', 'The fenced target must be on a separate cluster from the source.');
}
/** First statement of every writing tool session: abort unless this session
 * reaches the fenced database (closes the probe -> reconnect window). */
export function identityGuardSql(target: LiveIdentity): string {
  for (const v of [target.system_identifier, target.database_oid]) if (!v || !/^[0-9]+$/.test(v)) refuse('cluster_identity_unknown', 'Fenced target identity is unknown.');
  return `DO $gbrain_fence$ BEGIN
  IF (SELECT system_identifier::text FROM pg_catalog.pg_control_system()) IS DISTINCT FROM '${target.system_identifier}'
     OR (SELECT d.oid::text FROM pg_catalog.pg_database d WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()) IS DISTINCT FROM '${target.database_oid}'
  THEN RAISE EXCEPTION 'gbrain recovery fence: tool session is not the fenced target'; END IF;
END $gbrain_fence$;
`;
}
/** Drop `CREATE ROLE x;` for roles the target already has (quoted or not);
 * every ALTER/GRANT is kept. */
export function filterExistingRoles(sql: string, existing: ReadonlySet<string>): string {
  return sql.split('\n').filter(line => {
    const m = /^CREATE ROLE ("(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*);$/.exec(line);
    if (!m) return true;
    const name = m[1].startsWith('"') ? m[1].slice(1, -1).replaceAll('""', '"') : m[1].toLowerCase();
    return !existing.has(name);
  }).join('\n');
}
export async function assertPublicConnectRevoked(engine: BrainEngine): Promise<void> {
  const [{ open }] = await engine.executeRaw<{ open: boolean }>(`SELECT pg_catalog.has_database_privilege('public', pg_catalog.current_database(), 'CONNECT') AS open`);
  if (open !== false) refuse('target_not_fenced', 'PUBLIC can CONNECT to the fenced target; REVOKE CONNECT, TEMPORARY ... FROM PUBLIC first.');
}

// ---------------------------------------------------------------------------
// PGLite source: never opened in place

/** Stable digest of every file (path, size, sha256) under a datastore. */
export function treeDigest(root: string, hashFile: (file: string) => { size: number; sha256: string }): string {
  const lines: string[] = [];
  const walk = (dir: string) => {
    for (const name of readdirSync(dir).sort()) {
      const path = join(dir, name), st = statSync(path);
      if (st.isDirectory()) walk(path);
      else if (st.isFile()) { const h = hashFile(path); lines.push(`${relative(root, path)}\0${h.size}\0${h.sha256}`); }
      else refuse('source_unsupported_entry', 'PGLite datastore holds a non-regular entry: ' + relative(root, path));
    }
  };
  walk(root);
  return createHash('sha256').update(lines.join('\n')).digest('hex');
}

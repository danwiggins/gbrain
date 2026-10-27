/** Explicit isolated direct-PostgreSQL G5 restore/reconcile qualification.
 * Requires the launcher's internal network with two disposable synthetic clusters
 * and the native PostgreSQL client tools of the SAME server image. Never a unit suite. */
import { afterAll, expect, test } from 'bun:test';
import { readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { BrainEngine } from '../../src/core/engine.ts';
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import { hashFile } from '../../src/core/backup/archive.ts';
import { sha256 } from '../../src/core/persistence/digest.ts';
import { createNativeRecoveryCapture } from '../../src/core/persistence/recovery-export.ts';
import { readNativeRecoveryEvidence } from '../../src/core/persistence/recovery-restore.ts';
import { expectedIdentity, privateRoot, runScenario, scenarioRoots, type ScenarioBackend } from './restore-scenario.ts';

const env = process.env, sourceCommit = env.GBRAIN_TEST_RECOVERY_SOURCE_COMMIT;
const SOURCE = env.GBRAIN_TEST_RECOVERY_PG_SOURCE, SOURCE_ADMIN = env.GBRAIN_TEST_RECOVERY_PG_SOURCE_ADMIN;
const TARGET_ADMIN = env.GBRAIN_TEST_RECOVERY_PG_TARGET_ADMIN;
if (process.platform !== 'linux' || env.HOME !== '/home/qualification' || env.GBRAIN_HOME !== '/tmp/brain' || env.DATABASE_URL
  || !sourceCommit || !/^[a-f0-9]{40}$/.test(sourceCommit) || !SOURCE || !SOURCE_ADMIN || !TARGET_ADMIN
  || ![SOURCE, SOURCE_ADMIN, TARGET_ADMIN].every(url => /^postgres:\/\/postgres:[^@]+@orgbrain-recovery-pg-(source|target)-[a-f0-9]{12}:5432\/[a-z_]+$/.test(url))) {
  throw new Error('This fixture requires the reviewed isolated PostgreSQL launcher and exact source commit.');
}
async function run(argv: string[], label: string): Promise<string> {
  const child = Bun.spawn(argv, { stdout: 'pipe', stderr: 'pipe', stdin: 'ignore' });
  const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  if (code !== 0) throw new Error(`${label} failed (${code}): ${err.slice(-2000)}`);
  return out;
}
const psql = (url: string, sql: string) => run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-At', '-d', url, '-c', sql], 'psql');
const dbUrl = (admin: string, name: string) => admin.replace(/\/postgres$/, '/' + name);
const open: BrainEngine[] = [];
const rolesFor = new Map<string, string>();

const postgres: ScenarioBackend = {
  kind: 'postgres',
  async checkpoint(engine, expected, name) {
    const file = join(privateRoot(), `${name}.dump`);
    const capture = await createNativeRecoveryCapture(engine, { directory: privateRoot(), expected,
      bindNativeDump: async snapshot => {
        // Existing native dump, bound to the capture's exported snapshot.
        await run(['pg_dump', '--format=custom', '--no-password', `--snapshot=${snapshot}`, '--file', file, '--dbname', SOURCE!], 'pg_dump');
        return { format: 'pg_dump-custom', snapshot, ...hashFile(file) };
      } });
    expect(capture.nativeDump?.sha256).toBe(hashFile(file).sha256);
    // Roles/memberships are cluster objects outside the database dump and the
    // structural fingerprint. Passwords are excluded; the restore compares them.
    const roles = join(privateRoot(), `${name}.roles.sql`);
    writeFileSync(roles, await run(['pg_dumpall', '--roles-only', '--no-role-passwords', '--dbname', SOURCE_ADMIN!], 'pg_dumpall'), { mode: 0o600 });
    rolesFor.set(capture.nativeDump!.sha256, roles);
    return { evidence: readNativeRecoveryEvidence(capture.archive, privateRoot()), archive: capture.archive,
      dump: { file, size: capture.nativeDump!.size, sha256: capture.nativeDump!.sha256 } };
  },
  async lose(engine) {
    await engine.disconnect();
    await psql(SOURCE_ADMIN!, 'DROP DATABASE recovery_source WITH (FORCE)');  // actual loss of the source database
    expect(await psql(SOURCE_ADMIN!, "SELECT count(*) FROM pg_database WHERE datname='recovery_source'")).toBe('0\n');
  },
  async restore(dump, name) {
    if (hashFile(dump.file).sha256 !== dump.sha256) throw new Error('Native dump changed.');
    const database = `recovery_${name}`;
    // Fresh fenced target in a SEPARATE cluster: absent database, no PUBLIC connect.
    expect(await psql(TARGET_ADMIN!, `SELECT count(*) FROM pg_database WHERE datname='${database}'`)).toBe('0\n');
    const existing = new Set((await psql(TARGET_ADMIN!, 'SELECT rolname FROM pg_roles')).trim().split('\n'));
    const roles = readFileSync(rolesFor.get(dump.sha256)!, 'utf8').split('\n')
      .filter(line => !(/^CREATE ROLE ([a-z_][a-z0-9_]*);$/.exec(line) && existing.has(/^CREATE ROLE ([a-z_][a-z0-9_]*);$/.exec(line)![1])));
    const rolesFile = join(privateRoot(), 'roles-filtered.sql'); writeFileSync(rolesFile, roles.join('\n'), { mode: 0o600 });
    await run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-d', TARGET_ADMIN!, '-f', rolesFile], 'roles restore');
    await psql(TARGET_ADMIN!, `CREATE DATABASE ${database} TEMPLATE template0`);
    await psql(TARGET_ADMIN!, `REVOKE CONNECT, TEMPORARY ON DATABASE ${database} FROM PUBLIC`);
    const url = dbUrl(TARGET_ADMIN!, database);
    expect(await psql(url, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'")).toBe('0\n');
    // Existing native restore: data loads before post-data triggers exist, so no
    // historical row passes through a live mutation trigger or grant check.
    await run(['pg_restore', '--exit-on-error', '--single-transaction', '--no-password', '--dbname', url, dump.file], 'pg_restore');
    const engine = await createOperatorEngine({ engine: 'postgres', database_url: url });
    await engine.connect({ engine: 'postgres', database_url: url });  // no initSchema/migration
    open.push(engine); return engine;
  },
  async close(engine) { await engine.disconnect(); },
};

afterAll(async () => {
  for (const engine of open) await engine.disconnect().catch(() => {});
  for (const root of scenarioRoots()) {
    if (!root.startsWith(join(tmpdir(), 'gbrain-recovery-restore-'))) throw new Error('Unexpected fixture cleanup root.');
    rmSync(root, { recursive: true, force: true });
  }
});

test('PostgreSQL: snapshot-bound pg_dump, fenced pg_restore, exact verify, reconcile and overlay', async () => {
  const source = await createOperatorEngine({ engine: 'postgres', database_url: SOURCE });
  await source.connect({ engine: 'postgres', database_url: SOURCE }); await source.initSchema();
  // A synthetic cluster role and grant: roles/ACLs must survive the separate-cluster restore.
  await source.executeRaw('CREATE ROLE gbrain_recovery_reader NOLOGIN');
  await source.executeRaw('GRANT SELECT ON pages TO gbrain_recovery_reader');
  const expected = await expectedIdentity(source, sourceCommit!, sha256(readFileSync(process.execPath)));
  const report = await runScenario(source, postgres, expected);
  expect(report.decision).toBe('verified_fenced');
  const tools = (await run(['pg_restore', '--version'], 'pg_restore version')).trim();
  const server = (await psql(TARGET_ADMIN!, 'SHOW server_version')).trim();
  console.log('RECOVERY_RESTORE_POSTGRES ' + JSON.stringify({ engine: 'postgres', source: sourceCommit, ...report, server, tools,
    native_dump: 'pg_dump-custom --snapshot (pg_export_snapshot)', target: 'separate cluster, fresh database, PUBLIC connect revoked',
    pooler: false, serving_activated: false, production_gates_passed: [] }));
}, 180_000);

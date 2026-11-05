/**
 * 0.51.0.9004: the deployment writer guard is (re)installed only when the
 * catalog shows it missing or drifted. Every process connect used to run the
 * DDL (ACCESS EXCLUSIVE on every guarded table, `pages` before `sources`),
 * which deadlocked against page transactions (`sources` FOR SHARE, then
 * `pages`). PGLite always; the e2e sandbox covers PostgreSQL.
 */
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { guardInstallTuning, installDeploymentWriterGuard } from '../src/core/persistence/deployment-runtime.ts';

let raw: BrainEngine;
const TABLES = ['pages', 'tags', 'slug_aliases', 'page_aliases', 'facts', 'takes', 'timeline_entries', 'sources', 'raw_data', 'page_versions', 'files', 'links'];
beforeAll(async () => {
  raw = await createOperatorEngine({ engine: 'pglite' });
  await raw.connect({ engine: 'pglite' }); await raw.initSchema();
}, 120_000);
afterAll(async () => { await raw.disconnect(); });

/** Statements and transactions the installer issues (instance-level wrappers, inherited by tx engines). */
function watch(fail?: { code: string; times: number }) {
  const t = raw as unknown as { executeRaw: BrainEngine['executeRaw']; transaction: BrainEngine['transaction'] };
  const exec = Object.getPrototypeOf(raw).executeRaw as BrainEngine['executeRaw'];
  const txn = Object.getPrototypeOf(raw).transaction as BrainEngine['transaction'];
  const seen = { sql: [] as string[], tx: 0, failed: 0 };
  t.executeRaw = async function (this: BrainEngine, sql: string, params?: unknown[]) { seen.sql.push(sql); return exec.call(this, sql, params); } as BrainEngine['executeRaw'];
  t.transaction = async function (this: BrainEngine, fn) {
    seen.tx++;
    if (fail && seen.failed < fail.times) { seen.failed++; return txn.call(this, async tx => { await fn(tx); throw Object.assign(new Error('deadlock detected'), { code: fail.code }); }); }
    return txn.call(this, fn);
  } as BrainEngine['transaction'];
  return { seen, restore: () => { delete (t as { executeRaw?: unknown }).executeRaw; delete (t as { transaction?: unknown }).transaction; } };
}
const triggers = async () => (await raw.executeRaw<{ rel: string; oid: string }>(
  "SELECT tgrelid::regclass::text AS rel,oid::text AS oid FROM pg_trigger WHERE tgname='deployment_writer_guard' AND NOT tgisinternal ORDER BY 1"));
const ddl = (sql: string[]) => sql.filter(s => /CREATE TRIGGER|DROP TRIGGER|LOCK TABLE|CREATE OR REPLACE FUNCTION/.test(s));

test('first install arms every guarded table; a later connect issues no DDL and takes no table lock', async () => {
  await installDeploymentWriterGuard(raw);
  const armed = await triggers();
  expect(armed.map(r => r.rel).sort()).toEqual(TABLES.filter(Boolean).sort());
  const w = watch();
  try { await installDeploymentWriterGuard(raw); } finally { w.restore(); }
  expect(ddl(w.seen.sql)).toEqual([]);
  expect(w.seen.tx).toBe(0);
  expect(await triggers()).toEqual(armed); // same trigger OIDs: nothing was dropped or re-created
});

test('drift is repaired: a missing, disabled or retargeted trigger, or a changed function body', async () => {
  const drifts = [
    'DROP TRIGGER deployment_writer_guard ON links',
    'ALTER TABLE pages DISABLE TRIGGER deployment_writer_guard',
    "CREATE OR REPLACE FUNCTION gbrain_require_deployment_writer() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN RETURN NEW; END $fn$",
    // Same body, different execution attributes: a function-level SET would authorize writes itself.
    `ALTER FUNCTION gbrain_require_deployment_writer() SET gbrain.write_sources = '["default"]'`,
    'ALTER FUNCTION gbrain_require_deployment_writer() SECURITY DEFINER',
    'ALTER FUNCTION gbrain_require_deployment_writer() STABLE',
  ];
  for (const drift of drifts) {
    await raw.executeRaw(drift);
    const w = watch();
    try { await installDeploymentWriterGuard(raw); } finally { w.restore(); }
    expect(w.seen.tx).toBe(1);
    const statements = ddl(w.seen.sql);
    // Locks first, sources before every other guarded table.
    expect(statements[0]).toStartWith('LOCK TABLE "sources",');
    expect((await triggers()).map(r => r.rel).sort()).toEqual([...TABLES].sort());
    const [fn] = await raw.executeRaw<{ secdef: boolean; config: string[] | null; vol: string }>(
      "SELECT prosecdef AS secdef,proconfig AS config,provolatile AS vol FROM pg_proc WHERE oid=to_regprocedure('gbrain_require_deployment_writer()')");
    expect(fn).toEqual({ secdef: false, config: null, vol: 'v' });
    const again = watch();
    try { await installDeploymentWriterGuard(raw); } finally { again.restore(); }
    expect(again.seen.tx).toBe(0); // repaired, so the next connect is a catalog read again
  }
  // The repaired function still refuses an uncoordinated canonical write.
  await raw.executeRaw("UPDATE persistence_brain SET enabled=true WHERE singleton=1");
  try {
    await expect(raw.executeRaw("INSERT INTO sources(id,name) VALUES('guard-probe','guard-probe')")).rejects.toThrow(/writer_coordinator_required/);
  } finally { await raw.executeRaw("UPDATE persistence_brain SET enabled=false WHERE singleton=1"); }
});

test('a deadlock or lock timeout during a needed install is re-run; any other error is named and thrown', async () => {
  const prior = { ...guardInstallTuning };
  const sleeps: number[] = [];
  guardInstallTuning.sleep = async ms => { sleeps.push(ms); };
  try {
    await raw.executeRaw('DROP TRIGGER deployment_writer_guard ON tags');
    const w = watch({ code: '40P01', times: 2 });
    try { await installDeploymentWriterGuard(raw); } finally { w.restore(); }
    expect(w.seen.tx).toBe(3);
    expect(sleeps).toHaveLength(2);
    expect((await triggers()).map(r => r.rel)).toContain('tags');

    await raw.executeRaw('DROP TRIGGER deployment_writer_guard ON tags');
    const t = watch({ code: '55P03', times: 9 });
    let error: unknown;
    try { await installDeploymentWriterGuard(raw).catch(e => { error = e; }); } finally { t.restore(); }
    expect(t.seen.tx).toBe(guardInstallTuning.attempts);
    expect(error).toMatchObject({ code: '55P03', gbrainStartupStep: 'writer_guard_install' });

    const n = watch({ code: '42501', times: 1 });
    let other: unknown;
    try { await installDeploymentWriterGuard(raw).catch(e => { other = e; }); } finally { n.restore(); }
    expect(n.seen.tx).toBe(1);
    expect(other).toMatchObject({ code: '42501', gbrainStartupStep: 'writer_guard_install' });
    await installDeploymentWriterGuard(raw);
    expect((await triggers()).map(r => r.rel)).toContain('tags');
  } finally { Object.assign(guardInstallTuning, prior); }
});

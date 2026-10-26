import { assertDeploymentOperation } from '../src/core/persistence/deployment-policy.ts';
import { awaitPendingLastRetrievedWrites } from '../src/core/last-retrieved.ts';
import { upsertSessionContextState, getSessionContextState, appendCheckpointManifest, getCheckpointManifest } from '../src/core/context/session-state.ts';
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { isolatedPersistencePostgres } from './helpers/persistence-postgres.ts';
import { createEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { operationsByName } from '../src/core/operations.ts';
import { persistenceEngine } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { assertUnmanagedCanonicalWriter } from '../src/core/persistence/maintenance.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { performManagedSync } from '../src/core/persistence/sync-run.ts';

let engine: BrainEngine;
const engines: BrainEngine[] = [];
let closePostgres: (() => Promise<void>) | undefined;
const ctx = () => ({ engine, sourceId: 'default', remote: false, dryRun: false,
  config: { engine: engine.kind }, logger: { info() {}, warn() {}, error() {} } });
beforeAll(async () => {
  engine = await createEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite' }); await engine.initSchema(); engines.push(engine);
  if (process.env.DATABASE_URL) {
    const fixture = await isolatedPersistencePostgres(process.env.DATABASE_URL);
    closePostgres = fixture.close; await fixture.engine.disconnect();
    const pg = await createEngine({ engine: 'postgres' });
    const config = { database_url: fixture.databaseUrl, poolSize: 4 };
    await pg.connect(config); engines.push(pg);
  } else if (process.env.GBRAIN_REQUIRE_RUNTIME_POSTGRES === '1') {
    throw new Error('Runtime Postgres qualification requires the isolated DATABASE_URL fixture.');
  }
}, 120_000);
afterAll(async () => { for (const item of engines) { await disposePersistenceConsumer(item); await item.disconnect(); } await closePostgres?.(); });
const qualified = (slug: string, content: string, expected_revision?: string) => operationsByName.put_page!.handler(ctx(), {
  slug, content: `---\ntitle: Runtime example\ntype: note\n---\n${content}`, request_id: randomUUID(),
  ...(expected_revision ? { expected_revision } : {}),
});

test('actual factory permits attributed create and caller-revision replacement with activation false', async () => {
  for (engine of engines) {
  expect((await engine.executeRaw<{ enabled: boolean }>('SELECT enabled FROM persistence_brain'))[0].enabled).toBe(false);
  const first = await qualified('runtime/example', 'first') as Record<string, unknown>;
  expect(first.state).toBe('committed');
  const next = await qualified('runtime/example', 'second', String(first.revision)) as Record<string, unknown>;
  const status = await operationsByName.get_write_request!.handler(ctx(), { request_id: next.request_id }) as Record<string, unknown>;
  expect(status.state).toBe('committed');
  const list = await operationsByName.list_write_requests!.handler(ctx(), {}) as { requests: unknown[] };
  expect(list.requests).toHaveLength(2);
  const cancel = await operationsByName.cancel_write_request!.handler(ctx(), { request_id: next.request_id }) as Record<string, unknown>;
  expect(cancel.state).toBe('committed');
  const exact = await operationsByName.get_page!.handler(ctx(), { slug: 'runtime/example' }) as Record<string, unknown>;
  expect(exact).toBeDefined();
  const fuzzy = await operationsByName.get_page!.handler(ctx(), { slug: 'runtime/exam', fuzzy: true }) as Record<string, unknown>;
  expect(fuzzy).toBeDefined();

  expect(next.state).toBe('committed');
  expect((await engine.getPage('runtime/example', { sourceId: 'default' }))?.compiled_truth.trim()).toBe('second');
  const rows = await engine.executeRaw<{ principal_kind: string; state: string }>(
    "SELECT principal_kind,state FROM persistence_requests WHERE slug='runtime/example'");
  expect(rows).toHaveLength(2); expect(rows.every(row => row.principal_kind === 'local_cli' && row.state === 'committed')).toBe(true);
  }
});

test('unqualified ordinary methods, raw SQL, transaction clones and reserved handles cannot mutate or self-grant', async () => {
  for (engine of engines) {
  for (const attempt of [
    () => engine.putPage('runtime/unqualified', { title: 'Unsafe', type: 'note', compiled_truth: 'no' }),
    () => engine.putRawData('runtime/example', 'unqualified', {}),
    () => engine.createVersion('runtime/example'),
    () => engine.runMigration(99999, 'DROP TABLE pages'),
    () => engine.executeRaw("UPDATE persistence_brain SET enabled=false"),
    () => engine.executeRaw("WITH changed AS (UPDATE persistence_brain SET enabled=false RETURNING *) SELECT * FROM changed"),
    () => engine.executeRaw('TRUNCATE persistence_requests'),
    () => engine.executeRaw("SELECT set_config('standard_conforming_strings','off',true)"),
    () => engine.executeRaw("SELECT pg_catalog.\"set_config\"('standard_conforming_strings','off',true)"),
    () => engine.executeRaw("SELECT pg_catalog.U&\"\\0073et_config\"('standard_conforming_strings','off',true)"),
    () => sqlQueryForEngine(engine)`DELETE FROM persistence_requests`,
    () => engine.executeRaw("COMMIT; UPDATE pages SET compiled_truth='escaped'"),
    () => engine.executeRaw("SELECT 1; COMMIT; UPDATE pages SET compiled_truth='escaped'"),
    () => engine.executeRaw('ALTER TABLE pages DISABLE TRIGGER ALL'),
    () => engine.transaction(tx => tx.putPage('runtime/clone', { title: 'Unsafe', type: 'note', compiled_truth: 'no' })),
    () => engine.transactionDirect(tx => tx.executeRaw("UPDATE pages SET compiled_truth='no'")),
    () => engine.withReservedConnection(conn => conn.executeRaw("DELETE FROM persistence_requests")),
  ]) {
    await expect(attempt()).rejects.toBeDefined();
  }
  expect((engine as unknown as { sql?: unknown }).sql).toBeUndefined();
  expect((engine as unknown as { db?: unknown }).db).toBeUndefined();
  expect(Object.getOwnPropertyDescriptor(engine, '_db')).toBeUndefined();
  expect(Object.getOwnPropertyDescriptor(engine, '_sql')).toBeUndefined();
  expect(Object.getPrototypeOf(engine)).toBeNull();
  expect((await engine.getPage('runtime/example', { sourceId: 'default' }))?.compiled_truth.trim()).toBe('second');
  expect(await engine.getPage('runtime/unqualified', { sourceId: 'default' })).toBeNull();
  expect(await engine.executeRaw('SELECT count(*)::integer AS n FROM persistence_requests')).toEqual([{ n: 2 }]);
  expect(await engine.executeRaw('SELECT count(*)::integer AS n FROM page_versions')).toEqual([{ n: 1 }]);
  }
});

test('runtime policy cannot be relaxed by config and SQL triggers protect trusted-engine accidents independent of enabled', async () => {
  for (engine of engines) {
  await expect(engine.setConfig('persistence.enabled', 'false')).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await expect(engine.unsetConfig('version')).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await expect(assertUnmanagedCanonicalWriter(engine, 'ordinary background import')).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await expect(engine.putPage('runtime/config-bypass', { title: 'No', type: 'note', compiled_truth: 'no' })).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  const operator = persistenceEngine(engine);
  for (const sql of [
    "UPDATE pages SET compiled_truth='unsafe' WHERE slug='runtime/example'",
    "INSERT INTO raw_data(page_id,source,data) SELECT id,'unsafe','{}'::jsonb FROM pages LIMIT 1",
    "INSERT INTO page_versions(page_id,compiled_truth) SELECT id,'unsafe' FROM pages LIMIT 1",
    "INSERT INTO links(from_page_id,to_page_id) SELECT id,id FROM pages LIMIT 1",
  ]) await expect(operator.executeRaw(sql)).rejects.toThrow('writer_coordinator_required');
  }
});

test('all registry callers deny unsupported semantic writers before provider or job work', async () => {
  for (engine of engines) {
  for (const name of ['extract_entities','extract_facts','ontology_propose','log_ingest','add_link','remove_link',
    'loops_close','loops_mute','loops_unmute','submit_job','submit_agent','file_upload','put_raw_data']) {
    const op = operationsByName[name]; expect(op, name).toBeDefined();
    await expect(op!.handler(ctx(), {})).rejects.toMatchObject({ code: 'permission_denied' });
  }
  await expect(performManagedSync(engine, {} as never)).rejects.toBeDefined();
  expect(await engine.executeRaw("SELECT count(*)::integer AS n FROM persistence_requests WHERE state='queued'")).toEqual([{ n: 0 }]);
  }
});

test('read callbacks remain usable across multiple raw reads and nested transactions', async () => {
  for (engine of engines) {
  for (const method of ['transaction', 'transactionDirect'] as const) {
    await engine[method](async tx => {
      expect(await tx.executeRaw('SELECT 11 AS value')).toEqual([{ value: 11 }]);
      expect(await tx.executeRaw('SELECT 12 AS value')).toEqual([{ value: 12 }]);
      expect(await tx.executeRaw("SELECT CASE WHEN true THEN 'safe;value' ELSE 'no' END AS value")).toEqual([{ value: 'safe;value' }]);
      await tx.transaction(async nested => {
        expect(await nested.executeRaw('SELECT 13 AS value')).toEqual([{ value: 13 }]);
        await expect(nested.executeRaw("UPDATE persistence_brain SET enabled=false")).rejects.toBeDefined();
      });
    });
  }
  await engine.withReservedConnection(async connection => {
    expect(await connection.executeRaw('SELECT 14 AS value')).toEqual([{ value: 14 }]);
    expect(await connection.executeRaw('SELECT 15 AS value')).toEqual([{ value: 15 }]);
  });
  }
});

test('read-scoped conditional mutations are rejected before provider work', async () => {
  for (engine of engines) {
  await expect(operationsByName.think!.handler(ctx(), { save: true })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(operationsByName.think!.handler(ctx(), { take: true })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(operationsByName.request_tools!.handler(ctx(), { surface: 'full' })).rejects.toMatchObject({ code: 'permission_denied' });
  }
});

test('runtime reads retain retrieval telemetry and scoped session/checkpoint continuity', async () => {
  for (engine of engines) {
    await operationsByName.get_page!.handler(ctx(), { slug: 'runtime/example' });
    await awaitPendingLastRetrievedWrites();
    const [row] = await engine.executeRaw<{ tracked: boolean }>("SELECT last_retrieved_at IS NOT NULL AS tracked FROM pages WHERE slug='runtime/example'");
    expect(row?.tracked).toBe(true);
    const session = randomUUID();
    await upsertSessionContextState(engine, 'default', 'client-example', session, { standingEntities: ['runtime/example'], lastWakeAt: '2026-10-25T12:00:00.123456Z', cursorSlug: 'runtime/example' });
    const state = await getSessionContextState(engine, 'default', 'client-example', session);
    expect(state?.standing_entities).toEqual(['runtime/example']);
    expect(state?.surfaced_slugs).toEqual(['runtime/example']);
    expect(state?.last_wake_at).toBe('2026-10-25T12:00:00.123456Z');
    expect(await getSessionContextState(engine, 'default', 'other-client', session)).toBeNull();
    expect(await appendCheckpointManifest(engine, 'default', 'client-example', session, [{ slug: 'runtime/example', title: 'Example' }], { seg: 'segment-example', n: 1 })).toBe(true);
    expect((await getCheckpointManifest(engine, 'default', 'client-example', session))?.[0]).toMatchObject({ slug: 'runtime/example', seg: 'segment-example', n: 1 });
    await expect(engine.executeRaw("UPDATE session_context_state SET client_id='forged'")).rejects.toBeDefined();
    expect((await engine.getPage('runtime/example', { sourceId: 'default' }))?.compiled_truth.trim()).toBe('second');
  }
});

test('admin-scoped read diagnostics retain their authority semantics without enabling admin mutations', async () => {
  for (const name of ['get_stats','get_health','run_doctor','quarantine_list','get_usage','get_status_snapshot','search_stats','search_tune','cache_stats','get_job','list_jobs','get_job_progress','get_job_stats','file_list','file_url','reload_schema_pack']) {
    expect(() => assertDeploymentOperation(operationsByName[name]!, {}), name).not.toThrow();
  }
  for (engine of engines) {
    const stats = await operationsByName.get_stats!.handler(ctx(), {}) as { page_count: number };
    expect(Number(stats.page_count)).toBe(1);
    expect(await operationsByName.get_health!.handler(ctx(), {})).toBeDefined();
  }
  expect(() => assertDeploymentOperation(operationsByName.purge_deleted_pages!, {})).toThrow();
  expect(() => assertDeploymentOperation(operationsByName.schema_apply_mutations!, {})).toThrow();
});

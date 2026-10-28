/** Explicit native SQL qualification; never discovered as a default test lane. */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync } from 'node:fs';
import type { BrainEngine } from '../../src/core/engine.ts';
import { MinionQueue } from '../../src/core/minions/queue.ts';
import { currentRetentionDecision, withAutomaticRetention } from '../../src/core/retention-policy.ts';
import { GENERIC_RETENTION_CATALOG_SQL, GENERIC_RETENTION_REFERENCES, verifyGenericRetentionCatalog } from '../../src/core/minions/generic-retention.ts';
import { initializeGenericRetentionSweep, runGenericRetentionSweep } from '../../src/core/minions/retention-sweep.ts';
import { RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT } from '../../src/core/minions/retention-sweep-contract.ts';
import { backend, openBackend, closeBackend, blocks, deferred, observedTransactions, pid, until, type NativeBackend } from './retention-native-backend.ts';

let native: NativeBackend;
const proof: Record<string, unknown>[] = [];
const record = (row: Record<string, unknown>) => {
  proof.push(row); console.log('RETENTION_NATIVE_RESULT ' + JSON.stringify({ backend, ...row }));
};
beforeAll(async () => {
  expect(process.platform).toBe('linux'); expect(process.getuid?.()).toBe(0); expect(process.getgid?.()).toBe(0);
  const path = '/etc/gbrain/retention-policy.json', parent = lstatSync('/etc/gbrain'), file = lstatSync(path);
  const digest = createHash('sha256').update(readFileSync(path)).digest('hex');
  expect(parent.isDirectory()).toBe(true); expect(parent.isSymbolicLink()).toBe(false);
  expect([parent.uid, parent.gid, parent.mode & 0o777]).toEqual([0, 0, 0o755]);
  expect(file.isFile()).toBe(true); expect(file.isSymbolicLink()).toBe(false);
  expect([file.uid, file.gid, file.mode & 0o777]).toEqual([0, 0, 0o444]);
  expect(digest).toBe('ccae3ecc2577306b6472e1c1dad1b1a44095087eef1816b43e545aee1945bd54');
  expect(currentRetentionDecision('receipt-history')).toMatchObject({ status: 'approved-window', hours: 96 });
  console.log('RETENTION_NATIVE_POLICY ' + JSON.stringify({ backend, policy_uid: file.uid, policy_gid: file.gid,
    policy_mode: '0444', policy_regular: file.isFile(), policy_symlink: file.isSymbolicLink(),
    parent_uid: parent.uid, parent_gid: parent.gid, parent_mode: '0755', policy_sha256: digest }));
  native = await openBackend();
  verifyGenericRetentionCatalog(await native.admin.executeRaw(GENERIC_RETENTION_CATALOG_SQL));
  expect(GENERIC_RETENTION_REFERENCES).toHaveLength(14);
}, 60_000);
afterAll(async () => { await closeBackend(native); });
beforeEach(async () => {
  // The URL/role/fresh-database checks above precede every destructive fixture operation.
  await native.admin.executeRaw('TRUNCATE minion_jobs RESTART IDENTITY CASCADE');
  await native.admin.executeRaw('TRUNCATE op_checkpoints CASCADE');
});

const application = { version: 1, kind: 'application' };
async function terminal(engine = native.admin): Promise<number> {
  const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,status,submission_authority,updated_at)
    VALUES('retention-backend','completed',$1::jsonb,statement_timestamp()-interval '30 days') RETURNING id`, [application]);
  if (!Number.isSafeInteger(row?.id)) throw new Error('Native synthetic job identity missing');
  return row.id;
}
const tables = [...new Set(GENERIC_RETENTION_REFERENCES.map(ref => ref.table)), 'op_checkpoints'];
async function snapshot(engine = native.admin) {
  // Fixed internal table names; ordering uses complete row bytes, including composite PK tables.
  const rows = [];
  for (const table of tables) rows.push([table, await engine.executeRaw(`SELECT to_jsonb(t) AS row FROM public."${table}" t ORDER BY to_jsonb(t)::text`)]);
  return rows;
}
async function prune(engine = native.a, upperId?: number) {
  const result = await withAutomaticRetention('receipt-history', () =>
    new MinionQueue(engine).pruneWithReport({ olderThan: new Date(), upperId }));
  if ('reason' in result || result.status === 'retention-held') throw new Error('The actual approved pruning was held');
  return result;
}
const initialize = () => withAutomaticRetention('receipt-history', () => initializeGenericRetentionSweep(native.admin));
const sweep = (engine = native.a) => withAutomaticRetention('receipt-history', () => runGenericRetentionSweep(engine));

// These are actual schema-valid fixture arrangements, not replacements for SQL execution.
const histories = [
  ['minion_inbox', 'job_id', "INSERT INTO minion_inbox(job_id,sender,payload) VALUES($1,'qualification','{}'::jsonb)"],
  ['minion_attachments', 'job_id', "INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256) VALUES($1,'retained','text/plain',decode('61','hex'),1,repeat('a',64))"],
  ['subagent_messages', 'job_id', "INSERT INTO subagent_messages(job_id,message_idx,role,content_blocks) VALUES($1,0,'user','[]'::jsonb)"],
  ['subagent_tool_executions', 'job_id', "INSERT INTO subagent_tool_executions(job_id,message_idx,tool_use_id,tool_name,input,status) VALUES($1,0,'qualification','qualification','{}'::jsonb,'complete')"],
  ['subagent_rate_leases', 'owner_job_id', "INSERT INTO subagent_rate_leases(owner_job_id,key,expires_at) VALUES($1,'qualification',now()+interval '1 hour')"],
  ['mcp_spend_reservations', 'job_id', "INSERT INTO mcp_spend_reservations(reservation_id,client_id,job_id,estimated_cents,model,provider,status,expires_at) VALUES('00000000-0000-4000-8000-000000000001','qualification',$1,0,'qualification','qualification','settled',now()+interval '1 hour')"],
  ['minion_lease_pressure_log', 'job_id', "INSERT INTO minion_lease_pressure_log(job_id,lease_key,active_at_bounce,max_concurrent) VALUES($1,'qualification',1,1)"],
  ['minion_budget_log', 'job_id', "INSERT INTO minion_budget_log(job_id,event_type,cents_delta) VALUES($1,'qualification',0)"],
  ['minion_self_fix_log', 'parent_id', "INSERT INTO minion_self_fix_log(parent_id,classifier_bucket,chain_depth,outcome) VALUES($1,'qualification',0,'held')"],
  ['minion_self_fix_log', 'child_id', "INSERT INTO minion_self_fix_log(child_id,classifier_bucket,chain_depth,outcome) VALUES($1,'qualification',0,'held')"],
  ['migration_impact_log', 'job_id', "INSERT INTO migration_impact_log(job_id,remediation_id,metric_name) VALUES($1,'qualification','qualification')"],
] as const;
type Ref = (typeof GENERIC_RETENTION_REFERENCES)[number];
async function insertReference(tx: BrainEngine, ref: Ref, target: number) {
  if (ref.table === 'minion_jobs') {
    await tx.executeRaw(`INSERT INTO minion_jobs(name,status,submission_authority,"${ref.column}")
      VALUES('retention-reference','completed',$2::jsonb,$1)`, [target, application]);
    return;
  }
  const item = histories.find(row => row[0] === ref.table && row[1] === ref.column);
  if (!item) throw new Error('Unqualified native reference fixture');
  await tx.executeRaw(item[2], [target]);
}
function statements(tx: BrainEngine, after: (sql: string, result: unknown) => Promise<void>): BrainEngine {
  return new Proxy(tx, { get(target, key) {
    if (key === 'transaction') return <T>(fn: (nested: BrainEngine) => Promise<T>) =>
      tx.transaction(nested => fn(statements(nested, after)));
    if (key === 'executeRaw') return async (sql: string, params?: unknown[], opts?: { signal?: AbortSignal }) => {
      const result = await tx.executeRaw(sql, params, opts); await after(sql, result); return result;
    };
    const value = Reflect.get(target, key, target); return typeof value === 'function' ? value.bind(target) : value;
  } });
}
const targetLock = (sql: string) => sql.includes('WHERE id=ANY($1::int[])') && sql.endsWith('ORDER BY id FOR UPDATE');

for (const ref of GENERIC_RETENTION_REFERENCES) {
  const label = `${ref.table}.${ref.column}`;
  test(`reference wins ${label}: native FK lock makes pruning wait, then retains complete history`, async () => {
    const target = await terminal(), ready = deferred<number>(), release = deferred();
    let expected: Awaited<ReturnType<typeof snapshot>> | undefined, waiter = 0, failure: unknown;
    const work: Promise<unknown>[] = [];
    try {
      const inserting = native.b.transaction(async tx => {
        const holder = await pid(tx); await insertReference(tx, ref, target);
        expected = await snapshot(tx); ready.resolve(holder); await release.promise;
      });
      work.push(inserting); void inserting.catch(error => { ready.reject(error); });
      const holder = await ready.promise;
      const observed = observedTransactions(native.a, async (tx, value) => { waiter = value; return tx; });
      const pruning = prune(observed, target); work.push(pruning); void pruning.catch(error => { failure = error; });
      await until(async () => { if (failure) throw failure; return waiter !== 0 && await blocks(native.admin, waiter, holder); });
      expect(waiter).not.toBe(holder); release.resolve();
      await inserting; const report = await pruning;
      expect(report).toMatchObject({ eligible: 0, deleted: 0, remaining: false });
      if (!expected) throw new Error('The native reference transaction did not retain its complete snapshot');
      expect(report.excluded[ref.reason]).toBe(1); expect(await snapshot()).toEqual(expected);
      record({ scenario: 'reference-wins', reference: label, holder, waiter, observedBlocked: true, deleted: report.deleted });
    } finally { release.resolve(); await Promise.allSettled(work); }
  });
  test(`pruner wins ${label}: actual target lock blocks insertion and FK refusal prevents orphan history`, async () => {
    const target = await terminal(), ready = deferred<number>(), release = deferred();
    let waiter = 0, insertFailure: unknown;
    const work: Promise<unknown>[] = [];
    try {
      const observed = observedTransactions(native.a, async (tx, holder) => statements(tx, async sql => {
        if (targetLock(sql)) { ready.resolve(holder); await release.promise; }
      }));
      const pruning = prune(observed, target); work.push(pruning); void pruning.catch(error => ready.reject(error));
      const holder = await ready.promise;
      const inserting = native.b.transaction(async tx => { waiter = await pid(tx); await insertReference(tx, ref, target); });
      work.push(inserting); void inserting.catch(error => { insertFailure = error; });
      await until(async () => { if (insertFailure) throw insertFailure; return waiter !== 0 && await blocks(native.admin, waiter, holder); });
      expect(waiter).not.toBe(holder); release.resolve();
      const report = await pruning, outcome = await Promise.allSettled([inserting]);
      expect(report).toMatchObject({ eligible: 1, deleted: 1 }); expect(outcome[0].status).toBe('rejected');
      expect(insertFailure).toMatchObject({ code: '23503' });
      for (const table of tables) expect(await native.admin.executeRaw(`SELECT 1 FROM public."${table}" LIMIT 1`)).toEqual([]);
      record({ scenario: 'pruner-wins', reference: label, holder, waiter, observedBlocked: true, deleted: report.deleted, insertCode: '23503' });
    } finally { release.resolve(); await Promise.allSettled(work); }
  });
}

test('a real deletion followed by cursor-update failure rolls back every job and the original cursor', async () => {
  await terminal(); await initialize(); const before = await snapshot();
  let deleted = false;
  const observed = observedTransactions(native.a, async tx => statements(tx, async (sql, result) => {
    if (sql.startsWith('DELETE FROM minion_jobs')) { expect(result).toHaveLength(1); deleted = true; }
    if (sql.startsWith('UPDATE op_checkpoints SET completed_keys=')) throw new Error('Synthetic post-deletion progress failure');
  }));
  await expect(sweep(observed)).rejects.toThrow('Synthetic post-deletion progress failure');
  expect(deleted).toBe(true); expect(await snapshot()).toEqual(before);
  expect(await sweep()).toMatchObject({ eligible: 1, deleted: 1, remaining: false });
});

test('native readonly preview and transaction-local DMY preserve the exact requested UTC boundary', async () => {
  const older = await terminal(), newer = await terminal();
  await native.admin.executeRaw("UPDATE minion_jobs SET updated_at=CASE WHEN id=$1 THEN '2019-12-31T00:00:00Z'::timestamptz ELSE '2020-01-15T00:00:00Z'::timestamptz END", [older]);
  const before = await snapshot();
  const preview = await native.a.transaction(async tx => {
    await tx.executeRaw('SET TRANSACTION READ ONLY');
    await tx.executeRaw("SET LOCAL DateStyle TO 'SQL, DMY'");
    return new MinionQueue(tx).pruneWithReport({ olderThan: new Date('2020-01-02T00:00:00.000Z'), dryRun: true });
  });
  expect(preview).toMatchObject({ status: 'dry-run', eligible: 1, deleted: 0,
    scope: { cutoff: '2020-01-02T00:00:00.000Z' } });
  expect(await snapshot()).toEqual(before);
  const deleted = await native.a.transaction(async tx => {
    await tx.executeRaw("SET LOCAL DateStyle TO 'SQL, DMY'");
    return prune(tx);
  });
  // Both old fixtures are past the current96h policy: the actual requested
  // boundary above is tested separately with a real conditional deletion.
  expect(deleted.deleted).toBe(2);
  const a = await terminal(), b = await terminal();
  await native.admin.executeRaw("UPDATE minion_jobs SET updated_at=CASE WHEN id=$1 THEN '2019-12-31T00:00:00Z'::timestamptz ELSE '2020-01-15T00:00:00Z'::timestamptz END", [a]);
  const exact = await native.a.transaction(async tx => {
    await tx.executeRaw("SET LOCAL DateStyle TO 'SQL, DMY'");
    return withAutomaticRetention('receipt-history', () => new MinionQueue(tx).pruneWithReport({ olderThan: new Date('2020-01-02T00:00:00.000Z') }));
  });
  if ('reason' in exact || exact.status === 'retention-held') throw new Error('The actual approved DMY pruning was held');
  expect(exact).toMatchObject({ eligible: 1, deleted: 1, scope: { cutoff: '2020-01-02T00:00:00.000Z' } });
  expect(await native.admin.executeRaw('SELECT id FROM minion_jobs ORDER BY id')).toEqual([{ id: b }]);
  record({ scenario: 'readonly-and-dmy', older, newer, previewCutoff: preview.scope.cutoff, actualCutoff: exact.scope.cutoff });
});

test('a longer current policy progresses the immutable previously admitted cutoff and upper ID', async () => {
  const expired = await terminal(), protectedId = await terminal();
  await native.admin.executeRaw("UPDATE minion_jobs SET updated_at=statement_timestamp()-interval '48 hours' WHERE id=$1", [protectedId]);
  const initialized = await initialize();
  if (!('header' in initialized)) throw new Error('The approved initializer was held');
  const [prior] = await native.admin.executeRaw<{ cutoff: string }>(`SELECT to_char((statement_timestamp()-interval '24 hours') AT TIME ZONE 'UTC',
    'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS cutoff`);
  const admitted = { ...initialized.header, cutoff: prior.cutoff };
  await native.admin.executeRaw('UPDATE op_checkpoints SET completed_keys=$1::text::jsonb WHERE op=$2 AND fingerprint=$3',
    [JSON.stringify([admitted]), RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT]);
  const result = await sweep();
  if ('reason' in result) throw new Error('The actual approved sweep was held');
  expect(result).toMatchObject({ status: 'completed', visited: 2, eligible: 1, deleted: 1, remaining: false });
  expect(result.cursor).toEqual({ ...admitted, afterId: protectedId, state: 'observed-end' });
  expect(Date.parse(result.scope.cutoff)).toBeLessThan(Date.parse(admitted.cutoff));
  expect(await native.admin.executeRaw('SELECT id FROM minion_jobs ORDER BY id')).toEqual([{ id: protectedId }]);
  record({ scenario: 'policy-window-transition', expired, protectedId, originalCutoff: admitted.cutoff, executedCutoff: result.scope.cutoff });
});

test('durable native continuation passes257 held rows, excludes new admissions, and wraps only after observed end', async () => {
  await native.admin.executeRaw(`INSERT INTO minion_jobs(name,status,submission_authority,updated_at)
    SELECT 'held-prefix','completed',$1::jsonb,statement_timestamp()-interval '30 days' FROM generate_series(1,257)`, [application]);
  await native.admin.executeRaw(`INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
    SELECT id,'retained','text/plain',decode('61','hex'),1,repeat('a',64) FROM minion_jobs`);
  const tail = await terminal(); await initialize();
  const [original] = await native.admin.executeRaw<{ completed_keys: unknown }>('SELECT completed_keys FROM op_checkpoints WHERE op=$1', [RETENTION_SWEEP_OP]);
  const fresh = await terminal();
  const first = await sweep(), second = await sweep();
  if ('reason' in first || 'reason' in second) throw new Error('The actual bounded sweeps were held');
  expect(first).toMatchObject({ status: 'incomplete', visited: 256, deleted: 0, remaining: true, excluded: { attachments: 256 } });
  expect(second).toMatchObject({ status: 'completed', visited: 2, deleted: 1, remaining: false, excluded: { attachments: 1 } });
  expect(second.cursor).toMatchObject({ upperId: tail, afterId: tail, state: 'observed-end' });
  expect(await native.admin.executeRaw('SELECT id FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id', [[tail, fresh]])).toEqual([{ id: fresh }]);
  const wrapped = await sweep();
  if ('reason' in wrapped) throw new Error('The approved next sweep was held');
  expect(wrapped.cursor.upperId).toBe(fresh); expect(wrapped.cursor.cutoff >= second.cursor.cutoff).toBe(true);
  expect(wrapped).toMatchObject({ remaining: true, deleted: 0, excluded: { attachments: 256 } });
  record({ scenario: 'bounded-native-continuation', original, tail, fresh, first, second, wrapped });
});

test('concurrent actual sweep runners wait on the cursor and advance without duplicate deletion', async () => {
  await terminal(); await initialize(); const ready = deferred<number>(), release = deferred();
  let waiter = 0, failure: unknown;
  const work: Promise<unknown>[] = [];
  try {
    const observed = observedTransactions(native.a, async (tx, holder) => statements(tx, async sql => {
      if (sql.startsWith('SELECT fingerprint,completed_keys') && sql.endsWith('FOR UPDATE')) {
        ready.resolve(holder); await release.promise;
      }
    }));
    const first = sweep(observed); work.push(first); void first.catch(error => ready.reject(error));
    const holder = await ready.promise;
    const second = sweep(observedTransactions(native.b, async (tx, value) => { waiter = value; return tx; }));
    work.push(second); void second.catch(error => { failure = error; });
    await until(async () => { if (failure) throw failure; return waiter !== 0 && await blocks(native.admin, waiter, holder); });
    expect(holder).not.toBe(waiter); release.resolve();
    const [a, b] = await Promise.all([first, second]);
    if ('reason' in a || 'reason' in b) throw new Error('The actual approved sweeps were held');
    expect(a.deleted + b.deleted).toBe(1); expect(a.remaining).toBe(false); expect(b.remaining).toBe(false);
    expect(await native.admin.executeRaw('SELECT 1 FROM minion_jobs')).toEqual([]);
    record({ scenario: 'cursor-runners', holder, waiter, observedBlocked: true, totalDeleted: a.deleted + b.deleted });
  } finally { release.resolve(); await Promise.allSettled(work); }
});

test('actual reference-probe plans retain index definitions, cardinalities, buffers and batch elapsed work', async () => {
  const target = await terminal(), cardinality = 2048;
  const bulk = [
    `INSERT INTO minion_jobs(name,status,submission_authority,parent_job_id,budget_owner_job_id,private_queue_owner_job_id)
      SELECT 'scale-dependent','completed',$3::jsonb,$1::int,$1::int,$1::int FROM generate_series(1,$2::int)`,
    `INSERT INTO minion_inbox(job_id,sender,payload) SELECT $1,'scale','{}'::jsonb FROM generate_series(1,$2::int)`,
    `INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
      SELECT $1,'scale-'||g,'text/plain',decode('61','hex'),1,repeat('a',64) FROM generate_series(1,$2::int) g`,
    `INSERT INTO subagent_messages(job_id,message_idx,role,content_blocks) SELECT $1,g,'user','[]'::jsonb FROM generate_series(1,$2::int) g`,
    `INSERT INTO subagent_tool_executions(job_id,message_idx,tool_use_id,tool_name,input,status)
      SELECT $1,g,'scale-'||g,'qualification','{}'::jsonb,'complete' FROM generate_series(1,$2::int) g`,
    `INSERT INTO subagent_rate_leases(owner_job_id,key,expires_at) SELECT $1,'scale',now()+interval '1 hour' FROM generate_series(1,$2::int)`,
    `INSERT INTO mcp_spend_reservations(reservation_id,client_id,job_id,estimated_cents,model,provider,status,expires_at)
      SELECT md5('retention-scale-'||g)::uuid,'qualification',$1,0,'qualification','qualification','settled',now()+interval '1 hour' FROM generate_series(1,$2::int) g`,
    `INSERT INTO minion_lease_pressure_log(job_id,lease_key,active_at_bounce,max_concurrent) SELECT $1,'qualification',1,1 FROM generate_series(1,$2::int)`,
    `INSERT INTO minion_budget_log(job_id,event_type,cents_delta) SELECT $1,'qualification',0 FROM generate_series(1,$2::int)`,
    `INSERT INTO minion_self_fix_log(parent_id,child_id,classifier_bucket,chain_depth,outcome) SELECT $1,$1,'qualification',0,'held' FROM generate_series(1,$2::int)`,
    `INSERT INTO migration_impact_log(job_id,remediation_id,metric_name) SELECT $1,'qualification','qualification' FROM generate_series(1,$2::int)`,
  ];
  for (const sql of bulk) await native.admin.executeRaw(sql, sql.includes('$3') ? [target, cardinality, application] : [target, cardinality]);
  const measuredTables = [...new Set(GENERIC_RETENTION_REFERENCES.map(ref => ref.table))];
  for (const table of measuredTables) await native.admin.executeRaw(`ANALYZE public."${table}"`);
  const indexes = await native.admin.executeRaw('SELECT tablename,indexname,indexdef FROM pg_indexes WHERE schemaname=$1 AND tablename=ANY($2::text[]) ORDER BY tablename,indexname', ['public', measuredTables]);
  const counts: Record<string, string> = {};
  for (const table of measuredTables) {
    const [row] = await native.admin.executeRaw<{ count: string }>(`SELECT count(*)::text AS count FROM public."${table}"`);
    expect(row.count).toBe(String(cardinality + (table === 'minion_jobs' ? 1 : 0))); counts[table] = row.count;
  }
  const arms = [];
  for (const ref of GENERIC_RETENTION_REFERENCES) {
    const sql = `SELECT DISTINCT r."${ref.column}" AS id FROM public."${ref.table}" r WHERE r."${ref.column}"=ANY($1::int[])`;
    const plan = await native.admin.executeRaw('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ' + sql, [[target]]);
    expect(plan).toHaveLength(1); arms.push({ reference: `${ref.table}.${ref.column}`, sql, plan });
  }
  const captured: { probe?: { sql: string; params: unknown[] } } = {};
  const observed = observedTransactions(native.a, async tx => new Proxy(tx, { get(owner, key) {
    if (key === 'executeRaw') return (sql: string, params?: unknown[], options?: { signal?: AbortSignal }) => {
      if (sql.startsWith('SELECT c.id,') && params) captured.probe = { sql, params };
      return tx.executeRaw(sql, params, options);
    };
    const value = Reflect.get(owner, key, owner); return typeof value === 'function' ? value.bind(owner) : value;
  } }));
  const start = performance.now(), result = await prune(observed, target), elapsedMs = performance.now() - start;
  expect(result).toMatchObject({ eligible: 0, deleted: 0, visited: 1, excluded: { connectedJobs: 1 } });
  if (!captured.probe) throw new Error('Actual combined reference statement was not observed');
  const combinedPlan = await native.admin.executeRaw('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ' + captured.probe.sql, captured.probe.params);
  expect(combinedPlan).toHaveLength(1);
  record({ scenario: 'measured-reference-work', fixtureRowsPerHistoryTable: cardinality, counts, indexes, arms,
    actualCombinedSql: captured.probe.sql, combinedPlan, elapsedMs, result,
    limitation: 'Synthetic cardinalities and native role only; no production-scale latency or future-DDL safety claim.' });
});

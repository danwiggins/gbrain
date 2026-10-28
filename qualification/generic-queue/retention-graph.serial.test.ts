import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { MinionQueue } from '../../src/core/minions/queue.ts';
import { currentRetentionDecision, withAutomaticRetention } from '../../src/core/retention-policy.ts';
import { EXTRACTION_OWNER_QUEUE, EXTRACTION_OWNER_KIND } from '../../src/core/autopilot-service/extraction-contract.ts';
import { initializeGenericRetentionSweep, runGenericRetentionSweep } from '../../src/core/minions/retention-sweep.ts';
import { RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT, parseRetentionSweepHeader } from '../../src/core/minions/retention-sweep-contract.ts';
import { GENERIC_RETENTION_BATCH_SIZE, GENERIC_RETENTION_CATALOG_SQL, verifyGenericRetentionCatalog, type GenericPruneReport } from '../../src/core/minions/generic-retention.ts';
import { createEngine } from '../../src/core/engine-factory.ts';
import { runRetentionPurge } from '../../src/core/retention-maintenance.ts';
import { purgeStaleCheckpoints, recordCompleted, clearOpCheckpoint } from '../../src/core/op-checkpoint.ts';
import type { BrainEngine } from '../../src/core/engine.ts';

let engine: PGLiteEngine;
let queue: MinionQueue;
beforeAll(async () => {
  // Mandatory exact synthetic loader precondition. Never fall back to a held
  // policy and count a no-op as graph-safe deletion qualification.
  expect(process.platform).toBe('linux');
  expect(process.getuid?.()).toBe(0);
  expect(currentRetentionDecision('receipt-history')).toMatchObject({ status: 'approved-window', hours: 96 });
  engine = new PGLiteEngine();
  await engine.connect({ database_url: '' });
  await engine.initSchema();
  queue = new MinionQueue(engine);
}, 60_000);
afterAll(async () => { await engine?.disconnect(); });
beforeEach(async () => {
  await engine.executeRaw('TRUNCATE minion_jobs RESTART IDENTITY CASCADE');
  // Explicit operator-only arrangement in this disposable namespace database.
  await engine.executeRaw('TRUNCATE op_checkpoints CASCADE');
});

const application = { version: 1, kind: 'application' };
// Operator-owned arrangement of only disposable synthetic protocol rows.
async function terminal(queueName = 'default', authority: unknown = application) {
  const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,status,submission_authority,updated_at)
    VALUES('retention-fixture',$1,'completed',$2::jsonb,now()-interval '30 days') RETURNING id`, [queueName, authority]);
  return row.id;
}
async function snapshot() {
  return Promise.all(['minion_jobs', 'minion_inbox', 'minion_attachments', 'minion_lease_pressure_log',
    'minion_budget_log', 'minion_self_fix_log', 'migration_impact_log', 'op_checkpoints',
    'subagent_messages', 'subagent_tool_executions', 'subagent_rate_leases', 'mcp_spend_reservations'].map(table =>
    engine.executeRaw(`SELECT to_jsonb(t) AS row FROM ${table} t ORDER BY ${table === 'op_checkpoints' ? 'op, fingerprint' : table === 'mcp_spend_reservations' ? 'reservation_id' : 'id'}`)));
}
const olderThan = () => new Date(Date.now() + 86_400_000);
const actualPrune = () => withAutomaticRetention('receipt-history', () => queue.prune({ olderThan: olderThan() }));
const links = ['parent_job_id', 'budget_owner_job_id', 'private_queue_owner_job_id'] as const;

for (const link of links) {
  for (const dimension of ['queue', 'kind'] as const) {
    test(`approved deletion preserves a private ${dimension} row linked by ${link} to an ordinary terminal owner`, async () => {
      const owner = await terminal();
      const privateRow = await terminal(dimension === 'queue' ? EXTRACTION_OWNER_QUEUE : 'default',
        dimension === 'kind' ? { version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'event-owner' } : application);
      // Fixed internal column name only; never a caller-controlled SQL identifier.
      await engine.executeRaw(`UPDATE minion_jobs SET ${link}=$1 WHERE id=$2`, [owner, privateRow]);
      const before = await snapshot();
      const counted = await queue.prune({ olderThan: olderThan(), dryRun: true });
      const deleted = await actualPrune();
      expect(await snapshot()).toEqual(before);
      expect(counted).toBe(0); expect(deleted).toBe(0);
    });
  }
  test(`approved deletion retains an ordinary terminal row carrying a private ${link} dependency`, async () => {
    const owner = await terminal(EXTRACTION_OWNER_QUEUE, { version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'event-owner' });
    const dependent = await terminal();
    await engine.executeRaw(`UPDATE minion_jobs SET ${link}=$1 WHERE id=$2`, [owner, dependent]);
    const before = await snapshot();
    const counted = await queue.prune({ olderThan: olderThan(), dryRun: true });
    const deleted = await actualPrune();
    expect(await snapshot()).toEqual(before);
    expect(counted).toBe(0); expect(deleted).toBe(0);
  });
}

test('an isolated known generic terminal row is actually deleted under the original approved automatic window', async () => {
  const id = await terminal();
  expect(await queue.prune({ olderThan: olderThan(), dryRun: true })).toBe(1);
  expect(await actualPrune()).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE id=$1', [id])).toEqual([]);
});

test('the approved policy does not grant direct manual purge or erase attachment-bearing history', async () => {
  const id = await terminal();
  await engine.executeRaw(`INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
    VALUES($1,'retained.txt','text/plain',decode('6162','hex'),2,repeat('a',64))`, [id]);
  const before = await snapshot();
  await expect(queue.prune({ olderThan: olderThan() })).rejects.toMatchObject({ code: 'retention_held' });
  expect(await actualPrune()).toBe(0);
  expect(await snapshot()).toEqual(before);
});

const initialize = () => withAutomaticRetention('receipt-history', () => initializeGenericRetentionSweep(engine));
const runSweep = (value: BrainEngine = engine) => withAutomaticRetention('receipt-history', () => runGenericRetentionSweep(value));
async function cursor() {
  const [row] = await engine.executeRaw<{ completed_keys: unknown }>('SELECT completed_keys FROM op_checkpoints WHERE op=$1 AND fingerprint=$2', [RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT]);
  return parseRetentionSweepHeader(row?.completed_keys);
}

test('normal maintenance missing state refuses without inventing first-install or restore state', async () => {
  await terminal();
  const before = await snapshot();
  await expect(runSweep()).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(before);
});

test('the explicit initializer refuses every existing reserved state rather than overwriting it', async () => {
  const initialized = await initialize();
  expect(initialized).toHaveProperty('header');
  const before = await snapshot();
  await expect(initialize()).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(before);
  await engine.executeRaw('UPDATE op_checkpoints SET completed_keys=$1::text::jsonb WHERE op=$2', ['[]', RETENTION_SWEEP_OP]);
  const corrupt = await snapshot();
  await expect(initialize()).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(runSweep()).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(corrupt);
});

test('the actual ordinary factory cannot initialize the reserved state through its read-only transaction', async () => {
  const ordinary = await createEngine({ engine: 'pglite' });
  try {
    await ordinary.connect({ database_url: '' });
    await ordinary.initSchema();
    verifyGenericRetentionCatalog(await ordinary.executeRaw<Record<string, unknown>>(GENERIC_RETENTION_CATALOG_SQL));
    // The façade opens a real READ ONLY transaction. Its FOR UPDATE setup
    // query is denied by PostgreSQL SQLSTATE25006 before any control INSERT can land.
    await expect(withAutomaticRetention('receipt-history', () => initializeGenericRetentionSweep(ordinary)))
      .rejects.toMatchObject({ code: '25006' });
    expect(await ordinary.executeRaw('SELECT fingerprint FROM op_checkpoints WHERE op=$1', [RETENTION_SWEEP_OP])).toEqual([]);
  } finally { await ordinary.disconnect(); }
});

test('durable bounded continuation passes a held prefix and does not adopt new admissions into its fixed range', async () => {
  for (let n = 0; n < GENERIC_RETENTION_BATCH_SIZE + 1; n++) await terminal(EXTRACTION_OWNER_QUEUE, application);
  const tail = await terminal();
  await initialize();
  const admitted = await cursor();
  expect(admitted.upperId).toBe(tail);
  const fresh = await queue.add('new-admission-after-retention-snapshot', {});
  expect(fresh.id).toBeGreaterThan(admitted.upperId);
  const firstResult = await runRetentionPurge(engine);
  expect(firstResult.jobs_prune_incomplete).toBe(true);
  const first = firstResult.jobs_prune_report as GenericPruneReport;
  expect(first).toMatchObject({ visited: 256, scanned: 256, eligible: 0, deleted: 0, remaining: true });
  expect(first).toHaveProperty('excluded.privateDomain', 256);
  expect(await cursor()).toEqual({ ...admitted, afterId: 256 });
  const secondResult = await runRetentionPurge(engine);
  expect(secondResult.jobs_prune_incomplete).toBe(false);
  const second = secondResult.jobs_prune_report as GenericPruneReport;
  expect(second).toMatchObject({ status: 'completed', eligible: 1, deleted: 1, remaining: false });
  expect(await cursor()).toEqual({ ...admitted, afterId: tail, state: 'observed-end' });
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE id=$1', [tail])).toEqual([]);
  expect((await queue.getJob(fresh.id))?.status).toBe('waiting');
  await runRetentionPurge(engine);
  const next = await cursor();
  expect(next.upperId).toBe(fresh.id);
  expect(next.cutoff >= admitted.cutoff).toBe(true);
});

test('a failure after deletion but before cursor CAS rolls the complete batch back', async () => {
  const target = await terminal();
  await initialize();
  const before = await snapshot();
  let sawDeleted = false;
  const interposed = new Proxy(engine, {
    get(base, key) {
      if (key === 'transaction') return <T>(action: (tx: BrainEngine) => Promise<T>) => engine.transaction(tx => action(new Proxy(tx, {
        get(transaction, member) {
          if (member === 'executeRaw') return async (sql: string, params?: unknown[]) => {
            if (sql.startsWith('UPDATE op_checkpoints SET completed_keys')) {
              sawDeleted = (await tx.executeRaw('SELECT id FROM minion_jobs WHERE id=$1', [target])).length === 0;
              throw new Error('synthetic failure before managed cursor CAS');
            }
            return tx.executeRaw(sql, params);
          };
          const value = Reflect.get(transaction, member, transaction);
          return typeof value === 'function' ? value.bind(transaction) : value;
        },
      })));
      const value = Reflect.get(base, key, base);
      return typeof value === 'function' ? value.bind(base) : value;
    },
  });
  await expect(runSweep(interposed)).rejects.toThrow('synthetic failure before managed cursor CAS');
  expect(sawDeleted).toBe(true);
  expect(await snapshot()).toEqual(before);
  expect(await runSweep()).toHaveProperty('deleted', 1);
});

test('database-serialized PGLite runner calls never repeat a committed deletion', async () => {
  await terminal(); await terminal(); await initialize();
  const results = await Promise.all([runSweep(), runSweep()]);
  expect(results.reduce((total, result) => total + ('deleted' in result ? result.deleted : 0), 0)).toBe(2);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toEqual([]);
  expect((await cursor()).state).toBe('observed-end');
});

test('generic checkpoint mutation and approved TTL cannot erase the reserved continuation', async () => {
  await initialize();
  const admitted = await cursor();
  const key = { op: RETENTION_SWEEP_OP, fingerprint: RETENTION_SWEEP_FINGERPRINT };
  const before = await snapshot();
  await expect(recordCompleted(engine, key, [])).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(clearOpCheckpoint(engine, key)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(before);
  await engine.executeRaw("UPDATE op_checkpoints SET updated_at=now()-interval '30 days' WHERE op=$1", [RETENTION_SWEEP_OP]);
  await engine.executeRaw("INSERT INTO op_checkpoints(op,fingerprint,completed_keys,updated_at) VALUES('ordinary-expired-fixture','fixture','[]'::jsonb,now()-interval '30 days')");
  expect(await withAutomaticRetention('checkpoints', () => purgeStaleCheckpoints(engine, 7))).toBe(1);
  expect(await cursor()).toEqual(admitted);
});

test('an unknown incoming FK remains unqualified instead of acquiring receipt-history expiry', async () => {
  await terminal();
  await engine.executeRaw('CREATE TABLE qualification_retention_extra_reference(id integer REFERENCES minion_jobs(id) ON DELETE CASCADE)');
  try {
    const before = await snapshot();
    await expect(actualPrune()).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await snapshot()).toEqual(before);
  } finally { await engine.executeRaw('DROP TABLE qualification_retention_extra_reference'); }
});

const history = [
  ['inbox', "INSERT INTO minion_inbox(job_id,sender,payload) VALUES($1,'qualification','{}'::jsonb)"],
  ['subagent messages', "INSERT INTO subagent_messages(job_id,message_idx,role,content_blocks) VALUES($1,0,'user','[]'::jsonb)"],
  ['subagent tools', "INSERT INTO subagent_tool_executions(job_id,message_idx,tool_use_id,tool_name,input,status) VALUES($1,0,'qualification','qualification','{}'::jsonb,'complete')"],
  ['subagent lease', "INSERT INTO subagent_rate_leases(owner_job_id,key,expires_at) VALUES($1,'qualification',now()+interval '1 hour')"],
  ['spend reservation', "INSERT INTO mcp_spend_reservations(reservation_id,client_id,job_id,estimated_cents,model,provider,status,expires_at) VALUES('00000000-0000-4000-8000-000000000001','qualification',$1,0,'qualification','qualification','settled',now()+interval '1 hour')"],
  ['lease pressure audit', "INSERT INTO minion_lease_pressure_log(job_id,lease_key,active_at_bounce,max_concurrent) VALUES($1,'qualification',1,1)"],
  ['budget audit', "INSERT INTO minion_budget_log(job_id,event_type,cents_delta) VALUES($1,'qualification',0)"],
  ['self-fix parent audit', "INSERT INTO minion_self_fix_log(parent_id,classifier_bucket,chain_depth,outcome) VALUES($1,'qualification',0,'held')"],
  ['self-fix child audit', "INSERT INTO minion_self_fix_log(child_id,classifier_bucket,chain_depth,outcome) VALUES($1,'qualification',0,'held')"],
  ['migration impact audit', "INSERT INTO migration_impact_log(job_id,remediation_id,metric_name) VALUES($1,'qualification','qualification')"],
] as const;
for (const [name, sql] of history) {
  test(`receipt approval preserves ${name} and its job link until that dependent lifecycle is qualified`, async () => {
    const target = await terminal();
    await engine.executeRaw(sql, [target]);
    const before = await snapshot();
    const report = await withAutomaticRetention('receipt-history', () => queue.pruneWithReport({ olderThan: olderThan() }));
    expect(report).toMatchObject({ eligible: 0, deleted: 0 });
    expect(report).toHaveProperty('excluded.dependentHistory', 1);
    expect(await snapshot()).toEqual(before);
  });
}

test.each(['SQL NULL', 'unknown object', 'encoded application', 'encoded private'])('terminal %s authority is retained without adoption', async kind => {
  const target = await terminal();
  if (kind === 'SQL NULL') await engine.executeRaw('UPDATE minion_jobs SET submission_authority=NULL WHERE id=$1', [target]);
  else if (kind === 'unknown object') await engine.executeRaw('UPDATE minion_jobs SET submission_authority=$1::jsonb WHERE id=$2', [{ version: 1, kind: 'unknown' }, target]);
  else await engine.executeRaw('UPDATE minion_jobs SET submission_authority=to_jsonb($1::text) WHERE id=$2',
    [JSON.stringify({ version: 1, kind: kind === 'encoded private' ? EXTRACTION_OWNER_KIND : 'application' }), target]);
  const before = await snapshot();
  const report = await withAutomaticRetention('receipt-history', () => queue.pruneWithReport({ olderThan: olderThan() }));
  expect(report).toMatchObject({ eligible: 0, deleted: 0 });
  expect(report).toHaveProperty(kind === 'encoded private' ? 'excluded.privateDomain' : 'excluded.unreviewedAuthority', 1);
  expect(await snapshot()).toEqual(before);
});

test.each([false, true])('overlapping exclusion reasons count each candidate once with connected=%s', async connected => {
  const target = await terminal();
  if (connected) {
    const privateChild = await terminal(EXTRACTION_OWNER_QUEUE, application);
    await engine.executeRaw('UPDATE minion_jobs SET parent_job_id=$1 WHERE id=$2', [target, privateChild]);
  }
  await engine.executeRaw("INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256) VALUES($1,'held.txt','text/plain',decode('6162','hex'),2,repeat('a',64))", [target]);
  await engine.executeRaw("INSERT INTO minion_inbox(job_id,sender,payload) VALUES($1,'qualification','{}'::jsonb)", [target]);
  const before = await snapshot();
  const report = await withAutomaticRetention('receipt-history', () => queue.pruneWithReport({ olderThan: olderThan() }));
  expect(report).toHaveProperty(connected ? 'excluded.connectedJobs' : 'excluded.attachments', 1);
  expect(report).toHaveProperty('excluded.dependentHistory', 0);
  expect(report).toHaveProperty('eligible', 0);
  expect(report).toHaveProperty('deleted', 0);
  expect(await snapshot()).toEqual(before);
});

test('actual maintenance completes observed scope without a permanent warning for intentionally held history', async () => {
  const target = await terminal();
  await engine.executeRaw("INSERT INTO minion_inbox(job_id,sender,payload) VALUES($1,'qualification','{}'::jsonb)", [target]);
  await initialize();
  const result = await runRetentionPurge(engine);
  expect(result.jobs_prune_incomplete).toBe(false);
  expect(result.jobs_prune_report).toMatchObject({ status: 'completed', eligible: 0, deleted: 0, remaining: false,
    excluded: { dependentHistory: 1 } });
  expect((await cursor()).state).toBe('observed-end');
  expect(await engine.executeRaw('SELECT job_id FROM minion_inbox')).toEqual([{ job_id: target }]);
});

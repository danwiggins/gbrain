import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { MinionQueue } from '../../src/core/minions/queue.ts';
import { currentRetentionDecision, withAutomaticRetention } from '../../src/core/retention-policy.ts';
import { EXTRACTION_OWNER_QUEUE, EXTRACTION_OWNER_KIND } from '../../src/core/autopilot-service/extraction-contract.ts';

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
beforeEach(async () => { await engine.executeRaw('TRUNCATE minion_jobs RESTART IDENTITY CASCADE'); });

const application = { version: 1, kind: 'application' };
// Operator-owned arrangement of only disposable synthetic protocol rows.
async function terminal(queueName = 'default', authority: unknown = application) {
  const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,status,submission_authority,updated_at)
    VALUES('retention-fixture',$1,'completed',$2::jsonb,now()-interval '30 days') RETURNING id`, [queueName, authority]);
  return row.id;
}
async function snapshot() {
  return Promise.all(['minion_jobs', 'minion_inbox', 'minion_attachments', 'minion_lease_pressure_log',
    'minion_budget_log', 'minion_self_fix_log', 'migration_impact_log'].map(table =>
    engine.executeRaw(`SELECT to_jsonb(t) AS row FROM ${table} t ORDER BY id`)));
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

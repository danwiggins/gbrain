import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { MinionQueue } from '../../src/core/minions/queue.ts';
import { assertNoUnreviewedJobs, parseSubmissionAuthority } from '../../src/core/minions/submission-authority.ts';
import { EXTRACTION_OWNER_QUEUE, EXTRACTION_OWNER_KIND, EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX } from '../../src/core/autopilot-service/extraction-contract.ts';

let engine: PGLiteEngine;
let queue: MinionQueue;
beforeAll(async () => {
  engine = new PGLiteEngine();
  await engine.connect({ database_url: '' });
  await engine.initSchema();
  queue = new MinionQueue(engine);
}, 60_000);
afterAll(async () => { await engine?.disconnect(); });
beforeEach(async () => { await engine.executeRaw('TRUNCATE minion_jobs RESTART IDENTITY CASCADE'); });

// Operator-owned synthetic arrangement, not private admission or authentication.
async function seed(queueName: string, authority: unknown, parent: number | null = null) {
  const [row] = await engine.executeRaw<{ id: number }>(
    `INSERT INTO minion_jobs(name,queue,status,lock_token,lock_until,submission_authority,parent_job_id)
     VALUES ('owner-domain-fixture',$1,'active','fixture-token',now()+interval '1 minute',$2::jsonb,$3) RETURNING id`,
    [queueName, authority, parent]);
  return row.id;
}
async function snapshot() {
  return Promise.all(['minion_jobs', 'minion_inbox', 'minion_attachments'].map(table =>
    engine.executeRaw(`SELECT to_jsonb(t) AS row FROM ${table} t ORDER BY id`)));
}
const application = { version: 1, kind: 'application' };
const dimensions = [
  { queue: EXTRACTION_OWNER_QUEUE, authority: application },
  { queue: 'default', authority: { version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'domain-gate' } },
  { queue: EXTRACTION_OWNER_QUEUE, authority: { version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'event-owner' } },
];

test('owner identities cannot be preoccupied or replayed through generic admission', async () => {
  for (const prefix of [EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX]) {
    const key = `${prefix}fixture`;
    const before = await snapshot();
    await expect(queue.add('fixture', {}, { idempotency_key: key })).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await snapshot()).toEqual(before);
    const id = await seed(EXTRACTION_OWNER_QUEUE, { version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'event-owner' });
    await engine.executeRaw('UPDATE minion_jobs SET idempotency_key=$1 WHERE id=$2', [key, id]);
    const occupied = await snapshot();
    await expect(queue.add('fixture', {}, { idempotency_key: key })).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await snapshot()).toEqual(occupied);
  }
  const ordinary = await queue.add('fixture', {}, { idempotency_key: 'generic:owner-fixture' });
  expect((await queue.add('fixture', {}, { idempotency_key: 'generic:owner-fixture' })).id).toBe(ordinary.id);
});

test('either owner dimension refuses generic admission without adding jobs or parser support', async () => {
  for (const dimension of dimensions) {
    const before = await snapshot();
    await expect(queue.add('fixture', {}, { queue: dimension.queue }, { submissionAuthority: dimension.authority as never }))
      .rejects.toMatchObject({ code: 'permission_denied' });
    expect(await snapshot()).toEqual(before);
  }
  expect(parseSubmissionAuthority({ version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'event-owner' })).toBeNull();
});

test('owner rows retain every leaf field despite correct generic worker tokens', async () => {
  for (const dimension of dimensions) {
    const id = await seed(dimension.queue, dimension.authority);
    const before = await snapshot();
    for (const action of [
      () => queue.updateProgress(id, 'fixture-token', { done: 1 }),
      () => queue.updateTokens(id, 'fixture-token', { input: 1, output: 1 }),
      () => queue.renewLock(id, 'fixture-token', 120_000),
      () => queue.releaseLeaseFullJob(id, 'fixture-token', 'fixture', 1000),
      () => queue.pauseJob(id),
    ]) {
      await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
      expect(await snapshot()).toEqual(before);
    }
  }
});

test('owner members refuse complete explicit graph effects and attachment reads atomically', async () => {
  for (const dimension of dimensions) {
    const parent = await seed('default', application);
    const child = await seed(dimension.queue, dimension.authority, parent);
    await engine.executeRaw(`INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
      VALUES($1,'fixture.txt','text/plain',decode('6162','hex'),2,repeat('a',64))`, [child]);
    const before = await snapshot();
    for (const action of [
      () => queue.add('fixture-child', {}, { parent_job_id: child }),
      () => queue.cancelJobs([parent]),
      () => queue.completeJob(child, 'fixture-token', {}),
      () => queue.failJob(child, 'fixture-token', 'fixture', 'failed'),
      () => queue.addAttachment(child, { filename: 'another.txt', content_type: 'text/plain', content_base64: 'YWI=' }),
      () => queue.listAttachments(child),
      () => queue.getAttachment(child, 'fixture.txt'),
      () => queue.sendMessage(child, {}, 'admin'),
      () => queue.readInbox(child, 'fixture-token'),
    ]) {
      await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
      expect(await snapshot()).toEqual(before);
    }
  }
});

test('retention dry-run excludes either actual owner dimension and other private domains', async () => {
  for (const dimension of [...dimensions,
    { queue: 'autopilot-service-v1', authority: application },
    { queue: 'default', authority: { version: 1, kind: 'autopilot_extraction' } },
  ]) {
    const id = await seed(dimension.queue, dimension.authority);
    await engine.executeRaw("UPDATE minion_jobs SET status='completed',lock_token=NULL,lock_until=NULL WHERE id=$1", [id]);
  }
  const ordinary = await queue.add('fixture', {});
  await engine.executeRaw("UPDATE minion_jobs SET status='completed' WHERE id=$1", [ordinary.id]);
  const before = await snapshot();
  expect(await queue.prune({ olderThan: new Date(Date.now() + 86_400_000), dryRun: true })).toBe(1);
  expect(await snapshot()).toEqual(before);
});

test('malformed encoded owner authority never becomes generic execution authority', async () => {
  const id = await seed('default', application);
  await engine.executeRaw('UPDATE minion_jobs SET submission_authority=to_jsonb($1::text) WHERE id=$2',
    [JSON.stringify({ version: 1, kind: EXTRACTION_OWNER_KIND, recordType: 'event-owner' }), id]);
  const before = await snapshot();
  await expect(assertNoUnreviewedJobs(engine)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(queue.updateProgress(id, 'fixture-token', { done: 1 })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(before);
});

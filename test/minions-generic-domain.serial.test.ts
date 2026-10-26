import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { assertNoUnreviewedJobs, prepareRemoteJob } from '../src/core/minions/submission-authority.ts';
import type { OperationContext } from '../src/core/ops/contract.ts';
import { currentDelegationGrant, submissionSnapshot } from '../src/core/minions/delegated-policy.ts';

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

// Explicit operator-owned fixture arrangement. These rows are not evidence of
// private admission, publication or authentication through generic APIs.
async function seed(queueName: string, kind: string, parentId: number | null = null): Promise<number> {
  const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,status,lock_token,lock_until,submission_authority,parent_job_id)
    VALUES ('fixture',$1,'active','fixture-lock',now()+interval '1 minute',$2::jsonb,$3) RETURNING id`,
  [queueName, { version: 1, kind }, parentId]);
  return row.id;
}
async function snapshot(id: number) {
  return engine.executeRaw<{ row: Record<string, unknown> }>('SELECT to_jsonb(m) AS row FROM minion_jobs m WHERE id=$1', [id]);
}
const transitions = [
  { name: 'progress', apply: (id: number) => queue.updateProgress(id, 'fixture-lock', { done: 1 }), refused: false },
  { name: 'tokens', apply: (id: number) => queue.updateTokens(id, 'fixture-lock', { input: 4, output: 2 }), refused: false },
  { name: 'renewal', apply: (id: number) => queue.renewLock(id, 'fixture-lock', 120_000), refused: false },
  { name: 'lease release', apply: (id: number) => queue.releaseLeaseFullJob(id, 'fixture-lock', 'fixture retry', 1000), refused: null },
  { name: 'pause', apply: (id: number) => queue.pauseJob(id), refused: null },
];

test('generic admission rejects either reserved dimension without creating jobs', async () => {
  for (const queueName of ['autopilot-service-v1', 'autopilot-extraction-v1', 'autopilot-extraction-children-v1']) {
    await expect(queue.add('fixture', {}, { queue: queueName })).rejects.toMatchObject({ code: 'permission_denied' });
  }
  for (const kind of ['autopilot_service', 'autopilot_extraction', 'autopilot_extraction_child']) {
    await expect(queue.add('fixture', {}, {}, { submissionAuthority: { version: 1, kind } as never }))
      .rejects.toMatchObject({ code: 'permission_denied' });
  }
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toEqual([]);
});

test('generic child admission refuses an application row in the reserved parent queue', async () => {
  const parentId = await seed('autopilot-extraction-v1', 'application');
  const before = await snapshot(parentId);
  await expect(queue.add('fixture-child', {}, { parent_job_id: parentId })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot(parentId)).toEqual(before);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(1);
});

test('correct worker tokens cannot mutate private rows through generic leaf transitions', async () => {
  for (const [queueName, kind] of [
    ['autopilot-service-v1', 'application'], ['default', 'autopilot_service'],
    ['autopilot-service-v1', 'autopilot_service'],
    ['autopilot-extraction-v1', 'application'], ['autopilot-extraction-children-v1', 'application'],
    ['default', 'autopilot_extraction'], ['default', 'autopilot_extraction_child'],
    ['autopilot-extraction-v1', 'autopilot_extraction'],
    ['autopilot-extraction-children-v1', 'autopilot_extraction_child'],
  ]) {
    const id = await seed(queueName, kind);
    const before = await snapshot(id);
    for (const transition of transitions) {
      await expect(transition.apply(id)).rejects.toMatchObject({ code: 'permission_denied' });
      expect(await snapshot(id)).toEqual(before);
    }
  }
});

test('all existing generic leaf transitions remain positive alongside private work', async () => {
  const privateId = await seed('autopilot-extraction-v1', 'autopilot_extraction');
  const privateBefore = await snapshot(privateId);
  for (const transition of transitions) {
    const id = await seed('default', 'application');
    const result = await transition.apply(id);
    expect(result).not.toBe(transition.refused);
    const [row] = await engine.executeRaw<{ progress: unknown; tokens_input: number; status: string; lock_token: string | null }>(
      'SELECT progress,tokens_input,status,lock_token FROM minion_jobs WHERE id=$1', [id]);
    if (transition.name === 'progress') expect(row.progress).toEqual({ done: 1 });
    if (transition.name === 'tokens') expect(row.tokens_input).toBe(4);
    if (transition.name === 'renewal') {
      const [renewed] = await engine.executeRaw<{ extended: boolean }>("SELECT lock_until > now()+interval '90 seconds' AS extended FROM minion_jobs WHERE id=$1", [id]);
      expect(renewed.extended).toBe(true);
    }
    if (transition.name === 'lease release') expect(row).toMatchObject({ status: 'delayed', lock_token: null });
    if (transition.name === 'pause') expect(row).toMatchObject({ status: 'paused', lock_token: null });
    expect(await snapshot(privateId)).toEqual(privateBefore);
  }
});

// A JSONB string containing serialized JSON is malformed durable authority,
// distinct from an adapter returning a JSON object's textual representation.
test.each(['autopilot_extraction', 'application'])('malformed JSONB scalar %s authority cannot pass mutation or the inventory gate', async kind => {
  const id = await seed('default', 'application');
  const encodedPrivate = JSON.stringify({ version: 1, kind });
  await engine.executeRaw('UPDATE minion_jobs SET submission_authority=to_jsonb($1::text) WHERE id=$2', [encodedPrivate, id]);
  const [type] = await engine.executeRaw<{ authority_type: string }>(
    'SELECT jsonb_typeof(submission_authority) AS authority_type FROM minion_jobs WHERE id=$1', [id]);
  expect(type.authority_type).toBe('string');
  const before = await snapshot(id);
  await expect(assertNoUnreviewedJobs(engine)).rejects.toMatchObject({ code: 'permission_denied' });
  for (const transition of transitions) {
    await expect(transition.apply(id)).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await snapshot(id)).toEqual(before);
  }
});

test.each(['authority', 'queue'])('the leaf UPDATE rechecks original %s after lookup without overwriting the intervening edit', async field => {
  const id = await seed('default', 'application');
  const before = await snapshot(id);
  const replacement = { version: 1, kind: 'application', fixtureGeneration: 2 };
  let injected = false;
  const interposed = new Proxy(engine, {
    get(target, property) {
      if (property === 'executeRaw') return async (sql: string, params?: unknown[]) => {
        if (!injected && sql.includes('UPDATE minion_jobs SET progress')) {
          injected = true;
          if (field === 'authority') await engine.executeRaw('UPDATE minion_jobs SET submission_authority=$1::jsonb WHERE id=$2', [replacement, id]);
          else await engine.executeRaw('UPDATE minion_jobs SET queue=$1 WHERE id=$2', ['autopilot-service-v1', id]);
        }
        return engine.executeRaw(sql, params);
      };
      const value = Reflect.get(target, property, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  expect(await new MinionQueue(interposed).updateProgress(id, 'fixture-lock', { done: 1 })).toBe(false);
  expect(injected).toBe(true);
  const expected = structuredClone(before);
  if (field === 'authority') expected[0].row.submission_authority = replacement;
  else expected[0].row.queue = 'autopilot-service-v1';
  expect(await snapshot(id)).toEqual(expected);
});

async function graphSnapshot() {
  return Promise.all(['minion_jobs', 'minion_inbox', 'minion_attachments'].map(table =>
    engine.executeRaw(`SELECT to_jsonb(m) AS row FROM ${table} m ORDER BY id`)));
}
const graphActions = [
  { name: 'complete', apply: (parent: number, child: number) => queue.completeJob(child, 'fixture-lock', { fixture: true }) },
  { name: 'fail', apply: (parent: number, child: number) => queue.failJob(child, 'fixture-lock', 'fixture failure', 'failed') },
  { name: 'owner cancel', apply: (parent: number, child: number) => queue.cancelJobs([parent]) },
];

test('mixed private graphs refuse every terminal transition without parent, inbox or artifact side effects', async () => {
  for (const [privateQueue, kind] of [
    ['autopilot-service-v1', 'application'], ['autopilot-extraction-v1', 'application'],
    ['autopilot-extraction-children-v1', 'application'], ['default', 'autopilot_service'],
    ['default', 'autopilot_extraction'], ['default', 'autopilot_extraction_child'],
  ]) {
    const parent = await seed('default', 'application');
    const child = await seed('default', 'application', parent);
    const sibling = await seed(privateQueue, kind, parent);
    await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children',lock_token=NULL,lock_until=NULL WHERE id=$1", [parent]);
    await engine.executeRaw("INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256) VALUES($1,'fixture-private','text/plain',decode('6162','hex'),2,$2)", [sibling, createHash('sha256').update('ab').digest('hex')]);
    const before = await graphSnapshot();
    for (const action of graphActions) {
      await expect(action.apply(parent, child)).rejects.toMatchObject({ code: 'permission_denied' });
      expect(await graphSnapshot()).toEqual(before);
    }
  }
});

test('a private parent is protected when a generic child is the requested target', async () => {
  const parent = await seed('autopilot-service-v1', 'autopilot_service');
  const child = await seed('default', 'application', parent);
  const before = await graphSnapshot();
  for (const action of [() => queue.completeJob(child, 'fixture-lock'), () => queue.failJob(child, 'fixture-lock', 'fixture', 'failed'), () => queue.cancelJobs([child])]) {
    await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await graphSnapshot()).toEqual(before);
  }
});

test('owner cancellation refuses conservatively identifiable encoded private authority too', async () => {
  const parent = await seed('default', 'application');
  const child = await seed('default', 'application', parent);
  await engine.executeRaw('UPDATE minion_jobs SET submission_authority=to_jsonb($1::text) WHERE id=$2',
    [JSON.stringify({ version: 1, kind: 'autopilot_extraction' }), child]);
  const before = await graphSnapshot();
  await expect(queue.cancelJobs([parent])).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await graphSnapshot()).toEqual(before);
});

test('explicit owner cancellation recovers unknown generic jobs without retagging their authority', async () => {
  const ids = [await seed('default', 'application'), await seed('default', 'unknown'), await seed('default', 'application')];
  await engine.executeRaw('UPDATE minion_jobs SET submission_authority=NULL WHERE id=$1', [ids[0]]);
  await engine.executeRaw('UPDATE minion_jobs SET submission_authority=to_jsonb($1::text) WHERE id=$2', [JSON.stringify({ version: 1, kind: 'application' }), ids[2]]);
  const authorities = await engine.executeRaw('SELECT id,submission_authority FROM minion_jobs ORDER BY id');
  await expect(assertNoUnreviewedJobs(engine)).rejects.toMatchObject({ code: 'permission_denied' });
  const cancelled = await queue.cancelJobs(ids);
  expect(cancelled).toHaveLength(3);
  expect(cancelled.every(job => job.status === 'cancelled')).toBe(true);
  expect(await engine.executeRaw('SELECT id,submission_authority FROM minion_jobs ORDER BY id')).toEqual(authorities);
  await expect(assertNoUnreviewedJobs(engine)).resolves.toBeUndefined();
});

test('worker completion and failure refuse unknown generic authority without changing history', async () => {
  const id = await seed('default', 'unknown');
  const before = await graphSnapshot();
  await expect(queue.completeJob(id, 'fixture-lock')).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(queue.failJob(id, 'fixture-lock', 'fixture', 'failed')).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await graphSnapshot()).toEqual(before);
});

test('legacy completion still rolls up tokens, emits child_done and resolves its parent', async () => {
  const parent = await seed('default', 'application');
  const child = await seed('default', 'application', parent);
  const oldSibling = await seed('default', 'application', parent);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children',lock_token=NULL,lock_until=NULL WHERE id=$1", [parent]);
  await engine.executeRaw("UPDATE minion_jobs SET status='completed',submission_authority=NULL WHERE id=$1", [oldSibling]);
  await engine.executeRaw('UPDATE minion_jobs SET tokens_input=7,tokens_output=3 WHERE id=$1', [child]);
  expect((await queue.completeJob(child, 'fixture-lock', { accepted: true }))?.status).toBe('completed');
  expect(await engine.executeRaw('SELECT status,tokens_input,tokens_output FROM minion_jobs WHERE id=$1', [parent])).toEqual([{ status: 'waiting', tokens_input: 7, tokens_output: 3 }]);
  const [message] = await engine.executeRaw<{ payload: Record<string, unknown> }>('SELECT payload FROM minion_inbox WHERE job_id=$1', [parent]);
  expect(message.payload).toMatchObject({ type: 'child_done', child_id: child, outcome: 'complete' });
  expect(await engine.executeRaw('SELECT submission_authority FROM minion_jobs WHERE id=$1', [oldSibling])).toEqual([{ submission_authority: null }]);
});

test.each(['fail_parent', 'remove_dep', 'ignore', 'continue'] as const)('legacy failure retains %s parent policy and child_done bookkeeping', async policy => {
  const parent = await seed('default', 'application');
  const admitted = await queue.add('fixture-policy-child', {}, { parent_job_id: parent, on_child_fail: policy });
  const child = admitted.id;
  const claimed = await queue.claim('fixture-lock', 60_000, 'default', ['fixture-policy-child']);
  expect(claimed?.id).toBe(child);
  expect(claimed?.attempts_started).toBe(1);
  const [generation] = await engine.executeRaw<{ claim_generation: number }>('SELECT claim_generation FROM minion_jobs WHERE id=$1', [child]);
  expect(generation.claim_generation).toBe(1);
  await engine.executeRaw("UPDATE minion_jobs SET lock_token=NULL,lock_until=NULL WHERE id=$1", [parent]);
  expect((await queue.failJob(child, 'fixture-lock', 'fixture failure', 'failed'))?.status).toBe('failed');
  expect(await engine.executeRaw('SELECT status FROM minion_jobs WHERE id=$1', [parent])).toEqual([{ status: policy === 'fail_parent' ? 'failed' : 'waiting' }]);
  const [message] = await engine.executeRaw<{ payload: Record<string, unknown> }>('SELECT payload FROM minion_inbox WHERE job_id=$1', [parent]);
  expect(message.payload).toMatchObject({ child_id: child, outcome: 'failed' });
  if (policy === 'remove_dep') expect(await engine.executeRaw('SELECT parent_job_id FROM minion_jobs WHERE id=$1', [child])).toEqual([{ parent_job_id: null }]);
});

test('owner child admission preserves terminal unreviewed history while keeping new worker authority explicit', async () => {
  const parent = await seed('default', 'application');
  await engine.executeRaw("UPDATE minion_jobs SET status='completed',submission_authority=NULL WHERE id=$1", [parent]);
  const child = await queue.add('fixture-child', {}, { parent_job_id: parent });
  expect(child.submission_authority).toMatchObject({ version: 1, kind: 'application' });
  const claimed = await queue.claim('fixture-lock', 60_000, 'default', ['fixture-child']);
  expect(claimed?.id).toBe(child.id);
  expect(claimed?.attempts_started).toBe(1);
  const [generation] = await engine.executeRaw<{ claim_generation: number }>('SELECT claim_generation FROM minion_jobs WHERE id=$1', [child.id]);
  expect(generation.claim_generation).toBe(1);
  expect((await queue.completeJob(child.id, 'fixture-lock'))?.status).toBe('completed');
  expect(await engine.executeRaw('SELECT status,submission_authority FROM minion_jobs WHERE id=$1', [parent])).toEqual([{ status: 'completed', submission_authority: null }]);
});

function observeTransaction(hook: (tx: PGLiteEngine, sql: string, params: unknown[] | undefined) => Promise<void>) {
  return new Proxy(engine, {
    get(target, property) {
      if (property === 'transaction') return async <T>(fn: (tx: PGLiteEngine) => Promise<T>) => engine.transaction(async tx => {
        const observed = new Proxy(tx, {
          get(inner, key) {
            if (key === 'executeRaw') return async (sql: string, params?: unknown[]) => { await hook(tx as PGLiteEngine, sql, params); return tx.executeRaw(sql, params); };
            const value = Reflect.get(inner, key, inner); return typeof value === 'function' ? value.bind(inner) : value;
          },
        });
        return fn(observed as PGLiteEngine);
      });
      const value = Reflect.get(target, property, target); return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

test('an original idempotent job and a different requested parent are locked as one ordered union', async () => {
  const original = await queue.add('fixture-original', {}, { idempotency_key: 'fixture-original-key' });
  const parent = await seed('default', 'application');
  const before = await graphSnapshot();
  const locks: number[][] = [];
  const observed = observeTransaction(async (_tx, sql, params) => {
    if (sql === 'SELECT id,parent_job_id FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id FOR UPDATE') locks.push([...(params![0] as number[])]);
  });
  const replay = await new MinionQueue(observed).add('fixture-original', {}, { idempotency_key: 'fixture-original-key', parent_job_id: parent });
  expect(replay.id).toBe(original.id);
  expect(replay.coalesced).toBe(true);
  expect(locks).toEqual([[original.id, parent]]);
  expect(await graphSnapshot()).toEqual(before);
});

test('native re-discovery refuses a lower ID before locking it and rolls back all setup-side effects', async () => {
  const lower = await seed('default', 'application');
  const parent = await seed('default', 'application');
  const child = await seed('default', 'application', parent);
  const before = await graphSnapshot();
  const locks: number[][] = []; let injected = false;
  const observed = observeTransaction(async (tx, sql, params) => {
    if (sql === 'SELECT id,parent_job_id FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id FOR UPDATE') {
      locks.push([...(params![0] as number[])]);
      if (!injected) { injected = true; await tx.executeRaw('UPDATE minion_jobs SET parent_job_id=$1 WHERE id=$2', [parent, lower]); }
    }
  });
  await expect(new MinionQueue(observed).completeJob(child, 'fixture-lock')).rejects.toThrow('below held lock order');
  expect(injected).toBe(true);
  expect(locks).toEqual([[parent, child]]);
  expect(await graphSnapshot()).toEqual(before);
});

test('retry, resume and replay refuse either private dimension without changing job history', async () => {
  for (const [queueName, kind] of [
    ['autopilot-service-v1', 'application'], ['autopilot-extraction-v1', 'application'], ['autopilot-extraction-children-v1', 'application'],
    ['default', 'autopilot_service'], ['default', 'autopilot_extraction'], ['default', 'autopilot_extraction_child'],
  ]) {
    for (const [state, action] of [
      ['failed', (id: number) => queue.retryJob(id)], ['paused', (id: number) => queue.resumeJob(id)], ['completed', (id: number) => queue.replayJob(id)],
    ] as const) {
      const id = await seed(queueName, kind);
      await engine.executeRaw('UPDATE minion_jobs SET status=$1 WHERE id=$2', [state, id]);
      const before = await graphSnapshot();
      await expect(action(id)).rejects.toMatchObject({ code: 'permission_denied' });
      expect(await graphSnapshot()).toEqual(before);
    }
  }
});

test('explicit parent and dependency helpers refuse mixed private graphs atomically', async () => {
  const parent = await seed('default', 'application');
  const child = await seed('autopilot-service-v1', 'autopilot_service', parent);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children' WHERE id=$1", [parent]);
  const before = await graphSnapshot();
  for (const action of [() => queue.resolveParent(parent), () => queue.failParent(parent, child, 'fixture'), () => queue.removeChildDependency(child)]) {
    await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await graphSnapshot()).toEqual(before);
  }
});

test('legacy retry, resume and replay stay positive beside private work without changing original authority', async () => {
  const retried = await queue.add('fixture-retry', { original: true });
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['fixture-retry']))?.id).toBe(retried.id);
  await queue.failJob(retried.id, 'fixture-lock', 'fixture failure', 'dead');
  const paused = await queue.add('fixture-resume', {});
  await queue.pauseJob(paused.id);
  const replayed = await queue.add('fixture-replay', { original: true });
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['fixture-replay']))?.id).toBe(replayed.id);
  await queue.completeJob(replayed.id, 'fixture-lock', { actual: true });
  const original = await engine.executeRaw('SELECT id,submission_authority FROM minion_jobs ORDER BY id');
  const privateId = await seed('autopilot-service-v1', 'autopilot_service');
  const privateBefore = await snapshot(privateId);
  expect((await queue.retryJob(retried.id))?.status).toBe('waiting');
  expect((await queue.resumeJob(paused.id))?.status).toBe('waiting');
  const replay = await queue.replayJob(replayed.id);
  expect(replay?.id).not.toBe(replayed.id);
  expect(replay).toMatchObject({ status: 'waiting', data: { original: true } });
  expect(await engine.executeRaw('SELECT id,submission_authority FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id', [[retried.id, paused.id, replayed.id]])).toEqual(original);
  expect(await snapshot(privateId)).toEqual(privateBefore);
});

test('remaining worker controls refuse unknown generic authority while explicit owner cancellation remains available', async () => {
  for (const [state, action] of [
    ['failed', (id: number) => queue.retryJob(id)], ['paused', (id: number) => queue.resumeJob(id)], ['completed', (id: number) => queue.replayJob(id)],
  ] as const) {
    const id = await seed('default', 'unknown');
    await engine.executeRaw('UPDATE minion_jobs SET status=$1 WHERE id=$2', [state, id]);
    const before = await graphSnapshot();
    await expect(action(id)).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await graphSnapshot()).toEqual(before);
  }
});

test('legacy parent recovery and dependency detach preserve their positive behavior', async () => {
  const parent = await queue.add('fixture-parent-recovery', {});
  const done = await queue.add('fixture-parent-done', {}, { parent_job_id: parent.id });
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['fixture-parent-done']))?.id).toBe(done.id);
  await queue.completeJob(done.id, 'fixture-lock');
  // Explicit operator arrangement of a historically stranded aggregator.
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children' WHERE id=$1", [parent.id]);
  expect((await queue.resolveParent(parent.id))?.status).toBe('waiting');
  const detachParent = await queue.add('fixture-detach-parent', {});
  const detachChild = await queue.add('fixture-detach-child', {}, { parent_job_id: detachParent.id });
  await queue.removeChildDependency(detachChild.id);
  expect(await engine.executeRaw('SELECT parent_job_id FROM minion_jobs WHERE id=$1', [detachChild.id])).toEqual([{ parent_job_id: null }]);
  const failParent = await queue.add('fixture-explicit-parent-fail', {});
  const failedChild = await queue.add('fixture-explicit-failed-child', {}, { parent_job_id: failParent.id, on_child_fail: 'continue' });
  await queue.add('fixture-other-child', {}, { parent_job_id: failParent.id });
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['fixture-explicit-failed-child']))?.id).toBe(failedChild.id);
  await queue.failJob(failedChild.id, 'fixture-lock', 'fixture failure', 'failed');
  expect((await queue.failParent(failParent.id, failedChild.id, 'fixture failure'))?.status).toBe('failed');
});

test('private inbox and attachment access refuses admin strings, correct tokens and ordinary filenames', async () => {
  for (const [queueName, kind] of [
    ['autopilot-service-v1', 'application'], ['autopilot-extraction-v1', 'application'], ['autopilot-extraction-children-v1', 'application'],
    ['default', 'autopilot_service'], ['default', 'autopilot_extraction'], ['default', 'autopilot_extraction_child'],
  ]) {
    const id = await seed(queueName, kind);
    await engine.executeRaw("INSERT INTO minion_inbox(job_id,sender,payload) VALUES($1,'admin',$2::jsonb)", [id, { fixture: true }]);
    await engine.executeRaw("INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256) VALUES($1,'ordinary.txt','text/plain',decode('6162','hex'),2,$2)", [id, createHash('sha256').update('ab').digest('hex')]);
    const before = await graphSnapshot();
    for (const action of [
      () => queue.sendMessage(id, { fixture: true }, 'admin'), () => queue.readInbox(id, 'fixture-lock'),
      () => queue.addAttachment(id, { filename: 'new.txt', content_type: 'text/plain', content_base64: Buffer.from('new').toString('base64') }),
      () => queue.listAttachments(id), () => queue.getAttachment(id, 'ordinary.txt'),
    ]) {
      await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
      expect(await graphSnapshot()).toEqual(before);
    }
  }
});

test('legacy inbox preserves parent/admin identity and atomically marks only an active current token', async () => {
  const parent = await queue.add('fixture-inbox-parent', {});
  const child = await queue.add('fixture-inbox-child', {}, { parent_job_id: parent.id });
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['fixture-inbox-child']))?.id).toBe(child.id);
  const parentMessage = await queue.sendMessage(child.id, { source: 'parent' }, String(parent.id));
  const adminMessage = await queue.sendMessage(child.id, { source: 'admin' }, 'admin');
  expect(parentMessage?.sender).toBe(String(parent.id));
  expect(adminMessage?.sender).toBe('admin');
  expect(await queue.sendMessage(child.id, { forged: true }, 'unrelated')).toBeNull();
  expect(await queue.readInbox(child.id, 'stale-token')).toEqual([]);
  expect(await engine.executeRaw('SELECT read_at FROM minion_inbox WHERE job_id=$1', [child.id])).toEqual([{ read_at: null }, { read_at: null }]);
  expect(await queue.readInbox(child.id, 'fixture-lock')).toHaveLength(2);
  expect(await queue.readInbox(child.id, 'fixture-lock')).toEqual([]);
  const root = await queue.add('fixture-no-parent', {});
  expect(await queue.sendMessage(root.id, { forged: true }, 'null')).toBeNull();
});

test('legacy owner attachment inspection preserves SQL NULL, JSONB null and unknown authority shapes', async () => {
  const job = await queue.add('fixture-attachment', {});
  const added = await queue.addAttachment(job.id, { filename: 'ordinary.txt', content_type: 'text/plain', content_base64: Buffer.from('ab').toString('base64') });
  expect(added.filename).toBe('ordinary.txt');
  const forms: Array<{ sql: string; params: unknown[] }> = [
    { sql: 'UPDATE minion_jobs SET submission_authority=NULL WHERE id=$1', params: [job.id] },
    { sql: "UPDATE minion_jobs SET submission_authority='null'::jsonb WHERE id=$1", params: [job.id] },
    { sql: 'UPDATE minion_jobs SET submission_authority=$1::jsonb WHERE id=$2', params: [{ version: 1, kind: 'legacy_unknown' }, job.id] },
    { sql: 'UPDATE minion_jobs SET submission_authority=to_jsonb($1::text) WHERE id=$2', params: [JSON.stringify({ version: 1, kind: 'application' }), job.id] },
  ];
  for (const form of forms) {
    await engine.executeRaw(form.sql, form.params);
    expect(await queue.listAttachments(job.id)).toHaveLength(1);
    expect((await queue.getAttachment(job.id, 'ordinary.txt'))?.bytes.toString()).toBe('ab');
  }
});

test.each(['list', 'get'] as const)('attachment %s refuses lookup-to-authority changes without adopting new scope', async mode => {
  const job = await queue.add('fixture-attachment-race', {});
  await queue.addAttachment(job.id, { filename: 'ordinary.txt', content_type: 'text/plain', content_base64: Buffer.from('ab').toString('base64') });
  let changed = false;
  const replacement = { version: 1, kind: 'application', fixtureGeneration: 2 };
  const observed = new Proxy(engine, {
    get(target, property) {
      if (property === 'executeRaw') return async (sql: string, params?: unknown[]) => {
        if (!changed && sql.includes('FROM minion_attachments')) {
          changed = true;
          await engine.executeRaw('UPDATE minion_jobs SET submission_authority=$1::jsonb WHERE id=$2', [replacement, job.id]);
        }
        return engine.executeRaw(sql, params);
      };
      const value = Reflect.get(target, property, target); return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const protectedRead = new MinionQueue(observed);
  const read = mode === 'list' ? protectedRead.listAttachments(job.id) : protectedRead.getAttachment(job.id, 'ordinary.txt');
  await expect(read).rejects.toMatchObject({ code: 'permission_denied' });
  expect(changed).toBe(true);
  expect(await engine.executeRaw('SELECT submission_authority FROM minion_jobs WHERE id=$1', [job.id])).toEqual([{ submission_authority: replacement }]);
});


// Interpose a committed change after replay captured its source, before the
// new admission transaction begins. This is a deterministic race arrangement,
// not an alternate authorization or transaction implementation.
function beforeAdmission(change: () => Promise<void>) {
  let changed = false;
  const observed = new Proxy(engine, {
    get(target, property) {
      if (property === 'transaction') return async <T>(fn: (tx: PGLiteEngine) => Promise<T>) => {
        if (!changed) { changed = true; await change(); }
        return engine.transaction(tx => fn(tx as PGLiteEngine));
      };
      const value = Reflect.get(target, property, target); return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  return { queue: new MinionQueue(observed), changed: () => changed };
}

test.each(['queue', 'authority', 'data', 'name', 'priority'] as const)('replay refuses a committed source %s change between lookup and admission', async field => {
  const original = await queue.add('fixture-replay-source', { original: true }, { priority: 2 });
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['fixture-replay-source']))?.id).toBe(original.id);
  await queue.completeJob(original.id, 'fixture-lock', { actual: true });
  let changedSnapshot: Awaited<ReturnType<typeof graphSnapshot>> | undefined;
  const raced = beforeAdmission(async () => {
    // Each change persists outside the replay transaction. It must survive the
    // refusal, with no new job derived from the old captured source identity.
    if (field === 'queue') await engine.executeRaw("UPDATE minion_jobs SET queue='autopilot-service-v1' WHERE id=$1", [original.id]);
    if (field === 'authority') await engine.executeRaw('UPDATE minion_jobs SET submission_authority=$1::jsonb WHERE id=$2', [{ version: 1, kind: 'application', fixtureGeneration: 2 }, original.id]);
    if (field === 'data') await engine.executeRaw('UPDATE minion_jobs SET data=$1::jsonb WHERE id=$2', [{ original: false, replacement: true }, original.id]);
    if (field === 'name') await engine.executeRaw("UPDATE minion_jobs SET name='fixture-replacement' WHERE id=$1", [original.id]);
    if (field === 'priority') await engine.executeRaw('UPDATE minion_jobs SET priority=9 WHERE id=$1', [original.id]);
    changedSnapshot = await graphSnapshot();
  });
  await expect(raced.queue.replayJob(original.id)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(raced.changed()).toBe(true);
  if (changedSnapshot === undefined) throw new Error('Replay admission race hook did not capture its committed source change');
  expect(await graphSnapshot()).toEqual(changedSnapshot);
  expect(await engine.executeRaw('SELECT count(*)::int AS n FROM minion_jobs')).toEqual([{ n: 1 }]);
});

test('delegated replay retains a live grant positive and refuses revocation before admission', async () => {
  const clientId = `fixture-replay-${randomUUID()}`;
  // Operator-owned fixture registration; actual persisted grant validation and
  // client locking are exercised, not an HTTP authentication helper injection.
  await engine.executeRaw(`INSERT INTO oauth_clients
    (client_id,client_name,client_secret_hash,scope,grant_types,redirect_uris,token_endpoint_auth_method,
     source_id,bound_source_id,federated_read,bound_tools,delegated_namespace,delegated_slug_prefixes)
    VALUES($1,'replay fixture','','agent',ARRAY['client_credentials'],ARRAY[]::text[],'client_secret_post',
      'default','default',ARRAY['default'],ARRAY['get_page','put_page'],'prefixes',ARRAY['wiki/agents/*'])`, [clientId]);
  const grant = submissionSnapshot(await currentDelegationGrant(engine, clientId), {});
  const data = { prompt: 'fixture', model: 'anthropic:claude-sonnet-4-6', max_turns: 2,
    allowed_tools: grant.tools, allowed_slug_prefixes: grant.slugPrefixes, source_id: grant.sourceId,
    __owner_client_id: clientId, __delegation_grant: grant };
  // Coalescing hashes include explicit execution options. Seed the exact
  // options that replay copies so its retained data comparison includes the
  // native hash without conflating omitted and explicit option identities.
  const replayOptions = { priority: 2, max_attempts: 2, backoff_type: 'fixed' as const, backoff_delay: 1000, backoff_jitter: 0 };
  const original = await queue.add('subagent', data, replayOptions, { allowProtectedSubmit: true, delegatedClientId: clientId });
  expect(original.data.__param_hash).toEqual(expect.stringMatching(/^[a-f0-9]{64}$/));
  expect((await queue.claim('fixture-lock', 60_000, 'default', ['subagent']))?.id).toBe(original.id);
  await queue.completeJob(original.id, 'fixture-lock', { actual: true });
  const sourceBefore = await snapshot(original.id);
  const trace: string[] = [];
  const live = await new MinionQueue(observeTransaction(async (_tx, sql) => { trace.push(sql); })).replayJob(original.id);
  const sourceLock = trace.findIndex(sql => sql.includes('FROM sources') && sql.includes('FOR SHARE'));
  const clientLock = trace.findIndex(sql => sql.includes('FROM oauth_clients') && sql.includes('FOR UPDATE'));
  const graphLock = trace.findIndex(sql => sql.includes('FROM minion_jobs') && sql.includes('ORDER BY id FOR UPDATE'));
  expect(sourceLock).toBeGreaterThanOrEqual(0);
  expect(clientLock).toBeGreaterThan(sourceLock);
  expect(graphLock).toBeGreaterThan(clientLock);
  expect(trace.filter(sql => sql.includes('FROM minion_jobs') && sql.includes('ORDER BY id FOR UPDATE'))).toHaveLength(1);
  expect(live?.id).not.toBe(original.id);
  expect(live).toMatchObject(replayOptions);
  expect(live?.data).toEqual(original.data);
  expect(await snapshot(original.id)).toEqual(sourceBefore);
  const before = await graphSnapshot();
  const raced = beforeAdmission(async () => {
    await engine.executeRaw('UPDATE oauth_clients SET deleted_at=now() WHERE client_id=$1', [clientId]);
  });
  await expect(raced.queue.replayJob(original.id)).rejects.toMatchObject({ name: 'DelegationDeniedError', reasons: expect.arrayContaining(['client_revoked']) });
  expect(raced.changed()).toBe(true);
  expect(await graphSnapshot()).toEqual(before);
  expect(await engine.executeRaw('SELECT deleted_at IS NOT NULL AS revoked FROM oauth_clients WHERE client_id=$1', [clientId])).toEqual([{ revoked: true }]);
});


test.each(['oauth_client', 'legacy_token'] as const)('remote generic replay refuses freshly revoked %s admission', async kind => {
  const root = mkdtempSync(join(tmpdir(), 'gbrain-replay-source-'));
  const principalId = randomUUID();
  const [prior] = await engine.executeRaw<{ local_path: string | null }>("SELECT local_path FROM sources WHERE id='default'");
  try {
    await engine.executeRaw("UPDATE sources SET local_path=$1 WHERE id='default'", [root]);
    // This context is an explicit native fixture arrangement, not proof of HTTP
    // verification. Both admission authorization and revocation read real rows.
    if (kind === 'oauth_client') await engine.executeRaw("INSERT INTO oauth_clients(client_id,client_name,client_secret_hash,scope,source_id) VALUES($1,'replay fixture','','admin','default')", [principalId]);
    else await engine.executeRaw("INSERT INTO access_tokens(id,name,token_hash,permissions,scopes) VALUES($1,'replay fixture',$2,$3::jsonb,ARRAY['admin'])", [principalId, `fixture-${principalId}`, { source_id: 'default' }]);
    const ctx: OperationContext = {
      engine, config: {} as OperationContext['config'], dryRun: false, remote: true, sourceId: 'default',
      logger: { info() {}, warn() {}, error() {} },
      auth: { token: 'synthetic-fixture-not-a-bearer', clientId: principalId, principal: { kind, id: principalId }, scopes: ['admin'], sourceId: 'default' },
    };
    const accepted = await prepareRemoteJob(ctx, 'lint', {});
    const original = await queue.add('lint', accepted.data, {}, { submissionAuthority: accepted.authority });
    expect((await queue.claim('fixture-lock', 60_000, 'default', ['lint']))?.id).toBe(original.id);
    await queue.completeJob(original.id, 'fixture-lock', { actual: true });
    const trace: string[] = [];
    const live = await new MinionQueue(observeTransaction(async (_tx, sql) => { trace.push(sql); })).replayJob(original.id);
    const sourceLock = trace.findIndex(sql => sql.includes('FROM sources') && sql.includes('FOR SHARE'));
    const principalTable = kind === 'oauth_client' ? 'oauth_clients' : 'access_tokens';
    const principalLock = trace.findIndex(sql => sql.includes(`FROM ${principalTable}`) && sql.includes('FOR SHARE'));
    const graphLock = trace.findIndex(sql => sql.includes('FROM minion_jobs') && sql.includes('ORDER BY id FOR UPDATE'));
    expect(sourceLock).toBeGreaterThanOrEqual(0);
    expect(principalLock).toBeGreaterThan(sourceLock);
    expect(graphLock).toBeGreaterThan(principalLock);
    expect(trace.filter(sql => sql.includes('FROM minion_jobs') && sql.includes('ORDER BY id FOR UPDATE'))).toHaveLength(1);
    expect(live?.id).not.toBe(original.id);
    expect(live?.submission_authority).toEqual(accepted.authority);
    const before = await graphSnapshot();
    const raced = beforeAdmission(async () => {
      if (kind === 'oauth_client') await engine.executeRaw('UPDATE oauth_clients SET deleted_at=now() WHERE client_id=$1', [principalId]);
      else await engine.executeRaw('UPDATE access_tokens SET revoked_at=now() WHERE id=$1', [principalId]);
    });
    await expect(raced.queue.replayJob(original.id)).rejects.toMatchObject({ code: 'permission_denied' });
    expect(raced.changed()).toBe(true);
    expect(await graphSnapshot()).toEqual(before);
  } finally {
    await engine.executeRaw("UPDATE sources SET local_path=$1 WHERE id='default'", [prior.local_path]);
    rmSync(root, { recursive: true, force: true });
  }
});


const unlockedQueueRaces: Array<{ name: string; refused: false | null; run: (q: MinionQueue, id: number) => Promise<unknown> }> = [
  { name: 'progress', refused: false, run: (q, id) => q.updateProgress(id, 'fixture-lock', { done: 1 }) },
  { name: 'tokens', refused: false, run: (q, id) => q.updateTokens(id, 'fixture-lock', { input: 4, output: 2 }) },
  { name: 'renewal', refused: false, run: (q, id) => q.renewLock(id, 'fixture-lock', 120_000) },
  { name: 'lease release', refused: null, run: (q, id) => q.releaseLeaseFullJob(id, 'fixture-lock', 'fixture retry', 1000) },
  { name: 'pause', refused: null, run: (q, id) => q.pauseJob(id) },
];
for (const action of unlockedQueueRaces) {
  test(`unlocked ${action.name} refuses a different generic queue after its original lookup`, async () => {
    const id = await seed('default', 'application');
    const before = await snapshot(id);
    let changed = false;
    const observed = new Proxy(engine, {
      get(target, property) {
        if (property === 'executeRaw' || property === 'executeRawDirect') return async (sql: string, params?: unknown[], opts?: { signal?: AbortSignal }) => {
          if (!changed && sql.includes('UPDATE minion_jobs SET')) {
            changed = true;
            await engine.executeRaw("UPDATE minion_jobs SET queue='fixture-other-generic' WHERE id=$1", [id]);
          }
          return property === 'executeRawDirect' ? engine.executeRawDirect(sql, params, opts) : engine.executeRaw(sql, params, opts);
        };
        const value = Reflect.get(target, property, target); return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    expect(await action.run(new MinionQueue(observed), id)).toBe(action.refused);
    expect(changed).toBe(true);
    const expected = structuredClone(before);
    expected[0].row.queue = 'fixture-other-generic';
    expect(await snapshot(id)).toEqual(expected);
  });
}

test('attachment reads preserve genuinely missing files and jobs as empty', async () => {
  const job = await queue.add('fixture-no-attachment', {});
  const before = await graphSnapshot();
  expect(await queue.listAttachments(job.id)).toEqual([]);
  expect(await queue.getAttachment(job.id, 'missing.txt')).toBeNull();
  expect(await queue.listAttachments(2_000_000_000)).toEqual([]);
  expect(await queue.getAttachment(2_000_000_000, 'missing.txt')).toBeNull();
  expect(await graphSnapshot()).toEqual(before);
});


for (const privateTarget of [false, true]) {
  test(`owner-filtered cancellation does not discover or lock a foreign ${privateTarget ? 'private' : 'generic'} root`, async () => {
    // This native owner-filter fixture is not an HTTP principal verifier.
    const foreign = privateTarget ? await seed('autopilot-service-v1', 'autopilot_service')
      : (await queue.add('fixture-foreign-root', { __owner_client_id: 'fixture-victim' })).id;
    if (privateTarget) await engine.executeRaw("UPDATE minion_jobs SET data=jsonb_build_object('__owner_client_id','fixture-victim') WHERE id=$1", [foreign]);
    const before = await graphSnapshot();
    const trace: string[] = [];
    const observed = new MinionQueue(observeTransaction(async (_tx, sql) => { trace.push(sql); }));
    expect(await observed.cancelJobs([foreign], { ownerClientId: 'fixture-caller' })).toEqual([]);
    expect(trace.filter(sql => sql.includes('WITH RECURSIVE component') || sql.includes('FROM minion_jobs') && sql.includes('FOR UPDATE'))).toEqual([]);
    expect(await graphSnapshot()).toEqual(before);
  });
}

test('owner filtering excludes separate foreign inputs before the authorized graph is locked', async () => {
  const owned = await queue.add('fixture-owned-root', { __owner_client_id: 'fixture-caller' });
  const child = await queue.add('fixture-owned-descendant', { __owner_client_id: 'fixture-other-descendant' }, { parent_job_id: owned.id });
  const foreign = await seed('autopilot-service-v1', 'autopilot_service');
  await engine.executeRaw("UPDATE minion_jobs SET data=jsonb_build_object('__owner_client_id','fixture-victim') WHERE id=$1", [foreign]);
  const foreignBefore = await snapshot(foreign);
  const locked: number[] = [];
  const observed = new MinionQueue(observeTransaction(async (_tx, sql, params) => {
    if (sql.includes('FROM minion_jobs') && sql.includes('ORDER BY id FOR UPDATE')) locked.push(...params?.[0] as number[]);
  }));
  const cancelled = await observed.cancelJobs([owned.id, foreign], { ownerClientId: 'fixture-caller' });
  expect(cancelled.map(job => job.id).sort((a, b) => a - b)).toEqual([owned.id, child.id].sort((a, b) => a - b));
  expect(locked).not.toContain(foreign);
  expect(await snapshot(foreign)).toEqual(foreignBefore);
});

test.each(['owner', 'authority', 'queue'] as const)('%s drift after seed authorization explicitly refuses and rolls back graph control', async field => {
  const owned = await queue.add('fixture-owner-drift', { __owner_client_id: 'fixture-caller' });
  const before = await graphSnapshot();
  let changed = false;
  const observed = new MinionQueue(observeTransaction(async (tx, sql) => {
    if (!changed && sql.startsWith('WITH RECURSIVE component')) {
      changed = true;
      // Deterministic transaction interposition; real concurrent transfer is a
      // separate PostgreSQL qualification. The refusal rolls back this hook too.
      if (field === 'owner') await tx.executeRaw("UPDATE minion_jobs SET data=jsonb_set(data,'{__owner_client_id}',to_jsonb('fixture-victim'::text)) WHERE id=$1", [owned.id]);
      if (field === 'authority') await tx.executeRaw('UPDATE minion_jobs SET submission_authority=$1::jsonb WHERE id=$2', [{ version: 1, kind: 'application', fixtureGeneration: 2 }, owned.id]);
      if (field === 'queue') await tx.executeRaw("UPDATE minion_jobs SET queue='fixture-other-generic' WHERE id=$1", [owned.id]);
    }
  }));
  await expect(observed.cancelJobs([owned.id], { ownerClientId: 'fixture-caller' })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(changed).toBe(true);
  expect(await graphSnapshot()).toEqual(before);
});

test('waiting-only owner cancellation preserves a job actually claimed during graph acquisition', async () => {
  const owned = await queue.add('fixture-owned-waiting', { __owner_client_id: 'fixture-caller' });
  let claimed = false;
  const observed = new MinionQueue(observeTransaction(async (tx, sql) => {
    if (!claimed && sql.startsWith('WITH RECURSIVE component')) {
      claimed = true;
      expect((await new MinionQueue(tx).claim('actual-claim', 60_000, 'default', ['fixture-owned-waiting']))?.id).toBe(owned.id);
    }
  }));
  expect(await observed.cancelJobs([owned.id], { ownerClientId: 'fixture-caller', rootStatuses: ['waiting'] })).toEqual([]);
  expect(claimed).toBe(true);
  expect(await engine.executeRaw('SELECT status,lock_token,attempts_started,claim_generation::text AS generation FROM minion_jobs WHERE id=$1', [owned.id]))
    .toEqual([{ status: 'active', lock_token: 'actual-claim', attempts_started: 1, generation: '1' }]);
});

test('an explicitly owned graph containing private work still refuses all effects', async () => {
  const owned = await queue.add('fixture-owned-mixed', { __owner_client_id: 'fixture-caller' });
  await seed('autopilot-extraction-v1', 'autopilot_extraction', owned.id);
  const before = await graphSnapshot();
  await expect(queue.cancelJobs([owned.id], { ownerClientId: 'fixture-caller' })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await graphSnapshot()).toEqual(before);
});

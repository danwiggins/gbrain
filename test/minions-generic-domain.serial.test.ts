import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { assertNoUnreviewedJobs } from '../src/core/minions/submission-authority.ts';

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
async function seed(queueName: string, kind: string): Promise<number> {
  const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,status,lock_token,lock_until,submission_authority)
    VALUES ('fixture',$1,'active','fixture-lock',now()+interval '1 minute',$2::jsonb) RETURNING id`,
  [queueName, { version: 1, kind }]);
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

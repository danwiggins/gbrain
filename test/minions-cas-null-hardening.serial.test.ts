// CAS-null hardening (fence review of 75287e5ac5, 2026-10-28).
// 1. A missing original authority never opens the unscoped original-authority
//    CAS: legacy SQL-NULL / JSONB-null rows are refused, never matched as "any row".
// 2. Without a protected scope, claim and every sweep stay inside the generic
//    domain: a generic worker on a private queue name cannot claim or sweep private
//    rows, notify or unblock private parents, or read a private parent's inbox.
// Rows are operator-owned SQL fixtures, not evidence of private admission.
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { genericAuthorityCasSql } from '../src/core/minions/generic-domain.ts';

const PRIVATE_QUEUE = 'autopilot-service-v1';
const APP = { version: 1, kind: 'application' };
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

async function seed(queueName: string, authority: unknown, extra: Record<string, string> = {}, parentId: number | null = null): Promise<number> {
  const cols = Object.keys(extra);
  const [row] = await engine.executeRaw<{ id: number }>(
    `INSERT INTO minion_jobs(name,queue,status,lock_token,lock_until,attempts_started,submission_authority,parent_job_id${cols.map(c => `,${c}`).join('')})
     VALUES ('fixture',$1,'active','fixture-lock',now()+interval '1 minute',1,$2::jsonb,$3${cols.map(c => `,${extra[c]}`).join('')}) RETURNING id`,
    [queueName, authority ?? APP, parentId]);
  // The protocol trigger refuses NULL authority at INSERT and at claim; a legacy
  // pre-protocol row that was already active keeps its NULL through other updates.
  if (authority === null) await engine.executeRaw('UPDATE minion_jobs SET submission_authority=NULL WHERE id=$1', [row.id]);
  return row.id;
}
async function snapshot(id: number) {
  return engine.executeRaw<{ row: Record<string, unknown> }>('SELECT to_jsonb(m) AS row FROM minion_jobs m WHERE id=$1', [id]);
}
async function inbox(id: number) {
  return engine.executeRaw('SELECT payload FROM minion_inbox WHERE job_id=$1', [id]);
}
const leaf = [
  { name: 'complete', apply: (q: MinionQueue, id: number) => q.completeJob(id, 'fixture-lock', { done: true }) },
  { name: 'fail', apply: (q: MinionQueue, id: number) => q.failJob(id, 'fixture-lock', 'fixture', 'failed') },
  { name: 'release', apply: (q: MinionQueue, id: number) => q.releaseLeaseFullJob(id, 'fixture-lock', 'fixture', 1000) },
  { name: 'progress', apply: (q: MinionQueue, id: number) => q.updateProgress(id, 'fixture-lock', { done: 1 }) },
  { name: 'renew', apply: (q: MinionQueue, id: number) => q.renewLock(id, 'fixture-lock', 120_000) },
  { name: 'tokens', apply: (q: MinionQueue, id: number) => q.updateTokens(id, 'fixture-lock', { input: 4 }) },
];

// ---------------------------------------------------------------- CAS fragment
test('unscoped CAS fragment matches no row for a NULL original authority (never "any row")', async () => {
  const legacy = await seed('default', null);
  const current = await seed('default', APP);
  const select = (sql: string, params: unknown[]) => engine.executeRaw<{ id: number }>(
    `SELECT id FROM minion_jobs WHERE id=ANY($1::int[]) AND ${sql} ORDER BY id`, [[legacy, current], ...params]);
  // queue-bearing form (release/progress/renew/tokens) and authority-only form (complete/fail)
  expect(await select(genericAuthorityCasSql(false, 2, 3), [null, 'default'])).toEqual([]);
  expect(await select(genericAuthorityCasSql(false, 2), [null])).toEqual([]);
  expect(await select(genericAuthorityCasSql(false, 2, 3), [APP, 'default'])).toEqual([{ id: current }]);
  expect(await select(genericAuthorityCasSql(false, 2), [APP])).toEqual([{ id: current }]);
  expect(await select(genericAuthorityCasSql(false, 2, 3), [APP, PRIVATE_QUEUE])).toEqual([]);
});

test('scoped CAS fragment is fixed by construction and fails closed on a non-NULL parameter', async () => {
  const id = await seed('default', APP);
  const select = (sql: string, params: unknown[]) => engine.executeRaw<{ id: number }>(
    `SELECT id FROM minion_jobs WHERE id=$1 AND ${sql}`, [id, ...params]);
  expect(await select(genericAuthorityCasSql(true, 2, 3), [null, null])).toEqual([{ id }]);
  expect(await select(genericAuthorityCasSql(true, 2), [null])).toEqual([{ id }]);
  expect(await select(genericAuthorityCasSql(true, 2, 3), [APP, null])).toEqual([]);
  expect(await select(genericAuthorityCasSql(true, 2, 3), [null, 'default'])).toEqual([]);
  for (const bad of [0, -1, 1.5, Number.NaN]) expect(() => genericAuthorityCasSql(false, bad)).toThrow();
});

// ------------------------------------------------------- legacy NULL authority
test.each([['SQL NULL', null], ['JSONB null', 'null']] as const)('a legacy %s authority row refuses all six unscoped leaf mutations', async (_label, authority) => {
  const id = await seed('default', null);
  if (authority === 'null') await engine.executeRaw("UPDATE minion_jobs SET submission_authority='null'::jsonb WHERE id=$1", [id]);
  const before = await snapshot(id);
  for (const action of leaf) {
    await expect(action.apply(queue, id)).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await snapshot(id)).toEqual(before);
  }
});

test('the unscoped CAS refuses a NULL original authority even if a snapshot yields one (legacy_authority_missing)', async () => {
  const id = await seed('default', null);
  const before = await snapshot(id);
  const forced = new MinionQueue(engine);
  const internals = forced as unknown as { genericMutationSnapshot: () => Promise<unknown>; genericCasAuthority: (a: unknown) => unknown };
  internals.genericMutationSnapshot = async () => ({ queue: 'default', authority: null });
  for (const action of leaf.filter(a => ['release', 'progress', 'renew', 'tokens'].includes(a.name))) {
    await expect(action.apply(forced, id)).rejects.toMatchObject({ code: 'permission_denied', message: expect.stringContaining('legacy_authority_missing') });
    expect(await snapshot(id)).toEqual(before);
  }
  // complete/fail route their original authority through the same refusal.
  for (const value of [null, undefined, [], 'x']) {
    expect(() => internals.genericCasAuthority(value)).toThrow(/legacy_authority_missing/);
  }
  expect(internals.genericCasAuthority(APP)).toEqual(APP);
});

test('current generic leaf mutations stay positive', async () => {
  for (const action of leaf) {
    const id = await seed('default', APP);
    const result = await action.apply(queue, id);
    expect(result === null || result === false).toBe(false);
  }
});

// ----------------------------------------------- generic domain on claim/sweeps
// An application-authority row on a private queue name passes the legacy-review
// gate (assertNoUnreviewedJobs), so only the generic domain predicate confines it.
test('a generic worker on a private queue name cannot claim private rows', async () => {
  const privateId = await seed(PRIVATE_QUEUE, APP);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting',lock_token=NULL,lock_until=NULL WHERE id=$1", [privateId]);
  const before = await snapshot(privateId);
  expect(await queue.claim('generic-lock', 30_000, PRIVATE_QUEUE, ['fixture'])).toBeNull();
  expect(await snapshot(privateId)).toEqual(before);
  const genericId = await seed('default', APP);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting',lock_token=NULL,lock_until=NULL WHERE id=$1", [genericId]);
  expect((await queue.claim('generic-lock', 30_000, 'default', ['fixture']))?.id).toBe(genericId);
});

test('a private-kind row is already refused by the legacy-review gate before any generic claim or sweep', async () => {
  await seed('default', { version: 1, kind: 'autopilot_service' });
  await expect(queue.claim('generic-lock', 30_000, 'default', ['fixture'])).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(queue.handleStalled(0)).rejects.toMatchObject({ code: 'permission_denied' });
});

const sweeps = [
  { name: 'timeouts', arrange: "timeout_at=now()-interval '1 second'", run: () => queue.handleTimeouts(), touched: (r: unknown) => (r as unknown[]).length },
  { name: 'wall-clock', arrange: "started_at=now()-interval '1 hour',timeout_ms=1000", run: () => queue.handleWallClockTimeouts(30_000), touched: (r: unknown) => (r as unknown[]).length },
  { name: 'stalled requeue', arrange: "lock_until=now()-interval '1 minute',max_stalled=5", run: () => queue.handleStalled(0), touched: (r: unknown) => (r as { requeued: unknown[] }).requeued.length },
  { name: 'stalled dead', arrange: "lock_until=now()-interval '1 minute',max_stalled=1", run: () => queue.handleStalled(0), touched: (r: unknown) => (r as { dead: unknown[] }).dead.length },
  { name: 'promote', arrange: "status='delayed',delay_until=now()-interval '1 second',lock_token=NULL,lock_until=NULL", run: () => queue.promoteDelayed(), touched: (r: unknown) => (r as unknown[]).length },
];
for (const sweep of sweeps) {
  test(`unscoped ${sweep.name} sweep leaves private rows untouched and still sweeps generic rows`, async () => {
    const privateId = await seed(PRIVATE_QUEUE, APP);
    await engine.executeRaw(`UPDATE minion_jobs SET ${sweep.arrange} WHERE id=$1`, [privateId]);
    const before = await snapshot(privateId);
    expect(sweep.touched(await sweep.run())).toBe(0);
    expect(await snapshot(privateId)).toEqual(before);
    const genericId = await seed('default', APP);
    await engine.executeRaw(`UPDATE minion_jobs SET ${sweep.arrange} WHERE id=$1`, [genericId]);
    expect(sweep.touched(await sweep.run())).toBe(1);
    expect(await snapshot(privateId)).toEqual(before);
  });
}

// The candidate read and the locked UPDATE are separate statements; the domain is
// re-checked under the row lock, so a row that left the generic domain in between
// is not killed or requeued.
function interposed(onSql: (sql: string, tx: BrainEngine) => Promise<void>): BrainEngine {
  const wrap = (target: BrainEngine): BrainEngine => new Proxy(target, {
    get(t, property) {
      if (property === 'executeRaw') return async (sql: string, params?: unknown[]) => { await onSql(sql, t); return t.executeRaw(sql, params); };
      if (property === 'transaction') return async <T>(fn: (tx: BrainEngine) => Promise<T>) => t.transaction(tx => fn(wrap(tx)));
      const value = Reflect.get(t, property, t);
      return typeof value === 'function' ? value.bind(t) : value;
    },
  });
  return wrap(engine);
}
for (const sweep of sweeps.filter(s => s.name !== 'promote')) {
  test(`unscoped ${sweep.name} re-checks the generic domain under the row lock`, async () => {
    const id = await seed('default', APP);
    await engine.executeRaw(`UPDATE minion_jobs SET ${sweep.arrange} WHERE id=$1`, [id]);
    let injected = false;
    const q = new MinionQueue(interposed(async (sql, tx) => {
      if (!injected && sql.includes('FOR UPDATE SKIP LOCKED')) {
        injected = true;
        await tx.executeRaw('UPDATE minion_jobs SET queue=$1 WHERE id=$2', [PRIVATE_QUEUE, id]);
      }
    }));
    const runs: Record<string, () => Promise<unknown>> = {
      timeouts: () => q.handleTimeouts(), 'wall-clock': () => q.handleWallClockTimeouts(30_000),
      'stalled requeue': () => q.handleStalled(0), 'stalled dead': () => q.handleStalled(0),
    };
    const before = await snapshot(id);
    expect(sweep.touched(await runs[sweep.name]())).toBe(0);
    expect(injected).toBe(true);
    const after = await snapshot(id);
    const expected = structuredClone(before);
    expected[0].row.queue = PRIVATE_QUEUE;
    expect({ ...after[0].row, updated_at: null }).toEqual({ ...expected[0].row, updated_at: null });
  });
}

test('an unscoped kill neither notifies nor unblocks a private parent', async () => {
  const parent = await seed(PRIVATE_QUEUE, APP);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children',lock_token=NULL,lock_until=NULL WHERE id=$1", [parent]);
  const child = await seed('default', APP, { timeout_at: "now()-interval '1 second'" }, parent);
  const before = await snapshot(parent);
  expect((await queue.handleTimeouts()).map(job => job.id)).toEqual([child]);
  expect(await snapshot(parent)).toEqual(before);
  expect(await inbox(parent)).toEqual([]);
  // positive: a generic parent is still notified and unblocked
  const genericParent = await seed('default', APP);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children',lock_token=NULL,lock_until=NULL WHERE id=$1", [genericParent]);
  const genericChild = await seed('default', APP, { timeout_at: "now()-interval '1 second'" }, genericParent);
  expect((await queue.handleTimeouts()).map(job => job.id)).toEqual([genericChild]);
  expect(await engine.executeRaw('SELECT status FROM minion_jobs WHERE id=$1', [genericParent])).toEqual([{ status: 'waiting' }]);
  expect(await inbox(genericParent)).toHaveLength(1);
});

test('the unscoped stalled backstop does not unblock a private waiting-children parent', async () => {
  const privateParent = await seed(PRIVATE_QUEUE, APP);
  const genericParent = await seed('default', APP);
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting-children',lock_token=NULL,lock_until=NULL WHERE id=ANY($1::int[])", [[privateParent, genericParent]]);
  const before = await snapshot(privateParent);
  await queue.handleStalled(0);
  expect(await snapshot(privateParent)).toEqual(before);
  expect(await engine.executeRaw('SELECT status FROM minion_jobs WHERE id=$1', [genericParent])).toEqual([{ status: 'waiting' }]);
});

test('readChildCompletions refuses a private parent even with its correct lease token', async () => {
  const privateParent = await seed(PRIVATE_QUEUE, APP);
  const genericParent = await seed('default', APP);
  for (const id of [privateParent, genericParent]) {
    await engine.executeRaw(`INSERT INTO minion_inbox(job_id,sender,payload) VALUES ($1,'minions',$2::jsonb)`,
      [id, { type: 'child_done', child_id: 99, job_name: 'fixture', result: null, outcome: 'complete' }]);
  }
  expect(await queue.readChildCompletions(privateParent, 'fixture-lock')).toEqual([]);
  expect(await queue.readChildCompletions(genericParent, 'fixture-lock')).toHaveLength(1);
  expect(await queue.readChildCompletions(genericParent, 'wrong-lock')).toEqual([]);
});

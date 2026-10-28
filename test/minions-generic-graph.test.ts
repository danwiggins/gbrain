/** Pure row-lock protocol checks; native SQL/races are qualified separately. */
import { expect, test } from 'bun:test';
import type { BrainEngine } from '../src/core/engine.ts';
import { lockGenericJobGraph, type GenericGraphRow } from '../src/core/minions/generic-graph.ts';

function row(id: number, parent_job_id: number | null = null): GenericGraphRow {
  return { id, parent_job_id, status: 'active', queue: 'default', authority_type: 'object', submission_authority: { version: 1, kind: 'application' } };
}
function protocol(snapshots: GenericGraphRow[][]) {
  let reads = 0; let current = snapshots[0];
  const locks: number[][] = [];
  const engine = { executeRaw: async (sql: string, params: unknown[]) => {
    if (sql.startsWith('WITH RECURSIVE component(id)')) { current = snapshots[Math.min(reads++, snapshots.length - 1)]; return structuredClone(current); }
    if (sql === 'SELECT id,parent_job_id FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id FOR UPDATE') {
      const ids = params[0] as number[]; locks.push([...ids]);
      return current.filter(item => ids.includes(item.id)).map(({ id, parent_job_id }) => ({ id, parent_job_id }));
    }
    throw new Error('Unexpected graph protocol SQL');
  } } as unknown as BrainEngine;
  return { engine, locks };
}

test('unrelated roots and intermediate parents share one globally ascending lock set', async () => {
  const fixture = protocol([[row(1), row(2, 1), row(3, 2), row(100), row(101, 100)]]);
  const graph = await lockGenericJobGraph(fixture.engine, [100, 3], 'worker');
  expect(graph.size).toBe(5);
  expect(fixture.locks).toEqual([[1, 2, 3, 100, 101]]);
});

test('a newly discovered lower ID is refused before acquiring any lower lock', async () => {
  const fixture = protocol([[row(2), row(3, 2)], [row(1, 2), row(2), row(3, 2)]]);
  await expect(lockGenericJobGraph(fixture.engine, [2], 'owner-cancel')).rejects.toThrow('below held lock order');
  expect(fixture.locks).toEqual([[2, 3]]);
});

test('new higher-ID children are locked and validated before any graph mutation can proceed', async () => {
  const privateChild = { ...row(3, 1), queue: 'autopilot-service-v1' };
  const fixture = protocol([[row(1), row(2, 1)], [row(1), row(2, 1), privateChild]]);
  await expect(lockGenericJobGraph(fixture.engine, [1], 'owner-cancel')).rejects.toMatchObject({ code: 'permission_denied' });
  expect(fixture.locks).toEqual([[1, 2], [3]]);
});

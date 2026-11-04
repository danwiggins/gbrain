/** Scheduler enqueue mapping with a protected owner (the control-service path itself is e2e). */
import { describe, expect, test } from 'bun:test';
import { autopilotSchedulerQueue, protectedSchedulerQueue } from '../src/core/autopilot-service/scheduler-queue.ts';
import type { AutopilotSchedulerPort } from '../src/core/autopilot-service/runtime.ts';
import { startAutopilotScheduler } from '../src/core/autopilot-service/runtime.ts';
import type { BrainEngine } from '../src/core/engine.ts';

type Req = Parameters<AutopilotSchedulerPort['submit']>[0];
function fakePort() {
  const calls: Array<Req & { built: Record<string, unknown> }> = [];
  const port: AutopilotSchedulerPort = { async submit(r) { calls.push({ ...r, built: r.input('default') }); return { id: calls.length, coalesced: false, task: r.task, sourceId: 'default' }; } };
  return { port, calls };
}

describe('protectedSchedulerQueue', () => {
  test('autopilot-cycle and global maintenance submit their own task with the original data and slot key', async () => {
    const { port, calls } = fakePort(); const q = protectedSchedulerQueue(port);
    await q.add('autopilot-cycle', { repoPath: '/r', source_id: 'default', phases: ['lint'] }, { idempotency_key: 'autopilot-cycle:default:slot' });
    await q.add('autopilot-global-maintenance', { repoPath: '/r' }, { idempotency_key: 'autopilot-global:slot' });
    expect(calls.map(c => [c.task, c.sourceId, c.key])).toEqual([
      ['autopilot-cycle', 'default', 'autopilot-cycle:autopilot-cycle:default:slot'],
      ['autopilot-global-maintenance', undefined, 'autopilot-global-maintenance:autopilot-global:slot'],
    ]);
    expect(calls[0].built).toEqual({ repoPath: '/r', source_id: 'default', phases: ['lint'] });
  });
  test('embedding remediation becomes the protected per-source embed-backfill task', async () => {
    const { port, calls } = fakePort(); const q = protectedSchedulerQueue(port);
    await q.add('embed', { stale: true }, { idempotency_key: 'k1' });
    await q.add('embed-catch-up', { sourceId: 'default' }, { idempotency_key: 'k2' });
    expect(calls.map(c => [c.task, c.sourceId])).toEqual([['embed-backfill', undefined], ['embed-backfill', 'default']]);
    expect(calls[0].built).toEqual({ sourceId: 'default', reason: 'autopilot_embed' });
    expect(calls.map(c => c.eachSource)).toEqual([true, true]); // unscoped remediation fans out per approved source
  });
  test('a job name with no protected task is refused, never enqueued', async () => {
    const { port, calls } = fakePort(); const q = protectedSchedulerQueue(port);
    for (const name of ['sync', 'extract', 'backlinks', 'extract-atoms-drain', 'connector-sync']) {
      await expect(q.add(name, {}, { idempotency_key: 'k' })).rejects.toMatchObject({ code: 'autopilot_task_unapproved' });
    }
    expect(calls).toHaveLength(0);
  });
});

describe('autopilotSchedulerQueue', () => {
  test('an engine without a factory owner keeps the legacy queue (behaviour unchanged)', async () => {
    const engine = Object.freeze({ kind: 'postgres' }) as unknown as BrainEngine; // never through createEngine
    await expect(startAutopilotScheduler(engine)).rejects.toMatchObject({ code: 'autopilot_owner_unavailable' });
    const legacy = { add: async () => ({ id: 1 }) };
    expect(await autopilotSchedulerQueue(engine, () => legacy)).toBe(legacy);
  });
});

/** Real native source-lock table, synthetic typed drain. No embedding/provider
 * or production maintenance-authority qualification is claimed by this test. */
import { beforeAll, afterAll, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { makeEmbedBackfillHandler, type NativeEmbedBackfillPort } from '../src/core/minions/handlers/embed-backfill.ts';
import { tryAcquireDbLock } from '../src/core/db-lock.ts';
import { embedBackfillLockId, EMBED_BACKFILL_LOCK_TTL_MIN } from '../src/core/embed-backfill-lock.ts';
import { getCurrentBudgetTracker } from '../src/core/ai/gateway.ts';
import type { MinionJobContext } from '../src/core/minions/types.ts';

let engine: PGLiteEngine;
beforeAll(async () => { engine = new PGLiteEngine(); await engine.connect({}); await engine.initSchema(); }, 60_000);
afterAll(async () => { await engine.disconnect(); });
const job = (): MinionJobContext => {
  const controller = new AbortController();
  return { id: 1, name: 'embed-backfill', data: { sourceId: 'default' }, attempts_made: 0,
    signal: controller.signal, shutdownSignal: controller.signal, deadlineAtMs: null,
    updateProgress: async () => {}, updateTokens: async () => {}, log: async () => {}, isActive: async () => true, readInbox: async () => [] };
};

test('governed embed denies missing owner and legacy drain before lock/provider work', async () => {
  const runtime = deploymentRuntime(engine);
  let calls = 0;
  expect(() => makeEmbedBackfillHandler(runtime, { runStale: async () => { calls++; throw new Error('Must not run'); } })).toThrow();
  await expect(makeEmbedBackfillHandler(runtime)(job())).rejects.toMatchObject({ code: 'owner_unavailable' });
  expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM gbrain_cycle_locks WHERE id=$1', [embedBackfillLockId('default')])).toHaveLength(0);
});

for (const done of [true, false]) test(`governed typed drain preserves native lock/budget/abort and honest completion=${done}`, async () => {
  const runtime = deploymentRuntime(engine);
  const events: string[] = [];
  const maintenance: NativeEmbedBackfillPort = {
    async acquireSourceLock(input) {
      expect(Object.keys(input).sort()).toEqual(['jobId', 'sourceId']); expect(Object.isFrozen(input)).toBe(true);
      expect(input).toEqual({ jobId: 1, sourceId: 'default' }); events.push('lock');
      return tryAcquireDbLock(engine, embedBackfillLockId(input.sourceId), EMBED_BACKFILL_LOCK_TTL_MIN);
    },
    async drain(input, options) {
      events.push('drain'); expect(input.sourceId).toBe('default'); expect(getCurrentBudgetTracker()).toBeDefined(); expect(getCurrentBudgetTracker()).not.toBeNull();
      expect(options.signal).toBeInstanceOf(AbortSignal); expect(options.pacer).toBeDefined();
      expect('embedFn' in options).toBe(false);
      return { embedded: 1, chunksProcessed: 1, pagesProcessed: 1, invalidated: 0, done,
        aborted: false, lastCursor: { afterPageId: 1, afterChunkIndex: 0 } };
    },
    async recordSpend() { events.push('spend'); },
  };
  const handler = makeEmbedBackfillHandler(runtime, { maintenance });
  if (done) expect(await handler(job())).toMatchObject({ status: 'success', embedded: 1 });
  else await expect(handler(job())).rejects.toMatchObject({ code: 'write_pending' });
  expect(events).toEqual(['lock', 'drain']);
  const next = await tryAcquireDbLock(engine, embedBackfillLockId('default'), EMBED_BACKFILL_LOCK_TTL_MIN);
  expect(next).not.toBeNull(); await next?.release();
});

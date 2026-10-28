/** Provider/database-free wire/context tests. Native authority is qualified separately. */
import { expect, test } from 'bun:test';
import { WorkerTaskParkedError } from '../src/core/autopilot-service/worker-task-parked.ts';
import type { WorkerJobContextControl } from '../src/core/autopilot-service/worker-control-contract.ts';
import { buildControlledJobContext } from '../src/core/minions/job-context.ts';
import type { MinionJob } from '../src/core/minions/types.ts';
import { encodeHandlerError, parseChildOutcome, reconstructHandlerError } from '../src/core/minions/job-isolation.ts';

test('parked native result survives the child wire as its distinct unspent disposition', () => {
  const original = new WorkerTaskParkedError('original_receipt_pending');
  const encoded = encodeHandlerError(original);
  const raw = JSON.stringify(encoded); const parsed = parseChildOutcome(raw, Buffer.byteLength(raw));
  expect(parsed.outcome).toBe('error');
  if (parsed.outcome !== 'error') throw new Error('Expected parked error envelope');
  expect(parsed.errorKind).toBe('worker_parked');
  const rebuilt = reconstructHandlerError(parsed);
  expect(rebuilt).toBeInstanceOf(WorkerTaskParkedError);
  expect((rebuilt as WorkerTaskParkedError).reason).toBe('original_receipt_pending');
  const malformed = JSON.stringify({ outcome: 'error', errorKind: 'worker_parked', message: 'invalid', parkedReason: 'private body\nnot-code' });
  const rejected = parseChildOutcome(malformed, Buffer.byteLength(malformed));
  expect(rejected).toMatchObject({ outcome: 'error', errorKind: 'generic' });
});

test('controlled context binds exact original job/lease/signals and keeps embedding separate', async () => {
  const signal = new AbortController().signal; const shutdown = new AbortController().signal;
  const calls: unknown[][] = [];
  const control: WorkerJobContextControl = {
    async updateProgress() { return true; }, async updateTokens() { return true; }, async appendLog() {},
    async isActive() { return true; }, async readInbox() { return []; },
    async runExtraction(...args) { calls.push(['extract', ...args]); return { state: 'parked', parentCount: 1, committedCount: 0, reason: 'native_work_pending' }; },
    async runEmbeddingMaintenance(...args) { calls.push(['embed', ...args]); return { state: 'completed', requestCount: 2, committedCount: 2 }; },
    async runPhases() { throw new Error('not exercised by this fixture'); },
    async acquireEmbeddingSourceLock(...args) { calls.push(['lock', ...args]); return null; },
    async settleEmbeddingSpend(...args) { calls.push(['spend', ...args]); },
  };
  // Context projection only; this fixture never claims native authority.
  const job = { id: 71, name: 'embed-backfill', data: {}, submission_authority: null, attempts_made: 0, timeout_at: null } as MinionJob;
  const ctx = buildControlledJobContext(control, job, 'original-lease', signal, shutdown);
  await expect(ctx.runProtectedExtraction!()).rejects.toBeInstanceOf(WorkerTaskParkedError);
  expect(await ctx.runProtectedEmbeddingMaintenance!()).toMatchObject({ requestCount: 2, committedCount: 2 });
  expect(await ctx.acquireProtectedEmbeddingSourceLock!('hint')).toBeNull();
  await ctx.settleProtectedEmbeddingSpend!(7);
  // A handler-supplied extra signal only adds cancellation; the lease signal still binds.
  const extra = new AbortController();
  await ctx.runProtectedEmbeddingMaintenance!(extra.signal);
  const combined = calls[4][3] as AbortSignal;
  expect(combined).not.toBe(signal); expect(combined.aborted).toBe(false);
  extra.abort(); expect(combined.aborted).toBe(true);
  expect(calls.slice(0, 4)).toEqual([
    ['extract', 71, 'original-lease', signal, shutdown], ['embed', 71, 'original-lease', signal, shutdown],
    ['lock', 71, 'original-lease', 'hint'], ['spend', 71, 'original-lease', 7],
  ]);
  expect(calls[4]).toEqual(['embed', 71, 'original-lease', combined, shutdown]);
  expect('engine' in ctx).toBe(false); expect('credential' in ctx).toBe(false);
});

test('controlled context runs protected phases on the exact original job/lease and parks a parked result', async () => {
  const signal = new AbortController().signal; const shutdown = new AbortController().signal;
  const calls: unknown[][] = [];
  let next: Awaited<ReturnType<WorkerJobContextControl['runPhases']>> = { state: 'parked', phases: [], reason: 'autopilot_paused' };
  const unused = async () => { throw new Error('unused'); };
  const control: WorkerJobContextControl = {
    updateProgress: unused, updateTokens: unused, appendLog: unused, isActive: unused, readInbox: unused,
    runExtraction: unused, runEmbeddingMaintenance: unused, acquireEmbeddingSourceLock: unused, settleEmbeddingSpend: unused,
    async runPhases(...args) { calls.push(args); return next; },
  };
  const job = { id: 72, name: 'autopilot-cycle', data: {}, submission_authority: null, attempts_made: 0, timeout_at: null } as MinionJob;
  const ctx = buildControlledJobContext(control, job, 'cycle-lease', signal, shutdown);
  const parked = await ctx.runProtectedPhases!().catch(error => error);
  expect(parked).toBeInstanceOf(WorkerTaskParkedError); expect((parked as WorkerTaskParkedError).reason).toBe('autopilot_paused');
  next = { state: 'completed', phases: [{ phase: 'extract_facts', state: 'ran', disposition: 'complete' }] };
  expect(await ctx.runProtectedPhases!()).toEqual(next);
  expect(calls).toEqual([[72, 'cycle-lease', signal, shutdown], [72, 'cycle-lease', signal, shutdown]]);
});

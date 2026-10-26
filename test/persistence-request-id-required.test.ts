import { prepareBookMirrorPublication, runBookMirrorCmd } from '../src/commands/book-mirror.ts';
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { createEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import type { OperationContext } from '../src/core/ops/contract.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { submitRememberMutation, submitForgetMutation } from '../src/core/persistence/memory-mutations.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { WRITE_REQUEST_PARAM } from '../src/core/persistence/params.ts';
import { requireWriteRequestId } from '../src/core/persistence/preconditions.ts';

let engine: BrainEngine;
const ctx = (): OperationContext => ({ engine, remote: false, sourceId: 'default', config: { engine: 'pglite' }, dryRun: false,
  logger: { info() {}, warn() {}, error() {} } });
beforeAll(async () => { engine = await createEngine({ engine: 'pglite' }); await engine.connect({ engine: 'pglite' }); await engine.initSchema(); }, 120_000);
afterAll(async () => { if (engine) { await disposePersistenceConsumer(engine); await engine.disconnect(); } });
const counts = () => engine.executeRaw('SELECT (SELECT count(*)::integer FROM persistence_local_writers) AS registrations, (SELECT count(*)::integer FROM persistence_requests) AS requests, (SELECT count(*)::integer FROM pages) AS pages, (SELECT count(*)::integer FROM facts) AS facts');

test('caller UUID is required in shared schema and validated before registration or any admitted write', async () => {
  expect(WRITE_REQUEST_PARAM.required).toBe(true);
  const before = await counts();
  expect(before).toEqual([{ registrations: 0, requests: 0, pages: 0, facts: 0 }]);
  for (const request_id of [undefined, null, false, 'invalid']) {
    const identity = request_id === undefined ? {} : { request_id };
    for (const attempt of [
      () => submitPageMutation(ctx(), { operation: 'put_page', params: { slug: 'test/no-id', content: 'Must not publish', ...identity } }),
      () => submitRememberMutation(ctx(), { fact: 'Must not remember', provenance: 'fixture', ...identity }),
      () => submitForgetMutation(ctx(), 'forget', { id: '1', ...identity }),
      () => submitForgetMutation(ctx(), 'forget_fact', { id: '1', ...identity }),
    ]) await expect(attempt()).rejects.toMatchObject({ code: 'invalid_params' });
    expect(await counts()).toEqual(before);
  }
  await expect(prepareBookMirrorPublication(engine, 'media/books/unqualified')).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await expect(runBookMirrorCmd(engine, ['--chapters-dir', '/nonexistent-fixture-input', '--slug', 'unqualified', '--no-confirm'])).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  expect(await counts()).toEqual(before);
  expect(() => requireWriteRequestId(undefined)).toThrow('caller-supplied UUID');
  expect(requireWriteRequestId(randomUUID().toUpperCase())).toMatch(/^[a-f0-9-]{36}$/);
});

test('supplied page identity replays one durable result and refuses changed intent', async () => {
  const params = { slug: 'test/retained-id', content: '---\ntitle: Retained identity\ntype: note\n---\nOriginal intent', request_id: randomUUID() };
  const first = await submitPageMutation(ctx(), { operation: 'put_page', params });
  const replay = await submitPageMutation(ctx(), { operation: 'put_page', params: { ...params } });
  expect(first.state).toBe('committed'); expect(replay.request_id).toBe(params.request_id); expect(replay.revision).toBe(first.revision);
  await expect(submitPageMutation(ctx(), { operation: 'put_page', params: { ...params, content: 'Different intent' } })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(await engine.executeRaw('SELECT count(*)::integer AS n FROM persistence_requests')).toEqual([{ n: 1 }]);
});

test('supplied memory identity replays without allocating a second fact', async () => {
  const params = { fact: 'The example project uses bounded fixture batches', provenance: 'Synthetic qualification', request_id: randomUUID() };
  const first = await submitRememberMutation(ctx(), params);
  const replay = await submitRememberMutation(ctx(), { ...params });
  expect(first.state).toBe('committed'); expect(replay.request_id).toBe(params.request_id);
  expect(replay.id).toBe(first.id);
  expect(await engine.executeRaw('SELECT count(*)::integer AS n FROM facts')).toEqual([{ n: 1 }]);
});

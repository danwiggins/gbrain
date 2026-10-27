import { afterEach, beforeEach, expect, test } from 'bun:test';
import { configureGateway, resetGateway, __setEmbedTransportForTests, withBudgetTracker } from '../src/core/ai/gateway.ts';
import { BudgetTracker } from '../src/core/budget/budget-tracker.ts';
import { nativeMaintenanceEmbedding } from '../src/core/persistence/retrieval-provider.ts';

const model = 'openai:text-embedding-3-small', dimensions = 8;
const prepared = { embeddingModel: model, embeddingDimensions: dimensions };
function configure(selected = model) {
  configureGateway({ embedding_model: selected, embedding_dimensions: dimensions, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
}
beforeEach(() => { resetGateway(); configure(); });
afterEach(() => { __setEmbedTransportForTests(null); resetGateway(); });
const tracker = (cap: number | undefined = 3.25) => new BudgetTracker({ label: 'synthetic-maintenance-provider', maxCostUsd: cap, auditPath: '/tmp/maintenance-provider-budget.jsonl' });

// This fixture retains actual native resolution/accounting and replaces ONLY
// the SDK transport. It is not vendor execution or vendor model attestation.
test('native maintenance requires the existing job tracker before transport', () => {
  let calls = 0;
  __setEmbedTransportForTests(async () => { calls++; throw new Error('Unexpected transport'); });
  expect(() => nativeMaintenanceEmbedding(prepared)).toThrow('existing source-job budget');
  expect(calls).toBe(0);
});

test('sealed route mismatch and changed budget scope refuse before transport', async () => {
  let calls = 0;
  __setEmbedTransportForTests(async () => { calls++; throw new Error('Unexpected transport'); });
  const original = tracker();
  await withBudgetTracker(original, async () => {
    expect(() => nativeMaintenanceEmbedding({ ...prepared, embeddingModel: 'voyage:voyage-4' })).toThrow('sealed maintenance projection');
    expect(() => nativeMaintenanceEmbedding({ ...prepared, embeddingDimensions: dimensions + 1 })).toThrow('sealed maintenance projection');
    const provider = nativeMaintenanceEmbedding(prepared);
    await withBudgetTracker(tracker(), async () => {
      await expect(provider.embed(['synthetic'])).rejects.toMatchObject({ code: 'embedding_configuration_changed' });
    });
  });
  expect(calls).toBe(0);
});

test('native page batches preserve captured model dimensions retries abort and configured cap', async () => {
  let calls = 0;
  const signal = new AbortController().signal, budget = tracker();
  __setEmbedTransportForTests(async ({ model: resolved, values, providerOptions, maxRetries, abortSignal }) => {
    calls++;
    if (typeof resolved === 'string') throw new Error('Expected actual resolved native model');
    expect(resolved.modelId).toBe('text-embedding-3-small');
    expect(providerOptions).toMatchObject({ openai: { dimensions } });
    expect(maxRetries).toBe(0); expect(abortSignal).toBeDefined();
    return { embeddings: values.map(() => Array(dimensions).fill(.125)), usage: { tokens: values.length } } as never;
  });
  await withBudgetTracker(budget, async () => {
    const provider = nativeMaintenanceEmbedding(prepared);
    expect(provider.model).toBe(model); expect(provider.signature).toBe(`${model}:${dimensions}`);
    const vectors = await provider.embed(Array.from({ length: 101 }, (_, i) => `synthetic ${i}`), { abortSignal: signal });
    expect(vectors).toHaveLength(101); expect(vectors.every(v => v.length === dimensions)).toBe(true);
    provider.verify();
  });
  expect(calls).toBe(2); expect(budget.cap).toBe(3.25); expect(budget.totalSpent).toBeGreaterThan(0);
});

test('gateway route substitution during dispatch never returns stampable vectors', async () => {
  let calls = 0;
  __setEmbedTransportForTests(async ({ values }) => {
    calls++; configure('openai:text-embedding-3-large');
    return { embeddings: values.map(() => Array(dimensions).fill(.125)), usage: { tokens: 1 } } as never;
  });
  const budget = tracker();
  await withBudgetTracker(budget, async () => {
    const provider = nativeMaintenanceEmbedding(prepared);
    await expect(provider.embed(['synthetic'])).rejects.toMatchObject({ code: 'embedding_configuration_changed' });
    expect(provider.model).toBe(model);
  });
  expect(calls).toBe(1); expect(budget.totalSpent).toBeGreaterThan(0);
});

test('nonfinite returned vectors are rejected while actual gateway spend remains recorded', async () => {
  __setEmbedTransportForTests(async ({ values }) => ({ embeddings: values.map(() => Array(dimensions).fill(NaN)), usage: { tokens: 1 } }) as never);
  const budget = tracker();
  await withBudgetTracker(budget, async () => {
    await expect(nativeMaintenanceEmbedding(prepared).embed(['synthetic'])).rejects.toMatchObject({ code: 'embedding_unavailable' });
  });
  expect(budget.totalSpent).toBeGreaterThan(0);
});

test('explicit configured uncapped tracker is preserved rather than replaced by a new default', async () => {
  const budget = tracker(undefined);
  // Passing undefined uses this helper's default; construct the explicit policy directly.
  const uncapped = new BudgetTracker({ label: 'synthetic-maintenance-provider-uncapped', auditPath: '/tmp/maintenance-provider-uncapped.jsonl' });
  await withBudgetTracker(uncapped, async () => {
    expect(nativeMaintenanceEmbedding(prepared).model).toBe(model);
    expect(uncapped.cap).toBeUndefined();
  });
  expect(budget.cap).toBe(3.25);
});

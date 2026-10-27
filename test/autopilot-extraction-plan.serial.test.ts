/** Synthetic private disk brain, real OAuth/native get_page, no paid providers or production. */
import { afterEach, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createExtractionProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import type { ExtractionApproval, ExtractionProducer, ExtractionProvider, ExtractionSnapshot } from '../src/core/autopilot-service/extraction-contract.ts';
import { EXTRACTION_CHILD_QUEUE, PLAN_FILE, SNAPSHOT_FILE } from '../src/core/autopilot-service/extraction-plan.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { BudgetExhausted } from '../src/core/budget/budget-tracker.ts';
import { configureGateway, resetGateway, __setChatTransportForTests } from '../src/core/ai/gateway.ts';
import { factsExtractionPayload } from '../src/core/facts/extract.ts';
import { digest, sha256 } from '../src/core/persistence/digest.ts';
import { createRuntimeCredentials } from '../src/core/autopilot-service/runtime-credentials.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { dispatchToolCall } from '../src/mcp/dispatch.ts';
import type { AuthInfo } from '../src/core/ops/contract.ts';
import { withPrivateExtractionRead } from '../src/core/autopilot-service/private-input-context.ts';
import { TAKES_FENCE_BEGIN, TAKES_FENCE_END } from '../src/core/takes-fence.ts';

let engine: BrainEngine;
let oauth: GBrainOAuthProvider;
let approval: ExtractionApproval;
let bearer: string;
let clientSecret: string;
let service: ExtractionProducer;
let calls: number;
let directory: string;
let open: boolean;
let seen: ExtractionSnapshot | undefined;
const request = () => ({ requestId: randomUUID(), task: 'discover-facts', slug: 'input/visible' });
const facts: ExtractionProvider = async snap => {
  calls++; seen = structuredClone(snap);
  return { ok: true, completion: 'provider', facts: [{ fact: 'A synthetic durable claim', kind: 'fact',
    confidence: 0.63, notability: 'high', entity_slug: null, source: snap.recipe.provenance,
    source_session: null, embedding: new Float32Array([0.25, 0.5]), claim_value: 42,
    claim_metric: 'team_size', claim_unit: 'people', claim_period: null }] };
};
const make = (provider = facts, supplied = approval) => createExtractionProducer(engine, { enabled: true, approvals: [supplied], provider });

beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), 'autopilot-extraction-'));
  const config = { engine: 'pglite' as const, database_path: join(directory, 'db') };
  engine = await createOperatorEngine(config); await engine.connect(config); open = true;
  await engine.initSchema(); await engine.setConfig('sync.write_through', 'false');
  await engine.putPage('input/visible', { type: 'note', title: 'Synthetic input', compiled_truth: 'Original permitted prompt.' }, { sourceId: 'default' });
  await engine.putPage('input/private', { type: 'note', title: 'Private input', compiled_truth: 'PRIVATE_PAGE_CANARY', frontmatter: { visibility: 'private' } }, { sourceId: 'default' });
  oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const client = await oauth.registerClientManual('synthetic-extraction', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  clientSecret = client.clientSecret!;
  bearer = (await oauth.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'], task: 'discover-facts', inputPrefixes: ['input/'],
    recipe: { version: 1, model: 'test:fixed-model', maxFacts: 10, maxTokens: 4000, promptAppendix: 'Fixed original rubric.', junkFilter: true,
      notability: ['high', 'medium'], visibility: 'private', provenance: 'autopilot:synthetic' } };
  calls = 0; seen = undefined; service = make();
}, 60000);
afterEach(async () => {
  __setChatTransportForTests(null);
  resetGateway();
  if (open) { await disposePersistenceConsumer(engine); await engine.disconnect(); }
  await rm(directory, { recursive: true, force: true });
}, 60000);

test('default off, current native read grant, input prefix and private visibility fail before snapshot/provider', async () => {
  const off = createExtractionProducer(engine, { approvals: [approval], provider: facts });
  await expect(off.start(bearer, request())).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(off.discover(bearer, {} as never)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.renew('invalid-native-credential', {} as never)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.start('invalid-native-credential', request())).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.start(bearer, { ...request(), slug: 'outside/page' })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.start(bearer, { ...request(), slug: 'input/private' })).rejects.toMatchObject({ code: 'permission_denied' });
  await oauth.rescopeClient(approval.clientId, { allowedOperations: ['put_page'] });
  await expect(service.start(bearer, request())).rejects.toMatchObject({ code: 'permission_denied' });
  expect(calls).toBe(0); expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments')).toHaveLength(0);
});

test('explicit whole-source extraction supports flat slugs without changing the original replay', async () => {
  await engine.putPage('email-synthetic-flat', { type: 'note', title: 'Flat input', compiled_truth: 'Flat permitted prompt.' }, { sourceId: 'default' });
  const s = make(facts, { ...approval, inputPrefixes: null });
  const input = { ...request(), slug: 'email-synthetic-flat' };
  const started = await s.start(bearer, input);
  expect((await s.start(bearer, input)).snapshotDigest).toBe(started.snapshotDigest);
  const lease = (await s.claim(bearer))!.lease!;
  expect(await s.discover(bearer, lease)).toMatchObject({ state: 'waiting-children', factCount: 1 });
  expect(seen?.slug).toBe(input.slug); expect(seen?.sourceId).toBe('default');
  expect(seen?.prompt).toBe('Flat permitted prompt.'); expect(calls).toBe(1);
  expect((await s.status(bearer, input.requestId))?.snapshotDigest).toBe(started.snapshotDigest);
});

test('whole-source input selection does not authorize private, foreign-source or denied-operation reads', async () => {
  const s = make(facts, { ...approval, inputPrefixes: null });
  await expect(s.start(bearer, { ...request(), slug: 'input/private' })).rejects.toMatchObject({ code: 'permission_denied' });
  const foreign = make(facts, { ...approval, sourceId: 'other', inputPrefixes: null });
  await expect(foreign.start(bearer, request())).rejects.toMatchObject({ code: 'permission_denied' });
  await oauth.rescopeClient(approval.clientId, { allowedOperations: ['put_page'] });
  await expect(s.start(bearer, request())).rejects.toMatchObject({ code: 'permission_denied' });
  expect(calls).toBe(0); expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments')).toHaveLength(0);
});

test('whole-source selection must be explicit null, not an absent, malformed or empty prefix list', () => {
  for (const inputPrefixes of [undefined, [], '', {}, ['flat-slug']]) {
    expect(() => make(facts, { ...approval, inputPrefixes } as never))
      .toThrow(expect.objectContaining({ code: 'invalid_params' }));
  }
});

test('runtime credential preparation is native and single-flight; current does not mint', async () => {
  const tokens = createRuntimeCredentials(engine, [{ clientId: approval.clientId, clientSecret }]);
  await expect(tokens.prepare('foreign-client')).rejects.toMatchObject({ code: 'autopilot_credential_unavailable' });
  expect(() => tokens.current(approval.clientId)).toThrow(expect.objectContaining({ code: 'autopilot_credential_unavailable' }));
  const count = (await engine.executeRaw('SELECT token_hash FROM oauth_tokens')).length;
  await Promise.all([tokens.prepare(approval.clientId), tokens.prepare(approval.clientId)]);
  const issued = tokens.current(approval.clientId);
  expect((await oauth.verifyAccessToken(issued)).clientId).toBe(approval.clientId);
  expect((await engine.executeRaw('SELECT token_hash FROM oauth_tokens')).length).toBe(count + 1);
  await tokens.prepare(approval.clientId);
  expect(tokens.current(approval.clientId)).toBe(issued);
  expect((await engine.executeRaw('SELECT token_hash FROM oauth_tokens')).length).toBe(count + 1);
});

test('runtime credential verification failure does not mint around a revoked live token', async () => {
  const tokens = createRuntimeCredentials(engine, [{ clientId: approval.clientId, clientSecret }]);
  await tokens.prepare(approval.clientId);
  await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=$1', [approval.clientId]);
  await expect(tokens.prepare(approval.clientId)).rejects.toMatchObject({ code: 'autopilot_credential_unavailable' });
  expect(await engine.executeRaw('SELECT token_hash FROM oauth_tokens')).toHaveLength(0);
});

test('internal native input scope preserves authorized private bodies/fences without changing ordinary remote reads or operation grants', async () => {
  const body = `Public introduction.\n${TAKES_FENCE_BEGIN}\nPRIVATE_FENCE_CANARY\n${TAKES_FENCE_END}\n`;
  await engine.putPage('input/visible', { type: 'note', title: 'Fenced input', compiled_truth: body }, { sourceId: 'default' });
  const readEngine = deploymentRuntime(engine);
  const read = async (slug: string) => dispatchToolCall(readEngine, 'get_page', { slug, source_id: 'default', fuzzy: false }, {
    remote: true, transport: 'http', sourceId: 'default', config: { engine: engine.kind },
    auth: await oauth.verifyAccessToken(bearer) as unknown as AuthInfo,
    logger: { info() {}, warn() {}, error() {} },
  });
  const ordinary = await read('input/visible');
  expect(ordinary.isError).not.toBe(true); expect(JSON.stringify(ordinary)).not.toContain('PRIVATE_FENCE_CANARY');
  const internal = await withPrivateExtractionRead(readEngine, 'default', 'input/visible', () => read('input/visible'));
  expect(internal.isError).not.toBe(true); expect(JSON.stringify(internal)).toContain('PRIVATE_FENCE_CANARY');
  const privatePage = await withPrivateExtractionRead(readEngine, 'default', 'input/private', () => read('input/private'));
  expect(privatePage.isError).not.toBe(true); expect(JSON.stringify(privatePage)).toContain('PRIVATE_PAGE_CANARY');
  expect(JSON.stringify(await read('input/private'))).not.toContain('PRIVATE_PAGE_CANARY');
  expect(JSON.stringify(await read('input/visible'))).not.toContain('PRIVATE_FENCE_CANARY');
  await oauth.rescopeClient(approval.clientId, { allowedOperations: ['put_page'] });
  const refused = await withPrivateExtractionRead(readEngine, 'default', 'input/private', () => read('input/private'));
  expect(refused.isError).toBe(true); expect(JSON.stringify(refused)).not.toContain('PRIVATE_PAGE_CANARY');
});

test('status never prepares or runs provider; original-key replay retains snapshot and changed input conflicts', async () => {
  const input = request(); const first = await service.start(bearer, input);
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  const artifacts = await engine.executeRaw('SELECT * FROM minion_attachments');
  expect((await service.status(bearer, input.requestId))?.state).toBe('waiting');
  expect((await service.start(bearer, input)).snapshotDigest).toBe(first.snapshotDigest);
  await expect(service.start(bearer, { ...input, slug: 'input/private' })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
  expect(await engine.executeRaw('SELECT * FROM minion_attachments')).toEqual(artifacts);
  expect(calls).toBe(0);
});

test('exact request, lease and recipe fields reject unsupported data before preparation', async () => {
  const hostile = new Proxy(request(), { ownKeys() { throw new Error('Untrusted trap'); } });
  await expect(service.start(bearer, hostile)).rejects.toMatchObject({ code: 'invalid_params' });
  expect(() => make(facts, { ...approval, recipe: { ...approval.recipe, api_key: 'NOT_A_REAL_SECRET' } } as never))
    .toThrow(expect.objectContaining({ code: 'invalid_params' }));
  expect(() => createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: facts,
    privateReader: { read: async () => ({ compiled_truth: 'FORGED_PRIVATE_READER' }) } }))
    .toThrow(expect.objectContaining({ code: 'invalid_params' }));
  await service.start(bearer, request()); const lease = (await service.claim(bearer))!.lease!;
  for (const malformed of [{ ...lease, extra: 'field' }, { ...lease, generation: '01' },
    new Proxy(lease, { getOwnPropertyDescriptor() { throw new Error('Untrusted trap'); } })]) {
    await expect(service.discover(bearer, malformed)).rejects.toMatchObject({ code: 'invalid_params' });
  }
  expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PLAN_FILE])).toHaveLength(0);
});

test('concurrent identical starts share the first immutable snapshot without replacement or conflict', async () => {
  const input = request(); const original = engine.readPageSnapshot;
  let reads = 0; let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  engine.readPageSnapshot = async function(...args) {
    const snapshot = await original.apply(this, args);
    if (this === engine && ++reads <= 2) { if (reads === 2) release(); await gate; }
    return snapshot;
  };
  try {
    const [first, second] = await Promise.all([service.start(bearer, input), service.start(bearer, input)]);
    expect(second).toEqual(first);
    expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(1);
    expect(await engine.executeRaw('SELECT id FROM minion_attachments')).toHaveLength(1);
    expect(calls).toBe(0);
  } finally { release(); engine.readPageSnapshot = original; }
});

test('one provider per claim; expired ambiguous claim can rerun but stale provider cannot freeze', async () => {
  let runs = 0; let entered!: () => void; let release!: () => void;
  const started = new Promise<void>(resolve => { entered = resolve; });
  const gate = new Promise<void>(resolve => { release = resolve; });
  const s = make(async snap => { if (++runs === 1) { entered(); await gate; } return facts(snap); });
  const job = await s.start(bearer, request()); const old = (await s.claim(bearer))!.lease!;
  const pending = s.discover(bearer, old);
  try {
    await started;
    expect(await s.discover(bearer, old)).toMatchObject({ state: 'active', snapshotDigest: job.snapshotDigest });
    expect(runs).toBe(1);
    await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()-interval '1 second' WHERE id=$1", [job.id]);
    const next = (await s.claim(bearer))!.lease!;
    expect(next.generation).toBe('2'); release();
    await expect(pending).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PLAN_FILE])).toHaveLength(0);
    expect(await s.discover(bearer, next)).toMatchObject({ state: 'waiting-children', snapshotDigest: job.snapshotDigest });
    expect(runs).toBe(2);
  } finally { release(); await pending.catch(() => {}); }
});

test('fact plan freezes once with semantic fields and stable child reservations, never publishes', async () => {
  const input = request(); await service.start(bearer, input);
  const lease = (await service.claim(bearer))!.lease!;
  const ready = await service.discover(bearer, lease);
  expect(ready).toMatchObject({ state: 'waiting-children', disposition: 'facts-prepared', factCount: 1 });
  expect(ready.reservations).toHaveLength(1); expect(calls).toBe(1);
  expect(seen?.prompt).toBe('Original permitted prompt.');
  expect(seen?.recipe).toEqual(approval.recipe);
  const [stored] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE filename=$1', [PLAN_FILE]);
  const plan = JSON.parse(Buffer.from(stored.content).toString());
  expect(plan.outcome.facts[0]).toMatchObject({ confidence: 0.63, notability: 'high', embedding: [0.25, 0.5], claim_value: 42, visibility: 'private', source_session: null });
  const recreated = make(async () => { throw new Error('Frozen discovery must not rerun'); });
  expect(await recreated.discover(bearer, lease)).toEqual(ready);
  expect((await recreated.status(bearer, input.requestId))?.reservations).toEqual(ready.reservations);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT status FROM minion_jobs WHERE queue=$1', [EXTRACTION_CHILD_QUEUE])).toEqual([{ status: 'paused' }]);
});

test.each(['provider', 'skipped'] as const)('validated %s zero-fact disposition is source-bound and distinct', async completion => {
  const s = make(async () => { calls++; return completion === 'provider'
    ? { ok: true, completion: 'provider', facts: [] }
    : { ok: true, completion: 'skipped', skipReason: 'dream_generated', facts: [] }; });
  await s.start(bearer, request()); const lease = (await s.claim(bearer))!.lease!;
  const result = await s.discover(bearer, lease);
  expect(result).toMatchObject({ state: 'completed', disposition: completion === 'provider' ? 'provider-empty' : 'skipped', factCount: 0, reservations: [] });
  expect(calls).toBe(1); expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test.each(['provider_error', 'budget', 'malformed'] as const)('classified %s cannot become empty success and never retains raw Error', async mode => {
  const privateMessage = 'PROVIDER_SECRET_BODY_CANARY';
  const s = make(async () => {
    if (mode === 'budget') throw new BudgetExhausted(privateMessage, { reason: 'cost', spent: 2, cap: 1 });
    if (mode === 'malformed') return { ok: true, facts: [] } as never;
    return { ok: false, reason: 'provider_error', error: new Error(privateMessage), model: privateMessage };
  });
  await s.start(bearer, request()); const lease = (await s.claim(bearer))!.lease!;
  expect(await s.discover(bearer, lease)).toMatchObject({ state: 'failed', disposition: 'provider-failure', reservations: [] });
  const [artifact] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE filename=$1', [PLAN_FILE]);
  const text = Buffer.from(artifact.content).toString();
  expect(text).not.toContain(privateMessage); expect(JSON.parse(text).outcome.reason).toBe(mode === 'budget' ? 'budget_exhausted' : mode === 'malformed' ? 'malformed_output' : 'provider_error');
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('later source edit retains a terminal original-CAS refusal without zero-fact acknowledgment or provider replay', async () => {
  const s = make(async () => {
    calls++;
    const snapshot = await engine.readPageSnapshot('input/visible', { sourceId: 'default' });
    await engine.putPage('input/visible', { ...snapshot!.page, compiled_truth: 'Later native edit.' }, { sourceId: 'default', expectedRevision: snapshot!.revision });
    return { ok: true, completion: 'provider', facts: [] };
  });
  const input = request(); const job = await s.start(bearer, input); const lease = (await s.claim(bearer))!.lease!;
  const original = await engine.executeRaw('SELECT * FROM minion_attachments WHERE filename=$1', [SNAPSHOT_FILE]);
  const refused = await s.discover(bearer, lease);
  expect(refused).toMatchObject({ state: 'failed', disposition: 'discovery-refused', failureReason: 'source_changed', snapshotDigest: job.snapshotDigest });
  expect(await s.discover(bearer, lease)).toEqual(refused);
  expect(await make().status(bearer, input.requestId)).toEqual(refused);
  expect(await s.claim(bearer)).toBeNull(); expect(calls).toBe(1);
  expect(await engine.executeRaw('SELECT * FROM minion_attachments WHERE filename=$1', [SNAPSHOT_FILE])).toEqual(original);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE queue=$1', [EXTRACTION_CHILD_QUEUE])).toHaveLength(0);
});

test('source edit before discovery is terminal without provider execution or snapshot refresh', async () => {
  const input = request(); const job = await service.start(bearer, input); const lease = (await service.claim(bearer))!.lease!;
  const current = await engine.readPageSnapshot(input.slug, { sourceId: 'default' });
  await engine.putPage(input.slug, { ...current!.page, compiled_truth: 'Changed before discovery.' }, { sourceId: 'default', expectedRevision: current!.revision });
  const refused = await service.discover(bearer, lease);
  expect(refused).toMatchObject({ state: 'failed', failureReason: 'source_changed', snapshotDigest: job.snapshotDigest });
  expect(await service.discover(bearer, lease)).toEqual(refused);
  expect(await service.claim(bearer)).toBeNull(); expect(calls).toBe(0);
});

test('oversized provider plan retains a bounded terminal refusal once with no provider repeat or canonical effects', async () => {
  const large = make(async snap => {
    const outcome = await facts(snap);
    if (!outcome.ok || outcome.completion !== 'provider') throw new Error('Expected synthetic facts');
    return { ...outcome, facts: Array.from({ length: snap.recipe.maxFacts }, () => ({ ...outcome.facts[0],
      fact: '\u6e2c'.repeat(16000), context: '\u6e2c'.repeat(65536), embedding: new Float32Array(8192).fill(0.123456789) })) };
  }, { ...approval, recipe: { ...approval.recipe, maxFacts: 25 } });
  const input = request(); const job = await large.start(bearer, input); const lease = (await large.claim(bearer))!.lease!;
  const before = await engine.readPageSnapshot(input.slug, { sourceId: 'default' });
  const refused = await large.discover(bearer, lease);
  expect(refused).toMatchObject({ state: 'failed', disposition: 'discovery-refused', failureReason: 'artifact_capacity', snapshotDigest: job.snapshotDigest });
  expect(await large.discover(bearer, lease)).toEqual(refused);
  expect(await large.claim(bearer)).toBeNull(); expect(calls).toBe(1);
  const [artifact] = await engine.executeRaw<{ content: Uint8Array; size_bytes: number }>('SELECT content,size_bytes FROM minion_attachments WHERE filename=$1', [PLAN_FILE]);
  expect(Number(artifact.size_bytes)).toBeLessThan(1024);
  expect(JSON.parse(Buffer.from(artifact.content).toString()).outcome).toEqual({ ok: false, reason: 'artifact_capacity' });
  expect((await engine.readPageSnapshot(input.slug, { sourceId: 'default' }))!.revision).toBe(before!.revision);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE queue=$1', [EXTRACTION_CHILD_QUEUE])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('native token revocation during provider work blocks plan freeze and children', async () => {
  const client = await oauth.clientsStore.getClient(approval.clientId);
  const s = make(async snap => { await oauth.revokeToken(client!, { token: bearer }); return facts(snap); });
  await s.start(bearer, request()); const lease = (await s.claim(bearer))!.lease!;
  await expect(s.discover(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PLAN_FILE])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE queue=$1', [EXTRACTION_CHILD_QUEUE])).toHaveLength(0);
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE queue=$1', ['autopilot-extraction-v1']))[0].status).toBe('active');
});

test('transient freeze transaction failure stays ambiguous and is never recorded as terminal refusal or success', async () => {
  const transaction = engine.transaction.bind(engine); let unavailable = false;
  engine.transaction = async fn => {
    if (unavailable) { unavailable = false; throw new Error('SYNTHETIC_DATABASE_TRANSIENT'); }
    return transaction(fn);
  };
  try {
    const s = make(async snap => { const outcome = await facts(snap); unavailable = true; return outcome; });
    const input = request(); await s.start(bearer, input); const lease = (await s.claim(bearer))!.lease!;
    await expect(s.discover(bearer, lease)).rejects.toThrow('SYNTHETIC_DATABASE_TRANSIENT');
    expect(await s.status(bearer, input.requestId)).toMatchObject({ state: 'active' });
    expect(await s.discover(bearer, lease)).toMatchObject({ state: 'active' });
    expect(calls).toBe(1);
    expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PLAN_FILE])).toHaveLength(0);
    expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  } finally { engine.transaction = transaction; }
});

test('native default provider refuses changed original request/routing before any provider execution', async () => {
  let gatewayCalls = 0;
  __setChatTransportForTests(async () => { gatewayCalls++; return { text: '{"facts":[]}', blocks: [], stopReason: 'end',
    usage: { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0 }, model: 'test:answer', providerId: 'test' }; });
  const native = createExtractionProducer(engine, { enabled: true, approvals: [approval] });
  await native.start(bearer, request()); const lease = (await native.claim(bearer))!.lease!;
  configureGateway({ embedding_model: 'test:changed-embedding', embedding_dimensions: 3, env: {} });
  expect(await native.discover(bearer, lease)).toMatchObject({ state: 'failed', disposition: 'provider-failure', failureReason: 'recipe_changed' });
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  expect(calls).toBe(0); expect(gatewayCalls).toBe(0);
});

test('native default parser/provider path freezes the shared request and actual responder identity under OAuth', async () => {
  configureGateway({ embedding_model: 'openai:text-embedding-3-small', embedding_dimensions: 1536, env: {} });
  let gatewayCalls = 0;
  __setChatTransportForTests(async () => { gatewayCalls++; return {
    text: JSON.stringify({ facts: [{ fact: 'A native parsed synthetic claim', kind: 'fact', confidence: 0.31, notability: 'high', entity: null }] }),
    blocks: [], stopReason: 'end', usage: { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0 },
    model: 'test:answered', responseModel: 'test:response-revision', providerId: 'test' }; });
  const native = createExtractionProducer(engine, { enabled: true, approvals: [approval] });
  await native.start(bearer, request()); const lease = (await native.claim(bearer))!.lease!;
  expect(await native.discover(bearer, lease)).toMatchObject({ state: 'waiting-children', factCount: 1, disposition: 'facts-prepared' });
  const [stored] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE filename=$1', [PLAN_FILE]);
  const plan = JSON.parse(Buffer.from(stored.content).toString());
  expect(plan.outcome.facts[0]).toMatchObject({ confidence: 0.31, notability: 'high', visibility: 'private', source_session: null });
  expect(plan.outcome.responses).toMatchObject([{ requestedModel: approval.recipe.model, modelFingerprint: sha256('test:answered'),
    responseModelFingerprint: sha256('test:response-revision'), providerIdFingerprint: sha256('test'), stopReason: 'end' }]);
  expect(gatewayCalls).toBe(1); expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

for (const retry of [false, true]) test.each(['budget_exhausted', 'deadline'] as const)(`native default retains %s taxonomy at ${retry ? 'JSON retry' : 'first chat'} catch`, async kind => {
  let gatewayCalls = 0;
  __setChatTransportForTests(async () => {
    gatewayCalls++;
    if (retry && gatewayCalls === 1) return { text: 'invalid', blocks: [], stopReason: 'end',
      usage: { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0 }, model: 'test:answer', providerId: 'test' };
    if (kind === 'budget_exhausted') throw new BudgetExhausted('PRIVATE_NATIVE_FAILURE_CANARY', { reason: 'cost', spent: 2, cap: 1 });
    const failure = new Error('PRIVATE_NATIVE_FAILURE_CANARY'); failure.name = 'TimeoutError'; throw failure;
  });
  const native = createExtractionProducer(engine, { enabled: true, approvals: [approval] });
  await native.start(bearer, request()); const lease = (await native.claim(bearer))!.lease!;
  expect(await native.discover(bearer, lease)).toMatchObject({ state: 'failed', disposition: 'provider-failure', failureReason: kind });
  const [artifact] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE filename=$1', [PLAN_FILE]);
  expect(Buffer.from(artifact.content).toString()).not.toContain('PRIVATE_NATIVE_FAILURE_CANARY');
  expect(gatewayCalls).toBe(retry ? 2 : 1);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test.each([
  { label: 'number', embedding: 5 }, { label: 'boolean', embedding: true }, { label: 'object', embedding: {} },
  { label: 'empty-array', embedding: [] }, { label: 'array-like', embedding: { length: 1, 0: 0.25 } },
  { label: 'empty-float32', embedding: new Float32Array(0) },
])('malformed embedding $label cannot become an empty vector in a durable plan', async ({ embedding }) => {
  const malformed = make(async snap => {
    const outcome = await facts(snap);
    if (!outcome.ok || outcome.completion !== 'provider') throw new Error('Expected synthetic facts');
    return { ...outcome, facts: [{ ...outcome.facts[0], embedding }] } as never;
  });
  await malformed.start(bearer, request()); const lease = (await malformed.claim(bearer))!.lease!;
  expect(await malformed.discover(bearer, lease)).toMatchObject({ state: 'failed', failureReason: 'malformed_output', reservations: [] });
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
});

test.each(['native-to-injected', 'injected-to-native'] as const)('provider mode %s cannot be adopted by a new producer before freeze', async mode => {
  const native = createExtractionProducer(engine, { enabled: true, approvals: [approval] });
  const origin = mode === 'native-to-injected' ? native : service;
  const replacement = mode === 'native-to-injected' ? service : native;
  await origin.start(bearer, request()); const lease = (await replacement.claim(bearer))!.lease!;
  expect(await replacement.discover(bearer, lease)).toMatchObject({ state: 'failed', failureReason: 'recipe_changed', reservations: [] });
  expect(calls).toBe(0); expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('durable response metadata retains only approved model and bounded fingerprint fields from an injected provider', async () => {
  const injected = make(async snap => {
    const outcome = await facts(snap);
    if (!outcome.ok || outcome.completion !== 'provider' || snap.providerRequest.disposition !== 'provider') throw new Error('Expected provider request');
    return { ...outcome, responses: [{ requestedModel: snap.recipe.model, modelFingerprint: sha256('private.example/model'),
      responseModelFingerprint: null, providerIdFingerprint: null, model: 'https://private.example.test/model',
      responseModel: 'Bearer NOT_A_REAL_SECRET', providerId: 'https://private.example.test/provider', stopReason: 'end' as const, maxTokens: snap.providerRequest.maxTokens,
      requestFingerprint: digest(factsExtractionPayload(snap.providerRequest)) }] };
  });
  await injected.start(bearer, request()); const lease = (await injected.claim(bearer))!.lease!;
  expect(await injected.discover(bearer, lease)).toMatchObject({ state: 'waiting-children', factCount: 1 });
  const [artifact] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE filename=$1', [PLAN_FILE]);
  const encoded = Buffer.from(artifact.content).toString();
  expect(encoded).not.toContain('private.example'); expect(encoded).not.toContain('NOT_A_REAL_SECRET');
  expect(JSON.parse(encoded).outcome.responses[0]).toEqual({ requestedModel: approval.recipe.model,
    modelFingerprint: sha256('private.example/model'), responseModelFingerprint: null, providerIdFingerprint: null,
    stopReason: 'end', maxTokens: seen!.providerRequest.disposition === 'provider' ? seen!.providerRequest.maxTokens : 0,
    requestFingerprint: seen!.providerRequest.disposition === 'provider' ? digest(factsExtractionPayload(seen!.providerRequest)) : '' });
});

test.each([{ responses: {} }, { responses: 'not-an-array' }, { responses: 7 }])('non-array provider responses $responses is malformed output', async ({ responses }) => {
  const malformed = make(async snap => ({ ...await facts(snap), responses }) as never);
  await malformed.start(bearer, request()); const lease = (await malformed.claim(bearer))!.lease!;
  expect(await malformed.discover(bearer, lease)).toMatchObject({ state: 'failed', failureReason: 'malformed_output', reservations: [] });
});

test('status accepts native read-only identity without get_page and does not mutate retained rows or artifacts', async () => {
  const input = request(); const started = await service.start(bearer, input);
  await oauth.rescopeClient(approval.clientId, { scopes: ['read'], allowedOperations: ['put_page'] });
  const reader = (await oauth.exchangeClientCredentials(approval.clientId, clientSecret, 'read')).access_token;
  const rows = await engine.executeRaw('SELECT * FROM minion_jobs');
  const artifacts = await engine.executeRaw('SELECT * FROM minion_attachments');
  expect(await service.status(reader, input.requestId)).toEqual(started);
  await expect(service.claim(reader)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(rows);
  expect(await engine.executeRaw('SELECT * FROM minion_attachments')).toEqual(artifacts);
});

test('read visibility follows native source grants and protected input prefixes, not the write-prefix fence', async () => {
  await oauth.rescopeClient(approval.clientId, { boundSlugPrefixes: ['elsewhere/'] });
  const s = make(async snap => {
    await oauth.rescopeClient(approval.clientId, { boundSlugPrefixes: ['narrower/'] });
    return facts(snap);
  });
  await s.start(bearer, request()); const lease = (await s.claim(bearer))!.lease!;
  expect(await s.discover(bearer, lease)).toMatchObject({ state: 'waiting-children', factCount: 1 });
  expect(seen?.slug).toBe('input/visible'); expect(calls).toBe(1);
});

test.each(['expired', 'revoked', 'foreign', 'archived', 'incarnation'] as const)('status refuses current %s authority without mutations', async mode => {
  const input = request(); await service.start(bearer, input);
  let reader = bearer;
  if (mode === 'expired') await engine.executeRaw("UPDATE oauth_tokens SET expires_at=0 WHERE client_id=$1 AND token_type='access'", [approval.clientId]);
  if (mode === 'revoked') await oauth.revokeToken((await oauth.clientsStore.getClient(approval.clientId))!, { token: bearer });
  if (mode === 'foreign') {
    const foreign = await oauth.registerClientManual('foreign-reader', ['client_credentials'], 'read', [], 'default', ['default'], 'client_secret_post');
    reader = (await oauth.exchangeClientCredentials(foreign.clientId, foreign.clientSecret!, 'read')).access_token;
  }
  if (mode === 'archived') await engine.executeRaw("UPDATE sources SET archived=true WHERE id='default'");
  if (mode === 'incarnation') await engine.transaction(async tx => {
    // Synthetic replacement must first remove native FK dependents; the old
    // extraction job/artifact remains intact and still names the original UUID.
    await tx.executeRaw("DELETE FROM page_write_guards WHERE source_incarnation=(SELECT incarnation FROM sources WHERE id='default')");
    await tx.executeRaw("DELETE FROM page_projection_jobs WHERE source_incarnation=(SELECT incarnation FROM sources WHERE id='default')");
    await tx.executeRaw("UPDATE sources SET incarnation=$1::uuid WHERE id='default'", [randomUUID()]);
  });
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  await expect(service.status(reader, input.requestId)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

test('large Unicode input reports encoded snapshot capacity explicitly and rolls back preparation without source loss', async () => {
  const before = await engine.readPageSnapshot('input/visible', { sourceId: 'default' });
  const content = '\u6e2c'.repeat(900000);
  expect(content.charCodeAt(0)).toBe(0x6e2c); expect(Buffer.byteLength(content)).toBe(2700000);
  await engine.putPage('input/visible', { ...before!.page, compiled_truth: content }, { sourceId: 'default', expectedRevision: before!.revision });
  const original = await engine.readPageSnapshot('input/visible', { sourceId: 'default' });
  const input = request();
  await expect(service.start(bearer, input)).rejects.toMatchObject({ code: 'request_too_large' });
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments')).toHaveLength(0);
  const retained = await engine.readPageSnapshot('input/visible', { sourceId: 'default' });
  expect(retained?.revision).toBe(original?.revision); expect(sha256(retained!.page.compiled_truth)).toBe(sha256(content));
  expect(await service.status(bearer, input.requestId)).toBeNull(); expect(calls).toBe(0);
});

test('current native null client scope after provider work refuses freeze with a typed permission error', async () => {
  const changed = make(async snap => { await engine.executeRaw('UPDATE oauth_clients SET scope=NULL WHERE client_id=$1', [approval.clientId]); return facts(snap); });
  await changed.start(bearer, request()); const lease = (await changed.claim(bearer))!.lease!;
  await expect(changed.discover(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PLAN_FILE])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test.each(['snapshot', 'plan', 'child', 'ordinal'] as const)('missing or damaged %s latches integrity without provider rerun or publication', async what => {
  const input = request(); const job = await service.start(bearer, input); const lease = (await service.claim(bearer))!.lease!;
  if (what !== 'snapshot') await service.discover(bearer, lease);
  if (what === 'child' || what === 'ordinal') await engine.executeRaw('UPDATE minion_jobs SET submission_authority=jsonb_set(submission_authority,$2::text[],$3::text::jsonb) WHERE queue=$1',
    [EXTRACTION_CHILD_QUEUE, [what === 'child' ? 'factDigest' : 'ordinal'], JSON.stringify('changed')]);
  else await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [job.id, what === 'plan' ? PLAN_FILE : SNAPSHOT_FILE]);
  const priorCalls = calls;
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect((await engine.executeRaw<{ result: { integrityFailure: boolean }; status: string }>('SELECT status,result FROM minion_jobs WHERE id=$1', [job.id]))[0])
    .toMatchObject({ status: 'failed', result: { integrityFailure: true } });
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(calls).toBe(priorCalls); expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('empty-plan integrity latch retains original plan and claim references without adopting them as completion', async () => {
  const empty = make(async () => ({ ok: true, completion: 'provider', facts: [] }));
  const job = await empty.start(bearer, request()); const lease = (await empty.claim(bearer))!.lease!;
  await empty.discover(bearer, lease);
  const [before] = await engine.executeRaw<{ result: Record<string, unknown> }>('SELECT result FROM minion_jobs WHERE id=$1', [job.id]);
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [job.id, PLAN_FILE]);
  await expect(empty.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect((await engine.executeRaw<{ result: Record<string, unknown> }>('SELECT result FROM minion_jobs WHERE id=$1', [job.id]))[0].result)
    .toEqual({ ...before.result, integrityFailure: true });
  expect(await empty.status(bearer, job.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('malformed latch metadata is dropped; validated references remain and never bypass refusal', async () => {
  const job = await service.start(bearer, request()); const lease = (await service.claim(bearer))!.lease!;
  const goodHash = 'a'.repeat(64);
  await engine.executeRaw('UPDATE minion_jobs SET result=$2::text::jsonb WHERE id=$1', [job.id,
    JSON.stringify({ planDigest: ['not-a-hash'], claimDigest: goodHash, providerClaim: { nested: 'not-a-hash' }, privateBody: 'DO_NOT_RETAIN' })]);
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect((await engine.executeRaw<{ result: Record<string, unknown> }>('SELECT result FROM minion_jobs WHERE id=$1', [job.id]))[0].result)
    .toEqual({ claimDigest: goodHash, integrityFailure: true });
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('latched status is authenticated and read-only even when the original snapshot is missing', async () => {
  const input = request(); const job = await service.start(bearer, input); const lease = (await service.claim(bearer))!.lease!;
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [job.id, SNAPSHOT_FILE]);
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  await oauth.rescopeClient(approval.clientId, { scopes: ['read'], allowedOperations: ['put_page'] });
  const reader = (await oauth.exchangeClientCredentials(approval.clientId, clientSecret, 'read')).access_token;
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  const attachments = await engine.executeRaw('SELECT * FROM minion_attachments');
  expect(await service.status(reader, input.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
  expect(await engine.executeRaw('SELECT * FROM minion_attachments')).toEqual(attachments);
  const client = await oauth.clientsStore.getClient(approval.clientId); await oauth.revokeToken(client!, { token: bearer });
  await expect(service.status(bearer, input.requestId)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(calls).toBe(0);
});

test('generic attachment reads fence parent/child queues and reserved names while preserving ordinary attachments', async () => {
  const parent = await service.start(bearer, request()); const lease = (await service.claim(bearer))!.lease!; await service.discover(bearer, lease);
  const [child] = await engine.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE queue=$1', [EXTRACTION_CHILD_QUEUE]);
  const queue = new MinionQueue(engine);
  for (const id of [parent.id, child.id]) {
    await expect(queue.listAttachments(id)).rejects.toMatchObject({ code: 'permission_denied' });
    await expect(queue.getAttachment(id, 'ordinary.json')).rejects.toMatchObject({ code: 'permission_denied' });
  }
  const ordinary = await queue.add('noop', {});
  await queue.addAttachment(ordinary.id, { filename: 'normal.txt', content_type: 'text/plain', content_base64: Buffer.from('synthetic ordinary bytes').toString('base64') });
  await engine.executeRaw(`INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
    VALUES($1,$2,'application/json',$3,2,$4)`, [ordinary.id, SNAPSHOT_FILE, Buffer.from('{}'), 'a'.repeat(64)]);
  expect((await queue.listAttachments(ordinary.id)).map(a => a.filename)).toEqual(['normal.txt']);
  await expect(queue.getAttachment(ordinary.id, SNAPSHOT_FILE)).rejects.toMatchObject({ code: 'permission_denied' });
  expect((await queue.getAttachment(ordinary.id, 'normal.txt'))?.bytes.toString()).toBe('synthetic ordinary bytes');
  await expect(queue.addAttachment(ordinary.id, { filename: {}, content_type: 'text/plain', content_base64: 'eA==' } as never))
    .rejects.toMatchObject({ code: 'invalid_params' });
});

test('caller renewal remains live concurrently with a slow provider beyond the original lease deadline', async () => {
  let enter!: () => void; let release!: () => void;
  const entered = new Promise<void>(resolve => { enter = resolve; });
  const gate = new Promise<void>(resolve => { release = resolve; });
  const slow = createExtractionProducer(engine, { enabled: true, approvals: [approval], leaseMs: 4000,
    provider: async () => { enter(); await gate; return { ok: true, completion: 'provider', facts: [] }; } });
  const job = await slow.start(bearer, request()); const lease = (await slow.claim(bearer))!.lease!;
  const [original] = await engine.executeRaw<{ deadline: string }>('SELECT lock_until::text AS deadline FROM minion_jobs WHERE id=$1', [job.id]);
  const pending = slow.discover(bearer, lease);
  try {
    await entered;
    await Bun.sleep(2300); expect((await slow.renew(bearer, lease)).state).toBe('active');
    await Bun.sleep(2300); expect((await slow.renew(bearer, lease)).state).toBe('active');
    expect((await engine.executeRaw<{ elapsed: boolean }>('SELECT clock_timestamp()>$1::timestamptz AS elapsed', [original.deadline]))[0].elapsed).toBe(true);
    release(); expect(await pending).toMatchObject({ state: 'completed', disposition: 'provider-empty' });
  } finally { release(); await pending.catch(() => {}); }
});

test('legacy attachments and prune cannot replace or remove original snapshot, plan or child lineage', async () => {
  const job = await service.start(bearer, request()); const lease = (await service.claim(bearer))!.lease!; await service.discover(bearer, lease);
  const queue = new MinionQueue(engine);
  await expect(queue.addAttachment(job.id, { filename: SNAPSHOT_FILE, content_type: 'application/json', content_base64: Buffer.from('{}').toString('base64') }))
    .rejects.toMatchObject({ code: 'permission_denied' });
  await expect(queue.addAttachment(job.id, { filename: 'different.json', content_type: 'application/json', content_base64: Buffer.from('{}').toString('base64') }))
    .rejects.toMatchObject({ code: 'permission_denied' });
  await expect(queue.deleteAttachment(job.id, SNAPSHOT_FILE)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(queue.removeJob(job.id)).rejects.toMatchObject({ code: 'permission_denied' });
  await engine.executeRaw("UPDATE minion_jobs SET status='completed',updated_at='2000-01-01'");
  expect(await queue.prune({ dryRun: true })).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(2);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments')).toHaveLength(2);
});

test('fresh process reopens original OAuth disk state and frozen plan without provider rerun', async () => {
  const input = request(); await service.start(bearer, input); const lease = (await service.claim(bearer))!.lease!;
  const frozen = await service.discover(bearer, lease);
  await engine.disconnect(); open = false;
  const program = `
    import { createOperatorEngine } from './src/core/engine-factory.ts';
    import { createExtractionProducer } from './src/core/autopilot-service/extraction-producer.ts';
    const input=await Bun.stdin.json();
    const engine=await createOperatorEngine(input.config); await engine.connect(input.config);
    let calls=0;
    try {
      const service=createExtractionProducer(engine,{enabled:true,approvals:[input.approval],provider:async()=>{calls++;throw Error('No rerun');}});
      const status=await service.discover(input.bearer,input.lease);
      process.stdout.write(JSON.stringify({status,calls,pid:process.pid}));
    } finally { await engine.disconnect(); }
  `;
  const child = Bun.spawn([process.execPath, '-e', program], { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe', cwd: process.cwd() });
  child.stdin.write(JSON.stringify({ config: { engine: 'pglite', database_path: join(directory, 'db') }, approval, bearer, lease })); child.stdin.end();
  const [output, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  expect(code).toBe(0); expect(stderr).not.toContain(bearer);
  const result = JSON.parse(output);
  expect(result.pid).not.toBe(process.pid); expect(result.calls).toBe(0); expect(result.status).toEqual(frozen);
}, 60000);

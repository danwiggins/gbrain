/** Real isolated PGLite/native OAuth; no production endpoint, providers or daemon activation. */
import { afterEach, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { createEngine, createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { AutopilotControlService, ServiceApproval, RequiredPublication } from '../src/core/autopilot-service/contracts.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { intentDigest } from '../src/core/persistence/journal.ts';
import type { AuthInfo, OperationContext } from '../src/core/ops/contract.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { hashToken } from '../src/core/utils.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { assertNoUnreviewedJobs } from '../src/core/minions/submission-authority.ts';

let engine: BrainEngine;
let provider: GBrainOAuthProvider;
let service: AutopilotControlService;
let approval: ServiceApproval;
let bearer: string;
let incarnation: string;
let setupOrdinal = 0;

beforeEach(async () => {
  // Diagnose cold native/WASM startup without warming it or extending a budget.
  // Static phase labels and durations only; never print tokens or page input.
  const first = ++setupOrdinal === 1;
  const started = performance.now();
  const phase = (label: string) => {
    if (first) process.stderr.write(`AUTOPILOT_CONTROL_SETUP ${label} elapsed_ms=${Math.round(performance.now() - started)}\n`);
  };
  phase('create.before');
  engine = await createOperatorEngine({ engine: 'pglite' });
  phase('create.after');
  phase('connect.before');
  await engine.connect({ engine: 'pglite' });
  phase('connect.after');
  phase('schema.before');
  await engine.initSchema();
  phase('schema.after');
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine),
    transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const client = await provider.registerClientManual('synthetic-autopilot-service', ['client_credentials'],
    'read write', [], 'default', ['default'], 'client_secret_post');
  bearer = (await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'],
    tasks: [{ name: 'probe', requiresPublication: false, publicationOperations: [] },
      { name: 'publish', requiresPublication: true, publicationOperations: ['put_page'] }] };
  service = createAutopilotControlService(engine, { enabled: true, approvals: [approval] });
  [ { incarnation } ] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', ['default']);
  phase('ready');
}, 60_000);
afterEach(async () => {
  await disposePersistenceConsumer(engine);
  await engine.disconnect();
}, 60_000);

const probe = (requestId = randomUUID()) => ({ requestId, task: 'probe', input: { original: 'synthetic' }, publications: [] });
function publication(content = 'Original synthetic service publication') {
  const requestId = randomUUID();
  const callerIntent = { slug: 'service/page', content, source_id: 'default' };
  const expected: RequiredPublication = { requestId, operation: 'put_page', slug: callerIntent.slug,
    sourceIncarnation: incarnation, intentDigest: intentDigest({ operation: 'put_page', sourceId: 'default', slug: callerIntent.slug, callerIntent }) };
  return { expected, params: { ...callerIntent, request_id: requestId } };
}
async function publish(params: Record<string, unknown>, token = bearer) {
  const auth = await provider.verifyAccessToken(token) as unknown as AuthInfo;
  const ctx: OperationContext = { engine, config: { engine: 'pglite', embedding_disabled: true }, auth,
    sourceId: 'default', remote: true, dryRun: false, transport: 'http',
    logger: { info() {}, warn() {}, error() {} } };
  return submitPageMutation(ctx, { operation: 'put_page', params });
}

test('default off and invalid/unapproved credentials cannot schedule', async () => {
  const off = createAutopilotControlService(engine, { approvals: [approval] });
  await expect(off.schedule(bearer, probe())).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.schedule('not-a-native-token', probe())).rejects.toMatchObject({ code: 'permission_denied' });
  const unapproved = createAutopilotControlService(engine, { enabled: true, approvals: [] });
  await expect(unapproved.schedule(bearer, probe())).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
});

test('real schedule, original-key replay, lease, progress and completion survive service recreation', async () => {
  const input = probe();
  const first = await service.schedule(bearer, input);
  expect((await service.schedule(bearer, input)).id).toBe(first.id);
  await expect(service.schedule(bearer, { ...input, input: { original: 'changed' } })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  const recreated = createAutopilotControlService(engine, { enabled: true, approvals: [approval] });
  const claimed = await recreated.claim(bearer);
  expect(claimed?.id).toBe(first.id); expect(claimed?.lease?.generation).toBe('1');
  const lease = claimed!.lease!;
  expect((await recreated.renew(bearer, lease)).state).toBe('active');
  await recreated.progress(bearer, lease, { step: 1 });
  expect((await recreated.complete(bearer, lease)).state).toBe('completed');
  expect((await recreated.complete(bearer, lease)).state).toBe('completed');
  expect(await recreated.claim(bearer)).toBeNull();
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  expect((await recreated.status(bearer, input.requestId))?.state).toBe('completed');
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
  expect(Object.keys(recreated).sort()).toEqual(['claim', 'complete', 'fail', 'progress', 'renew', 'schedule', 'status']);
  expect((recreated as unknown as { executeRaw?: unknown }).executeRaw).toBeUndefined();
});

test('expired claim is fenced by generation and original task is reclaimed', async () => {
  await service.schedule(bearer, probe());
  const old = (await service.claim(bearer))!.lease!;
  await engine.executeRaw("UPDATE minion_jobs SET lock_until=now()-interval '1 second' WHERE id=$1", [old.jobId]);
  await expect(service.renew(bearer, old)).rejects.toMatchObject({ code: 'permission_denied' });
  const next = (await service.claim(bearer))!.lease!;
  expect(next.jobId).toBe(old.jobId); expect(next.generation).toBe('2'); expect(next.token).not.toBe(old.token);
  for (const action of [() => service.complete(bearer, old), () => service.fail(bearer, old, 'handler_failed'),
    () => service.progress(bearer, old, { stale: true })]) await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
  expect((await service.fail(bearer, next, 'handler_failed')).state).toBe('failed');
  expect((await service.fail(bearer, next, 'handler_failed')).state).toBe('failed');
});

test.each(['completed', 'failed'] as const)('terminal %s cannot be rebound by the same lease to a different intent', async state => {
  await service.schedule(bearer, probe());
  const lease = (await service.claim(bearer))!.lease!;
  if (state === 'completed') await service.complete(bearer, lease);
  else await service.fail(bearer, lease, 'handler_failed');
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  await expect(state === 'completed' ? service.fail(bearer, lease, 'handler_failed') : service.complete(bearer, lease))
    .rejects.toMatchObject({ code: 'idempotency_conflict' });
  if (state === 'failed') await expect(service.fail(bearer, lease, 'deadline')).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect((await (state === 'completed' ? service.complete(bearer, lease) : service.fail(bearer, lease, 'handler_failed'))).state).toBe(state);
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

test.each(['claim', 'renew', 'complete'] as const)('lease deadline uses live clock after transaction wait: %s', async action => {
  await service.schedule(bearer, probe());
  const lease = (await service.claim(bearer))!.lease!;
  await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()+interval '1.2 seconds' WHERE id=$1", [lease.jobId]);
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  const transaction = engine.transaction.bind(engine);
  let crossed = false;
  engine.transaction = async function<T>(fn: (tx: BrainEngine) => Promise<T>): Promise<T> {
    return transaction(async tx => {
      const [deadline] = await tx.executeRaw<{ remaining: number; transaction_live: boolean }>(
        'SELECT EXTRACT(EPOCH FROM(lock_until-clock_timestamp())) AS remaining,lock_until>now() AS transaction_live FROM minion_jobs WHERE id=$1', [lease.jobId]);
      expect(deadline.transaction_live).toBe(true);
      expect(Number(deadline.remaining)).toBeGreaterThan(0);
      // Real transaction has started while the lease is live. Waiting here
      // models a blocked grant/job lock; now() remains that old start time.
      await Bun.sleep(Math.ceil(Number(deadline.remaining) * 1000) + 50);
      crossed = true;
      return fn(tx);
    });
  };
  try {
    if (action === 'claim') {
      const next = await service.claim(bearer);
      expect(next?.lease?.generation).toBe('2'); expect(next?.lease?.token).not.toBe(lease.token);
    } else await expect(action === 'renew' ? service.renew(bearer, lease) : service.complete(bearer, lease))
      .rejects.toMatchObject({ code: 'permission_denied' });
  } finally { engine.transaction = transaction; }
  expect(crossed).toBe(true);
  if (action !== 'claim') expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

test('publication task cannot complete until exact own original native receipt commits', async () => {
  const p = publication();
  await service.schedule(bearer, { requestId: randomUUID(), task: 'publish', input: { original: p.params }, publications: [p.expected] });
  const lease = (await service.claim(bearer))!.lease!;
  await expect(service.complete(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
  const result = await publish(p.params);
  expect(result.state).toBe('committed');
  expect((await service.complete(bearer, lease)).state).toBe('completed');
  expect((await engine.getPage('service/page', { sourceId: 'default' }))!.compiled_truth).toContain('Original synthetic service publication');
});

test('same UUID with wrong original payload digest cannot satisfy task completion', async () => {
  const p = publication();
  await service.schedule(bearer, { requestId: randomUUID(), task: 'publish', input: { original: p.params },
    publications: [{ ...p.expected, intentDigest: '0'.repeat(64) }] });
  const lease = (await service.claim(bearer))!.lease!;
  expect((await publish(p.params)).state).toBe('committed');
  await expect(service.complete(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
});

test('a different native principal cannot satisfy the owning service original receipt', async () => {
  const p = publication();
  await service.schedule(bearer, { requestId: randomUUID(), task: 'publish', input: { original: p.params }, publications: [p.expected] });
  const lease = (await service.claim(bearer))!.lease!;
  const foreign = await provider.registerClientManual('synthetic-other-publisher', ['client_credentials'],
    'read write', [], 'default', ['default'], 'client_secret_post');
  const foreignToken = (await provider.exchangeClientCredentials(foreign.clientId, foreign.clientSecret!, 'read write')).access_token;
  expect((await publish(p.params, foreignToken)).state).toBe('committed');
  const rows = await engine.executeRaw<{ principal_id: string; digest: string }>(
    'SELECT principal_id,digest FROM persistence_requests WHERE request_id=$1::uuid', [p.expected.requestId]);
  expect(rows).toHaveLength(1); expect(rows[0].principal_id).toBe(foreign.clientId);
  expect(rows[0].digest).toBe(p.expected.intentDigest);
  await expect(service.complete(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
});

test('earlier native commit and another reserved child identity cannot be recycled for new tasks', async () => {
  const p = publication();
  expect((await publish(p.params)).state).toBe('committed');
  const request = { requestId: randomUUID(), task: 'publish', input: {}, publications: [p.expected] };
  await expect(service.schedule(bearer, request)).rejects.toMatchObject({ code: 'permission_denied' });
  const fresh = publication('New task input');
  const original = { ...request, requestId: randomUUID(), publications: [fresh.expected] };
  const first = await service.schedule(bearer, original);
  expect((await service.schedule(bearer, original)).id).toBe(first.id);
  await expect(service.schedule(bearer, { ...original, requestId: randomUUID() })).rejects.toMatchObject({ code: 'permission_denied' });
});

test('protected role/task/source policy and current revocation are enforced', async () => {
  const scheduler = createAutopilotControlService(engine, { enabled: true, approvals: [{ ...approval, roles: ['scheduler'] }] });
  await expect(scheduler.claim(bearer)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.schedule(bearer, { ...probe(), task: 'shell' })).rejects.toMatchObject({ code: 'permission_denied' });
  const input = probe(); await service.schedule(bearer, input);
  const lease = (await service.claim(bearer))!.lease!;
  await provider.revokeClient(approval.clientId);
  await expect(service.complete(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.schedule(bearer, probe())).rejects.toMatchObject({ code: 'permission_denied' });
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs'))[0].status).toBe('active');
});

test('source rescope and publication prefix narrowing cannot complete accepted work', async () => {
  const p = publication();
  await service.schedule(bearer, { requestId: randomUUID(), task: 'publish', input: {}, publications: [p.expected] });
  const lease = (await service.claim(bearer))!.lease!;
  await provider.rescopeClient(approval.clientId, { boundSlugPrefixes: ['elsewhere/'] });
  await expect(service.complete(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
  await engine.executeRaw("INSERT INTO sources(id,name) VALUES('neighbor','neighbor')");
  await provider.rescopeClient(approval.clientId, { sourceId: 'neighbor', federatedRead: ['neighbor'] });
  await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'permission_denied' });
});

test('publication roster and ordinary JSON are validated without silent input normalization', async () => {
  for (const input of [{ ...probe(), task: 'publish' }, { ...probe(), input: { invalid: undefined } },
    { ...probe(), input: { invalid: NaN } }, { ...probe(), input: { invalid: new Date() } },
    { ...probe(), authority: 'application' }]) await expect(service.schedule(bearer, input)).rejects.toBeDefined();
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
});

test('sparse arrays, custom keys, symbols and accessors reject without evaluating getters', async () => {
  const compensated = new Array(2) as string[] & { extra?: string };
  compensated[0] = 'one'; compensated.extra = 'not-the-missing-index';
  const custom = ['one'] as string[] & { extra?: string }; custom.extra = 'hidden-from-JSON';
  const symbolic = ['one']; Object.defineProperty(symbolic, Symbol('hidden'), { value: 'not JSON' });
  let invoked = false;
  const accessor = ['one']; Object.defineProperty(accessor, '0', { get() { invoked = true; return 'rewritten'; }, enumerable: true });
  const objectAccessor = {}; Object.defineProperty(objectAccessor, 'hidden', { get() { invoked = true; return 'rewritten'; }, enumerable: true });
  for (const value of [compensated, custom, symbolic, accessor, objectAccessor]) {
    await expect(service.schedule(bearer, { ...probe(), input: { value } })).rejects.toMatchObject({ code: 'invalid_params' });
  }
  expect(invoked).toBe(false);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
});

test('shared graphs, node budget and invalid scalar strings reject before queue serialization', async () => {
  let dag: unknown = { leaf: 'small' };
  for (let depth = 0; depth < 6; depth++) dag = { left: dag, right: dag };
  const nulKey = Object.create(null); nulKey['bad\x00key'] = 'value';
  for (const value of [dag, Array.from({ length: 4097 }, (_, i) => i), 'bad\x00value', '\ud800', '\udc00', nulKey]) {
    await expect(service.schedule(bearer, { ...probe(), input: { value } })).rejects.toMatchObject({ code: 'invalid_params' });
  }
  expect(await engine.executeRaw('SELECT id FROM minion_jobs')).toHaveLength(0);
});

test('serialization uses sanitized descriptors, preserves __proto__ data and valid surrogate pairs', async () => {
  let gets = 0;
  const descriptorInput = Object.create(null);
  Object.defineProperty(descriptorInput, '__proto__', { value: 'ordinary data', enumerable: true });
  Object.defineProperty(descriptorInput, 'scalar', { value: '\ud83e\uddec', enumerable: true });
  const proxy = new Proxy(descriptorInput, { get() { gets++; throw new Error('Original Proxy getters must not be serialized'); } });
  const result = await service.schedule(bearer, { ...probe(), input: proxy });
  expect(gets).toBe(0);
  expect(Object.hasOwn(result.input, '__proto__')).toBe(true);
  expect(result.input.__proto__).toBe('ordinary data');
  expect(result.input.scalar).toBe('\ud83e\uddec');
});

test('foreign and missing job identities have the same tenant-filtered lock denial', async () => {
  await service.schedule(bearer, probe());
  const lease = (await service.claim(bearer))!.lease!;
  const other = await provider.registerClientManual('synthetic-other-control', ['client_credentials'],
    'read write', [], 'default', ['default'], 'client_secret_post');
  const otherBearer = (await provider.exchangeClientCredentials(other.clientId, other.clientSecret!, 'read write')).access_token;
  const both = createAutopilotControlService(engine, { enabled: true,
    approvals: [approval, { ...approval, clientId: other.clientId }] });
  const error = async (jobId: number) => {
    try { await both.renew(otherBearer, { ...lease, jobId }); throw new Error('Foreign job became accessible'); }
    catch (e) { return { code: (e as { code?: string }).code, message: (e as Error).message }; }
  };
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  const foreign = await error(lease.jobId); const missing = await error(2147483647);
  expect(foreign.code).toBe('permission_denied'); expect(foreign).toEqual(missing);
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

test('protected reconstruction after source rescope claims only the currently approved source', async () => {
  const oldInput = probe();
  const old = await service.schedule(bearer, oldInput);
  await engine.executeRaw("INSERT INTO sources(id,name) VALUES('neighbor','neighbor')");
  await provider.rescopeClient(approval.clientId, { sourceId: 'neighbor', federatedRead: ['neighbor'] });
  const current = createAutopilotControlService(engine, { enabled: true, approvals: [{ ...approval, sourceId: 'neighbor' }] });
  const next = await current.schedule(bearer, probe());
  expect((await current.claim(bearer))?.id).toBe(next.id);
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [old.id]))[0].status).toBe('waiting');
  expect(await current.status(bearer, oldInput.requestId)).toBeNull();
  await expect(current.schedule(bearer, oldInput)).rejects.toMatchObject({ code: 'idempotency_conflict' });
});

test('queue-domain key collision is explicit and does not adopt another queue row', async () => {
  const input = probe();
  await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,submission_authority,idempotency_key)
    VALUES('noop','legacy-queue',$1::text::jsonb,$2)`, [JSON.stringify({ version: 1, kind: 'application' }),
    `autopilot-service-v1:${approval.clientId}:${input.requestId}`]);
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  await expect(service.schedule(bearer, input)).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

test('task name must agree with its original protected policy even if retained metadata is damaged', async () => {
  await service.schedule(bearer, probe());
  const [row] = await engine.executeRaw<{ id: number; data: Record<string, unknown>; submission_authority: Record<string, unknown> }>('SELECT id,data,submission_authority FROM minion_jobs');
  const damaged = { ...row.submission_authority, inputDigest: digest({ task: 'publish', input: row.data, publications: [] }) };
  await engine.executeRaw('UPDATE minion_jobs SET name=$2,submission_authority=$3::text::jsonb WHERE id=$1', [row.id, 'publish', JSON.stringify(damaged)]);
  await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'permission_denied' });
});

test('malformed failure category is an asynchronous rejection', async () => {
  await service.schedule(bearer, probe());
  const lease = (await service.claim(bearer))!.lease!;
  let pending: Promise<unknown> | undefined;
  expect(() => { pending = Reflect.apply(service.fail, service, [bearer, lease, 'malformed']); }).not.toThrow();
  expect(pending).toBeInstanceOf(Promise);
  await expect(pending).rejects.toMatchObject({ code: 'invalid_params' });
});

test('native legacy startup and claim remain globally blocked by the new unreviewed authority', async () => {
  await service.schedule(bearer, probe());
  await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,submission_authority)
    VALUES('noop','default',$1::text::jsonb)`, [JSON.stringify({ version: 1, kind: 'application' })]);
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  await expect(assertNoUnreviewedJobs(engine)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(new MinionQueue(engine).claim(randomUUID(), 30000, 'default', ['noop'])).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

test('original-key digest is stable across ordinary object key order', async () => {
  const input = { ...probe(), input: { alpha: 1, beta: 2 } };
  const first = await service.schedule(bearer, input);
  expect((await service.schedule(bearer, { ...input, input: { beta: 2, alpha: 1 } })).id).toBe(first.id);
});

test.each(['incarnation', 'archive'] as const)('status refuses changed %s without queue mutations', async kind => {
  const input = probe();
  await service.schedule(bearer, input);
  if (kind === 'incarnation') await engine.executeRaw('UPDATE sources SET incarnation=$1::uuid WHERE id=$2', [randomUUID(), 'default']);
  else await engine.executeRaw('UPDATE sources SET archived=true WHERE id=$1', ['default']);
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  await expect(service.status(bearer, input.requestId)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
});

for (const change of ['revoked', 'expired'] as const) test.each(['claim', 'complete'] as const)(`individual token ${change} after verification cannot %s`, async action => {
  await service.schedule(bearer, probe());
  const lease = action === 'complete' ? (await service.claim(bearer))!.lease! : undefined;
  const before = await engine.executeRaw('SELECT * FROM minion_jobs');
  const client = await provider.clientsStore.getClient(approval.clientId);
  const transaction = engine.transaction.bind(engine);
  let crossed = false;
  engine.transaction = async function<T>(fn: (tx: BrainEngine) => Promise<T>): Promise<T> {
    if (!crossed) {
      crossed = true;
      // Native verifier has returned; revoke only this bearer before the
      // control transaction obtains its credential lock. Client stays live.
      if (change === 'revoked') await provider.revokeToken(client!, { token: bearer });
      else await engine.executeRaw('UPDATE oauth_tokens SET expires_at=$2 WHERE token_hash=$1',
        [hashToken(bearer), Math.floor(Date.now() / 1000) - 1]);
    }
    return transaction(fn);
  };
  try {
    await expect(action === 'claim' ? service.claim(bearer) : service.complete(bearer, lease!))
      .rejects.toMatchObject({ code: 'permission_denied' });
  } finally { engine.transaction = transaction; }
  expect(crossed).toBe(true);
  expect(await engine.executeRaw('SELECT * FROM minion_jobs')).toEqual(before);
  expect((await engine.executeRaw<{ deleted_at: unknown }>('SELECT deleted_at FROM oauth_clients WHERE client_id=$1', [approval.clientId]))[0].deleted_at).toBeNull();
  expect(await engine.executeRaw('SELECT token_hash FROM oauth_tokens WHERE token_hash=$1', [hashToken(bearer)]))
    .toHaveLength(change === 'revoked' ? 0 : 1);
});

test('ordinary factory control SQL and canonical writes remain denied', async () => {
  const ordinary = await createEngine({ engine: 'pglite' });
  await ordinary.connect({ engine: 'pglite' });
  try {
    await expect(ordinary.executeRaw("INSERT INTO minion_jobs(name,submission_authority) VALUES('nope','{}')")).rejects.toBeDefined();
    await expect(ordinary.putPage('nope', { type: 'note', title: 'Nope', compiled_truth: 'No bypass' }, { sourceId: 'default' })).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  } finally { await ordinary.disconnect(); }
}, 60_000);

test('scheduler single flight: a new key coalesces onto the pending task; a same-key replay with new input conflicts', async () => {
  const flight = createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue: 'default', singleFlight: true });
  const first = await flight.schedule(bearer, { requestId: randomUUID(), task: 'probe', input: { slot: 1 }, publications: [] });
  const keyB = randomUUID();
  const coalesced = await flight.schedule(bearer, { requestId: keyB, task: 'probe', input: { slot: 2 }, publications: [] });
  expect(coalesced.id).toBe(first.id); expect(coalesced.requestId).toBe(first.requestId);
  expect(await flight.status(bearer, keyB)).toBeNull(); // nothing inserted for the new key
  await expect(flight.schedule(bearer, { requestId: first.requestId, task: 'probe', input: { slot: 9 }, publications: [] }))
    .rejects.toMatchObject({ code: 'idempotency_conflict' });
  // Without the option (every existing caller) a new key still inserts its own row.
  const plain = createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue: 'default' });
  expect((await plain.schedule(bearer, { requestId: keyB, task: 'probe', input: { slot: 2 }, publications: [] })).id).not.toBe(first.id);
});

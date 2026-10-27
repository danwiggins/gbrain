/** Actual native OAuth/failure selection and durable retry; no fact publisher. */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import type { BrainEngine } from '../src/core/engine.ts';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createExtractionProducer, createRealtimeRecoveryProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import { createExtractionOwnerInitializer, EXTRACTION_OWNER_PROTOCOL, type OwnerDomainConfig } from '../src/core/autopilot-service/extraction-origin-owner.ts';
import { EXTRACTION_OWNER_QUEUE, EXTRACTION_QUEUE, RESERVED_EXTRACTION_PREFIX, type ExtractionApproval, type ExtractionAuthority, type ExtractionProvider,
  type ExtractionSnapshot } from '../src/core/autopilot-service/extraction-contract.ts';
import { REALTIME_RECOVERY_TASK } from '../src/core/autopilot-service/extraction-realtime-origin.ts';
import { insertExtractionArtifact, PLAN_FILE, QUARANTINE_FILE, REPLACEMENT_FILE, SNAPSHOT_FILE } from '../src/core/autopilot-service/extraction-plan.ts';
import { writeFactsAbsorbFailure } from '../src/core/facts/absorb-log.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { PageRevisionConflictError } from '../src/core/page-state/types.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { OperationError, type AuthInfo, type OperationContext } from '../src/core/ops/contract.ts';

let engine: BrainEngine; let oauth: GBrainOAuthProvider; let directory: string; let open = false;
let config: { engine: 'pglite'; database_path: string }; let domain: OwnerDomainConfig;
let approval: ExtractionApproval; let bearer: string; let secret: string; let slug: string; let requestId: string; let calls: number;
const input = (id = requestId) => ({ requestId: id, slug, task: REALTIME_RECOVERY_TASK });
const failed: ExtractionProvider = async () => { calls++; return { ok: false, reason: 'provider_error' }; };
const empty: ExtractionProvider = async () => { calls++; return { ok: true, completion: 'provider', facts: [] }; };
const make = (provider = failed) => createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], ownerDomains: [domain], provider });
const jobs = () => engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id');
const files = () => engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id');
const row = async (id: number) => (await engine.executeRaw('SELECT * FROM minion_jobs WHERE id=$1', [id]))[0];
async function bytes(id: number, filename: string) {
  const [file] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE job_id=$1 AND filename=$2', [id, filename]);
  return Buffer.from(file.content);
}
const snapshot = async (id: number): Promise<ExtractionSnapshot> => JSON.parse((await bytes(id, SNAPSHOT_FILE)).toString());
async function failure() {
  await writeFactsAbsorbFailure(engine, slug, new Error('SYNTHETIC_PRIVATE_RETRY_FAILURE'), 'default');
  return Number((await engine.executeRaw<{ id: number }>("SELECT id FROM ingest_log WHERE source_type='facts:absorb' AND source_id='default' AND source_ref=$1 ORDER BY id DESC LIMIT 1", [slug]))[0].id);
}
async function failOne(service = make(), id = requestId) {
  const started = await service.start(bearer, input(id)); const lease = (await service.claim(bearer))!.lease!;
  expect(await service.discover(bearer, lease)).toMatchObject({ id: started.id, state: 'failed', disposition: 'provider-failure' });
  return { service, started, lease };
}
async function edit(content: string, title?: string) {
  const before = await engine.readPageSnapshot(slug, { sourceId: 'default' });
  await engine.putPage(slug, { ...before!.page, compiled_truth: content, ...(title === undefined ? {} : { title }) },
    { sourceId: 'default', expectedRevision: before!.revision });
}
async function admitNative(id: string) {
  const nativeSlug = `input/collision-${randomUUID()}`;
  await engine.putPage(nativeSlug, { type: 'note', title: 'Synthetic native target',
    compiled_truth: 'Original synthetic native target before journal admission.' }, { sourceId: 'default' });
  const before = await engine.readPageSnapshot(nativeSlug, { sourceId: 'default' });
  if (!before) throw new Error('Missing seeded native target');
  await oauth.rescopeClient(approval.clientId, { allowedOperations: ['get_page', 'extract_facts', 'put_page'] });
  const auth = await oauth.verifyAccessToken(bearer) as unknown as AuthInfo;
  const ctx: OperationContext = { engine, config: { engine: 'pglite', embedding_disabled: true }, auth,
    sourceId: 'default', remote: true, dryRun: false, transport: 'http', logger: { info() {}, warn() {}, error() {} } };
  try {
    await submitPageMutation(ctx, { operation: 'put_page', params: { slug: nativeSlug,
      content: 'An unrelated synthetic native request is not the failed extraction intent.', source_id: 'default',
      request_id: id, expected_revision: before.revision } });
  } catch (error) {
    if (!(error instanceof OperationError && error.code === 'write_pending')) throw error;
  }
  await disposePersistenceConsumer(engine);
  const journal = await engine.executeRaw<{ principal_id: string; operation: string }>(`SELECT principal_id,operation
    FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1 AND request_id=$2::uuid`, [approval.clientId, id]);
  expect(journal).toHaveLength(1); expect(journal[0]).toMatchObject({ principal_id: approval.clientId, operation: 'put_page' });
}
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), 'autopilot-explicit-retry-'));
  config = { engine: 'pglite', database_path: join(directory, 'db') };
  engine = await createOperatorEngine(config); await engine.connect(config); await engine.initSchema(); open = true;
  await engine.setConfig('sync.write_through', 'false');
  oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
}, 60000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.setConfig('facts.extraction_enabled', 'true');
  const [source] = await engine.executeRaw<{ incarnation: string }>("SELECT incarnation FROM sources WHERE id='default'");
  domain = { protocol: EXTRACTION_OWNER_PROTOCOL, sourceId: 'default', sourceIncarnation: source.incarnation, deploymentEpoch: randomUUID() };
  const client = await oauth.registerClientManual('synthetic-explicit-retry', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  secret = client.clientSecret!;
  await oauth.rescopeClient(client.clientId, { allowedOperations: ['get_page', 'extract_facts'] });
  bearer = (await oauth.exchangeClientCredentials(client.clientId, secret, 'read write')).access_token;
  await createExtractionOwnerInitializer(engine, { enabled: true, approval: { version: 1, ...domain, clientId: client.clientId,
    mode: 'require-empty', quiescence: 'old-and-new-producers-stopped' } }).initialize(bearer);
  slug = `input/${randomUUID()}`; requestId = randomUUID(); calls = 0;
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'], task: REALTIME_RECOVERY_TASK,
    inputPrefixes: ['input/'], recipe: { version: 1, model: 'test:explicit-retry', maxFacts: 10, maxTokens: 4000,
      promptAppendix: null, junkFilter: true, notability: ['high', 'medium', 'low'], visibility: 'private', provenance: 'mcp:put_page' } };
  await engine.putPage(slug, { type: 'note', title: 'Synthetic retained input', compiled_truth:
    'A sufficiently long original synthetic decision and supporting evidence remain attributable to this exact native event.' }, { sourceId: 'default' });
  await failure();
});
afterAll(async () => {
  if (open) { await disposePersistenceConsumer(engine); await engine.disconnect(); }
  await rm(directory, { recursive: true, force: true });
}, 60000);

test('explicit new intent captures current authorized CAS for SAME event and preserves every old byte', async () => {
  const { started } = await failOne();
  const originalRow = await row(started.id); const oldSnapshot = await bytes(started.id, SNAPSHOT_FILE); const oldPlan = await bytes(started.id, PLAN_FILE);
  const original = await snapshot(started.id); const laterFailureId = await failure();
  await edit('A deliberately revised sufficiently long synthetic decision with new evidence, selected only by explicit replacement authorization.');
  const wire = { previousRequestId: requestId, newRequestId: randomUUID() }; const service = make(empty);
  const next = await service.replaceFailed(bearer, wire);
  expect(next.state).toBe('waiting'); expect(calls).toBe(1);
  expect(await row(started.id)).toEqual(originalRow); expect(await bytes(started.id, SNAPSHOT_FILE)).toEqual(oldSnapshot); expect(await bytes(started.id, PLAN_FILE)).toEqual(oldPlan);
  const fresh = await snapshot(next.id);
  if (fresh.version !== 2 || original.version !== 2) throw new Error('Expected native v2 snapshots');
  expect(fresh.revision).not.toBe(original.revision); expect(fresh.prompt).not.toBe(original.prompt);
  expect(fresh.origin.failure).toEqual(original.origin.failure); expect(fresh.origin.failure.id).not.toBe(laterFailureId);
  expect(fresh.origin.cutoff).toEqual(original.origin.cutoff);
  const link = JSON.parse((await bytes(started.id, REPLACEMENT_FILE)).toString());
  expect(link).toMatchObject({ previousJobId: started.id, nextJobId: next.id, input: wire, inputDigest: digest(wire), attempt: 2 });
  expect(await service.start(bearer, input())).toMatchObject({ state: 'failed', replacementRequestId: wire.newRequestId, snapshotDigest: started.snapshotDigest });
  await expect(service.start(bearer, input(wire.newRequestId))).rejects.toMatchObject({ code: 'idempotency_conflict' });
  const completed = await service.discover(bearer, (await service.claim(bearer))!.lease!);
  expect(completed).toMatchObject({ id: next.id, state: 'completed', disposition: 'provider-empty' }); expect(calls).toBe(2);
  expect(await service.replaceFailed(bearer, wire)).toEqual(completed); expect(calls).toBe(2);
  expect(await engine.executeRaw("SELECT id FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1", [approval.clientId])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
});

test('five retained attempts exhaust persistently; historical replay never revives old execution', async () => {
  const service = make(); let current = await failOne(service); let currentRequestId = requestId;
  const originals = [{ id: current.started.id, body: await bytes(current.started.id, SNAPSHOT_FILE), plan: await bytes(current.started.id, PLAN_FILE), row: await row(current.started.id) }];
  const wires: Array<{ previousRequestId: string; newRequestId: string }> = [];
  for (let attempt = 2; attempt <= 5; attempt++) {
    const wire = { previousRequestId: currentRequestId, newRequestId: randomUUID() }; wires.push(wire);
    const next = await service.replaceFailed(bearer, wire);
    expect(calls).toBe(attempt - 1);
    const lease = (await service.claim(bearer))!.lease!;
    expect(await service.discover(bearer, lease)).toMatchObject({ state: 'failed', disposition: 'provider-failure' });
    currentRequestId = wire.newRequestId;
    current = { service, started: next, lease };
    originals.push({ id: next.id, body: await bytes(next.id, SNAPSHOT_FILE), plan: await bytes(next.id, PLAN_FILE), row: await row(next.id) });
  }
  expect(calls).toBe(5);
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(make().replaceFailed(bearer, { previousRequestId: currentRequestId, newRequestId: randomUUID() }))
    .rejects.toMatchObject({ code: 'replacement_attempts_exhausted' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(5);
  for (const old of originals) { expect(await bytes(old.id, SNAPSHOT_FILE)).toEqual(old.body); expect(await bytes(old.id, PLAN_FILE)).toEqual(old.plan); expect(await row(old.id)).toEqual(old.row); }
  expect(await service.replaceFailed(bearer, wires[0])).toMatchObject({ state: 'failed', replacementRequestId: wires[1].newRequestId });
  await expect(service.discover(bearer, { jobId: originals[0].id, generation: '1', token: randomUUID() })).rejects.toMatchObject({ code: 'extraction_attempt_replaced' });
  const [index] = await engine.executeRaw<{ data: { attempt: number; links: unknown[] } }>("SELECT data FROM minion_jobs WHERE queue=$1 AND data->>'recordType'='event-owner'", [EXTRACTION_OWNER_QUEUE]);
  expect(index.data.attempt).toBe(5); expect(index.data.links).toHaveLength(4);
});

test.each(['parent', 'snapshot', 'link', 'index'] as const)('failure at replacement %s rolls back all four records and same wire retries', async stage => {
  const { service } = await failOne(); const wire = { previousRequestId: requestId, newRequestId: randomUUID() };
  const beforeJobs = await jobs(); const beforeFiles = await files(); const injected = new Error('SYNTHETIC_REPLACEMENT_TRANSACTION_FAILURE'); let hit = false;
  const transaction = engine.transaction;
  engine.transaction = new Proxy(transaction, { apply(target, self, args) {
    const [fn] = args;
    return Reflect.apply(target, self, [async (tx: BrainEngine) => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      const sql = String(args[0]); const params = args[1] as unknown[] | undefined;
      const matches = stage === 'parent' ? sql.includes('INSERT INTO minion_jobs(id,name,queue')
        : stage === 'index' ? sql.includes('UPDATE minion_jobs SET data=$2::text::jsonb,submission_authority=')
        : sql.includes('INSERT INTO minion_attachments') && params?.[1] === (stage === 'snapshot' ? SNAPSHOT_FILE : REPLACEMENT_FILE);
      if (matches && !hit) { hit = true; throw injected; }
      return Reflect.apply(target, self, args);
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
    }]);
  } });
  try { await expect(service.replaceFailed(bearer, wire)).rejects.toBe(injected); }
  finally { engine.transaction = transaction; }
  expect(hit).toBe(true); expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
  expect(await service.replaceFailed(bearer, wire)).toMatchObject({ requestId: wire.newRequestId, state: 'waiting' }); expect(calls).toBe(1);
});

test('interleaved PGLite preflights with distinct UUIDs cannot fork one tip; same exact wire replays and different predecessor conflicts', async () => {
  const { service, started } = await failOne();
  const wires = [0, 1].map(() => ({ previousRequestId: requestId, newRequestId: randomUUID() }));
  const attempts = await Promise.allSettled(wires.map(wire => service.replaceFailed(bearer, wire)));
  expect(attempts.filter(a => a.status === 'fulfilled')).toHaveLength(1);
  const refused = attempts.find(a => a.status === 'rejected');
  if (refused?.status !== 'rejected') throw new Error('Expected the other deliberate replacement to refuse');
  expect(refused.reason).toMatchObject({ code: 'extraction_attempt_replaced' });
  const winning = attempts[0].status === 'fulfilled' ? 0 : 1; const winner = attempts[winning];
  if (winner.status !== 'fulfilled') throw new Error('Expected one durable replacement');
  const beforeJobs = await jobs(); const beforeFiles = await files();
  expect(await service.replaceFailed(bearer, wires[winning])).toEqual(winner.value);
  await expect(service.replaceFailed(bearer, { ...wires[winning], previousRequestId: randomUUID() })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  await expect(service.start(bearer, input(wires[winning].newRequestId))).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
  expect(JSON.parse((await bytes(started.id, REPLACEMENT_FILE)).toString()).nextJobId).toBe(winner.value.id);
});

test('interleaved PGLite preflights with one exact two-UUID wire return one original replacement, never a UUID-only alternate body', async () => {
  const { service, started } = await failOne(); const wire = { previousRequestId: requestId, newRequestId: randomUUID() };
  const [first, second] = await Promise.all([service.replaceFailed(bearer, wire), service.replaceFailed(bearer, wire)]);
  expect(first).toEqual(second); expect(first.state).toBe('waiting'); expect(calls).toBe(1);
  const matching = await engine.executeRaw('SELECT id FROM minion_jobs WHERE idempotency_key=$1', [`${EXTRACTION_QUEUE}:${approval.clientId}:${wire.newRequestId}`]);
  expect(matching).toHaveLength(1);
  const link = JSON.parse((await bytes(started.id, REPLACEMENT_FILE)).toString());
  expect(link.nextJobId).toBe(first.id); expect(link.inputDigest).toBe(digest(wire));
});

test.each(['missing', 'tampered', 'resolved'] as const)('replacement never substitutes a newer native event when original is %s', async mode => {
  const { service, started } = await failOne(); const original = await snapshot(started.id);
  if (original.version !== 2) throw new Error('Expected native origin');
  await failure(); // deliberately newer unresolved failure on the same page
  if (mode === 'missing') await engine.executeRaw('DELETE FROM ingest_log WHERE id=$1', [original.origin.failure.id]);
  if (mode === 'tampered') await engine.executeRaw("UPDATE ingest_log SET summary='changed' WHERE id=$1", [original.origin.failure.id]);
  if (mode === 'resolved') await engine.logIngest({ source_id: 'default', source_type: 'facts:absorb-recovered', source_ref: slug, pages_updated: [], summary: 'Synthetic explicit earlier resolution' });
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() })).rejects.toMatchObject({
    code: mode === 'resolved' ? 'recovery_origin_resolved' : 'extraction_integrity',
  });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
});

test.each(['revoked', 'read-only', 'operation', 'disabled'] as const)('current %s authority/flag cannot create replacement or release original ownership', async mode => {
  const { service } = await failOne();
  if (mode === 'revoked') await oauth.revokeToken((await oauth.clientsStore.getClient(approval.clientId))!, { token: bearer });
  if (mode === 'read-only') {
    await oauth.rescopeClient(approval.clientId, { scopes: ['read'] });
    bearer = (await oauth.exchangeClientCredentials(approval.clientId, secret, 'read')).access_token;
  }
  if (mode === 'operation') await oauth.rescopeClient(approval.clientId, { allowedOperations: ['get_page'] });
  if (mode === 'disabled') await engine.setConfig('facts.extraction_enabled', 'false');
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() })).rejects.toMatchObject({
    code: mode === 'disabled' ? 'extraction_disabled' : 'permission_denied',
  });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
});

test.each(['active', 'expired', 'failed-stale-lease', 'completed', 'waiting-children', 'skipped', 'quarantine', 'handoff', 'child'] as const)('unknown/nonfailed %s state cannot be replaced', async mode => {
  const fact: ExtractionProvider = async snap => { calls++; return { ok: true, completion: 'provider', facts: [{
    fact: 'A synthetic prepared fact is still pending publication.', kind: 'fact', confidence: 0.37, notability: 'high',
    entity_slug: null, source: snap.recipe.provenance, source_session: null, embedding: null }] }; };
  if (mode === 'skipped') {
    const page = await engine.readPageSnapshot(slug, { sourceId: 'default' });
    await engine.putPage(slug, { ...page!.page, frontmatter: { ...page!.page.frontmatter, dream_generated: true } }, { sourceId: 'default', expectedRevision: page!.revision });
  }
  const quarantine: ExtractionProvider = async snap => {
    if (snap.version !== 2) throw new Error('Expected native failure');
    await engine.executeRaw('DELETE FROM ingest_log WHERE id=$1', [snap.origin.failure.id]);
    return empty(snap);
  };
  const service = make(mode === 'completed' ? empty : mode === 'waiting-children' ? fact : mode === 'quarantine' ? quarantine : failed);
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  if (mode === 'quarantine') await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  else if (!['active', 'expired'].includes(mode)) await service.discover(bearer, lease);
  if (mode === 'expired' || mode === 'failed-stale-lease') await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()-interval '1 second' WHERE id=$1", [started.id]);
  if (mode === 'failed-stale-lease') {
    // Status/result/lock_token are a normal failed zero-publication attempt;
    // only the ambiguous retained deadline makes this ineligible.
    expect(await row(started.id)).toMatchObject({ status: 'failed', lock_token: null });
  }
  if (mode === 'handoff') await insertExtractionArtifact(engine, started.id, `${RESERVED_EXTRACTION_PREFIX}unreviewed-handoff.json`, { unknownPublication: true });
  if (mode === 'child') await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,status,parent_job_id,data,submission_authority)
    VALUES('synthetic-unknown-child','default','paused',$1,'{}','{"version":1}')`, [started.id]);
  const beforeJobs = await jobs(); const beforeFiles = await files(); const priorCalls = calls;
  await expect(service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() })).rejects.toMatchObject({ code: 'replacement_not_eligible' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(priorCalls);
});

test('foreign approved client cannot take over a failed event even with the original request UUID', async () => {
  await failOne();
  const client = await oauth.registerClientManual('synthetic-foreign-retry', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  await oauth.rescopeClient(client.clientId, { allowedOperations: ['get_page', 'extract_facts'] });
  const token = (await oauth.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  const other = createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [{ ...approval, clientId: client.clientId }], ownerDomains: [domain], provider: empty });
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(other.replaceFailed(token, { previousRequestId: requestId, newRequestId: randomUUID() })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(other.start(token, input(randomUUID()))).rejects.toMatchObject({ code: 'recovery_origin_owned' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
});

test('status never prepares a replacement; unsupported extra input and method alias remain presend refusals', async () => {
  const { service } = await failOne(); const beforeJobs = await jobs(); const beforeFiles = await files();
  expect(await service.status(bearer, requestId)).toMatchObject({ state: 'failed' });
  await expect(service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: requestId })).rejects.toMatchObject({ code: 'invalid_params' });
  const extra = { previousRequestId: requestId, newRequestId: randomUUID(), sourceId: 'default' };
  await expect(service.replaceFailed(bearer, extra)).rejects.toMatchObject({ code: 'invalid_params' });
  let getters = 0;
  const getter = { previousRequestId: requestId, get newRequestId() { getters++; return randomUUID(); } };
  await expect(service.replaceFailed(bearer, getter)).rejects.toMatchObject({ code: 'invalid_params' }); expect(getters).toBe(0);
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
  expect(Object.keys(createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: failed })).sort())
    .toEqual(['claim', 'discover', 'renew', 'start', 'status']);
});

test.each(['missing', 'tampered'] as const)('broken immutable %s link cannot be ignored for a third attempt', async mode => {
  const { service, started } = await failOne();
  const wire = { previousRequestId: requestId, newRequestId: randomUUID() };
  await service.replaceFailed(bearer, wire); await service.discover(bearer, (await service.claim(bearer))!.lease!);
  if (mode === 'missing') await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, REPLACEMENT_FILE]);
  else {
    const damaged = Buffer.concat([await bytes(started.id, REPLACEMENT_FILE), Buffer.from('tampered')]);
    await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4 WHERE job_id=$1 AND filename=$2', [started.id, REPLACEMENT_FILE, damaged, damaged.length]);
  }
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.replaceFailed(bearer, { previousRequestId: wire.newRequestId, newRequestId: randomUUID() })).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(2);
});

for (const phase of ['before', 'during'] as const) test.each(['missing', 'tampered'] as const)(`direct own predecessor link %s damage ${phase} provider never grants custody`, async mode => {
  const first = await failOne();
  let ownCalls = 0;
  const oldBody = await bytes(first.started.id, SNAPSHOT_FILE); const oldPlan = await bytes(first.started.id, PLAN_FILE);
  const damage = async () => {
    if (mode === 'missing') await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [first.started.id, REPLACEMENT_FILE]);
    else {
      const content = Buffer.concat([await bytes(first.started.id, REPLACEMENT_FILE), Buffer.from('tampered')]);
      await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4 WHERE job_id=$1 AND filename=$2', [first.started.id, REPLACEMENT_FILE, content, content.length]);
    }
  };
  const service = make(async () => {
    calls++; ownCalls++; if (phase === 'during') await damage();
    return { ok: true, completion: 'provider', facts: [] };
  });
  const next = await service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() });
  const lease = (await service.claim(bearer))!.lease!;
  if (phase === 'before') await damage();
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(calls).toBe(phase === 'before' ? 1 : 2);
  expect(ownCalls).toBe(phase === 'before' ? 0 : 1);
  expect(await service.status(bearer, next.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=ANY($2::text[])', [next.id, [PLAN_FILE, QUARANTINE_FILE]])).toHaveLength(0);
  expect(await bytes(first.started.id, SNAPSHOT_FILE)).toEqual(oldBody); expect(await bytes(first.started.id, PLAN_FILE)).toEqual(oldPlan);
});

for (const phase of ['before', 'during'] as const) test.each(['missing', 'tampered'] as const)(`own ancestor link %s damage ${phase} attempt-three provider never grants custody`, async mode => {
  const first = await failOne();
  const secondWire = { previousRequestId: requestId, newRequestId: randomUUID() };
  const failedService = make();
  const second = await failedService.replaceFailed(bearer, secondWire);
  await failedService.discover(bearer, (await failedService.claim(bearer))!.lease!);
  expect(calls).toBe(2);
  const originalSnapshots = [await bytes(first.started.id, SNAPSHOT_FILE), await bytes(second.id, SNAPSHOT_FILE)];
  const originalPlans = [await bytes(first.started.id, PLAN_FILE), await bytes(second.id, PLAN_FILE)];
  let ownCalls = 0;
  const damage = async () => {
    if (mode === 'missing') await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [first.started.id, REPLACEMENT_FILE]);
    else {
      const content = Buffer.concat([await bytes(first.started.id, REPLACEMENT_FILE), Buffer.from('tampered')]);
      await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4 WHERE job_id=$1 AND filename=$2', [first.started.id, REPLACEMENT_FILE, content, content.length]);
    }
  };
  const service = make(async () => {
    calls++; ownCalls++;
    if (phase === 'during') await damage();
    return { ok: true, completion: 'provider', facts: [] };
  });
  const third = await service.replaceFailed(bearer, { previousRequestId: second.requestId, newRequestId: randomUUID() });
  const directLink = await bytes(second.id, REPLACEMENT_FILE); const indexBefore = await eventIndex();
  const lease = (await service.claim(bearer))!.lease!;
  if (phase === 'before') await damage();
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(ownCalls).toBe(phase === 'before' ? 0 : 1);
  expect(calls).toBe(phase === 'before' ? 2 : 3);
  expect(await bytes(second.id, REPLACEMENT_FILE)).toEqual(directLink); expect(await eventIndex()).toEqual(indexBefore);
  expect(await service.status(bearer, third.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=ANY($2::text[])', [third.id, [PLAN_FILE, QUARANTINE_FILE]])).toHaveLength(0);
  for (const [index, id] of [first.started.id, second.id].entries()) {
    expect(await bytes(id, SNAPSHOT_FILE)).toEqual(originalSnapshots[index]);
    expect(await bytes(id, PLAN_FILE)).toEqual(originalPlans[index]);
  }
  expect(await engine.executeRaw("SELECT id FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1", [approval.clientId])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
});

test('tampered own replacement method after paid provider is own integrity, never foreign custody', async () => {
  const first = await failOne(); let nextId = 0;
  const service = make(async snap => {
    const [a] = await engine.executeRaw<{ submission_authority: ExtractionAuthority }>('SELECT submission_authority FROM minion_jobs WHERE id=$1', [nextId]);
    expect(a.submission_authority.replacement?.method).toBe('replace-failed-v1');
    await engine.executeRaw("UPDATE minion_jobs SET submission_authority=jsonb_set(submission_authority,'{replacement,inputDigest}',$2::text::jsonb) WHERE id=$1", [nextId, JSON.stringify('0'.repeat(64))]);
    return empty(snap);
  });
  const next = await service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() }); nextId = next.id;
  await expect(service.discover(bearer, (await service.claim(bearer))!.lease!)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await service.status(bearer, next.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=ANY($2::text[])', [next.id, [PLAN_FILE, QUARANTINE_FILE]])).toHaveLength(0);
  await expect(service.status(bearer, requestId)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(calls).toBe(2); expect(first.started.id).not.toBe(next.id);
});

test('external edit after capture read conflicts without new rows, and edit after admission never refreshes same wire', async () => {
  const { service } = await failOne(); const beforeJobs = await jobs(); const beforeFiles = await files();
  const read = engine.readPageSnapshot; let changed = false;
  let expectedRevision: string | undefined; let currentRevision: string | undefined;
  engine.readPageSnapshot = async function (this: BrainEngine, ...args: Parameters<BrainEngine['readPageSnapshot']>) {
    const value = await read.call(this, ...args);
    if (this === engine && !changed && args[0] === slug) {
      changed = true;
      expectedRevision = value!.revision;
      await engine.putPage(slug, { ...value!.page, compiled_truth: 'A concurrent sufficiently long synthetic decision changed after the authorized read and before final guarded capture.' },
        { sourceId: 'default', expectedRevision: value!.revision });
      currentRevision = (await read.call(engine, slug, { sourceId: 'default' }))!.revision;
    }
    return value;
  };
  const wire = { previousRequestId: requestId, newRequestId: randomUUID() };
  let conflict: unknown;
  try { conflict = await service.replaceFailed(bearer, wire).then(() => undefined, error => error); }
  finally { engine.readPageSnapshot = read; }
  expect(conflict).toBeInstanceOf(PageRevisionConflictError);
  expect(conflict).toMatchObject({ code: 'revision_conflict', expectedRevision, currentRevision });
  expect(expectedRevision).not.toBe(currentRevision);
  expect(changed).toBe(true); expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
  const next = await service.replaceFailed(bearer, wire); const original = await bytes(next.id, SNAPSHOT_FILE);
  await edit('A later sufficiently long synthetic edit after accepted replacement must cause original CAS refusal, not a snapshot refresh.');
  expect(await service.discover(bearer, (await service.claim(bearer))!.lease!)).toMatchObject({ state: 'failed', disposition: 'discovery-refused', failureReason: 'source_changed' });
  expect(calls).toBe(1); expect(await bytes(next.id, SNAPSHOT_FILE)).toEqual(original);
  expect((await service.replaceFailed(bearer, wire)).snapshotDigest).toBe(next.snapshotDigest);
  expect(await bytes(next.id, SNAPSHOT_FILE)).toEqual(original);
});

test('five large retained bodies do not become a cumulative poll snapshot read; only current snapshot bytes are measured', async () => {
  await edit('A sufficiently long synthetic narrative remains small while its genuine native title exercises retained body storage.', 'T'.repeat(4000000));
  const service = make(); let current = await failOne(service); let currentRequest = requestId; const ids = [current.started.id];
  for (let attempt = 2; attempt <= 5; attempt++) {
    const wire = { previousRequestId: currentRequest, newRequestId: randomUUID() };
    const next = await service.replaceFailed(bearer, wire); const lease = (await service.claim(bearer))!.lease!;
    await service.discover(bearer, lease); current = { service, started: next, lease }; currentRequest = wire.newRequestId; ids.push(next.id);
  }
  let retainedBytes = 0; for (const id of ids) retainedBytes += (await bytes(id, SNAPSHOT_FILE)).length;
  expect(retainedBytes).toBeGreaterThan(16 * 1024 * 1024);
  const transaction = engine.transaction; const bodyReads: number[] = []; let actualBytes = 0;
  engine.transaction = new Proxy(transaction, { apply(target, self, args) {
    const [fn] = args;
    return Reflect.apply(target, self, [async (tx: BrainEngine) => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      return Promise.resolve(Reflect.apply(target, self, args)).then(result => {
        if (String(args[0]).includes('FROM minion_attachments') && args[1]?.[1] === SNAPSHOT_FILE) {
          bodyReads.push(Number(args[1][0]));
          for (const r of result) if (r.content instanceof Uint8Array) actualBytes += r.content.byteLength;
        }
        return result;
      });
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
    }]);
  } });
  try { expect(await service.status(bearer, currentRequest)).toMatchObject({ id: current.started.id, state: 'failed' }); }
  finally { engine.transaction = transaction; }
  expect(bodyReads).toEqual([current.started.id]); expect(actualBytes).toBeLessThanOrEqual(4194304); expect(calls).toBe(5);
});

test('fresh process replays accepted original method before first new provider, then replay never rebills', async () => {
  const { service } = await failOne(); const wire = { previousRequestId: requestId, newRequestId: randomUUID() };
  const next = await service.replaceFailed(bearer, wire); const original = await bytes(next.id, SNAPSHOT_FILE);
  await disposePersistenceConsumer(engine); await engine.disconnect(); open = false;
  const program = `
    import {createOperatorEngine} from './src/core/engine-factory.ts';
    import {createRealtimeRecoveryProducer} from './src/core/autopilot-service/extraction-producer.ts';
    const input=await Bun.stdin.json(); const engine=await createOperatorEngine(input.config); await engine.connect(input.config);
    let calls=0;
    try {
      const service=createRealtimeRecoveryProducer(engine,{enabled:true,approvals:[input.approval],ownerDomains:[input.domain],provider:async()=>{
        calls++; return {ok:true,completion:'provider',facts:[]};
      }});
      const before=await service.replaceFailed(input.bearer,input.wire);
      const first=await service.discover(input.bearer,(await service.claim(input.bearer)).lease);
      const replay=await service.replaceFailed(input.bearer,input.wire);
      process.stdout.write(JSON.stringify({before,first,replay,calls,pid:process.pid}));
    } finally {await engine.disconnect();}
  `;
  try {
    const child = Bun.spawn([process.execPath, '-e', program], { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe', cwd: process.cwd() });
    child.stdin.write(JSON.stringify({ config, approval, domain, bearer, wire })); child.stdin.end();
    const [output, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
    expect(code).toBe(0); expect(stderr).not.toContain(bearer); expect(output).not.toContain(bearer);
    const result = JSON.parse(output); expect(result.pid).not.toBe(process.pid); expect(result.calls).toBe(1);
    expect(result.before).toMatchObject({ requestId: wire.newRequestId, state: 'waiting', snapshotDigest: next.snapshotDigest });
    expect(result.first).toMatchObject({ state: 'completed', disposition: 'provider-empty' }); expect(result.replay).toEqual(result.first);
  } finally {
    engine = await createOperatorEngine(config); await engine.connect(config); open = true;
    oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  }
  expect(await bytes(next.id, SNAPSHOT_FILE)).toEqual(original);
  await edit('A later sufficiently long input after process replay must not change the accepted original method or bill another provider.');
  expect((await make(empty).replaceFailed(bearer, wire)).snapshotDigest).toBe(next.snapshotDigest);
  expect(await bytes(next.id, SNAPSHOT_FILE)).toEqual(original); expect(calls).toBe(1);
});

test('an actual unrelated native admission under the parent UUID cannot become retry completion evidence', async () => {
  const { service } = await failOne();
  await admitNative(requestId);
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() })).rejects.toMatchObject({ code: 'replacement_not_eligible' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
});

test.each(['start', 'replace'] as const)('a new %s UUID already admitted natively refuses before private insertion or provider', async method => {
  const service = make();
  if (method === 'replace') await failOne(service);
  const id = randomUUID(); await admitNative(id);
  const beforeJobs = await jobs(); const beforeFiles = await files(); const priorCalls = calls;
  const operation = method === 'start' ? service.start(bearer, input(id))
    : service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: id });
  await expect(operation).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(priorCalls);
});

// V3: exact accepted-replacement replay performs no page read, matching its
// sibling start/same-key replay; only a NEW intent still needs get_page.
test('exact accepted replacement replay survives get_page narrowing; a new replacement still requires the page read', async () => {
  const { service } = await failOne(); const wire = { previousRequestId: requestId, newRequestId: randomUUID() };
  const accepted = await service.replaceFailed(bearer, wire); expect(accepted.state).toBe('waiting');
  await oauth.rescopeClient(approval.clientId, { allowedOperations: ['extract_facts'] });
  const beforeJobs = await jobs(); const beforeFiles = await files();
  expect(await service.replaceFailed(bearer, wire)).toEqual(accepted);
  expect(await service.start(bearer, input())).toMatchObject({ state: 'failed', replacementRequestId: wire.newRequestId });
  await expect(service.replaceFailed(bearer, { previousRequestId: wire.newRequestId, newRequestId: randomUUID() }))
    .rejects.toMatchObject({ code: 'permission_denied' });
  await expect(service.replaceFailed(bearer, { previousRequestId: requestId, newRequestId: randomUUID() }))
    .rejects.toMatchObject({ code: 'permission_denied' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
});

async function eventIndex() {
  const rows = await engine.executeRaw<{ id: number; data: { attempt: number; links: Array<{ previousJobId: number; linkDigest: string }> } & Record<string, unknown>;
    submission_authority: Record<string, unknown> }>("SELECT * FROM minion_jobs WHERE queue=$1 AND data->>'recordType'='event-owner'", [EXTRACTION_OWNER_QUEUE]);
  expect(rows).toHaveLength(1); return rows[0];
}
/** Coordinated external index rewrite: data plus its matching control digest. */
async function rewriteIndexRef(position: number, change: Partial<{ previousJobId: number; linkDigest: string }>) {
  const index = await eventIndex(); const data = structuredClone(index.data);
  data.links[position] = { ...data.links[position], ...change };
  await engine.executeRaw(`UPDATE minion_jobs SET data=$2::text::jsonb,
    submission_authority=jsonb_set(submission_authority,'{controlDigest}',to_jsonb($3::text)) WHERE id=$1`,
  [index.id, JSON.stringify(data), digest(data)]);
}
async function failedChain(attempts: number) {
  const first = await failOne(); const failedService = make(); const ids = [first.started.id]; const requestIds = [requestId];
  for (let attempt = 2; attempt <= attempts; attempt++) {
    const next = await failedService.replaceFailed(bearer, { previousRequestId: requestIds.at(-1)!, newRequestId: randomUUID() });
    await failedService.discover(bearer, (await failedService.claim(bearer))!.lease!);
    ids.push(next.id); requestIds.push(next.requestId);
  }
  expect(calls).toBe(attempts);
  return { ids, requestIds };
}

// V4: attempt 4 runs ownAncestorLinks for two iterations. Damage d.links[1]
// (the 2->3 link on the second job): a non-root ancestor read on a non-terminal
// iteration, with no root-position check protecting it.
for (const phase of ['before', 'during'] as const) test.each(['missing', 'tampered'] as const)(`depth-two own ancestor link %s damage ${phase} attempt-four provider never grants custody`, async mode => {
  const { ids, requestIds } = await failedChain(3);
  const target = ids[1];
  const snapshots = await Promise.all(ids.map(id => bytes(id, SNAPSHOT_FILE)));
  const plans = await Promise.all(ids.map(id => bytes(id, PLAN_FILE)));
  let links: Awaited<ReturnType<typeof bytes>>[] = [];
  const damage = async () => {
    if (mode === 'missing') await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [target, REPLACEMENT_FILE]);
    else {
      const content = Buffer.concat([links[1], Buffer.from('tampered')]);
      await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4 WHERE job_id=$1 AND filename=$2', [target, REPLACEMENT_FILE, content, content.length]);
    }
  };
  let ownCalls = 0;
  const service = make(async () => {
    calls++; ownCalls++;
    if (phase === 'during') await damage();
    return { ok: true, completion: 'provider', facts: [] };
  });
  const fourth = await service.replaceFailed(bearer, { previousRequestId: requestIds[2], newRequestId: randomUUID() });
  links = await Promise.all(ids.map(id => bytes(id, REPLACEMENT_FILE)));
  const index = await eventIndex();
  expect(index.data.attempt).toBe(4); expect(index.data.links.map(ref => ref.previousJobId)).toEqual(ids);
  const lease = (await service.claim(bearer))!.lease!;
  if (phase === 'before') await damage();
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(ownCalls).toBe(phase === 'before' ? 0 : 1); expect(calls).toBe(phase === 'before' ? 3 : 4);
  expect(await service.status(bearer, fourth.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=ANY($2::text[])', [fourth.id, [PLAN_FILE, QUARANTINE_FILE]])).toHaveLength(0);
  for (const [position, id] of ids.entries()) {
    expect(await bytes(id, SNAPSHOT_FILE)).toEqual(snapshots[position]); expect(await bytes(id, PLAN_FILE)).toEqual(plans[position]);
    if (position !== 1) expect(await bytes(id, REPLACEMENT_FILE)).toEqual(links[position]);
  }
  expect(await eventIndex()).toEqual(index);
  expect(await engine.executeRaw("SELECT id FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1", [approval.clientId])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
});

// V4: pre-read index ref discontinuity (digest or root position) is external
// index drift: refused as recovery_origin_integrity, never latched as the
// healthy tip's own fault and never a provider call.
test.each(['ancestor-digest', 'root-position'] as const)('external index ref %s drift refuses without latching the healthy attempt-three tip', async mode => {
  const { ids, requestIds } = await failedChain(2);
  const service = make(empty);
  const third = await service.replaceFailed(bearer, { previousRequestId: requestIds[1], newRequestId: randomUUID() });
  const links = await Promise.all(ids.map(id => bytes(id, REPLACEMENT_FILE)));
  await rewriteIndexRef(0, mode === 'ancestor-digest' ? { linkDigest: 'a'.repeat(64) } : { previousJobId: ids[1] });
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.status(bearer, third.requestId)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(2);
  expect(await row(third.id)).toMatchObject({ status: 'waiting', lock_token: null });
  for (const [position, id] of ids.entries()) expect(await bytes(id, REPLACEMENT_FILE)).toEqual(links[position]);
});

// V1 pin: a rewritten INTERMEDIATE storage job ID cannot be classified before
// its read; it resolves to own-integrity refusal (conservative), no custody.
test('rewritten intermediate index ref storage job id at attempt four is own integrity with no custody', async () => {
  const { ids, requestIds } = await failedChain(3);
  const service = make(empty);
  const fourth = await service.replaceFailed(bearer, { previousRequestId: requestIds[2], newRequestId: randomUUID() });
  await rewriteIndexRef(1, { previousJobId: ids[0] });
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.status(bearer, fourth.requestId)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles);
  await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(calls).toBe(3);
  expect(await service.status(bearer, fourth.requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=ANY($2::text[])', [fourth.id, [PLAN_FILE, QUARANTINE_FILE]])).toHaveLength(0);
  expect(await files()).toEqual(beforeFiles);
});

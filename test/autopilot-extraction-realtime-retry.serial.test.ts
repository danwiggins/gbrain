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
import { EXTRACTION_OWNER_QUEUE, type ExtractionApproval, type ExtractionAuthority, type ExtractionProvider,
  type ExtractionSnapshot } from '../src/core/autopilot-service/extraction-contract.ts';
import { REALTIME_RECOVERY_TASK } from '../src/core/autopilot-service/extraction-realtime-origin.ts';
import { insertExtractionArtifact, PLAN_FILE, QUARANTINE_FILE, REPLACEMENT_FILE, SNAPSHOT_FILE } from '../src/core/autopilot-service/extraction-plan.ts';
import { writeFactsAbsorbFailure } from '../src/core/facts/absorb-log.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { digest } from '../src/core/persistence/digest.ts';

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
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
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
  const transaction = engine.transaction.bind(engine);
  engine.transaction = fn => transaction(async tx => {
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
  });
  try { await expect(service.replaceFailed(bearer, wire)).rejects.toBe(injected); }
  finally { engine.transaction = transaction; }
  expect(hit).toBe(true); expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
  expect(await service.replaceFailed(bearer, wire)).toMatchObject({ requestId: wire.newRequestId, state: 'waiting' }); expect(calls).toBe(1);
});

test('competing new UUIDs cannot fork one tip; same exact wire replays and different predecessor conflicts', async () => {
  const { service, started } = await failOne();
  const wires = [0, 1].map(() => ({ previousRequestId: requestId, newRequestId: randomUUID() }));
  const attempts = await Promise.allSettled(wires.map(wire => service.replaceFailed(bearer, wire)));
  expect(attempts.filter(a => a.status === 'fulfilled')).toHaveLength(1);
  const winning = attempts[0].status === 'fulfilled' ? 0 : 1; const winner = attempts[winning];
  if (winner.status !== 'fulfilled') throw new Error('Expected one durable replacement');
  const beforeJobs = await jobs(); const beforeFiles = await files();
  expect(await service.replaceFailed(bearer, wires[winning])).toEqual(winner.value);
  await expect(service.replaceFailed(bearer, { ...wires[winning], previousRequestId: randomUUID() })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  await expect(service.start(bearer, input(wires[winning].newRequestId))).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(1);
  expect(JSON.parse((await bytes(started.id, REPLACEMENT_FILE)).toString()).nextJobId).toBe(winner.value.id);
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

test.each(['active', 'expired', 'completed', 'waiting-children', 'handoff', 'child'] as const)('unknown/nonfailed %s state cannot be replaced', async mode => {
  const fact: ExtractionProvider = async snap => { calls++; return { ok: true, completion: 'provider', facts: [{
    fact: 'A synthetic prepared fact is still pending publication.', kind: 'fact', confidence: 0.37, notability: 'high',
    entity_slug: null, source: snap.recipe.provenance, source_session: null, embedding: null }] }; };
  const service = make(mode === 'completed' ? empty : mode === 'waiting-children' ? fact : failed);
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  if (!['active', 'expired'].includes(mode)) await service.discover(bearer, lease);
  if (mode === 'expired') await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()-interval '1 second' WHERE id=$1", [started.id]);
  if (mode === 'handoff') await insertExtractionArtifact(engine, started.id, '.gbrain-autopilot-extraction-v1.unreviewed-handoff.json', { unknownPublication: true });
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

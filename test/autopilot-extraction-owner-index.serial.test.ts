/** Real OAuth + native failure origin. No canonical publisher or daemon activation. */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import type { BrainEngine } from '../src/core/engine.ts';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createRealtimeRecoveryProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import { createExtractionOwnerInitializer, EXTRACTION_OWNER_PROTOCOL, type OwnerDomainConfig } from '../src/core/autopilot-service/extraction-origin-owner.ts';
import { ownerEventKey, ownerPresenceFile } from '../src/core/autopilot-service/extraction-owner-index.ts';
import { EXTRACTION_OWNER_QUEUE, EXTRACTION_QUEUE, type ExtractionApproval, type ExtractionAuthority,
  type ExtractionProvider } from '../src/core/autopilot-service/extraction-contract.ts';
import { REALTIME_RECOVERY_TASK } from '../src/core/autopilot-service/extraction-realtime-origin.ts';
import { PLAN_FILE, QUARANTINE_FILE, SNAPSHOT_FILE } from '../src/core/autopilot-service/extraction-plan.ts';
import { writeFactsAbsorbFailure } from '../src/core/facts/absorb-log.ts';
import { digest, sha256 } from '../src/core/persistence/digest.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';

let engine: BrainEngine; let oauth: GBrainOAuthProvider; let directory: string;
let domain: OwnerDomainConfig; let approval: ExtractionApproval; let bearer: string; let secret: string;
let slug: string; let requestId: string; let failureId: number; let gateId: number; let calls: number;
const input = () => ({ requestId, slug, task: REALTIME_RECOVERY_TASK });
const empty: ExtractionProvider = async () => { calls++; return { ok: true, completion: 'provider', facts: [] }; };
const make = (provider: ExtractionProvider = empty) => createRealtimeRecoveryProducer(engine,
  { enabled: true, approvals: [approval], provider, ownerDomains: [domain] });
async function jobs() { return engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id'); }
async function files() { return engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id'); }
async function authority(id: number) {
  return (await engine.executeRaw<{ submission_authority: ExtractionAuthority }>('SELECT submission_authority FROM minion_jobs WHERE id=$1', [id]))[0].submission_authority;
}
async function original(id: number) {
  const [row] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE job_id=$1 AND filename=$2', [id, SNAPSHOT_FILE]);
  return Buffer.from(row.content);
}
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), 'extraction-owner-index-'));
  const config = { engine: 'pglite' as const, database_path: join(directory, 'db') };
  engine = await createOperatorEngine(config); await engine.connect(config); await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
}, 60000);
beforeEach(async () => {
  // Deliberate reset of this test's private synthetic datastore only.
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.setConfig('facts.extraction_enabled', 'true');
  const [source] = await engine.executeRaw<{ incarnation: string }>("SELECT incarnation FROM sources WHERE id='default'");
  domain = { protocol: EXTRACTION_OWNER_PROTOCOL, sourceId: 'default', sourceIncarnation: source.incarnation, deploymentEpoch: randomUUID() };
  const client = await oauth.registerClientManual('synthetic-index-worker', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  secret = client.clientSecret!;
  await oauth.rescopeClient(client.clientId, { allowedOperations: ['get_page', 'extract_facts'] });
  bearer = (await oauth.exchangeClientCredentials(client.clientId, secret, 'read write')).access_token;
  const ready = await createExtractionOwnerInitializer(engine, { enabled: true, approval: { version: 1, ...domain,
    clientId: client.clientId, mode: 'require-empty', quiescence: 'old-and-new-producers-stopped' } }).initialize(bearer);
  if (ready.state !== 'ready' || typeof ready.gateId !== 'number') throw new Error('Expected native measured gate');
  gateId = ready.gateId; calls = 0; requestId = randomUUID(); slug = `input/${randomUUID()}`;
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'], task: REALTIME_RECOVERY_TASK,
    inputPrefixes: ['input/'], recipe: { version: 1, model: 'test:fixed-index', maxFacts: 10, maxTokens: 4000,
      promptAppendix: null, junkFilter: true, notability: ['high', 'medium', 'low'], visibility: 'private', provenance: 'mcp:put_page' } };
  await engine.putPage(slug, { type: 'note', title: 'Synthetic indexed input', compiled_truth:
    'A sufficiently long original synthetic decision and its supporting evidence remain fixed before the provider runs.' }, { sourceId: 'default' });
  await writeFactsAbsorbFailure(engine, slug, new Error('PRIVATE_NATIVE_FAILURE_CANARY'), 'default');
  const [failure] = await engine.executeRaw<{ id: number }>("SELECT id FROM ingest_log WHERE source_type='facts:absorb' AND source_id='default' AND source_ref=$1 ORDER BY id DESC LIMIT 1", [slug]);
  failureId = Number(failure.id);
});
afterAll(async () => {
  await disposePersistenceConsumer(engine); await engine.disconnect(); await rm(directory, { recursive: true, force: true });
}, 60000);

test('all four native records commit before provider; same UUID replays exact original bytes and controls', async () => {
  let parentId = 0;
  const service = make(async snapshot => {
    const a = await authority(parentId); const b = a.ownership;
    if (!b) throw new Error('Expected server-owned binding');
    const [index] = await engine.executeRaw<{ data: Record<string, unknown>; submission_authority: Record<string, unknown> }>('SELECT data,submission_authority FROM minion_jobs WHERE id=$1 AND idempotency_key=$2', [b.indexId, ownerEventKey(domain.sourceIncarnation, failureId)]);
    const [presence] = await engine.executeRaw<{ content: Uint8Array; sha256: string }>('SELECT content,sha256 FROM minion_attachments WHERE job_id=$1 AND filename=$2', [gateId, ownerPresenceFile(failureId)]);
    expect(index.data).toMatchObject({ rootJobId: parentId, tipJobId: parentId, rootRequestId: requestId, attempt: 1, links: [] });
    expect(index.submission_authority.controlDigest).toBe(digest(index.data));
    expect(sha256(presence.content)).toBe(b.presenceDigest); expect(presence.sha256).toBe(b.presenceDigest);
    expect(digest(JSON.parse((await original(parentId)).toString()))).toBe(digest(snapshot));
    expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
    return empty(snapshot);
  });
  const started = await service.start(bearer, input()); parentId = started.id;
  const beforeJobs = await jobs(); const beforeFiles = await files();
  expect(await service.start(bearer, input())).toEqual(started);
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
  expect(await service.discover(bearer, (await service.claim(bearer))!.lease!)).toMatchObject({ state: 'completed' });
  expect(calls).toBe(1); expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
});

test.each(['index', 'parent', 'snapshot', 'presence'] as const)('native transaction failure at %s rolls back all reservation records and retries same caller UUID', async stage => {
  const beforeJobs = await jobs(); const beforeFiles = await files();
  const failure = new Error('SYNTHETIC_ATOMIC_RESERVATION_FAILURE'); let hit = false;
  const transaction = engine.transaction.bind(engine);
  engine.transaction = fn => transaction(async tx => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      const sql = String(args[0]); const params = args[1] as unknown[] | undefined;
      const matches = sql.includes('INSERT INTO minion_jobs(id,name,queue')
        ? params?.[2] === (stage === 'index' ? EXTRACTION_OWNER_QUEUE : stage === 'parent' ? EXTRACTION_QUEUE : null)
        : sql.includes('INSERT INTO minion_attachments') && params?.[1] === (stage === 'snapshot' ? SNAPSHOT_FILE : stage === 'presence' ? ownerPresenceFile(failureId) : null);
      if (matches && !hit) { hit = true; throw failure; }
      return Reflect.apply(target, self, args);
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
  });
  try { await expect(make().start(bearer, input())).rejects.toBe(failure); }
  finally { engine.transaction = transaction; }
  expect(hit).toBe(true); expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
  const started = await make().start(bearer, input());
  expect(started.requestId).toBe(requestId); expect((await authority(started.id)).ownership?.indexKey).toBe(ownerEventKey(domain.sourceIncarnation, failureId));
});

test.each(['index', 'presence', 'both'] as const)('lost %s controls cannot be reconstructed by replay/status of the existing owner', async mode => {
  const service = make(); const started = await service.start(bearer, input()); const a = await authority(started.id);
  if (!a.ownership) throw new Error('Expected owner binding');
  const bytes = await original(started.id);
  if (mode !== 'presence') await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [a.ownership.indexId]);
  if (mode !== 'index') await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [gateId, ownerPresenceFile(failureId)]);
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(service.start(bearer, input())).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  await expect(service.status(bearer, requestId)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  if (mode !== 'both') await expect(service.start(bearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(await original(started.id)).toEqual(bytes); expect(calls).toBe(0);
  // Coordinated loss of both records for a NEW UUID is explicitly outside the
  // typed-API proof; this test does not claim that absence proves never-created.
});

test('parent snapshot digest mismatch latches original corruption without adopting index metadata', async () => {
  const service = make(); const started = await service.start(bearer, input()); const bytes = await original(started.id);
  await engine.executeRaw("UPDATE minion_jobs SET submission_authority=jsonb_set(submission_authority,'{snapshotDigest}',$2::text::jsonb) WHERE id=$1", [started.id, JSON.stringify('0'.repeat(64))]);
  await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await service.status(bearer, requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await original(started.id)).toEqual(bytes); expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, QUARANTINE_FILE])).toHaveLength(0);
});

test('missing protected domain has no unindexed fallback and no provider/control mutation', async () => {
  const beforeJobs = await jobs(); const beforeFiles = await files();
  const noDomain = createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  await expect(noDomain.start(bearer, input())).rejects.toMatchObject({ code: 'ownership_domain_unqualified' });
  const wrong = createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], provider: empty,
    ownerDomains: [{ ...domain, deploymentEpoch: randomUUID() }] });
  await expect(wrong.start(bearer, input())).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
});

test('exact native event-key collision preserves foreign record and creates no parent/presence', async () => {
  await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,status,data,submission_authority,idempotency_key)
    VALUES('synthetic-public','default','paused','{}','{"version":1}',$1)`, [ownerEventKey(domain.sourceIncarnation, failureId)]);
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(make().start(bearer, input())).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
});

test('native primary-key collision rolls the reservation back; no existing row is replaced', async () => {
  const [existing] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,status,data,submission_authority)
    VALUES('synthetic-public','default','paused','{}','{"version":1}') RETURNING id`);
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await engine.executeRaw("SELECT setval('minion_jobs_id_seq',$1,false)", [existing.id]);
  try { await expect(make().start(bearer, input())).rejects.toMatchObject({ code: 'ownership_domain_conflict' }); }
  finally { await engine.executeRaw("SELECT setval('minion_jobs_id_seq',COALESCE((SELECT max(id) FROM minion_jobs),0)+1,false)"); }
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
});

test.each(['operation', 'token', 'read'] as const)('current %s authority is required before an indexed reservation', async mode => {
  if (mode === 'operation') await oauth.rescopeClient(approval.clientId, { allowedOperations: ['get_page'] });
  if (mode === 'read') await oauth.rescopeClient(approval.clientId, { scopes: ['write'] });
  if (mode === 'token') await oauth.revokeToken((await oauth.clientsStore.getClient(approval.clientId))!, { token: bearer });
  const beforeJobs = await jobs(); const beforeFiles = await files();
  await expect(make().start(bearer, input())).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
});

test('native token expiry after identity allocation is rechecked before the first reservation write', async () => {
  const beforeJobs = await jobs(); const beforeFiles = await files(); let expired = false;
  const transaction = engine.transaction.bind(engine);
  engine.transaction = fn => transaction(async tx => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      return Promise.resolve(Reflect.apply(target, self, args)).then(async result => {
        if (!expired && String(args[0]).includes("nextval('minion_jobs_id_seq') AS index_id")) {
          expired = true;
          await Reflect.apply(target, self, ["UPDATE oauth_tokens SET expires_at=EXTRACT(EPOCH FROM clock_timestamp())::bigint-1 WHERE client_id=$1 AND token_type='access'", [approval.clientId]]);
        }
        return result;
      });
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
  });
  try { await expect(make().start(bearer, input())).rejects.toMatchObject({ code: 'permission_denied' }); }
  finally { engine.transaction = transaction; }
  expect(expired).toBe(true); expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
  // Expiry injection is in the rolled-back control transaction; this is an
  // actual native expiry/DB-clock check, not a PostgreSQL waiter qualification.
});

test('protected domain capture rejects accessor fields without executing them', () => {
  let getterCalls = 0;
  const raw = { ...domain };
  Object.defineProperty(raw, 'deploymentEpoch', { enumerable: true, get() { getterCalls++; return domain.deploymentEpoch; } });
  expect(() => createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], ownerDomains: [raw], provider: empty }))
    .toThrow(expect.objectContaining({ code: 'invalid_params' }));
  expect(getterCalls).toBe(0); expect(calls).toBe(0);
});

test('current read-only status verifies exact retained index without writing or needing extraction operation', async () => {
  const service = make(); const started = await service.start(bearer, input());
  await oauth.rescopeClient(approval.clientId, { scopes: ['read'], allowedOperations: [] });
  const token = (await oauth.exchangeClientCredentials(approval.clientId, secret, 'read')).access_token;
  const beforeJobs = await jobs(); const beforeFiles = await files();
  expect(await service.status(token, requestId)).toEqual(started);
  await expect(service.claim(token)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PLAN_FILE])).toHaveLength(0);
});

test('wrong configured epoch refuses existing claim without rewriting healthy work; original configuration still succeeds', async () => {
  const originalService = make(); const started = await originalService.start(bearer, input());
  const beforeJobs = await jobs(); const beforeFiles = await files();
  const changed = createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], provider: empty,
    ownerDomains: [{ ...domain, deploymentEpoch: randomUUID() }] });
  await expect(changed.claim(bearer)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
  const lease = (await originalService.claim(bearer))!.lease!;
  expect(lease.jobId).toBe(started.id);
  expect(await originalService.discover(bearer, lease)).toMatchObject({ state: 'completed', disposition: 'provider-empty' });
  expect(calls).toBe(1);
});

test.each(['gateId', 'indexId', 'presenceDigest', 'deploymentEpoch'] as const)('paid result with tampered own %s is own integrity, never quarantine permission', async field => {
  let parentId = 0;
  const service = make(async snapshot => {
    const a = await authority(parentId); const b = a.ownership;
    if (!b) throw new Error('Expected original native ownership binding');
    const replacement = field === 'gateId' || field === 'indexId' ? b[field] + 1000000
      : field === 'deploymentEpoch' ? randomUUID() : '0'.repeat(64);
    await engine.executeRaw('UPDATE minion_jobs SET submission_authority=jsonb_set(submission_authority,$2::text[],$3::text::jsonb) WHERE id=$1',
      [parentId, ['ownership', field], JSON.stringify(replacement)]);
    return empty(snapshot);
  });
  const started = await service.start(bearer, input()); parentId = started.id;
  const bytes = await original(parentId); const lease = (await service.claim(bearer))!.lease!;
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await service.status(bearer, requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await original(parentId)).toEqual(bytes); expect(calls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=ANY($2::text[])',
    [parentId, [PLAN_FILE, QUARANTINE_FILE]])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE parent_job_id=$1', [parentId])).toHaveLength(0);
});

test.each(['missing-control', 'unindexed-shape'] as const)('refusing oldest %s blocks two claims without leasing or touching a later healthy job', async mode => {
  const service = make(); const first = await service.start(bearer, input()); const a = await authority(first.id);
  if (!a.ownership) throw new Error('Expected native indexed first owner');
  const nextSlug = `input/${randomUUID()}`;
  await engine.putPage(nextSlug, { type: 'note', title: 'Synthetic healthy later input', compiled_truth:
    'An independent sufficiently long synthetic decision with evidence for a separate native failure and extraction input.' }, { sourceId: 'default' });
  await writeFactsAbsorbFailure(engine, nextSlug, new Error('SYNTHETIC_LATER_FAILURE'), 'default');
  const later = await service.start(bearer, { ...input(), slug: nextSlug, requestId: randomUUID() });
  if (mode === 'missing-control') await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [a.ownership.indexId]);
  else {
    // Direct synthetic reconstruction of an unindexed retained shape. This is
    // NOT an authorized upgrade/retag or a measured-empty migration claim.
    await engine.executeRaw("UPDATE minion_jobs SET submission_authority=submission_authority-'ownership' WHERE id=$1", [first.id]);
  }
  const beforeJobs = await jobs(); const beforeFiles = await files();
  for (let poll = 0; poll < 2; poll++) await expect(service.claim(bearer)).rejects.toMatchObject({
    code: mode === 'missing-control' ? 'recovery_origin_integrity' : 'ownership_domain_unqualified',
  });
  expect(await jobs()).toEqual(beforeJobs); expect(await files()).toEqual(beforeFiles); expect(calls).toBe(0);
  const [healthy] = await engine.executeRaw<{ status: string; claim_generation: string | number; attempts_started: number; lock_token: string | null }>(
    'SELECT status,claim_generation,attempts_started,lock_token FROM minion_jobs WHERE id=$1', [later.id]);
  expect(healthy.status).toBe('waiting'); expect(Number(healthy.claim_generation)).toBe(0);
  expect(healthy.attempts_started).toBe(0); expect(healthy.lock_token).toBeNull();
});

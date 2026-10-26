/** Isolated native OAuth + measured bootstrap, no provider or canonical fact publisher. */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createExtractionProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import { createExtractionOwnerInitializer, EXTRACTION_OWNER_PROTOCOL, OWNER_DOMAIN_PROOF_FILE,
  ownerDomainKey, readQualifiedOwnerDomain, type OwnerBootstrapApproval } from '../src/core/autopilot-service/extraction-origin-owner.ts';
import { EXTRACTION_OWNER_KIND, EXTRACTION_OWNER_QUEUE, EXTRACTION_QUEUE } from '../src/core/autopilot-service/extraction-contract.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';

let engine: BrainEngine; let oauth: GBrainOAuthProvider; let directory: string;
let approval: OwnerBootstrapApproval; let bearer: string; let clientSecret: string;
const make = () => createExtractionOwnerInitializer(engine, { enabled: true, approval });
async function allControls() { return engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id'); }
async function attachments() { return engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id'); }
async function sourceProfile(sourceId: string) {
  const [source] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await oauth.registerClientManual('synthetic-owner-initializer', ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
  await oauth.rescopeClient(client.clientId, { allowedOperations: ['get_page', 'extract_facts'] });
  const profile: OwnerBootstrapApproval = { version: 1, protocol: EXTRACTION_OWNER_PROTOCOL, clientId: client.clientId, sourceId,
    sourceIncarnation: source.incarnation, deploymentEpoch: randomUUID(), mode: 'require-empty',
    quiescence: 'old-and-new-producers-stopped' };
  return { profile,
    secret: client.clientSecret!, token: (await oauth.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token };
}
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), 'origin-owner-domain-'));
  const config = { engine: 'pglite' as const, database_path: join(directory, 'db') };
  engine = await createOperatorEngine(config); await engine.connect(config); await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
}, 60000);
beforeEach(async () => {
  // Only this fresh private fixture is touched; no operator/user datastore.
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw("UPDATE sources SET archived=false WHERE id='default'");
  const setup = await sourceProfile('default'); approval = setup.profile; bearer = setup.token; clientSecret = setup.secret;
});
afterAll(async () => {
  await disposePersistenceConsumer(engine); await engine.disconnect(); await rm(directory, { recursive: true, force: true });
}, 60000);

test('native current OAuth creates a real measured empty proof and no canonical/provider work', async () => {
  const api = make(); expect(await api.status(bearer)).toMatchObject({ state: 'uninitialized' });
  const ready = await api.initialize(bearer);
  if (ready.state !== 'ready' || typeof ready.gateId !== 'number') throw new Error('Expected a materialized native ownership gate');
  expect(ready).toMatchObject({ state: 'ready', sourceId: 'default', sourceIncarnation: approval.sourceIncarnation, protocol: EXTRACTION_OWNER_PROTOCOL });
  const [row] = await engine.executeRaw<{ id: number; data: Record<string, unknown>; submission_authority: Record<string, unknown> }>('SELECT id,data,submission_authority FROM minion_jobs WHERE idempotency_key=$1', [ownerDomainKey(approval.sourceIncarnation)]);
  expect(row.id).toBe(ready.gateId); expect(row.submission_authority).toMatchObject({ kind: EXTRACTION_OWNER_KIND, controlDigest: digest(row.data) });
  const [file] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE job_id=$1 AND filename=$2', [ready.gateId, OWNER_DOMAIN_PROOF_FILE]);
  const proof = JSON.parse(Buffer.from(file.content).toString());
  expect(proof).toMatchObject({ privateParentRows: 0, privateChildRows: 0, eventIndexRows: 0, mode: 'require-empty', sourceIncarnation: approval.sourceIncarnation });
  expect(ready.proofDigest).toBe(digest(proof)); expect(JSON.stringify(proof)).not.toContain(bearer);
  expect(await readQualifiedOwnerDomain(engine, approval)).toEqual(ready);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
  expect(Object.keys(api).sort()).toEqual(['initialize', 'status']);
});

test('default-off and caller-supplied proof never start a measurement', async () => {
  const off = createExtractionOwnerInitializer(engine, { approval });
  await expect(off.initialize(bearer)).rejects.toMatchObject({ code: 'permission_denied' });
  const api = make();
  await expect((api.initialize as (...args: unknown[]) => Promise<unknown>)(bearer, { proof: 'ready', force: true }))
    .rejects.toMatchObject({ code: 'invalid_params' });
  expect(await allControls()).toHaveLength(0); expect(await attachments()).toHaveLength(0);
});

test('protected approval is captured once and source incarnation cannot be replaced by input', async () => {
  const mutable = { ...approval }; const api = createExtractionOwnerInitializer(engine, { enabled: true, approval: mutable });
  mutable.sourceIncarnation = randomUUID(); mutable.clientId = randomUUID();
  expect(await api.initialize(bearer)).toMatchObject({ sourceIncarnation: approval.sourceIncarnation });
  const wrong = createExtractionOwnerInitializer(engine, { enabled: true, approval: { ...approval, sourceIncarnation: randomUUID() } });
  await expect(wrong.initialize(bearer)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await allControls()).toHaveLength(1);
});

test('existing gate replay is historical proof even after later private work', async () => {
  const api = make(); const ready = await api.initialize(bearer); const beforeFiles = await attachments();
  const slug = `input/${randomUUID()}`;
  await engine.putPage(slug, { type: 'note', title: 'Synthetic input', compiled_truth: 'A sufficiently long synthetic narrative to construct a genuine unindexed generic private job without any provider call.' }, { sourceId: 'default' });
  let providerCalls = 0;
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [{ clientId: approval.clientId, sourceId: 'default',
    roles: ['scheduler', 'worker'], task: 'synthetic-empty-plan', inputPrefixes: ['input/'], recipe: { version: 1,
      model: 'test:owner-domain', maxFacts: 10, maxTokens: 4000, promptAppendix: null, junkFilter: true,
      notability: ['high', 'medium', 'low'], visibility: 'private', provenance: 'mcp:put_page' } }],
    provider: async () => { providerCalls++; throw new Error('Initializer must not invoke this provider'); } });
  await generic.start(bearer, { requestId: randomUUID(), slug, task: 'synthetic-empty-plan' });
  const rows = await allControls(); const files = await attachments();
  expect(await api.initialize(bearer)).toEqual(ready); expect(await api.status(bearer)).toEqual(ready);
  expect(await allControls()).toEqual(rows); expect(await attachments()).toEqual(files);
  expect((await attachments()).filter(row => row.filename === OWNER_DOMAIN_PROOF_FILE)).toEqual(beforeFiles);
  expect(providerCalls).toBe(0);
  expect((await attachments()).filter((row: unknown) => JSON.stringify(row).includes(OWNER_DOMAIN_PROOF_FILE))).toHaveLength(1);
});

test('global parent inventory cannot be hidden by missing source or authority details', async () => {
  // A non-null version header honors the native insertion protocol; it is NOT
  // trusted worker authority (kind/client/source are deliberately absent).
  await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,data,submission_authority)
    VALUES('synthetic-old-parent',$1,'{}'::jsonb,'{"version":1}'::jsonb)`, [EXTRACTION_QUEUE]);
  const before = await allControls();
  await expect(make().initialize(bearer)).rejects.toMatchObject({ code: 'ownership_domain_not_empty' });
  expect(await allControls()).toEqual(before); expect(await attachments()).toHaveLength(0);
});

test('gate-only multi-source bootstrap works while private parent inventory remains empty', async () => {
  await make().initialize(bearer);
  const id = `synthetic-${randomUUID().slice(0, 12)}`;
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$2)', [id, id]);
  const second = await sourceProfile(id);
  const api = createExtractionOwnerInitializer(engine, { enabled: true, approval: second.profile });
  expect(await api.initialize(second.token)).toMatchObject({ state: 'ready', sourceId: id });
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE queue=$1', [EXTRACTION_OWNER_QUEUE])).toHaveLength(2);
  await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,data,submission_authority)
    VALUES('synthetic-new-private',$1,'{}'::jsonb,'{"version":1}'::jsonb)`, [EXTRACTION_QUEUE]);
  const next = `synthetic-${randomUUID().slice(0, 12)}`; await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$2)', [next, next]);
  const later = await sourceProfile(next);
  await expect(createExtractionOwnerInitializer(engine, { enabled: true, approval: later.profile }).initialize(later.token))
    .rejects.toMatchObject({ code: 'ownership_domain_not_empty' });
});

test.each(['revoke', 'readonly', 'operation', 'archive'] as const)('current native %s denies initialization before control writes', async mode => {
  if (mode === 'revoke') await oauth.revokeToken((await oauth.clientsStore.getClient(approval.clientId))!, { token: bearer });
  if (mode === 'readonly') await oauth.rescopeClient(approval.clientId, { scopes: ['read'] });
  if (mode === 'operation') await oauth.rescopeClient(approval.clientId, { allowedOperations: ['get_page'] });
  if (mode === 'archive') await engine.executeRaw("UPDATE sources SET archived=true WHERE id='default'");
  await expect(make().initialize(bearer)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await allControls()).toHaveLength(0); expect(await attachments()).toHaveLength(0);
});

test('status accepts current read-only native grant without any job or attachment mutation', async () => {
  const api = make(); const ready = await api.initialize(bearer);
  await oauth.rescopeClient(approval.clientId, { scopes: ['read'], allowedOperations: [] });
  const reader = (await oauth.exchangeClientCredentials(approval.clientId, clientSecret, 'read')).access_token;
  const rows = await allControls(); const files = await attachments();
  expect(await api.status(reader)).toEqual(ready); expect(await allControls()).toEqual(rows); expect(await attachments()).toEqual(files);
  await expect(api.initialize(reader)).rejects.toMatchObject({ code: 'permission_denied' });
});

test('foreign valid service token is not protected initializer authority', async () => {
  const other = await sourceProfile('default');
  await expect(make().initialize(other.token)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(make().status(other.token)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await allControls()).toHaveLength(0);
});

test('changed epoch or damaged proof cannot overwrite an original gate', async () => {
  const api = make(); const ready = await api.initialize(bearer); const rows = await allControls();
  await expect(createExtractionOwnerInitializer(engine, { enabled: true, approval: { ...approval, deploymentEpoch: randomUUID() } }).initialize(bearer))
    .rejects.toMatchObject({ code: 'ownership_domain_conflict' });
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1', [ready.gateId]);
  await expect(api.status(bearer)).rejects.toMatchObject({ code: 'extraction_integrity' });
  await expect(api.initialize(bearer)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await allControls()).toEqual(rows);
});

test('proof-insertion database fault rolls back gate and remains the original error', async () => {
  const transaction = engine.transaction.bind(engine); const unavailable = new Error('SYNTHETIC_OWNER_PROOF_STORAGE_FAILURE');
  engine.transaction = fn => transaction(async tx => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      if (String(args[0]).includes('INSERT INTO minion_attachments')) throw unavailable;
      return Reflect.apply(target, self, args);
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
  });
  try {
    await expect(make().initialize(bearer)).rejects.toBe(unavailable);
    expect(await allControls()).toHaveLength(0); expect(await attachments()).toHaveLength(0);
  } finally { engine.transaction = transaction; }
});

test('control-key collision is integrity refusal and never a fake empty-domain proof', async () => {
  await engine.executeRaw(`INSERT INTO minion_jobs(name,queue,data,submission_authority,idempotency_key)
    VALUES('synthetic-public-collision','default','{}'::jsonb,'{"version":1}'::jsonb,$1)`, [ownerDomainKey(approval.sourceIncarnation)]);
  const rows = await allControls();
  await expect(make().initialize(bearer)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await allControls()).toEqual(rows); expect(await attachments()).toHaveLength(0);
});

test('native primary-key collision rolls back without replacing the existing public row', async () => {
  const [publicRow] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,data,submission_authority)
    VALUES('synthetic-id-collision','default','{}'::jsonb,'{"version":1}'::jsonb) RETURNING id`);
  const rows = await allControls();
  await engine.executeRaw("SELECT setval('minion_jobs_id_seq',$1::bigint,false)", [publicRow.id]);
  try {
    await expect(make().initialize(bearer)).rejects.toMatchObject({ code: 'ownership_domain_conflict' });
    expect(await allControls()).toEqual(rows); expect(await attachments()).toHaveLength(0);
  } finally {
    await engine.executeRaw("SELECT setval('minion_jobs_id_seq',(SELECT COALESCE(max(id),0)+1 FROM minion_jobs),false)");
  }
});

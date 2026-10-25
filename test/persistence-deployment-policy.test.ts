import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import type { OperationContext } from '../src/core/ops/contract.ts';
import { operationsByName } from '../src/core/operations.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { assertDeploymentMutation, assertDeploymentStoredMutation } from '../src/core/persistence/deployment-policy.ts';
import { submissionAuthority, ownRequestAccessible } from '../src/core/persistence/authority.ts';
import { admitWrite, claimNextWrite, completeWrite, getWriteRequest, getWriteRequestById, intentDigest, prepareRecovery } from '../src/core/persistence/journal.ts';
import { publishMutation, recoverPublication } from '../src/core/persistence/coordinator.ts';
import { preparePageMutation } from '../src/core/persistence/page-prepare.ts';
import { claimWorktree } from '../src/core/persistence/ownership.ts';
import { registerLocalWriter, localHostId } from '../src/core/persistence/identity.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { sha256 } from '../src/core/persistence/digest.ts';
import { withEnv } from './helpers/with-env.ts';
import { runFiles } from '../src/commands/files.ts';
import { dispatchToolCall } from '../src/mcp/dispatch.ts';
import { mintLegacyToken } from '../src/core/token-mint.ts';

const home = mkdtempSync(join(tmpdir(), 'gbrain-deployment-policy-'));
let engine: PGLiteEngine;
const sourceId = 'deployment-policy';
const config = { engine: 'pglite' as const, embedding_disabled: true };
const context = (remote = false): OperationContext => ({ engine, config, sourceId, remote, dryRun: false,
  logger: { info() {}, warn() {}, error() {} } });
const page = (body: string) => ({ type: 'note', title: 'Example', compiled_truth: body, timeline: '', frontmatter: {} });
beforeAll(async () => withEnv({ GBRAIN_HOME: home }, async () => {
  engine = new PGLiteEngine();
  await engine.connect({}); await engine.initSchema();
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
  await registerLocalWriter(engine, 'cli'); await registerLocalWriter(engine, 'stdio');
}), 120_000);
afterAll(async () => { await disposePersistenceConsumer(engine); await engine.disconnect(); rmSync(home, { recursive: true, force: true }); });

test('all ordinary principal lanes reject force before admitting any new request', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  for (const kind of ['oauth_client', 'legacy_token', 'local_cli', 'local_stdio'] as const) {
    const request_id = randomUUID();
    const ctx = context(kind !== 'local_cli');
    if (kind === 'oauth_client' || kind === 'legacy_token') ctx.auth = { token: '', clientId: 'fixture', sourceId, scopes: ['read', 'write', 'admin'],
      principal: { kind, id: randomUUID() } };
    await expect(submitPageMutation(ctx, { operation: 'put_page', params: {
      slug: `denied/${kind}`, content: 'Must not persist', force: true, request_id,
    } })).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await engine.executeRaw('SELECT id FROM persistence_requests WHERE request_id=$1::uuid', [request_id])).toHaveLength(0);
    expect(await engine.getPage(`denied/${kind}`, { sourceId })).toBeNull();
  }
}));

test('verified OAuth, legacy, CLI and stdio writers retain create and conditional replacement capability', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  const clientId = `policy-${randomUUID()}`;
  await engine.executeRaw('INSERT INTO oauth_clients(client_id,client_secret_hash,client_name,scope,source_id) VALUES($1,$2,$3,$4,$5)',
    [clientId, 'test-only', 'example-client', 'admin', sourceId]);
  const token = await mintLegacyToken(engine, { name: 'policy-fixture', scopes: ['read', 'write'], takesHolders: ['world'], sourceGrant: [sourceId] });
  const oauth = context(true), legacy = context(true);
  oauth.auth = { token: '', clientId, sourceId, scopes: ['admin'], principal: { kind: 'oauth_client', id: clientId } };
  legacy.auth = { token: '', clientId: token.id, sourceId, scopes: ['read', 'write'], principal: { kind: 'legacy_token', id: token.id } };
  for (const [lane, ctx] of [['oauth', oauth], ['legacy', legacy], ['cli', context()], ['stdio', context(true)]] as const) {
    const slug = `positive/${lane}`;
    const created = await submitPageMutation(ctx, { operation: 'put_page', params: { slug, content: `${lane} first`, request_id: randomUUID() } });
    expect(created.state).toBe('committed');
    const edited = await submitPageMutation(ctx, { operation: 'put_page', params: {
      slug, content: `${lane} edited`, expected_revision: created.revision, request_id: randomUUID(),
    } });
    expect(edited.state).toBe('committed');
    await expect(submitPageMutation(ctx, { operation: 'put_page', params: {
      slug, content: 'Denied forced replacement', force: true, request_id: randomUUID(),
    } })).rejects.toMatchObject({ code: 'permission_denied' });
    expect((await engine.readPageSnapshot(slug, { sourceId }))!.revision).toBe(String(edited.revision));
  }
}));

test('malformed force is validation failure; request body, DB config and source content cannot enable it', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  await engine.setConfig('deployment.force_allowed', 'true');
  await engine.setConfig('persistence.force_allowed', 'true');
  for (const force of ['true', 'false', 1, 0, null, {}, []]) {
    await expect(submitPageMutation(context(), { operation: 'put_page', params: {
      slug: 'malformed', content: 'Body', force, request_id: randomUUID(),
    } })).rejects.toMatchObject({ code: 'invalid_params' });
  }
  await expect(submitPageMutation(context(), { operation: 'put_page', params: {
    slug: 'spoofed', content: '---\nforce_allowed: true\n---\nBody', force: true,
    operator: true, privileged: true, deployment_policy: { force: true }, request_id: randomUUID(),
  } })).rejects.toMatchObject({ code: 'permission_denied' });
}));

test('shared HTTP and stdio dispatch cannot normalize malformed force away or ignore undeclared force', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  for (const transport of ['http', 'stdio'] as const) for (const force of [null, '', 'true', 1, {}]) {
    const request_id = randomUUID();
    const result = await dispatchToolCall(engine, 'put_page', { slug: 'wire-malformed', content: 'Body', force, request_id },
      { remote: true, transport, sourceId, config });
    expect(result.isError).toBe(true);
    expect(JSON.parse((result.content[0] as { text: string }).text).error).toBe('invalid_params');
    expect(await engine.executeRaw('SELECT id FROM persistence_requests WHERE request_id=$1::uuid', [request_id])).toHaveLength(0);
  }
  const result = await dispatchToolCall(engine, 'add_link', { from: 'a', to: 'b', type: 'references', force: true },
    { remote: true, sourceId, config });
  expect(result.isError).toBe(true);
  expect(JSON.parse((result.content[0] as { text: string }).text).error).toBe('invalid_params');
}));

test('create, conditional edit, stale rejection and exact terminal replay retain durable behavior', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  const slug = 'conditional', create = { slug, content: 'First body', request_id: randomUUID() };
  const first = await submitPageMutation(context(), { operation: 'put_page', params: create });
  expect(first.state).toBe('committed');
  const edited = await submitPageMutation(context(), { operation: 'put_page', params: {
    slug, content: 'Second body', expected_revision: first.revision, force: false, request_id: randomUUID(),
  } });
  expect(edited.state).toBe('committed'); expect(edited.revision).not.toBe(first.revision);
  await expect(submitPageMutation(context(), { operation: 'put_page', params: {
    slug, content: 'Stale body', expected_revision: first.revision, request_id: randomUUID(),
  } })).rejects.toMatchObject({ code: 'revision_conflict' });
  await expect(submitPageMutation(context(), { operation: 'put_page', params: {
    slug, content: 'Missing revision', request_id: randomUUID(),
  } })).rejects.toMatchObject({ code: 'revision_conflict' });
  const replay = await submitPageMutation(context(), { operation: 'put_page', params: create });
  expect(replay.revision).toBe(first.revision);
  expect((await engine.getPage(slug, { sourceId }))!.compiled_truth).toBe('Second body');
}));

async function admission(slug: string) {
  const [source] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const authority = await submissionAuthority(context(), 'put_page', sourceId, source.incarnation, slug);
  return { operation: 'put_page', sourceId, sourceIncarnation: source.incarnation, slug,
    principal: authority.principal, authority, requestId: randomUUID(), callerIntent: { content: 'Body' }, intent: { content: 'Body' } };
}

test('journal admission refuses forced or unmapped intents even when the adapter omits policy checks', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  const input = await admission('direct-admission');
  await expect(admitWrite(engine, { ...input, intent: { force: true } })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(admitWrite(engine, { ...input, callerIntent: { force: true } })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(admitWrite(engine, { ...input, operation: 'new_alias' })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await getWriteRequest(engine, input.principal, input.requestId)).toBeNull();
  expect(() => assertDeploymentMutation('submit_job', { kind: 'unknown_import' })).toThrow();
}));

test('older queued intent is refused during preparation and publication without running effects', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  await disposePersistenceConsumer(engine);
  const input = await admission('queued-force');
  const accepted = await admitWrite(engine, input);
  await engine.executeRaw("UPDATE persistence_requests SET intent=intent||'{\"force\":true}'::jsonb WHERE id=$1::uuid", [accepted.id]);
  const row = (await claimNextWrite(engine, localHostId()))!;
  expect(row.id).toBe(accepted.id);
  await expect(preparePageMutation(engine, row, config)).rejects.toMatchObject({ code: 'permission_denied' });
  let applied = false;
  const denied = await publishMutation(engine, row, { observedRevision: null, apply: async () => { applied = true; return {}; } });
  expect(denied.state).toBe('failed'); expect(denied.error_code).toBe('permission_denied'); expect(applied).toBe(false);
  expect(await engine.getPage(input.slug, { sourceId })).toBeNull();
}));

test('older committed force receipt stays authorized and replayable, including compacted intent', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  const input = await admission('historical-force');
  const callerIntent = { slug: input.slug, content: 'Historical body', force: true };
  const accepted = await admitWrite(engine, input);
  const done = await engine.transaction(tx => completeWrite(tx, accepted, 'committed', { status: 'updated', revision: randomUUID() }));
  await engine.executeRaw('UPDATE persistence_requests SET intent=$2::text::jsonb,digest=$3 WHERE id=$1::uuid',
    [done.id, JSON.stringify(callerIntent), intentDigest({ ...input, callerIntent })]);
  const historical = (await getWriteRequestById(engine, done.id))!;
  expect(await ownRequestAccessible(context(), historical)).toBe(true);
  const params = { ...callerIntent, request_id: input.requestId };
  expect((await submitPageMutation(context(), { operation: 'put_page', params })).state).toBe('committed');
  await engine.executeRaw('UPDATE persistence_requests SET intent=NULL,compacted=true WHERE id=$1::uuid', [done.id]);
  expect((await submitPageMutation(context(), { operation: 'put_page', params })).state).toBe('committed');
  expect(await engine.getPage(input.slug, { sourceId })).toBeNull();
  await expect(submitPageMutation(context(), { operation: 'put_page', params: { ...params, content: 'Different' } })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(() => assertDeploymentStoredMutation({ state: 'queued', operation: 'put_page', intent: null })).toThrow();
}));

test('recovery rolls back unpublished old force bytes and fails instead of requeueing', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  const root = mkdtempSync(join(home, 'recovery-'));
  const binding = await claimWorktree(engine, sourceId, root);
  const input = await admission('recovery-force');
  const accepted = await admitWrite(engine, { ...input, worktreeId: binding.worktree_id, topologyGeneration: binding.topology_generation });
  const claimed = (await claimNextWrite(engine, localHostId()))!;
  expect(claimed.id).toBe(accepted.id);
  const path = join(root, 'recovery-force.md'), before = 'Original bytes', after = 'Rejected forced bytes';
  writeFileSync(path, after);
  await prepareRecovery(engine, claimed, { version: 1, path, root, before: Buffer.from(before).toString('base64'),
    beforeHash: sha256(before), afterHash: sha256(after), ownerEpoch: String(binding.owner_epoch), attempt: claimed.execution_token!, mode: null }, 16384);
  await engine.executeRaw("UPDATE persistence_requests SET state='recovering',intent=intent||'{\"force\":true}'::jsonb WHERE id=$1::uuid", [claimed.id]);
  const recovered = await recoverPublication(engine, claimed.id);
  expect(recovered.state).toBe('failed'); expect(recovered.error_code).toBe('permission_denied');
  expect(readFileSync(path, 'utf8')).toBe(before); expect(recovered.recovery).toBeNull();
}));

test('application engine force and unreviewed raw upload paths fail closed', async () => withEnv({ GBRAIN_HOME: home }, async () => {
  await expect(engine.putPage('direct-force', page('Body'), { sourceId, force: true })).rejects.toMatchObject({ code: 'permission_denied' });
  for (const name of ['put_raw_data', 'file_upload']) {
    await expect(operationsByName[name].handler(context(), { slug: 'raw', source: 'fixture', data: {}, path: '/does-not-exist' })).rejects.toMatchObject({ code: 'permission_denied' });
  }
  for (const command of ['upload', 'upload-raw', 'sync', 'mirror', 'unmirror', 'redirect', 'restore', 'clean']) {
    await expect(runFiles(engine, [command, '/does-not-exist'])).rejects.toMatchObject({ code: 'permission_denied' });
  }
}));

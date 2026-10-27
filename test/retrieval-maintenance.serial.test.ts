import { beforeAll, afterAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { isValidSourceId } from '../src/core/source-id.ts';
import { OperationError } from '../src/core/ops/contract.ts';
import { PageRevisionConflictError } from '../src/core/page-state/types.ts';
import { installPageProjection, readProjectionSnapshot, rebuildPendingPageProjections } from '../src/core/page-state/projections.ts';
import { runPersistenceAdministration } from '../src/core/persistence/administration.ts';
import { registerLocalWriter, withVerifiedLocalRegistration, localHostId, revokeLocalWriter } from '../src/core/persistence/identity.ts';
import { admitWrite, claimNextWrite, getWriteRequest } from '../src/core/persistence/journal.ts';
import { cancelWriteRequest } from '../src/core/persistence/control.ts';
import { prepareRetrievalMaintenance } from '../src/core/persistence/retrieval-maintenance-prepare.ts';
import { publishMutation } from '../src/core/persistence/coordinator.ts';
import { assertDeploymentOperation } from '../src/core/persistence/deployment-policy.ts';
import { runPersistenceEffects } from '../src/core/persistence/effects.ts';
import { RETRIEVAL_MAINTENANCE } from '../src/core/persistence/retrieval-maintenance-policy.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { withEnv } from './helpers/with-env.ts';

let engine: PGLiteEngine;
beforeAll(async () => { engine = new PGLiteEngine(); await engine.connect({}); await engine.initSchema(); }, 60_000);
afterAll(async () => { await engine.disconnect(); });
const authored = (body: string) => ({ type: 'note', title: 'Retrieval test', compiled_truth: body, timeline: 'Original timeline', frontmatter: {} });
async function fixture(run: (f: Awaited<ReturnType<typeof setup>>) => Promise<void>) {
  const home = mkdtempSync(join(tmpdir(), 'retrieval-maintenance-'));
  try { await withEnv({ GBRAIN_HOME: home, DATABASE_URL: undefined, GBRAIN_DATABASE_URL: undefined }, async () => {
    const f = await setup();
    try { await run(f); }
    finally {
      const pending = await engine.executeRaw<{ request_id: string }>("SELECT request_id FROM persistence_requests WHERE principal_id=$1 AND state IN ('queued','running')", [f.registration.id]);
      for (const row of pending) await cancelWriteRequest(engine, f.principal, row.request_id);
    }
  }); } finally { rmSync(home, { recursive: true, force: true }); }
}
async function setup() {
  const sourceId = `retrieval-${randomUUID().replaceAll('-', '').slice(0, 20)}`;
  expect(isValidSourceId(sourceId)).toBe(true);
  expect(sourceId.length).toBeLessThanOrEqual(32);
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
  await engine.putPage('item', authored('Original science content'), { sourceId });
  const snapshot = (await readProjectionSnapshot(engine, 'item', sourceId, { allowUnsealed: true }))!;
  await installPageProjection(engine, snapshot, [{ chunk_index: 0, chunk_text: 'Original science content', chunk_source: 'compiled_truth' }], { seal: true });
  await engine.executeRaw("UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id=$1", [sourceId]);
  await engine.executeRaw("INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason) SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation' FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1 ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation'", [sourceId]);
  const registration = await registerLocalWriter(engine, 'cli');
  const principal = { kind: 'local_cli' as const, id: registration.id };
  const admin = (params: Record<string, unknown>) => withVerifiedLocalRegistration(engine, registration, () => runPersistenceAdministration(engine, 'retrieval_rebuild', params));
  const preview = await admin({ action: 'preview', source_id: sourceId, slug: 'item' });
  const input: Record<string, unknown> & { request_id: string } = { ...preview, action: 'admit', request_id: randomUUID(), plan_sha256: 'a'.repeat(64) };
  delete (input as Record<string, unknown>).provider_calls;
  const enroll = () => admin(input);
  const claim = async () => {
    const claimed = await claimNextWrite(engine, localHostId());
    expect(claimed?.principal_id).toBe(registration.id);
    if (!claimed) throw new Error('Missing native claim');
    return claimed;
  };
  return { sourceId, registration, principal, admin, input, enroll, claim };
}

test('unadmitted activation holds original chunks; ordinary canonical changes still rebuild', () => fixture(async f => {
  const before = await engine.getChunks('item', { sourceId: f.sourceId, includeUnsealed: true });
  await rebuildPendingPageProjections(engine, 100);
  expect(await engine.getChunks('item', { sourceId: f.sourceId, includeUnsealed: true })).toEqual(before);
  expect((await engine.readPageSnapshot('item', { sourceId: f.sourceId }))?.page.text_projection_revision).toBeNull();
  await engine.putPage('ordinary', authored('Fresh authored keyword'), { sourceId: f.sourceId });
  await rebuildPendingPageProjections(engine, 100);
  expect(await engine.searchKeyword('authored', { sourceId: f.sourceId })).toHaveLength(1);
}));

test('trusted maintenance atomically enrolls derived work and replays without canonical mutation', () => fixture(async f => {
  const before = await engine.readPageSnapshot('item', { sourceId: f.sourceId });
  await f.enroll();
  const claimed = await f.claim();
  const done = await publishMutation(engine, claimed, await prepareRetrievalMaintenance(engine, claimed), localHostId());
  expect(done.state).toBe('committed');
  expect(done.outcome?.maintenance).toMatchObject({ enrollment: 'committed', embedding: 'budget_required' });
  expect(await engine.readPageSnapshot('item', { sourceId: f.sourceId })).toEqual(before);
  const effects = await engine.executeRaw('SELECT * FROM persistence_effects WHERE request_id=$1::uuid', [claimed.id]);
  expect(effects).toHaveLength(1);
  expect(effects[0].kind).toBe('embedding');
  await rebuildPendingPageProjections(engine, 100);
  const sealed = (await engine.readPageSnapshot('item', { sourceId: f.sourceId }))!;
  expect(sealed.revision).toBe(before!.revision);
  expect(sealed.page.text_projection_revision).toBe(sealed.revision);
  const replay = await f.enroll();
  expect(replay.write_request).toMatchObject({ state: 'committed', request_id: f.input.request_id });
  expect(await engine.executeRaw('SELECT id FROM persistence_effects WHERE request_id=$1::uuid', [claimed.id])).toHaveLength(1);
  let calls = 0;
  await runPersistenceEffects(engine, {} as GBrainConfig, { hostId: localHostId(), limit: 20,
    embedding: { model: 'synthetic:test', signature: 'synthetic', embed: async texts => { calls++; return texts.map(() => new Float32Array([1, 0, 0])); } } });
  expect(calls).toBe(0);
  expect((await engine.executeRaw('SELECT error_code FROM persistence_effects WHERE request_id=$1::uuid', [claimed.id]))[0].error_code).toBe('maintenance_budget_required');
  await expect(f.admin({ ...f.input, plan_sha256: 'b'.repeat(64) })).rejects.toMatchObject({ code: 'idempotency_conflict' });
}));

test('ordinary grants and fabricated durable authority cannot admit maintenance', () => fixture(async f => {
  await expect(runPersistenceAdministration(engine, 'retrieval_rebuild', f.input)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(() => assertDeploymentOperation({ name: RETRIEVAL_MAINTENANCE, scope: 'write', mutating: true }, f.input)).toThrow(OperationError);
  await f.enroll();
  const original = (await getWriteRequest(engine, f.principal, f.input.request_id))!;
  await expect(admitWrite(engine, { principal: f.principal, operation: RETRIEVAL_MAINTENANCE,
    sourceId: f.sourceId, sourceIncarnation: original.source_incarnation, slug: 'item', pageId: original.page_id,
    requestId: randomUUID(), callerIntent: original.intent!, intent: original.intent!, authority: original.authority })).rejects.toMatchObject({ code: 'permission_denied' });
  const remote = await registerLocalWriter(engine, 'stdio');
  await expect(withVerifiedLocalRegistration(engine, remote, () => runPersistenceAdministration(engine, 'retrieval_rebuild', f.input))).rejects.toMatchObject({ code: 'permission_denied' });
}));

test('stale before admission and queued publication CAS retain original intent without enrollment', () => fixture(async f => {
  await f.enroll();
  const claimed = await f.claim();
  const prepared = await prepareRetrievalMaintenance(engine, claimed);
  await engine.putPage('item', authored('A newer author body'), { sourceId: f.sourceId });
  const done = await publishMutation(engine, claimed, prepared, localHostId());
  expect(done.state).toBe('conflict');
  expect(done.outcome?.revision_conflict).toEqual({ expected_revision: f.input.expected_revision,
    current_revision: (await engine.readPageSnapshot('item', { sourceId: f.sourceId }))!.revision });
  expect(await engine.executeRaw('SELECT id FROM persistence_effects WHERE request_id=$1::uuid', [claimed.id])).toEqual([]);
  await expect(f.admin({ ...f.input, request_id: randomUUID() })).rejects.toBeInstanceOf(PageRevisionConflictError);
  expect((await engine.readPageSnapshot('item', { sourceId: f.sourceId }))?.page.compiled_truth).toBe('A newer author body');
}));

test('enrollment and effect rows roll back together at native before-commit failure', () => fixture(async f => {
  await f.enroll();
  const claimed = await f.claim();
  let boundaryHit = false;
  const done = await publishMutation(engine, claimed, await prepareRetrievalMaintenance(engine, claimed), localHostId(), {
    boundary: async name => { if (name === 'before_commit') { boundaryHit = true; throw new OperationError('storage_error', 'Synthetic atomicity boundary'); } },
  });
  expect(boundaryHit).toBe(true);
  expect(done).toMatchObject({ state: 'failed', error_code: 'storage_error', error_message: 'Synthetic atomicity boundary' });
  expect(await engine.executeRaw('SELECT id FROM persistence_effects WHERE request_id=$1::uuid', [claimed.id])).toEqual([]);
  expect((await engine.executeRaw('SELECT reason FROM page_projection_jobs WHERE source_incarnation=$1::uuid AND slug=$2', [claimed.source_incarnation, 'item']))[0].reason).toBe('protocol_activation');
}));

test('unsupported kind/context and configuration replacement refuse before admission', () => fixture(async f => {
  await engine.executeRaw("UPDATE pages SET page_kind='code' WHERE source_id=$1", [f.sourceId]);
  await expect(f.enroll()).rejects.toMatchObject({ code: 'invalid_params' });
  await engine.executeRaw("UPDATE pages SET page_kind='markdown',contextual_retrieval_mode='per_chunk_synopsis' WHERE source_id=$1", [f.sourceId]);
  await expect(f.enroll()).rejects.toMatchObject({ code: 'invalid_params' });
  await engine.executeRaw("UPDATE pages SET contextual_retrieval_mode='title' WHERE source_id=$1", [f.sourceId]);
  // Native metadata writes advance the page revision. The original request must
  // fail that CAS before configuration comparison; never refresh its intent.
  await expect(f.enroll()).rejects.toBeInstanceOf(PageRevisionConflictError);
  const preview = await f.admin({ action: 'preview', source_id: f.sourceId, slug: 'item' });
  const configInput = { ...f.input, ...preview }; delete configInput.provider_calls;
  const [previous] = await engine.executeRaw<{ value: string }>("SELECT value FROM config WHERE key='contextual_retrieval.mode'");
  try {
    await engine.executeRaw("INSERT INTO config(key,value) VALUES('contextual_retrieval.mode',$1) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value", [previous?.value === 'title' ? 'none' : 'title']);
    await expect(f.admin(configInput)).rejects.toMatchObject({ code: 'invalid_params' });
  } finally {
    if (previous) await engine.executeRaw("UPDATE config SET value=$1 WHERE key='contextual_retrieval.mode'", [previous.value]);
    else await engine.executeRaw("DELETE FROM config WHERE key='contextual_retrieval.mode'");
  }
  expect(await getWriteRequest(engine, f.principal, f.input.request_id)).toBeNull();
}));

test('revocation after admission cannot authorize later enrollment', () => fixture(async f => {
  await f.enroll();
  const claimed = await f.claim();
  const prepared = await prepareRetrievalMaintenance(engine, claimed);
  await revokeLocalWriter(engine, f.registration.id);
  const done = await publishMutation(engine, claimed, prepared, localHostId());
  expect(done.state).toBe('failed');
  expect(done.error_code).toBe('permission_denied');
  expect(await engine.executeRaw('SELECT id FROM persistence_effects WHERE request_id=$1::uuid', [claimed.id])).toEqual([]);
}));

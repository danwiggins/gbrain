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
import { reserveMaintenanceAttempt, guardMaintenanceInstallation } from '../src/core/persistence/retrieval-budget.ts';
import { claimPersistenceEffect, retryEffect, failEffect } from '../src/core/persistence/effect-journal.ts';
import type { PersistenceEffect } from '../src/core/persistence/effect-model.ts';
import { resolveActiveEmbeddingColumnFromEngine } from '../src/core/search/embedding-column.ts';
import { wrapChunkTextsForStoredMode } from '../src/core/embedding-context.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { withEnv } from './helpers/with-env.ts';
import { BudgetExhausted } from '../src/core/budget/budget-tracker.ts';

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

const budget = (attempts = 2, bytes = 1024 * 1024) => ({ version: 1, max_page_attempts: attempts, max_input_bytes: bytes });
async function armedEnrollment(f: Awaited<ReturnType<typeof setup>>, limits = budget()) {
  f.input.attempt_budget = limits; await f.enroll();
  const row = await f.claim();
  expect((await publishMutation(engine, row, await prepareRetrievalMaintenance(engine, row), localHostId())).state).toBe('committed');
  await rebuildPendingPageProjections(engine, 100);
  const [effect] = await engine.executeRaw<PersistenceEffect>('SELECT * FROM persistence_effects WHERE request_id=$1::uuid AND kind=$2', [row.id, 'embedding']);
  if (!effect) throw new Error('Missing native maintenance effect');
  return { row, effect };
}
async function syntheticProfile() {
  const column = await resolveActiveEmbeddingColumnFromEngine(engine);
  const [actual] = await engine.executeRaw<{ type: string }>("SELECT format_type(atttypid,atttypmod) AS type FROM pg_attribute WHERE attrelid='content_chunks'::regclass AND attname=$1", [column.name]);
  if (!actual || !actual.type.endsWith(`(${column.dimensions})`)) throw new Error('The fixture requires the actual finite vector dimension');
  return { model: 'synthetic:retrieval-budget', signature: `synthetic:retrieval-budget:${column.dimensions}`,
    vectors: (texts: readonly string[]) => texts.map(() => { const vector = new Float32Array(column.dimensions); vector[0] = 1; return vector; }) };
}
const effectFor = async (id: string | number) => (await engine.executeRaw<PersistenceEffect>('SELECT * FROM persistence_effects WHERE id=$1', [id]))[0];

test('explicit malformed budgets fail before admission; an old UUID cannot be silently armed', () => fixture(async f => {
  for (const invalid of [null, undefined, {}, budget(0), budget(9), budget(1, 0), budget(1, 16 * 1024 * 1024 + 1), { ...budget(), extra: true }]) {
    f.input.attempt_budget = invalid;
    await expect(f.enroll()).rejects.toMatchObject({ code: 'invalid_params' });
    expect(await getWriteRequest(engine, f.principal, f.input.request_id)).toBeNull();
  }
  delete f.input.attempt_budget; await f.enroll();
  f.input.attempt_budget = budget();
  await expect(f.enroll()).rejects.toMatchObject({ code: 'idempotency_conflict' });
}));

test('armed DI reserves durably before callback and installs via native CAS without canonical edits', () => fixture(async f => {
  const before = await engine.readPageSnapshot('item', { sourceId: f.sourceId });
  const { effect } = await armedEnrollment(f); const profile = await syntheticProfile();
  expect((await readProjectionSnapshot(engine, 'item', f.sourceId))?.embeddingDimensions).toBe(profile.vectors(['synthetic'])[0].length);
  let calls = 0;
  await runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId,
    embedding: { ...profile, embed: async texts => {
      calls++;
      const reserved = (await effectFor(effect.id)).data.maintenance;
      expect(reserved?.version).toBe(2);
      if (reserved?.version !== 2) throw new Error('Missing durable reservation');
      expect(reserved.attempts).toHaveLength(1);
      expect(reserved.attempts[0].input_sha256).toBe(digest(texts));
      expect(reserved.attempts[0].input_bytes).toBe(texts.reduce((n, t) => n + Buffer.byteLength(t, 'utf8'), 0));
      return profile.vectors(texts);
    } } });
  expect(calls).toBe(1); expect((await effectFor(effect.id)).state).toBe('committed');
  const after = (await engine.readPageSnapshot('item', { sourceId: f.sourceId }))!;
  expect(after.revision).toBe(before!.revision); expect(after.page.compiled_truth).toBe(before!.page.compiled_truth);
  expect((await engine.getChunks('item', { sourceId: f.sourceId })).every(c => c.embedding != null)).toBe(true);
  await runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId,
    embedding: { ...profile, embed: async texts => { calls++; return profile.vectors(texts); } } });
  expect(calls).toBe(1);
}));

test('unknown pre-dispatch reservation is not refunded and exhausted effect never invokes callback', () => fixture(async f => {
  const { effect } = await armedEnrollment(f, budget(1)); const profile = await syntheticProfile();
  const claimed = (await claimPersistenceEffect(engine, localHostId(), f.sourceId))!;
  expect(claimed.id).toBe(effect.id);
  const prepared = (await readProjectionSnapshot(engine, 'item', f.sourceId))!;
  const texts = wrapChunkTextsForStoredMode(prepared.snapshot.page, prepared.chunks);
  const attempt = await reserveMaintenanceAttempt(engine, claimed, prepared, texts, profile, localHostId());
  await expect(reserveMaintenanceAttempt(engine, claimed, prepared, texts, profile, localHostId())).rejects.toMatchObject({ code: 'maintenance_attempt_reserved' });
  await retryEffect(engine, claimed, 'synthetic_unknown_before_dispatch', 0);
  let calls = 0;
  await runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId,
    embedding: { ...profile, embed: async inputs => { calls++; return profile.vectors(inputs); } } });
  const done = await effectFor(effect.id);
  expect(calls).toBe(0); expect(done.state).toBe('failed'); expect(done.error_code).toBe('maintenance_budget_exhausted');
  if (done.data.maintenance?.version !== 2) throw new Error('Missing original budget');
  expect(done.data.maintenance.attempts).toEqual([attempt]);
}));

test('provider failures spend exactly the finite reserved attempts and preserve original projection', () => fixture(async f => {
  const { effect } = await armedEnrollment(f, budget(2)); const profile = await syntheticProfile(); let calls = 0;
  for (let i = 0; i < 3; i++) {
    await engine.executeRaw('UPDATE persistence_effects SET next_attempt_at=now() WHERE id=$1', [effect.id]);
    await runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId, limit: 1,
      embedding: { ...profile, embed: async () => { calls++; throw new Error('Synthetic provider outcome unknown'); } } });
  }
  const done = await effectFor(effect.id); expect(calls).toBe(2); expect(done.state).toBe('failed');
  if (done.data.maintenance?.version !== 2) throw new Error('Missing original budget');
  expect(done.data.maintenance.attempts).toHaveLength(2);
  expect(new Set(done.data.maintenance.attempts.map(a => a.execution_token)).size).toBe(2);
  expect((await engine.getChunks('item', { sourceId: f.sourceId })).every(c => !c.embedding)).toBe(true);
}));

test('external edit during provider callback never installs into a newer body', () => fixture(async f => {
  const { effect } = await armedEnrollment(f); const profile = await syntheticProfile(); let calls = 0;
  await runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId,
    embedding: { ...profile, embed: async texts => {
      calls++; await engine.putPage('item', authored('New external body'), { sourceId: f.sourceId }); return profile.vectors(texts);
    } } });
  expect(calls).toBe(1); const done = await effectFor(effect.id);
  expect(done.outcome).toMatchObject({ embedding: 'superseded', reason: 'revision_changed' });
  expect((await engine.readPageSnapshot('item', { sourceId: f.sourceId }))!.page.compiled_truth).toBe('New external body');
  if (done.data.maintenance?.version !== 2) throw new Error('Missing original reservation');
  expect(done.data.maintenance.attempts).toHaveLength(1);
}));

test('revocation after reservation blocks installation and another paid invocation', () => fixture(async f => {
  const { effect } = await armedEnrollment(f); const profile = await syntheticProfile(); let calls = 0;
  const run = () => runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId,
    embedding: { ...profile, embed: async (texts: string[]) => { calls++; await revokeLocalWriter(engine, f.registration.id); return profile.vectors(texts); } } });
  await run(); expect(calls).toBe(1);
  await engine.executeRaw('UPDATE persistence_effects SET next_attempt_at=now() WHERE id=$1', [effect.id]);
  await run(); expect(calls).toBe(1);
  const done = await effectFor(effect.id); expect(done.state).toBe('queued'); expect(done.error_code).toBe('permission_denied');
  expect((await engine.getChunks('item', { sourceId: f.sourceId })).every(c => !c.embedding)).toBe(true);
}));

test('reclaimed token cannot install an old reservation; original slots remain charged', () => fixture(async f => {
  const { effect } = await armedEnrollment(f); const profile = await syntheticProfile();
  const first = (await claimPersistenceEffect(engine, localHostId(), f.sourceId))!;
  const prepared = (await readProjectionSnapshot(engine, 'item', f.sourceId))!;
  const texts = wrapChunkTextsForStoredMode(prepared.snapshot.page, prepared.chunks);
  const old = await reserveMaintenanceAttempt(engine, first, prepared, texts, profile, localHostId());
  await retryEffect(engine, first, 'synthetic_ambiguous_provider', 0);
  const next = (await claimPersistenceEffect(engine, localHostId(), f.sourceId))!;
  expect(next.execution_token).not.toBe(first.execution_token);
  await expect(engine.transaction(tx => guardMaintenanceInstallation(tx, first, old, localHostId()))).rejects.toMatchObject({ code: 'write_claim_lost' });
  await reserveMaintenanceAttempt(engine, next, prepared, texts, profile, localHostId());
  const current = await effectFor(effect.id);
  if (current.data.maintenance?.version !== 2) throw new Error('Missing budget');
  expect(current.data.maintenance.attempts).toHaveLength(2); expect(current.data.maintenance.attempts[0]).toEqual(old);
  await failEffect(engine, next, 'synthetic_fixture_complete');
}));

test('a source-specific embed job leaves foreign sources and other effect kinds entirely unclaimed', () => fixture(async f => {
  const foreign = await setup(); const untouched = await armedEnrollment(foreign);
  const own = await armedEnrollment(f); const profile = await syntheticProfile();
  const [otherKind] = await engine.executeRaw<PersistenceEffect>(`INSERT INTO persistence_effects(request_id,kind,revision,data,source_id,source_incarnation)
    VALUES($1::uuid,'facts-backstop',$2::uuid,$3::text::jsonb,$4,$5::uuid) RETURNING *`,
    [own.row.id, own.row.outcome?.revision ?? own.row.intent?.expected_revision,
      JSON.stringify({ slug: 'item', page_id: own.row.page_id }), f.sourceId, own.row.source_incarnation]);
  const foreignBefore = await effectFor(untouched.effect.id); const otherBefore = await effectFor(otherKind.id);
  let calls = 0;
  await runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId, limit: 20,
    embedding: { ...profile, embed: async texts => { calls++; return profile.vectors(texts); } } });
  expect(calls).toBe(1); expect((await effectFor(own.effect.id)).state).toBe('committed');
  expect(await effectFor(untouched.effect.id)).toEqual(foreignBefore);
  expect(await effectFor(otherKind.id)).toEqual(otherBefore);
}));


test('source-job budget exhaustion remains the handler result with original reservation charged', () => fixture(async f => {
  const { effect } = await armedEnrollment(f), profile = await syntheticProfile();
  const exhausted = new BudgetExhausted('Synthetic original source-job budget exhausted', { reason: 'cost', spent: .03, cap: .02 });
  let calls = 0;
  await expect(runPersistenceEffects(engine, { engine: 'pglite' }, { hostId: localHostId(), embeddingSourceId: f.sourceId,
    embedding: { ...profile, embed: async () => { calls++; throw exhausted; } } })).rejects.toBe(exhausted);
  expect(calls).toBe(1);
  const current = await effectFor(effect.id);
  expect(current.state).toBe('queued');
  if (current.data.maintenance?.version !== 2) throw new Error('Missing original maintenance budget');
  expect(current.data.maintenance.attempts).toHaveLength(1);
  expect((await engine.getChunks('item', { sourceId: f.sourceId })).every(c => !c.embedding)).toBe(true);
}));

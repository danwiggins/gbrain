import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { mkdtempSync, rmSync } from 'node:fs';
import type { BrainEngine } from '../src/core/engine.ts';
import { createEngine } from '../src/core/engine-factory.ts';
import { OperationError, type OperationContext } from '../src/core/ops/contract.ts';
import { persistenceEngine } from '../src/core/persistence/deployment-runtime.ts';
import { createPersistenceIpcProvider } from '../src/core/persistence/provider.ts';
import { startPersistenceIpcServer, requestPersistenceOperation, type PersistenceIpcBinding, type PersistenceIpcOperation, type PersistenceIpcProvider } from '../src/core/persistence/ipc.ts';
import { readLocalWriter, withVerifiedLocalRegistration, localHostId, type LocalRegistration } from '../src/core/persistence/identity.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { submissionAuthority } from '../src/core/persistence/authority.ts';
import { normalizeDirectLinkIntent, prepareDirectLinkMutation } from '../src/core/persistence/direct-links.ts';
import { admitWrite, claimNextWrite, compactWriteReceipts, completeWrite, markRecovering, getWriteRequest, getWriteRequestById } from '../src/core/persistence/journal.ts';
import { finishUnpublishedFailure, publishMutation } from '../src/core/persistence/coordinator.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { jsonBytes } from '../src/core/persistence/digest.ts';
import { PageRevisionConflictError } from '../src/core/page-state/types.ts';
import { readRevisionConflictEvidence, copyRevisionConflictEvidence } from '../src/core/persistence/revision-evidence.ts';
import { extractToolErrorDetail, RemoteMcpError } from '../src/core/mcp-client.ts';
import { currentRetentionDecision } from '../src/core/retention-policy.ts';
import { withEnv } from './helpers/with-env.ts';

let home: string, socket: string;
let engine: BrainEngine, operator: BrainEngine;
let provider: PersistenceIpcProvider, binding: PersistenceIpcBinding, registration: LocalRegistration;
let config: { engine: 'pglite'; database_path: string };
const logger = { info() {}, warn() {}, error() {} };
const isolated = <T>(run: () => Promise<T>) => withEnv({ GBRAIN_HOME: home, GBRAIN_BRAIN_ID: 'host',
  GBRAIN_SOURCE: undefined, DATABASE_URL: undefined, GBRAIN_DATABASE_URL: undefined }, run);
const context = (): OperationContext => ({ engine: operator, config, sourceId: 'default', remote: false, dryRun: false, logger });
const revision = (value: unknown): string => { if (typeof value !== 'string') throw new Error('Actual fixture revision is missing'); return value; };

beforeAll(async () => {
  home = mkdtempSync(join(tmpdir(), 'gb-rev-evidence-'));
  socket = join(home, 'owner.sock'); config = { engine: 'pglite', database_path: join(home, 'database') };
  await isolated(async () => {
    engine = await createEngine(config); await engine.connect(config); await engine.initSchema();
    operator = persistenceEngine(engine);
    provider = await createPersistenceIpcProvider(engine, config);
    registration = await readLocalWriter(operator, 'cli');
    const started = await startPersistenceIpcServer(socket, provider);
    if (!started) throw new Error('Actual resident fixture IPC listener unavailable');
    binding = started;
  });
}, 120_000);
afterAll(async () => {
  await isolated(async () => {
    if (binding) { const closed = binding.server.listening ? once(binding.server, 'close') : Promise.resolve(); binding.close(); await closed; }
    if (engine) { await disposePersistenceConsumer(engine); await engine.disconnect(); }
  });
  if (home) rmSync(home, { recursive: true, force: true });
});
async function native(operation: PersistenceIpcOperation, params: Record<string, unknown>): Promise<Record<string, unknown>> {
  return await requestPersistenceOperation(socket, { version: 1, kind: 'operation', brain_id: provider.brainId,
    registration, operation, params, routing: { source: 'default', cwd: home } }) as Record<string, unknown>;
}
async function page(slug: string) {
  return native('put_page', { slug, content: `---\ntype: note\ntitle: Conflict evidence\n---\nOriginal ${slug}`, request_id: randomUUID() });
}
async function queued(operation: 'add_link' | 'remove_link', label: string, limitedBudget = false) {
  const from = `evidence/${label}/from`, to = `evidence/${label}/to`;
  const created = await page(from); await page(to);
  if (operation === 'remove_link') await native('add_link', { from, to, context: 'Existing edge', link_source: 'manual', link_type: '',
    request_id: randomUUID(), expected_revision: revision(created.revision) });
  await disposePersistenceConsumer(engine);
  return withVerifiedLocalRegistration(operator, registration, async () => {
    const snapshot = (await operator.readPageSnapshot(from, { sourceId: 'default' }))!;
    const requestId = randomUUID();
    const original = { from, to, context: 'Original accepted intent', link_source: 'manual', link_type: '', expected_revision: snapshot.revision, request_id: requestId };
    const { request_id: _id, ...callerIntent } = original;
    // Actual MCP normalizes omitted optional empty values before admission.
    if (operation === 'add_link') delete (callerIntent as Record<string, unknown>).link_type;
    const intent: Record<string, unknown> = { ...callerIntent, slug: from };
    const authority = await submissionAuthority(context(), operation, 'default', snapshot.sourceIncarnation, from);
    authority.directLinkTarget = await normalizeDirectLinkIntent(context(), operation, intent, snapshot, authority);
    authority.databaseOnlyReason = 'relational_state';
    const accepted = await admitWrite(operator, { operation, principal: authority.principal, authority, sourceId: 'default',
      sourceIncarnation: snapshot.sourceIncarnation, slug: from, pageId: snapshot.page.id, requestId, callerIntent, intent, terminalReservation: limitedBudget
        ? jsonBytes(authority) + 1024 + jsonBytes({}) + Buffer.byteLength(new PageRevisionConflictError(snapshot.revision, randomUUID()).message) : 32768 });
    const row = await claimNextWrite(operator, localHostId());
    expect(row?.id).toBe(accepted.id);
    if (!row) throw new Error('Actual durable claim missing');
    return { row, original, snapshot };
  });
}
async function advance(slug: string, marker: string): Promise<string> {
  return operator.transaction(tx => withCoordinatedWrite(tx, ['default'], async () => {
    const before = (await tx.readPageSnapshot(slug, { sourceId: 'default' }))!;
    await tx.putPage(slug, { type: 'note', title: 'Conflict evidence', compiled_truth: marker }, { sourceId: 'default', expectedRevision: before.revision });
    return (await tx.readPageSnapshot(slug, { sourceId: 'default' }))!.revision;
  }));
}

for (const operation of ['add_link', 'remove_link'] as const) for (const stage of ['preparation', 'publication'] as const) {
  test(`durable ${operation} ${stage} conflict retains its original revision pair through status, compaction and resident IPC`, () => isolated(async () => {
    const { row, original, snapshot } = await queued(operation, `${operation}-${stage}`);
    const prepared = stage === 'publication' ? await prepareDirectLinkMutation(operator, row) : undefined;
    const captured = await advance(row.slug, 'Intervening content at the actual conflict boundary');
    let failed;
    if (prepared) failed = await publishMutation(operator, row, prepared);
    else {
      const error: unknown = await prepareDirectLinkMutation(operator, row).catch(error => error);
      expect(error).toBeInstanceOf(OperationError);
      failed = await finishUnpublishedFailure(operator, row, error);
    }
    const pair = { expected_revision: snapshot.revision, current_revision: captured };
    expect(failed.state).toBe('conflict'); expect(failed.outcome).toEqual({ revision_conflict: pair });
    const latest = await advance(row.slug, 'Later content must not replace historical conflict evidence');
    expect(latest).not.toBe(captured);
    const status = await native('get_write_request', { request_id: row.request_id });
    expect(status.outcome).toMatchObject({ revision_conflict: pair });
    const replay: unknown = await native(operation, original).catch(error => error);
    expect(replay).toBeInstanceOf(OperationError);
    if (!(replay instanceof OperationError)) throw replay;
    expect(replay.toJSON()).toMatchObject({ error: 'revision_conflict', ...pair, write_request: { state: 'conflict', outcome: { revision_conflict: pair } } });
    expect(JSON.parse(replay.detail!)).toEqual(pair);
    await operator.executeRaw("UPDATE persistence_requests SET completed_at=now()-interval '400 days' WHERE id=$1", [row.id]);
    await compactWriteReceipts(operator, 0);
    const retained = (await getWriteRequest(operator, row.authority.principal, row.request_id))!;
    const retention = currentRetentionDecision('receipt-history');
    if (retention.status === 'retention-held') { expect(retained.compacted).toBe(false); expect(retained.intent).not.toBeNull(); }
    else { expect(retained.compacted).toBe(true); expect(retained.intent).toBeNull(); }
    console.log('REVISION_EVIDENCE_RETENTION', JSON.stringify({ operation, stage, policy: retention.status, compacted: retained.compacted }));
    expect(retained.outcome).toEqual({ revision_conflict: pair });
    const compactReplay: unknown = await native(operation, original).catch(error => error);
    if (!(compactReplay instanceof OperationError)) throw compactReplay;
    expect(compactReplay.toJSON()).toMatchObject({ error: 'revision_conflict', ...pair });
    expect((await native('get_write_request', { request_id: row.request_id })).outcome).toMatchObject({ revision_conflict: pair });
    expect((await operator.readPageSnapshot(row.slug, { sourceId: 'default' }))!.revision).toBe(latest);
    expect((await operator.getLinks(row.slug, { sourceId: 'default' })).length).toBe(operation === 'remove_link' ? 1 : 0);
  }), 120_000);
}

test('actual resident provider and socket preserve pre-admission stale-link revision evidence', () => isolated(async () => {
  const from = await page('evidence/pre-admission/from'); await page('evidence/pre-admission/to');
  const params = { from: 'evidence/pre-admission/from', to: 'evidence/pre-admission/to', context: 'Committed edge',
    link_source: 'manual', link_type: '', request_id: randomUUID(), expected_revision: revision(from.revision) };
  const added = await native('add_link', params);
  const staleId = randomUUID();
  const error: unknown = await native('add_link', { ...params, request_id: staleId, context: 'Stale body' }).catch(error => error);
  expect(error).toBeInstanceOf(OperationError);
  if (!(error instanceof OperationError)) throw error;
  const pair = { expected_revision: from.revision, current_revision: added.revision };
  expect(error.toJSON()).toMatchObject({ error: 'revision_conflict', ...pair });
  expect(JSON.parse(error.detail!)).toEqual(pair);
  expect(error.writeRequest).toBeUndefined();
  expect(await operator.executeRaw('SELECT id FROM persistence_requests WHERE request_id=$1::uuid', [staleId])).toHaveLength(0);
}), 120_000);

test('revision evidence is strictly bounded and remote MCP clients retain only the valid pair', () => {
  const pair = { expected_revision: randomUUID(), current_revision: randomUUID() };
  expect(readRevisionConflictEvidence({ ...pair, principal: 'PRIVATE_PRINCIPAL', body: 'PRIVATE_BODY' })).toEqual(pair);
  for (const invalid of [{ expected_revision: pair.expected_revision }, { ...pair, current_revision: 'PRIVATE_BODY' }, { ...pair, expected_revision: {} }]) {
    expect(readRevisionConflictEvidence(invalid)).toBeUndefined();
  }
  const untouched = new OperationError('internal_error', 'Unexpected failure');
  copyRevisionConflictEvidence(untouched, pair);
  expect(untouched.toJSON()).not.toHaveProperty('expected_revision');
  const detail = extractToolErrorDetail(JSON.stringify({ error: 'revision_conflict', message: 'Conflict', ...pair, principal: 'PRIVATE_PRINCIPAL', body: 'PRIVATE_BODY' }));
  const error = new RemoteMcpError('tool_error', 'Conflict', detail);
  expect(error.toJSON()).toMatchObject({ error: 'revision_conflict', ...pair });
  expect(JSON.stringify(error.toJSON())).not.toContain('PRIVATE_');
});

test('repeated recovery marking preserves the first failure tuple and never backfills legacy missing evidence', () => isolated(async () => {
  for (const scenario of ['original-pair', 'legacy-no-pair', 'legacy-null-message']) {
    const includeOriginalPair = scenario === 'original-pair';
    const legacyNullMessage = scenario === 'legacy-null-message';
    const { row, snapshot } = await queued('add_link', `first-failure-${scenario}`);
    const firstPair = { expected_revision: snapshot.revision, current_revision: randomUUID() };
    const laterPair = { expected_revision: snapshot.revision, current_revision: randomUUID() };
    const firstFailure = { code: 'revision_conflict', message: 'First captured failure',
      ...(includeOriginalPair ? { revision_conflict: firstPair } : {}) };
    if (legacyNullMessage) await operator.executeRaw("UPDATE persistence_requests SET state='recovering',error_code='revision_conflict',error_message=NULL WHERE id=$1", [row.id]);
    else await markRecovering(operator, row, 'first', firstFailure);
    await markRecovering(operator, row, 'later', { code: 'revision_conflict', message: 'Later conflicting failure', revision_conflict: laterPair });
    const retained = (await getWriteRequestById(operator, row.id))!;
    expect(retained.error_code).toBe('revision_conflict'); expect(retained.error_message).toBe(legacyNullMessage ? null : 'First captured failure');
    expect(retained.outcome).toEqual(includeOriginalPair ? { revision_conflict: firstPair } : null);
    // Complete the same first failure so this source's FIFO is not left blocked.
    await operator.transaction(tx => completeWrite(tx, row, 'conflict', includeOriginalPair ? { revision_conflict: firstPair } : {}, firstFailure));
  }
}), 120_000);

test('conflict evidence remains charged to the original terminal reservation', () => isolated(async () => {
  const { row } = await queued('add_link', 'bounded-terminal-evidence', true);
  await advance(row.slug, 'Actual racing revision for a deliberately insufficient fixture reservation');
  const failure: unknown = await prepareDirectLinkMutation(operator, row).catch(error => error);
  expect(failure).toBeInstanceOf(OperationError);
  await expect(finishUnpublishedFailure(operator, row, failure)).rejects.toMatchObject({ code: 'queue_capacity' });
  const retained = (await getWriteRequestById(operator, row.id))!;
  expect(retained.state).toBe('running'); expect(retained.outcome).toBeNull();
  expect(await operator.getLinks(row.slug, { sourceId: 'default' })).toHaveLength(0);
  // Only the fixture's rejected oversized completion is rolled back. Finish a
  // small diagnostic to release the test source FIFO without enlarging quota.
  await finishUnpublishedFailure(operator, row, new OperationError('invalid_params', 'x'));
}), 120_000);

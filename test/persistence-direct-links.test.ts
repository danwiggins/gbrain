import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { createEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { OperationError, type OperationContext } from '../src/core/ops/contract.ts';
import { dispatchToolCall } from '../src/mcp/dispatch.ts';
import { operationsByName } from '../src/core/operations.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { sha256 } from '../src/core/persistence/digest.ts';
import { withVerifiedLocalRegistration, type LocalRegistration, type LocalGrant } from '../src/core/persistence/identity.ts';
import { submissionAuthority, authorizeStoredRequest } from '../src/core/persistence/authority.ts';
import { admitWrite, claimNextWrite, compactWriteReceipts, getWriteRequest } from '../src/core/persistence/journal.ts';
import { normalizeDirectLinkIntent, prepareDirectLinkMutation } from '../src/core/persistence/direct-links.ts';
import { publishMutation } from '../src/core/persistence/coordinator.ts';
import { localHostId } from '../src/core/persistence/identity.ts';
import { currentRetentionDecision } from '../src/core/retention-policy.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';

// Executable gap evidence, not qualification of the legacy link writer. The
// unwrapped engine below exists only as an isolated in-memory fixture.
let fixture: PGLiteEngine;
let runtime: BrainEngine;
const scope = { sourceId: 'link-probe' };
const endpoints = { fromSourceId: scope.sourceId, toSourceId: scope.sourceId, originSourceId: scope.sourceId };
const context = (engine: BrainEngine, sourceId = scope.sourceId): OperationContext => ({
  engine, sourceId, remote: false, dryRun: false, config: { engine: 'pglite' },
  logger: { info() {}, warn() {}, error() {} },
});
const put = (engine: BrainEngine, sourceId: string, slug: string, content: string, expected_revision?: string) =>
  submitPageMutation(context(engine, sourceId), { operation: 'put_page', params: {
    slug, content: `---\ntype: note\ntitle: Link probe\n---\n${content}`, request_id: randomUUID(),
    ...(expected_revision ? { expected_revision } : {}),
  } });

beforeAll(async () => {
  fixture = new PGLiteEngine();
  await fixture.connect({}); await fixture.initSchema();
  await fixture.executeRaw("INSERT INTO sources(id,name) VALUES('link-probe','Link probe'),('foreign-probe','Foreign probe')");
  await fixture.setConfig('sync.write_through', 'false');
  for (const sourceId of ['link-probe', 'foreign-probe']) {
    for (const slug of ['from', 'to', 'origin']) {
      await fixture.putPage(slug, { title: 'Link probe', type: 'note', compiled_truth: 'Original body' }, { sourceId });
    }
  }
  runtime = await createEngine({ engine: 'pglite' });
  await runtime.connect({ engine: 'pglite' }); await runtime.initSchema();
  await put(runtime, 'default', 'from', 'Origin body');
  await put(runtime, 'default', 'to', 'Target body');
}, 120_000);

afterAll(async () => {
  for (const engine of [fixture, runtime]) {
    if (engine) { await disposePersistenceConsumer(engine); await engine.disconnect(); }
  }
});

test('candidate primitives deduplicate a row but stale context replacement has no relationship revision or history', async () => {
  const from = (await fixture.readPageSnapshot('from', scope))!;
  const target = (await fixture.readPageSnapshot('to', scope))!;
  await fixture.addLink('from', 'to', 'First context', 'related', 'manual', undefined, undefined, endpoints);
  const version = await fixture.createVersion('from', scope);
  await fixture.addLink('from', 'to', 'First context', 'related', 'manual', undefined, undefined, endpoints);
  expect(await fixture.getLinks('from', scope)).toHaveLength(1);
  // A stale caller still holds the same advertised page revision. Upsert can
  // replace context without any CAS input, new revision, or retained old context.
  await fixture.addLink('from', 'to', 'Stale replacement', 'related', 'manual', undefined, undefined, endpoints);
  expect((await fixture.getLinks('from', scope))[0].context).toBe('Stale replacement');
  expect((await fixture.readPageSnapshot('from', scope))!.revision).toBe(from.revision);
  expect((await fixture.readPageSnapshot('to', scope))!.revision).toBe(target.revision);
  expect(JSON.stringify(version)).not.toContain('First context');
  expect(await fixture.executeRaw("SELECT id FROM persistence_requests WHERE operation IN ('add_link','remove_link')")).toHaveLength(0);
  expect(await fixture.removeLink('from', 'to', 'related', 'manual', endpoints)).toBe(1);
  expect((await fixture.readPageSnapshot('from', scope))!.revision).toBe(from.revision);
});

test('page-version revert cannot recover a removed direct relationship', async () => {
  await fixture.addLink('from', 'to', 'Retain this relationship', 'restore-probe', 'manual', undefined, undefined, endpoints);
  const before = (await fixture.readPageSnapshot('from', scope))!;
  const version = await fixture.createVersion('from', scope);
  await fixture.removeLink('from', 'to', 'restore-probe', 'manual', endpoints);
  const edited = await put(fixture, scope.sourceId, 'from', 'Replacement body', before.revision);
  const result = await submitPageMutation(context(fixture), { operation: 'revert_version', params: {
    slug: 'from', version_id: version.id, expected_revision: edited.revision, request_id: randomUUID(),
  } });
  expect(result.state).toBe('committed');
  expect((await fixture.readPageSnapshot('from', scope))!.page.compiled_truth).toBe(before.page.compiled_truth);
  expect((await fixture.getLinks('from', scope)).some(link => link.link_type === 'restore-probe')).toBe(false);
});

test('wildcard remove includes managed provenance and foreign-origin edges while scalar endpoint scope stays exact', async () => {
  await fixture.addLink('from', 'to', 'Manual', 'wildcard-probe', 'manual', undefined, undefined, endpoints);
  await fixture.addLink('from', 'to', 'Managed origin', 'wildcard-probe', 'frontmatter', 'origin', 'related', endpoints);
  await fixture.addLink('from', 'to', 'Foreign origin', 'wildcard-probe', 'frontmatter', 'origin', 'related', {
    ...endpoints, originSourceId: 'foreign-probe',
  });
  await fixture.addLink('from', 'to', 'Foreign endpoints', 'wildcard-probe', 'manual', undefined, undefined, {
    fromSourceId: 'foreign-probe', toSourceId: 'foreign-probe',
  });
  const from = (await fixture.readPageSnapshot('from', scope))!;
  const target = (await fixture.readPageSnapshot('to', scope))!;
  expect(await fixture.removeLink('from', 'to', undefined, undefined, endpoints)).toBe(3);
  expect(await fixture.getLinks('from', scope)).toHaveLength(0);
  expect(await fixture.getLinks('from', { sourceId: 'foreign-probe' })).toHaveLength(1);
  expect((await fixture.readPageSnapshot('from', scope))!.revision).toBe(from.revision);
  expect((await fixture.readPageSnapshot('to', scope))!.revision).toBe(target.revision);
});

test('factory direct-link requests commit one edge, advance only outgoing revision and replay original identity', async () => {
  const ctx = context(runtime, 'default');
  const from = (await runtime.readPageSnapshot('from', { sourceId: 'default' }))!;
  const target = (await runtime.readPageSnapshot('to', { sourceId: 'default' }))!;
  const params = { from: 'from', to: 'to', context: 'Original context', request_id: randomUUID(), expected_revision: from.revision };
  const committed = await operationsByName.add_link!.handler(ctx, params) as Record<string, any>;
  expect(committed.state).toBe('committed');
  expect(committed.revision).not.toBe(from.revision);
  expect(committed.relationship).toMatchObject({ from_page_id: from.page.id, to_page_id: target.page.id, before: null, after: { context: 'Original context', link_source: 'manual', link_type: '' } });
  expect((await runtime.readPageSnapshot('to', { sourceId: 'default' }))!.revision).toBe(target.revision);
  await disposePersistenceConsumer(runtime);
  const replay = await operationsByName.add_link!.handler(ctx, params) as Record<string, unknown>;
  expect(replay.request_id).toBe(params.request_id); expect(replay.revision).toBe(committed.revision);
  expect(await runtime.getLinks('from', { sourceId: 'default' })).toHaveLength(1);
  await expect(operationsByName.add_link!.handler(ctx, { ...params, context: 'Changed intent' })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  await expect(operationsByName.add_link!.handler(ctx, { ...params, request_id: randomUUID(), context: 'Stale replacement' })).rejects.toMatchObject({ code: 'revision_conflict' });
  const removal = { from: 'from', to: 'to', link_source: 'manual', link_type: '', request_id: randomUUID(), expected_revision: committed.revision };
  const removed = await operationsByName.remove_link!.handler(ctx, removal) as Record<string, any>;
  expect(removed.removed).toBe(1); expect(removed.relationship.before.context).toBe('Original context'); expect(removed.relationship.after).toBeNull();
  expect((await operationsByName.remove_link!.handler(ctx, removal) as Record<string, unknown>).revision).toBe(removed.revision);
  expect(await runtime.getLinks('from', { sourceId: 'default' })).toHaveLength(0);
  // An inverse is a new conditional request, using retained history rather than
  // silently replaying an old add over intervening content.
  const recovered = await operationsByName.add_link!.handler(ctx, { from: 'from', to: 'to',
    context: removed.relationship.before.context, link_source: 'manual', link_type: '',
    expected_revision: removed.revision, request_id: randomUUID() }) as Record<string, any>;
  expect(recovered.state).toBe('committed');
  expect((await runtime.getLinks('from', { sourceId: 'default' }))[0].context).toBe('Original context');
});

test('missing revision, wildcards, managed provenance and oversize requests refuse before admission', async () => {
  const ctx = context(runtime, 'default');
  const from = (await runtime.readPageSnapshot('from', { sourceId: 'default' }))!;
  const before = await runtime.executeRaw('SELECT id,state,digest FROM persistence_requests ORDER BY sequence');
  const base = { from: 'from', to: 'to', expected_revision: from.revision, request_id: randomUUID() };
  for (const [operation, params, code] of [
    ['add_link', { from: 'from', to: 'to', request_id: randomUUID() }, 'revision_required'],
    ['add_link', { from: 'from', to: 'to', expected_revision: from.revision }, 'invalid_params'],
    ['remove_link', { from: 'from', to: 'to', expected_revision: from.revision, link_source: 'manual', link_type: '' }, 'invalid_params'],
    ['remove_link', base, 'invalid_params'],
    ['remove_link', { ...base, link_source: 'manual' }, 'invalid_params'],
    ['add_link', { ...base, link_source: 'frontmatter' }, 'invalid_params'],
    ['remove_link', { ...base, link_source: 'markdown', link_type: '' }, 'invalid_params'],
    ['add_link', { ...base, context: 'x'.repeat(8192) }, 'request_too_large'],
  ] as const) await expect(operationsByName[operation]!.handler(ctx, params)).rejects.toMatchObject({ code });
  // A generic journal caller cannot bypass the same shape, bounds or policy.
  await expect(submitPageMutation(ctx, { operation: 'add_link', params: { from: 'from', to: 'to', expected_revision: from.revision } })).rejects.toMatchObject({ code: 'invalid_params' });
  await expect(submitPageMutation(ctx, { operation: 'remove_link', params: base })).rejects.toMatchObject({ code: 'invalid_params' });
  await expect(runtime.addLink('from', 'to', 'No bypass', 'related', 'manual')).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await expect(runtime.removeLink('from', 'to')).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  expect(await runtime.executeRaw('SELECT id,state,digest FROM persistence_requests ORDER BY sequence')).toEqual(before);
  expect((await runtime.readPageSnapshot('from', { sourceId: 'default' }))!.revision).toBe(from.revision);
});

async function restrictedRegistration(lane: 'cli' | 'stdio' = 'cli'): Promise<LocalRegistration> {
  const local: LocalRegistration = { id: randomUUID(), credential: randomBytes(32).toString('hex'), lane };
  const grant: LocalGrant = { sourceIds: [scope.sourceId], operations: ['add_link', 'remove_link', 'get_write_request', 'list_write_requests'], scopes: ['read', 'write'], slugPrefixes: ['allowed/*'] };
  await fixture.executeRaw('INSERT INTO persistence_local_writers(id,lane,credential_hash,grant_ceiling) VALUES($1,$2,$3,$4::text::jsonb)',
    [local.id, local.lane, sha256(local.credential), JSON.stringify(grant)]);
  return local;
}
async function enqueueLink(local: LocalRegistration, suffix: string) {
  await disposePersistenceConsumer(fixture);
  const slug = `allowed/${suffix}`;
  const to = `outside/${suffix}`;
  for (const name of [slug, to]) await fixture.putPage(name, { type: 'note', title: 'Scoped link', compiled_truth: 'Scoped body' }, scope);
  return withVerifiedLocalRegistration(fixture, local, async () => {
    const snapshot = (await fixture.readPageSnapshot(slug, scope))!;
    const callerIntent = { from: slug, to, context: 'Retained scoped context', link_source: 'citation-graph', expected_revision: snapshot.revision };
    const intent: Record<string, unknown> = { ...callerIntent };
    const ctx = { ...context(fixture), remote: local.lane !== 'cli' };
    const authority = await submissionAuthority(ctx, 'add_link', scope.sourceId, snapshot.sourceIncarnation, slug);
    authority.directLinkTarget = await normalizeDirectLinkIntent(ctx, 'add_link', intent, snapshot, authority);
    const accepted = await admitWrite(fixture, { operation: 'add_link', principal: authority.principal, authority,
      sourceId: scope.sourceId, sourceIncarnation: snapshot.sourceIncarnation, slug, pageId: snapshot.page.id,
      requestId: randomUUID(), callerIntent, intent, terminalReservation: 32768 });
    const claimed = await claimNextWrite(fixture, localHostId());
    expect(claimed!.id).toBe(accepted.id);
    return claimed!;
  });
}

test('target references outside outgoing prefix succeed, with permanent authenticated before/after evidence after compaction', async () => {
  const local = await restrictedRegistration();
  const row = await enqueueLink(local, 'history');
  const prepared = await prepareDirectLinkMutation(fixture, row);
  const committed = await publishMutation(fixture, row, prepared);
  expect(committed.state).toBe('committed');
  expect(committed.principal_id).toBe(local.id);
  expect(committed.authority.directLinkTarget!.slug).toBe('outside/history');
  expect(committed.outcome!.relationship).toMatchObject({ before: null, after: { context: 'Retained scoped context' } });
  const targetBefore = (await fixture.readPageSnapshot('outside/history', scope))!.revision;
  await fixture.executeRaw("UPDATE persistence_requests SET completed_at=now()-interval '400 days' WHERE id=$1", [row.id]);
  // Publication's independent embedding effect is settled by a separate worker.
  // This test supplies that terminal fixture state to exercise history compaction.
  await fixture.executeRaw("UPDATE persistence_effects SET state='committed' WHERE request_id=$1", [row.id]);
  const decision = currentRetentionDecision('receipt-history');
  await compactWriteReceipts(fixture, 0);
  const retained = (await getWriteRequest(fixture, row.authority.principal, row.request_id))!;
  expect(retained.compacted).toBe(decision.status !== 'retention-held');
  if (retained.compacted) expect(retained.intent).toBeNull();
  expect(retained.digest).toBe(row.digest); expect(retained.outcome).toEqual(committed.outcome);
  expect(retained.authority.directLinkTarget).toEqual(row.authority.directLinkTarget);
  expect((await fixture.readPageSnapshot('outside/history', scope))!.revision).toBe(targetBefore);
  await authorizeStoredRequest(fixture, retained);
  await fixture.executeRaw('UPDATE persistence_local_writers SET revoked_at=now() WHERE id=$1', [local.id]);
  await expect(authorizeStoredRequest(fixture, retained)).rejects.toMatchObject({ code: 'permission_denied' });
});

test('target deletion/recreation between preparation and publication conflicts without outgoing effects', async () => {
  const row = await enqueueLink(await restrictedRegistration(), 'recreated');
  const prepared = await prepareDirectLinkMutation(fixture, row);
  const before = (await fixture.readPageSnapshot(row.slug, scope))!.revision;
  // Fixture-only operator SQL models source/target loss; ordinary purge stays denied.
  await fixture.executeRaw('DELETE FROM pages WHERE source_id=$1 AND slug=$2', [scope.sourceId, 'outside/recreated']);
  await fixture.putPage('outside/recreated', { type: 'note', title: 'New identity', compiled_truth: 'New target' }, scope);
  const result = await publishMutation(fixture, row, prepared);
  expect(result.state).toBe('conflict'); expect(result.error_code).toBe('page_identity_changed');
  expect(await fixture.getLinks(row.slug, scope)).toHaveLength(0);
  expect((await fixture.readPageSnapshot(row.slug, scope))!.revision).toBe(before);
});

test('revoked original writer cannot publish a previously accepted link', async () => {
  const local = await restrictedRegistration();
  const row = await enqueueLink(local, 'revoked');
  const prepared = await prepareDirectLinkMutation(fixture, row);
  await fixture.executeRaw('UPDATE persistence_local_writers SET revoked_at=now() WHERE id=$1', [local.id]);
  const result = await publishMutation(fixture, row, prepared);
  expect(result.state).toBe('failed'); expect(result.error_code).toBe('permission_denied');
  expect(await fixture.getLinks(row.slug, scope)).toHaveLength(0);
});

test('foreign endpoints and oversized existing history cannot be admitted', async () => {
  await fixture.putPage('foreign-only', { type: 'note', title: 'Foreign target', compiled_truth: 'No same-source target' }, { sourceId: 'foreign-probe' });
  const before = (await fixture.readPageSnapshot('from', scope))!;
  const base = { from: 'from', to: 'foreign-only', expected_revision: before.revision, request_id: randomUUID() };
  await expect(submitPageMutation(context(fixture), { operation: 'add_link', params: base })).rejects.toMatchObject({ code: 'page_not_found' });
  await fixture.addLink('from', 'to', 'x'.repeat(8193), '', 'oversize-probe', undefined, undefined, endpoints);
  const count = await fixture.executeRaw('SELECT id FROM persistence_requests');
  await expect(submitPageMutation(context(fixture), { operation: 'remove_link', params: {
    from: 'from', to: 'to', link_source: 'oversize-probe', link_type: '', expected_revision: before.revision, request_id: randomUUID(),
  } })).rejects.toMatchObject({ code: 'request_too_large' });
  expect(await fixture.executeRaw('SELECT id FROM persistence_requests')).toEqual(count);
});

test('remote target privacy is checked at publication and after retained-input compaction', async () => {
  const row = await enqueueLink(await restrictedRegistration('stdio'), 'private');
  const prepared = await prepareDirectLinkMutation(fixture, row);
  const committed = await publishMutation(fixture, row, prepared);
  expect(committed.state).toBe('committed');
  expect(committed.authority.remote).toBe(true);
  // Model receipt input compaction independently of the retention window. The
  // source and target visibility ceiling must remain in retained authority.
  await fixture.executeRaw('UPDATE persistence_requests SET intent=NULL,compacted=true WHERE id=$1', [row.id]);
  const retained = (await getWriteRequest(fixture, row.authority.principal, row.request_id))!;
  await authorizeStoredRequest(fixture, retained);
  await fixture.executeRaw("UPDATE pages SET frontmatter=jsonb_set(frontmatter,'{visibility}','\"private\"'::jsonb) WHERE source_id=$1 AND slug=$2", [scope.sourceId, 'outside/private']);
  await expect(authorizeStoredRequest(fixture, retained)).rejects.toMatchObject({ code: 'page_not_found' });
  const pending = await enqueueLink(await restrictedRegistration('stdio'), 'private-pending');
  const nextPrepared = await prepareDirectLinkMutation(fixture, pending);
  await fixture.executeRaw("UPDATE pages SET frontmatter=jsonb_set(frontmatter,'{visibility}','\"private\"'::jsonb) WHERE source_id=$1 AND slug=$2", [scope.sourceId, 'outside/private-pending']);
  const rejected = await publishMutation(fixture, pending, nextPrepared);
  expect(rejected.state).toBe('failed'); expect(rejected.error_code).toBe('page_not_found');
  expect(await fixture.getLinks(pending.slug, scope)).toHaveLength(0);
});

test('outgoing revision changes after preparation conflict, and foreign-source routing cannot become write authority', async () => {
  const row = await enqueueLink(await restrictedRegistration(), 'changed');
  const prepared = await prepareDirectLinkMutation(fixture, row);
  const before = (await fixture.readPageSnapshot(row.slug, scope))!;
  await fixture.putPage(row.slug, { title: 'Intervening edit', type: 'note', compiled_truth: 'New content' }, { ...scope, expectedRevision: before.revision });
  const rejected = await publishMutation(fixture, row, prepared);
  expect(rejected.state).toBe('conflict'); expect(rejected.error_code).toBe('revision_conflict');
  expect(await fixture.getLinks(row.slug, scope)).toHaveLength(0);
  await expect(submitPageMutation({ ...context(fixture), remote: true }, { operation: 'add_link', params: {
    from: row.slug, to: 'to', expected_revision: randomUUID(), source_id: 'foreign-probe', request_id: randomUUID(),
  } })).rejects.toMatchObject({ code: 'permission_denied' });
});

test('self-links and concurrent reciprocal links retain exact outgoing identities without lock recursion', async () => {
  await put(runtime, 'default', 'pair/a', 'Page A');
  await put(runtime, 'default', 'pair/b', 'Page B');
  const ctx = context(runtime, 'default');
  const a = (await runtime.readPageSnapshot('pair/a', { sourceId: 'default' }))!;
  const b = (await runtime.readPageSnapshot('pair/b', { sourceId: 'default' }))!;
  const [forward, backward] = await Promise.all([
    operationsByName.add_link!.handler(ctx, { from: 'pair/a', to: 'pair/b', context: 'A to B', expected_revision: a.revision, request_id: randomUUID() }),
    operationsByName.add_link!.handler(ctx, { from: 'pair/b', to: 'pair/a', context: 'B to A', expected_revision: b.revision, request_id: randomUUID() }),
  ]) as Record<string, any>[];
  expect(forward.state).toBe('committed'); expect(backward.state).toBe('committed');
  expect((await runtime.getLinks('pair/a', { sourceId: 'default' }))[0].to_slug).toBe('pair/b');
  expect((await runtime.getLinks('pair/b', { sourceId: 'default' }))[0].to_slug).toBe('pair/a');
  const self = await operationsByName.add_link!.handler(ctx, { from: 'pair/a', to: 'pair/a', expected_revision: forward.revision, request_id: randomUUID() }) as Record<string, any>;
  expect(self.state).toBe('committed'); expect(self.relationship.from_page_id).toBe(self.relationship.to_page_id);
  const removed = await operationsByName.remove_link!.handler(ctx, { from: 'pair/a', to: 'pair/a', link_type: '', link_source: 'manual', expected_revision: self.revision, request_id: randomUUID() }) as Record<string, any>;
  expect(removed.removed).toBe(1);
  expect(await runtime.getLinks('pair/a', { sourceId: 'default' })).toHaveLength(1);
}, 15_000);

test('canonical endpoints and normalized defaults retain original intent without refreshing stale revisions', async () => {
  const ctx = context(runtime, 'default');
  const current = (await runtime.readPageSnapshot('pair/a', { sourceId: 'default' }))!;
  const original = { from: 'pair/a', to: 'pair/b', context: 'Canonical reference', expected_revision: current.revision, request_id: randomUUID() };
  const committed = await operationsByName.add_link!.handler(ctx, original) as Record<string, any>;
  expect(committed.from).toBe('pair/a'); expect(committed.to).toBe('pair/b');
  await expect(operationsByName.add_link!.handler(ctx, { ...original, from: 'PAIR/A', to: 'PAIR/B', request_id: randomUUID() })).rejects.toMatchObject({ code: 'invalid_params' });
  expect((await operationsByName.add_link!.handler(ctx, original) as Record<string, any>).revision).toBe(committed.revision);
  await expect(operationsByName.add_link!.handler(ctx, { ...original, link_source: 'manual', link_type: '' })).rejects.toMatchObject({ code: 'idempotency_conflict' });
  await expect(operationsByName.add_link!.handler(ctx, { ...original, context: 'Stale normalized defaults', request_id: randomUUID() })).rejects.toMatchObject({ code: 'revision_conflict' });
});

test('custom provenance cannot erase a foreign origin-owned edge', async () => {
  await fixture.addLink('from', 'to', 'Foreign canonical ownership', '', 'origin-probe', 'origin', 'related', { ...endpoints, originSourceId: 'foreign-probe' });
  const current = (await fixture.readPageSnapshot('from', scope))!;
  const before = await fixture.executeRaw('SELECT id FROM persistence_requests');
  for (const operation of ['add_link', 'remove_link']) {
    await expect(submitPageMutation(context(fixture), { operation, params: {
      from: 'from', to: 'to', link_source: 'origin-probe', link_type: '', expected_revision: current.revision, request_id: randomUUID(),
    } })).rejects.toMatchObject({ code: 'invalid_params' });
  }
  expect(await fixture.executeRaw('SELECT id FROM persistence_requests')).toEqual(before);
  expect((await fixture.getLinks('from', scope)).find(link => link.link_source === 'origin-probe')!.context).toBe('Foreign canonical ownership');
});

test('disk-backed PGLite reopen preserves the original link receipt and rejects stale new identities', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'gbrain-direct-links-reopen-'));
  const config = { engine: 'pglite' as const, database_path: join(dir, 'brain') };
  let persistent = await createEngine(config);
  try {
    await persistent.connect(config); await persistent.initSchema();
    const from = await put(persistent, 'default', 'persist/from', 'Persisted origin');
    await put(persistent, 'default', 'persist/to', 'Persisted target');
    const original = { from: 'persist/from', to: 'persist/to', context: 'Persisted edge context', expected_revision: from.revision, request_id: randomUUID() };
    const committed = await operationsByName.add_link!.handler(context(persistent, 'default'), original) as Record<string, any>;
    expect(committed.state).toBe('committed');
    await disposePersistenceConsumer(persistent); await persistent.disconnect();
    persistent = await createEngine(config); await persistent.connect(config);
    const ctx = context(persistent, 'default');
    const recovered = await operationsByName.add_link!.handler(ctx, original) as Record<string, any>;
    expect(recovered.request_id).toBe(original.request_id); expect(recovered.revision).toBe(committed.revision);
    expect(recovered.relationship).toEqual(committed.relationship);
    expect(await persistent.getLinks('persist/from', { sourceId: 'default' })).toHaveLength(1);
    await expect(operationsByName.add_link!.handler(ctx, { ...original, context: 'Changed after restart' })).rejects.toMatchObject({ code: 'idempotency_conflict' });
    await expect(operationsByName.add_link!.handler(ctx, { ...original, request_id: randomUUID(), context: 'Stale after restart' })).rejects.toMatchObject({ code: 'revision_conflict' });
  } finally {
    await disposePersistenceConsumer(persistent); await persistent.disconnect();
    rmSync(dir, { recursive: true, force: true });
  }
}, 120_000);

test('stale-direct-link conflicts preserve engine revisions through typed MCP errors', async () => {
  const from = await put(runtime, 'default', 'conflict/from', 'Outgoing conflict fixture');
  const target = await put(runtime, 'default', 'conflict/to', 'Target conflict fixture');
  if (typeof from.revision !== 'string' || typeof target.revision !== 'string') throw new Error('Fixture page receipts require actual revision strings.');
  const fromRevision = from.revision, targetRevision = target.revision;
  const ctx = context(runtime, 'default');
  const accepted = await operationsByName.add_link!.handler(ctx, { from: 'conflict/from', to: 'conflict/to',
    context: 'Keep this edge', expected_revision: fromRevision, request_id: randomUUID() }) as Record<string, any>;
  if (typeof accepted.revision !== 'string') throw new Error('Fixture link receipt requires an actual revision string.');
  const acceptedRevision = accepted.revision;
  const ids: string[] = [];
  for (const operation of ['add_link', 'remove_link']) {
    const request_id = randomUUID(); ids.push(request_id);
    const stale = { from: 'conflict/from', to: 'conflict/to', context: 'Stale intent', link_source: 'manual', link_type: '',
      expected_revision: fromRevision, request_id };
    const error = await operationsByName[operation]!.handler(ctx, stale).catch(error => error);
    expect(error).toBeInstanceOf(OperationError);
    if (!(error instanceof OperationError)) throw error;
    expect(error).toMatchObject({ code: 'revision_conflict', expectedRevision: fromRevision, currentRevision: acceptedRevision });
    expect(error.toJSON()).toMatchObject({ error: 'revision_conflict', expected_revision: fromRevision, current_revision: acceptedRevision });
    const wire = await dispatchToolCall(runtime, operation, stale, { remote: false, transport: 'http', sourceId: 'default',
      config: { engine: 'pglite' }, logger: ctx.logger });
    expect(wire.isError).toBe(true);
    const body = JSON.parse(wire.content[0].text);
    expect(body).toMatchObject({ error: 'revision_conflict', expected_revision: fromRevision, current_revision: acceptedRevision });
    expect(body.write_request).toBeUndefined();
  }
  expect(await runtime.executeRaw('SELECT id FROM persistence_requests WHERE request_id=ANY($1::uuid[])', [ids])).toHaveLength(0);
  expect((await runtime.getLinks('conflict/from', { sourceId: 'default' }))[0].context).toBe('Keep this edge');
  expect((await runtime.readPageSnapshot('conflict/from', { sourceId: 'default' }))!.revision).toBe(acceptedRevision);
  expect((await runtime.readPageSnapshot('conflict/to', { sourceId: 'default' }))!.revision).toBe(targetRevision);
});

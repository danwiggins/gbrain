/** Real private PGLite/native OAuth/journal. Owner-policy fixture is synthetic;
 * production protected-file/origin verification is a separate root-owned guard.
 * No provider, HTTP, production credential or fabricated receipt is used. */
import { afterEach, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, mkdir, writeFile, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { hashToken } from '../src/core/utils.ts';
import { createExtractionProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import type { ExtractionApproval, ExtractionProvider } from '../src/core/autopilot-service/extraction-contract.ts';
import { createPreparedFactAdapter, readOriginalExtractionPlan, readVerifiedPreparedFactRequest } from '../src/core/persistence/extracted-fact-admission.ts';
import { PREPARED_FACT_FILE, requirePreparedFactPublication, withPreparedFactReceiptVisibility, withPreparedFactAdmission,
  withPreparedFactVisibility, type PreparedFactAdapter, type PreparedFactOwner, type PreparedFactRefs } from '../src/core/persistence/extracted-fact-contract.ts';
import { getWriteRequest, admitWrite, claimNextWrite } from '../src/core/persistence/journal.ts';
import { waitForWrite, disposePersistenceConsumer, startPersistenceConsumer } from '../src/core/persistence/service.ts';
import { prepareExtractedFactMutation } from '../src/core/persistence/extracted-fact-prepare.ts';
import { publishMutation } from '../src/core/persistence/coordinator.ts';
import { localHostId } from '../src/core/persistence/identity.ts';
import { authorizePageVisibility } from '../src/core/persistence/page-visibility.ts';
import { assertDeploymentOperation } from '../src/core/persistence/deployment-policy.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { OperationError } from '../src/core/ops/contract.ts';
import { claimWorktree } from '../src/core/persistence/ownership.ts';
import { serializePageToMarkdown } from '../src/core/markdown.ts';
import { ATOMS_SCAN_HASH_KEY } from '../src/core/utils.ts';

let engine: BrainEngine;
let directory: string;
let clientId: string;
let bearer: string;
let adapter: PreparedFactAdapter;
let owner: PreparedFactOwner;
let refs: PreparedFactRefs;
let allowPrivate: boolean;
const config = { engine: 'pglite' as const, embedding_disabled: true };
const bindingDigest = 'a'.repeat(64);

beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), 'prepared-native-fact-'));
  const db = { ...config, database_path: join(directory, 'db') };
  engine = await createOperatorEngine(db); await engine.connect(db); await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  await engine.putPage('input/original', { type: 'note', title: 'Original', compiled_truth: 'Original synthetic science input' }, { sourceId: 'default' });
  await engine.putPage('entities/private', { type: 'note', title: 'Private', compiled_truth: 'Original private body', frontmatter: { visibility: 'private' } }, { sourceId: 'default' });
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const client = await oauth.registerClientManual('synthetic-prepared-fact', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  clientId = client.clientId;
  bearer = (await oauth.exchangeClientCredentials(clientId, client.clientSecret!, 'read write')).access_token;
  await oauth.rescopeClient(clientId, { allowedOperations: ['get_page', 'extract_facts', 'get_write_request'] });
  const approval: ExtractionApproval = { clientId, sourceId: 'default', roles: ['scheduler', 'worker'], task: 'synthetic-facts', inputPrefixes: ['input/'],
    recipe: { version: 1, model: 'synthetic:fixed', maxFacts: 2, maxTokens: 1000, promptAppendix: null,
      junkFilter: true, notability: ['high'], visibility: 'private', provenance: 'synthetic:prepared-fact' } };
  const producer = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: async snapshot => ({
    ok: true, completion: 'provider', facts: [{ fact: 'Synthetic measured claim', kind: 'event', confidence: .8125,
      notability: 'high', entity_slug: 'entities/private', source: snapshot.recipe.provenance, source_session: null,
      embedding: null, context: 'Original provenance context', event_type: 'meeting', claim_metric: 'samples',
      claim_value: 12.75, claim_unit: 'cells', claim_period: 'daily', valid_from: new Date('2025-01-02T03:04:05.678Z'),
      valid_until: new Date('2028-01-02T03:04:05.678Z') }] }) });
  const parent = await producer.start(bearer, { requestId: randomUUID(), task: approval.task, slug: 'input/original' });
  const lease = (await producer.claim(bearer))!.lease!;
  const discovered = await producer.discover(bearer, lease);
  const reservation = discovered.reservations![0];
  const [child] = await engine.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE parent_job_id=$1 ORDER BY id', [parent.id]);
  refs = { parentJobId: parent.id, childJobId: Number(child.id), requestId: reservation.requestId, ordinal: 0,
    factDigest: reservation.factDigest, snapshotDigest: discovered.snapshotDigest, planDigest: discovered.planDigest! };
  allowPrivate = true;
  owner = { bindingDigest, guard: async (tx, actual, phase, concrete) => {
    if (digest(actual) !== digest(refs)) throw new OperationError('permission_denied', 'Synthetic owner reference mismatch');
    const [source] = await tx.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', ['default']);
    const [grant] = await tx.executeRaw<{ deleted_at: unknown; source_id: string; scope: string; allowed_operations: string[] | null; bound_slug_prefixes: string[] | null }>(
      `SELECT deleted_at,source_id,scope,allowed_operations,bound_slug_prefixes FROM oauth_clients WHERE client_id=$1${phase === 'status' ? '' : ' FOR SHARE'}`, [clientId]);
    const [token] = await tx.executeRaw<{ live: boolean; scopes: string[] }>(`SELECT expires_at>EXTRACT(EPOCH FROM clock_timestamp()) AS live,scopes
      FROM oauth_tokens WHERE token_hash=$1 AND client_id=$2 AND token_type='access'${phase === 'status' ? '' : ' FOR SHARE'}`, [hashToken(bearer), clientId]);
    if (!source || !grant || grant.deleted_at != null || grant.source_id !== 'default' || !grant.scope.split(/\s+/).includes('write')
      || !token?.live || !token.scopes.includes('write') || grant.allowed_operations && !grant.allowed_operations.includes('extract_facts')) {
      throw new OperationError('permission_denied', 'Synthetic actual native permit revoked');
    }
    if (!concrete.intent) return { statusOnly: true, bindingDigest };
    return { bindingDigest, privatePagesAllowed: allowPrivate, sourceDependency: concrete.intent.sourceDependency,
      authority: { version: 1, principal: { kind: 'oauth_client', id: clientId }, remote: true, excludePrivate: true,
        sourceId: 'default', sourceIncarnation: source.incarnation, scopes: grant.scope.split(/\s+/),
        operations: grant.allowed_operations, slugPrefixes: grant.bound_slug_prefixes } };
  } };
  adapter = await createPreparedFactAdapter(engine, db, owner);
}, 60_000);
afterEach(async () => { await disposePersistenceConsumer(engine); await engine.disconnect(); await rm(directory, { recursive: true, force: true }); }, 60_000);

async function committed() {
  await adapter.admit(refs);
  const original = (await getWriteRequest(engine, { kind: 'oauth_client', id: clientId }, refs.requestId))!;
  const row = await waitForWrite(engine, original, config, 5000);
  expect(row.state).toBe('committed'); return row;
}

test('status is genuinely read-only; native private publication preserves fields and same-wire replay', async () => {
  const jobs = await engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id');
  const artifacts = await engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id');
  expect(await adapter.status(refs)).toBeNull();
  expect(await engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id')).toEqual(jobs);
  expect(await engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id')).toEqual(artifacts);
  const beforePage = await engine.readPageSnapshot('entities/private', { sourceId: 'default' });
  const row = await committed();
  expect(row.outcome).toMatchObject({ status: 'inserted', fact_digest: refs.factDigest, child_job_id: refs.childJobId });
  const afterPage = await engine.readPageSnapshot('entities/private', { sourceId: 'default' });
  if (!beforePage || !afterPage) throw new Error('Missing original native target snapshot');
  const { text_projection_revision: beforeProjection, ...beforeCanonical } = beforePage.page;
  const { text_projection_revision: afterProjection, ...afterCanonical } = afterPage.page;
  // The existing consumer independently seals pending derived projections.
  // All canonical bytes, revision, metadata and snapshot fields stay exact.
  expect({ ...afterPage, page: afterCanonical }).toEqual({ ...beforePage, page: beforeCanonical });
  expect([beforeProjection, beforePage.revision]).toContain(afterProjection);
  const [fact] = await engine.executeRaw<Record<string, unknown>>('SELECT * FROM facts WHERE source=$1', ['synthetic:prepared-fact']);
  expect(fact).toMatchObject({ kind: 'event', visibility: 'private', notability: 'high', context: 'Original provenance context',
    event_type: 'meeting', claim_metric: 'samples', claim_value: 12.75, claim_unit: 'cells', claim_period: 'daily' });
  expect(Number(fact.confidence)).toBeCloseTo(.8125, 5);
  const validFrom = fact.valid_from;
  if (!(validFrom instanceof Date) && typeof validFrom !== 'string') throw new Error('Missing actual fact valid_from');
  expect((validFrom instanceof Date ? validFrom : new Date(validFrom)).toISOString()).toBe('2025-01-02T03:04:05.678Z');
  const frozen = await engine.executeRaw('SELECT * FROM minion_attachments WHERE job_id=$1 AND filename=$2', [refs.childJobId, PREPARED_FACT_FILE]);
  expect(await adapter.admit(refs)).toMatchObject({ state: 'committed', request_id: refs.requestId });
  expect(await adapter.status(refs)).toMatchObject({ state: 'committed', request_id: refs.requestId });
  expect(await engine.executeRaw('SELECT * FROM minion_attachments WHERE job_id=$1 AND filename=$2', [refs.childJobId, PREPARED_FACT_FILE])).toEqual(frozen);
  expect(await engine.executeRaw('SELECT id FROM facts WHERE source=$1', ['synthetic:prepared-fact'])).toHaveLength(1);
  await expect(authorizePageVisibility(engine, row.authority, row.slug)).rejects.toMatchObject({ code: 'page_not_found' });
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [refs.childJobId]))[0].status).toBe('paused');
});

test('private permission is mandatory before native admission; ordinary registry and fabricated authority stay denied', async () => {
  allowPrivate = false;
  await expect(adapter.admit(refs)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PREPARED_FACT_FILE])).toHaveLength(0);
  expect(() => assertDeploymentOperation({ name: 'extract_facts', scope: 'write', mutating: true }, {})).toThrow(OperationError);
  allowPrivate = true; const row = await committed();
  await expect(admitWrite(engine, { principal: row.authority.principal, operation: row.operation, sourceId: row.source_id,
    sourceIncarnation: row.source_incarnation, slug: row.slug, pageId: row.page_id, requestId: randomUUID(),
    callerIntent: row.intent!, intent: row.intent!, authority: row.authority })).rejects.toMatchObject({ code: 'permission_denied' });
});

test('missing prepared wire never reconstructs from latest state or adopts the existing native UUID', async () => {
  const row = await committed();
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [refs.childJobId, PREPARED_FACT_FILE]);
  const before = await engine.executeRaw('SELECT * FROM persistence_requests');
  await expect(adapter.admit(refs)).rejects.toMatchObject({ code: 'extraction_integrity' });
  await expect(adapter.status(refs)).rejects.toMatchObject({ code: 'extraction_integrity' });
  await expect(readVerifiedPreparedFactRequest(engine, refs, row.authority.preparedFact!.brainId)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await engine.executeRaw('SELECT * FROM persistence_requests')).toEqual(before);
  expect((await getWriteRequest(engine, row.authority.principal, refs.requestId))?.state).toBe('committed');
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE filename=$1', [PREPARED_FACT_FILE])).toHaveLength(0);
});

test('private historical receipt survives later target edit and soft deletion without new mutation authority', async () => {
  const row = await committed();
  const proof = (await readVerifiedPreparedFactRequest(engine, refs, row.authority.preparedFact!.brainId))!;
  await engine.putPage('entities/private', { type: 'note', title: 'Later', compiled_truth: 'Later private body',
    frontmatter: { visibility: 'private' } }, { sourceId: 'default' });
  const later = (await engine.readPageSnapshot('entities/private', { sourceId: 'default' }))!;
  expect(later.revision).not.toBe(row.outcome?.revision);
  const before = await engine.executeRaw('SELECT * FROM persistence_requests');
  expect(await adapter.status(refs)).toMatchObject({ state: 'committed', revision: row.outcome?.revision });
  expect(await adapter.admit(refs)).toMatchObject({ state: 'committed', revision: row.outcome?.revision });
  const verified = requirePreparedFactPublication(await owner.guard(engine, refs, 'status', { intent: proof.intent, intentDigest: digest(proof.intent) }));
  let applied = 0;
  await withPreparedFactReceiptVisibility(engine, proof.row, proof.intent, verified, async () => {
    await expect(publishMutation(engine, proof.row, { observedRevision: proof.intent.expected_revision,
      apply: async () => { applied++; return {}; } })).rejects.toMatchObject({ code: 'permission_denied' });
    expect(() => withPreparedFactAdmission(row.authority.preparedFact!, async () => {})).toThrow(OperationError);
    expect(() => withPreparedFactVisibility(engine, row.authority.preparedFact!, proof.intent, verified, async () => {})).toThrow(OperationError);
  });
  expect(applied).toBe(0);
  expect(await engine.executeRaw('SELECT * FROM persistence_requests')).toEqual(before);
  await engine.softDeletePage('entities/private', { sourceId: 'default' });
  expect(await adapter.status(refs)).toMatchObject({ state: 'committed', request_id: refs.requestId });
  expect(await adapter.admit(refs)).toMatchObject({ state: 'committed', request_id: refs.requestId });
  await expect(authorizePageVisibility(engine, row.authority, row.slug)).rejects.toMatchObject({ code: 'page_not_found' });
});

test('original private admission capability cannot bless a different UUID or native tuple', async () => {
  const row = await committed();
  const marker = row.authority.preparedFact!;
  const input = { principal: row.authority.principal, operation: row.operation, sourceId: row.source_id,
    sourceIncarnation: row.source_incarnation, slug: row.slug, pageId: row.page_id,
    requestId: row.request_id, callerIntent: row.intent!, intent: row.intent!, authority: row.authority };
  for (const change of [{ requestId: randomUUID() }, { slug: 'another-target' }, { pageId: row.page_id! + 1 },
    { sourceId: 'foreign-source' }, { intent: { ...row.intent, admittedAt: '2026-01-01T00:00:00.000Z' } }]) {
    await expect(withPreparedFactAdmission(marker, () => admitWrite(engine, { ...input, ...change }))).rejects.toMatchObject({ code: 'permission_denied' });
  }
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(1);
});

test('pure native request proof distinguishes absent from an orphaned prepared artifact without any preparation', async () => {
  const [brain] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  expect(await readVerifiedPreparedFactRequest(engine, refs, brain.brain_id)).toBeNull();
  await committed();
  await engine.executeRaw('DELETE FROM persistence_requests WHERE principal_kind=$1 AND principal_id=$2 AND request_id=$3::uuid',
    ['oauth_client', clientId, refs.requestId]);
  const before = await engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id');
  await expect(readVerifiedPreparedFactRequest(engine, refs, brain.brain_id)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id')).toEqual(before);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('external input edit conflicts without target publication or roster completion', async () => {
  await engine.putPage('input/original', { type: 'note', title: 'New', compiled_truth: 'External author edit' }, { sourceId: 'default' });
  await expect(adapter.admit(refs)).rejects.toMatchObject({ code: 'revision_conflict' });
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts WHERE source=$1', ['synthetic:prepared-fact'])).toHaveLength(0);
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [refs.childJobId]))[0].status).toBe('paused');
});

test('queued input CAS failure is a genuine native conflict receipt and never completes its child', async () => {
  // Stop the real consumer before admission to exercise the publication boundary
  // deterministically; the adapter cannot replace the existing stopped owner.
  const consumer = startPersistenceConsumer(engine, config); await consumer.stop();
  expect(await adapter.admit(refs)).toMatchObject({ state: 'queued', request_id: refs.requestId });
  const row = (await claimNextWrite(engine, localHostId()))!;
  expect(row.request_id).toBe(refs.requestId);
  const prepared = await prepareExtractedFactMutation(engine, row, config);
  await engine.putPage('input/original', { type: 'note', title: 'New author', compiled_truth: 'External author edit after native preparation' }, { sourceId: 'default' });
  const changed = (await engine.readPageSnapshot('input/original', { sourceId: 'default' }))!;
  const result = await publishMutation(engine, row, prepared);
  expect(result).toMatchObject({ state: 'conflict', error_code: 'revision_conflict' });
  expect(result.outcome?.revision_conflict).toEqual({ expected_revision: row.authority.preparedFact!.sourceDependency.revision, current_revision: changed.revision });
  expect(await adapter.status(refs)).toMatchObject({ state: 'conflict', request_id: refs.requestId });
  expect(await engine.executeRaw('SELECT id FROM facts WHERE source=$1', ['synthetic:prepared-fact'])).toHaveLength(0);
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [refs.childJobId]))[0].status).toBe('paused');
});

test('two real same-input fenced facts advance only through exact committed predecessor receipts', async () => {
  const canonical = join(directory, 'canonical'); await mkdir(join(canonical, 'input'), { recursive: true });
  const path = join(canonical, 'input', 'original.md');
  await engine.putPage('input/original', { type: 'note', title: 'Original', compiled_truth: 'Original synthetic science input',
    frontmatter: { fixture_metadata: 'retained', [ATOMS_SCAN_HASH_KEY]: 'original-scan-marker' } }, { sourceId: 'default' });
  const original = (await engine.readPageSnapshot('input/original', { sourceId: 'default' }))!;
  await writeFile(path, serializePageToMarkdown(original.page, original.tags));
  await engine.executeRaw('UPDATE sources SET local_path=$1 WHERE id=$2', [canonical, 'default']);
  await claimWorktree(engine, 'default', canonical); await engine.setConfig('sync.write_through', 'true');
  const approval: ExtractionApproval = { clientId, sourceId: 'default', roles: ['scheduler', 'worker'], task: 'synthetic-facts', inputPrefixes: ['input/'],
    recipe: { version: 1, model: 'synthetic:fixed', maxFacts: 2, maxTokens: 1000, promptAppendix: null, junkFilter: true,
      notability: ['high'], visibility: 'private', provenance: 'synthetic:multi-fact' } };
  const producer = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: async snapshot => ({
    ok: true, completion: 'provider', facts: [0, 1].map(i => ({ fact: `Original private fact ${i}`, kind: 'fact' as const,
      confidence: .8125, notability: 'high' as const, entity_slug: snapshot.slug, source: snapshot.recipe.provenance,
      source_session: null, embedding: null, context: `Original context ${i}`, event_type: 'meeting' })) }) });
  const parent = await producer.start(bearer, { requestId: randomUUID(), task: approval.task, slug: original.page.slug });
  const lease = (await producer.claim(bearer))!.lease!;
  const ready = await producer.discover(bearer, lease);
  expect(ready.reservations).toHaveLength(2);
  const children = await engine.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE parent_job_id=$1 ORDER BY id', [parent.id]);
  const requests = [];
  for (let i = 0; i < 2; i++) {
    const reservation = ready.reservations![i];
    refs = { parentJobId: parent.id, childJobId: Number(children[i].id), requestId: reservation.requestId,
      ordinal: i, factDigest: reservation.factDigest, snapshotDigest: ready.snapshotDigest, planDigest: ready.planDigest! };
    requests.push(await committed());
  }
  expect(requests[0].outcome?.revision).not.toBe(original.revision);
  expect(requests[1].outcome?.revision).not.toBe(requests[0].outcome?.revision);
  expect(requests[1].intent?.expected_revision).toBe(requests[0].outcome?.revision);
  expect(requests[1].authority.preparedFact?.sourceDependency).toMatchObject({ revision: requests[0].outcome?.revision,
    predecessorRequestId: requests[0].request_id, predecessorIntentDigest: requests[0].digest });
  const current = (await engine.readPageSnapshot(original.page.slug, { sourceId: 'default' }))!;
  expect(current.page.compiled_truth).toContain('Original private fact 0');
  expect(current.page.compiled_truth).toContain('Original private fact 1');
  expect(current.page.frontmatter[ATOMS_SCAN_HASH_KEY]).toBe('original-scan-marker');
  expect(current.page.frontmatter.fixture_metadata).toBe('retained');
  expect(await readFile(path, 'utf8')).toContain('Original private fact 1');
  const facts = await engine.executeRaw<{ confidence: number; event_type: string; row_num: number }>(
    'SELECT confidence,event_type,row_num FROM facts WHERE source=$1 ORDER BY id', ['synthetic:multi-fact']);
  expect(facts).toHaveLength(2); expect(facts.map(f => f.row_num)).toEqual([1, 2]);
  expect(facts.every(f => Number(f.confidence) === .8125 && f.event_type === 'meeting')).toBe(true);
  const before = await engine.executeRaw('SELECT * FROM minion_attachments WHERE filename=$1 ORDER BY id', [PREPARED_FACT_FILE]);
  const nativeFirst = requests[0].authority.preparedFact!.refs; refs = nativeFirst;
  expect(await adapter.admit(nativeFirst)).toMatchObject({ state: 'committed', request_id: nativeFirst.requestId });
  expect(await engine.executeRaw('SELECT * FROM minion_attachments WHERE filename=$1 ORDER BY id', [PREPARED_FACT_FILE])).toEqual(before);
  expect((await engine.readPageSnapshot(original.page.slug, { sourceId: 'default' }))!.revision).toBe(current.revision);
});

for (const disposition of ['provider-empty', 'native-skipped', 'provider-failed'] as const) {
  test(`canonical zero-child parent proof remains readonly and truthful: ${disposition}`, async () => {
    const slug = disposition === 'native-skipped' ? 'input/empty' : 'input/original';
    if (disposition === 'native-skipped') {
      await engine.putPage(slug, { type: 'note', title: 'Empty input', compiled_truth: '' }, { sourceId: 'default' });
    }
    const approval: ExtractionApproval = { clientId, sourceId: 'default', roles: ['scheduler', 'worker'],
      task: 'zero-child-facts', inputPrefixes: ['input/'], recipe: { version: 1, model: 'synthetic:fixed',
        maxFacts: 2, maxTokens: 1000, promptAppendix: null, junkFilter: true,
        notability: ['high'], visibility: 'private', provenance: 'synthetic:zero-child' } };
    let provider: ExtractionProvider | undefined;
    if (disposition === 'provider-empty') provider = async () => ({ ok: true, completion: 'provider', facts: [] });
    if (disposition === 'provider-failed') provider = async () => ({ ok: false, reason: 'provider_error' });
    // The skipped case exercises the actual native empty-input path, without
    // an injected provider or any paid transport.
    const producer = createExtractionProducer(engine, { enabled: true, approvals: [approval], ...(provider ? { provider } : {}) });
    const parent = await producer.start(bearer, { requestId: randomUUID(), task: approval.task, slug });
    const lease = (await producer.claim(bearer))!.lease!;
    const ready = await producer.discover(bearer, lease);
    expect(ready.factCount ?? 0).toBe(0);
    const jobs = await engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id');
    const artifacts = await engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id');
    const proof = await engine.transaction(tx => readOriginalExtractionPlan(tx, parent.id, ready.planDigest!, ready.snapshotDigest));
    expect(proof.roster).toEqual([]); expect(proof.plan.reservations).toEqual([]);
    if (disposition === 'provider-failed') {
      expect(proof.plan.outcome).toEqual({ ok: false, reason: 'provider_error' });
      expect(proof.parent.status).toBe('failed');
    } else {
      expect(proof.plan.outcome).toMatchObject({ ok: true, completion: disposition === 'native-skipped' ? 'skipped' : 'provider', facts: [] });
      expect(proof.parent.status).toBe('completed');
    }
    await expect(readOriginalExtractionPlan(engine, parent.id, 'b'.repeat(64), ready.snapshotDigest)).rejects.toMatchObject({ code: 'extraction_integrity' });
    expect(await engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id')).toEqual(jobs);
    expect(await engine.executeRaw('SELECT * FROM minion_attachments ORDER BY id')).toEqual(artifacts);
    expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  });
}

/** Real native failure log + OAuth/read path; no canonical fact publisher. */
import { afterAll, afterEach, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createExtractionProducer, createRealtimeRecoveryProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import { EXTRACTION_QUEUE, type ExtractionApproval, type ExtractionProvider, type ExtractionSnapshot } from '../src/core/autopilot-service/extraction-contract.ts';
import { assertRealtimeOriginOwnership, captureRealtimeRecoveryOrigin, recoveryInputDigest, REALTIME_RECOVERY_TASK, validateRealtimeRecoveryOrigin } from '../src/core/autopilot-service/extraction-realtime-origin.ts';
import { createExtractionOwnerInitializer, EXTRACTION_OWNER_PROTOCOL, type OwnerDomainConfig } from '../src/core/autopilot-service/extraction-origin-owner.ts';
import { ownerEventKey, ownerPresenceFile } from '../src/core/autopilot-service/extraction-owner-index.ts';
import { PLAN_FILE, QUARANTINE_FILE, SNAPSHOT_FILE, buildExtractionPlan, insertExtractionArtifact, readExtractionArtifact } from '../src/core/autopilot-service/extraction-plan.ts';
import { writeFactsAbsorbFailure, writeFactsAbsorbLog } from '../src/core/facts/absorb-log.ts';
import { TAKES_FENCE_BEGIN, TAKES_FENCE_END } from '../src/core/takes-fence.ts';
import { isFactsBackstopEligible } from '../src/core/facts/eligibility.ts';
import { isFactsExtractionEnabled } from '../src/core/facts/extract.ts';
import { digest, jsonBytes, sha256 } from '../src/core/persistence/digest.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { __setChatTransportForTests, resetGateway } from '../src/core/ai/gateway.ts';

let engine: BrainEngine; let oauth: GBrainOAuthProvider; let approval: ExtractionApproval;
let bearer: string; let slug: string; let requestId: string; let calls: number;
let directory: string; let config: { engine: 'pglite'; database_path: string }; let open = false;
let domain: OwnerDomainConfig;
const input = () => ({ requestId, slug, task: REALTIME_RECOVERY_TASK });
const make = (provider?: ExtractionProvider, leaseMs?: number) => createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], provider, leaseMs, ownerDomains: [domain] });
const empty: ExtractionProvider = async () => { calls++; return { ok: true, completion: 'provider', facts: [] }; };
const one: ExtractionProvider = async snap => { calls++; return { ok: true, completion: 'provider', facts: [{
  fact: 'A synthetic origin-bound fact.', kind: 'fact', confidence: 0.37, notability: 'high', entity_slug: null,
  source: snap.recipe.provenance, source_session: null, embedding: null }] }; };
async function nativeFailure(ref = slug, sourceId = 'default') {
  await writeFactsAbsorbFailure(engine, ref, new Error('PRIVATE_FAILURE_BODY_CANARY'), sourceId);
  const [row] = await engine.executeRaw<{ id: number }>("SELECT id FROM ingest_log WHERE source_type='facts:absorb' AND source_id=$1 AND source_ref=$2 ORDER BY id DESC LIMIT 1", [sourceId, ref]);
  return Number(row.id);
}
async function artifact(id: number, filename: string) {
  const [row] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE job_id=$1 AND filename=$2', [id, filename]);
  return JSON.parse(Buffer.from(row.content).toString());
}
/** Direct fixture reconstruction of preserved pre-owner-index history, not new producer authority. */
async function historicalCopy(id: number, options: { encodedBytes?: number; completed?: boolean } = {}): Promise<number> {
  const [row] = await engine.executeRaw<{ name: string; queue: string; data: Record<string, unknown>; submission_authority: Record<string, unknown> }>(
    'SELECT name,queue,data,submission_authority FROM minion_jobs WHERE id=$1', [id]);
  const snapshot = await artifact(id, SNAPSHOT_FILE) as ExtractionSnapshot;
  const nextRequestId = randomUUID(); snapshot.requestId = nextRequestId;
  if (snapshot.version === 2) snapshot.origin.inputDigest = recoveryInputDigest(snapshot);
  if (options.encodedBytes !== undefined) {
    const difference = options.encodedBytes - jsonBytes(snapshot);
    if (difference < 0 || typeof snapshot.projection.title !== 'string') throw new Error('Invalid synthetic title size');
    // Page titles are native text fields. Fill an existing projection field,
    // rather than inventing an unattested origin or unknown snapshot property.
    snapshot.projection.title += 'x'.repeat(difference);
    expect(jsonBytes(snapshot)).toBe(options.encodedBytes);
  }
  const data = { ...row.data, requestId: nextRequestId };
  const authority: Record<string, unknown> = { ...row.submission_authority, requestId: nextRequestId, requestDigest: digest(data), snapshotDigest: digest(snapshot),
    ...(snapshot.version === 2 ? { originDigest: digest(snapshot.origin) } : {}) };
  // Historical reconstruction has no indexed authority; never copy a live
  // owner's private control pointers into another job and call it migration.
  delete authority.ownership;
  const [inserted] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,queue,data,submission_authority,idempotency_key)
    VALUES($1,$2,$3::text::jsonb,$4::text::jsonb,$5) RETURNING id`,
    [row.name, row.queue, JSON.stringify(data), JSON.stringify(authority), `${row.queue}:${approval.clientId}:${nextRequestId}`]);
  await insertExtractionArtifact(engine, Number(inserted.id), SNAPSHOT_FILE, snapshot);
  if (options.completed) {
    const originalPlan = await artifact(id, PLAN_FILE);
    const plan = buildExtractionPlan(snapshot, originalPlan.outcome);
    if (!plan.outcome.ok || plan.reservations.length) throw new Error('Expected historical empty completion');
    const planDigest = await insertExtractionArtifact(engine, Number(inserted.id), PLAN_FILE, plan);
    await engine.executeRaw("UPDATE minion_jobs SET status='completed',result=$2::text::jsonb WHERE id=$1", [inserted.id, JSON.stringify({ planDigest })]);
  }
  return Number(inserted.id);
}
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), 'autopilot-recovery-origin-'));
  config = { engine: 'pglite', database_path: join(directory, 'db') };
  engine = await createOperatorEngine(config); await engine.connect(config); await engine.initSchema();
  open = true;
  await engine.setConfig('sync.write_through', 'false');
  oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const [source] = await engine.executeRaw<{ incarnation: string }>("SELECT incarnation FROM sources WHERE id='default'");
  domain = { protocol: EXTRACTION_OWNER_PROTOCOL, sourceId: 'default', sourceIncarnation: source.incarnation, deploymentEpoch: randomUUID() };
  const bootstrap = await oauth.registerClientManual('synthetic-empty-bootstrap', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  await oauth.rescopeClient(bootstrap.clientId, { allowedOperations: ['extract_facts'] });
  const token = (await oauth.exchangeClientCredentials(bootstrap.clientId, bootstrap.clientSecret!, 'read write')).access_token;
  await createExtractionOwnerInitializer(engine, { enabled: true, approval: { version: 1, ...domain, clientId: bootstrap.clientId,
    mode: 'require-empty', quiescence: 'old-and-new-producers-stopped' } }).initialize(token);
}, 60000);
beforeEach(async () => {
  await engine.setConfig('facts.extraction_enabled', 'true');
  slug = `input/${randomUUID()}`; requestId = randomUUID(); calls = 0;
  await engine.putPage(slug, { type: 'note', title: 'Synthetic recovery input', compiled_truth: 'A sufficiently long original narrative containing a meaningful synthetic decision and its supporting evidence for extraction.' }, { sourceId: 'default' });
  const client = await oauth.registerClientManual('synthetic-native-recovery', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  await oauth.rescopeClient(client.clientId, { allowedOperations: ['get_page', 'extract_facts'] });
  bearer = (await oauth.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'], task: REALTIME_RECOVERY_TASK, inputPrefixes: ['input/'],
    recipe: { version: 1, model: 'test:fixed-recovery', maxFacts: 10, maxTokens: 4000, promptAppendix: null, junkFilter: true,
      notability: ['high', 'medium', 'low'], visibility: 'private', provenance: 'mcp:put_page' } };
});
afterEach(() => { __setChatTransportForTests(null); resetGateway(); });
afterAll(async () => {
  if (open) { await disposePersistenceConsumer(engine); await engine.disconnect(); }
  await rm(directory, { recursive: true, force: true });
}, 60000);

test('actual native failure selection is durably bound before provider, without copying failure body or publishing', async () => {
  await writeFactsAbsorbLog(engine, slug, 'gateway_error', 'PRIVATE_FAILURE_BODY_CANARY', 'default');
  const [raw] = await engine.executeRaw<{ id: number; summary: string }>("SELECT id,summary FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb' ORDER BY id DESC LIMIT 1", [slug]);
  expect(raw.summary).toContain('PRIVATE_FAILURE_BODY_CANARY');
  const failureId = Number(raw.id); let observed: ExtractionSnapshot | undefined;
  const service = make(async snap => {
    observed = snap;
    const [job] = await engine.executeRaw<{ id: number }>("SELECT id FROM minion_jobs WHERE submission_authority->>'requestId'=$1", [requestId]);
    expect(await artifact(job.id, SNAPSHOT_FILE)).toEqual(snap);
    expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [job.id, PLAN_FILE])).toHaveLength(0);
    return one(snap);
  });
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  const ready = await service.discover(bearer, lease);
  expect(ready).toMatchObject({ state: 'waiting-children', factCount: 1 });
  expect(observed).toMatchObject({ version: 2, origin: { producer: REALTIME_RECOVERY_TASK, source: 'mcp:put_page', sourceSession: null,
    context: null, sourceRef: slug, failure: { id: failureId, sourceId: 'default', sourceRef: slug }, cutoff: { failureId },
    policy: { enabledAtSelection: true, context: null, databaseTime: 'import-time-default', entityPageTime: 'fact-date-or-import-time-default' } } });
  expect(JSON.stringify(observed)).not.toContain('PRIVATE_FAILURE_BODY_CANARY');
  const plan = await artifact(started.id, PLAN_FILE);
  expect(plan.version).toBe(2); expect(plan.outcome.facts[0]).toMatchObject({ confidence: 0.37, source: 'mcp:put_page', source_session: null });
  expect(calls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM facts')).toHaveLength(0);
});

test.each(['missing', 'other-slug', 'resolved'] as const)('native %s failure cannot be replaced by operator approval or caller data', async mode => {
  if (mode === 'other-slug') await nativeFailure(`${slug}-other`);
  if (mode === 'resolved') {
    await nativeFailure();
    await engine.logIngest({ source_id: 'default', source_type: 'facts:absorb-recovered', source_ref: slug, pages_updated: [], summary: 'Synthetic prior resolution' });
  }
  const service = make(empty);
  await expect(service.start(bearer, input())).rejects.toMatchObject({ code: 'recovery_origin_missing' });
  expect(calls).toBe(0);
  expect(await engine.executeRaw("SELECT id FROM minion_jobs WHERE submission_authority->>'requestId'=$1", [requestId])).toHaveLength(0);
});

test('current native semantic operation ceiling is required before v2 snapshot/provider', async () => {
  await nativeFailure(); await oauth.rescopeClient(approval.clientId, { allowedOperations: ['get_page'] });
  await expect(make(empty).start(bearer, input())).rejects.toMatchObject({ code: 'permission_denied' }); expect(calls).toBe(0);
});

test('original failure timestamp is canonical to microseconds and survives session timezone changes', async () => {
  const id = await nativeFailure();
  await engine.executeRaw("UPDATE ingest_log SET created_at='2026-01-02T03:04:05.123456Z' WHERE id=$1", [id]);
  const service = make(empty); const started = await service.start(bearer, input());
  const snap = await artifact(started.id, SNAPSHOT_FILE);
  expect(snap.origin.failure.createdAt).toBe('2026-01-02T03:04:05.123456Z');
  await engine.executeRaw("SET TIME ZONE 'America/New_York'");
  try {
    const lease = (await service.claim(bearer))!.lease!;
    expect(await service.discover(bearer, lease)).toMatchObject({ state: 'completed', disposition: 'provider-empty' });
  } finally { await engine.executeRaw("SET TIME ZONE 'UTC'"); }
});

test('newer failures preserve captured cutoff and cannot be acknowledged by discovery completion', async () => {
  const firstId = await nativeFailure(); const service = make(empty);
  const started = await service.start(bearer, input());
  const before = await artifact(started.id, SNAPSHOT_FILE);
  const laterId = await nativeFailure(); expect(laterId).toBeGreaterThan(firstId);
  const lease = (await service.claim(bearer))!.lease!; await service.discover(bearer, lease);
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(before);
  expect(before.origin.cutoff.failureId).toBe(firstId);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
  const next = await service.start(bearer, { ...input(), requestId: randomUUID() });
  expect((await artifact(next.id, SNAPSHOT_FILE)).origin.failure.id).toBe(laterId);
});

test.each(['deleted', 'tampered', 'resolved'] as const)('captured native marker %s cannot be replaced on resume', async mode => {
  const id = await nativeFailure(); const service = make(empty);
  await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  if (mode === 'deleted') await engine.executeRaw('DELETE FROM ingest_log WHERE id=$1', [id]);
  if (mode === 'tampered') await engine.executeRaw("UPDATE ingest_log SET summary='changed' WHERE id=$1", [id]);
  if (mode === 'resolved') await engine.logIngest({ source_id: 'default', source_type: 'facts:absorb-recovered', source_ref: slug, pages_updated: [], summary: 'Synthetic resolved while pending' });
  if (mode === 'resolved') expect(await service.discover(bearer, lease)).toMatchObject({ state: 'failed', disposition: 'discovery-refused', failureReason: 'origin_resolved' });
  else await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(calls).toBe(0);
});

test('disabled start has no task, existing claim can resume unchanged after reenable, and status marks midflight disable', async () => {
  await nativeFailure(); const service = make(async snap => { await engine.setConfig('facts.extraction_enabled', 'false'); return one(snap); });
  await engine.setConfig('facts.extraction_enabled', 'false');
  await expect(service.start(bearer, input())).rejects.toMatchObject({ code: 'extraction_disabled' }); expect(calls).toBe(0);
  await engine.setConfig('facts.extraction_enabled', 'true');
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  await engine.setConfig('facts.extraction_enabled', 'false');
  expect(await service.discover(bearer, lease)).toMatchObject({ state: 'active', publicationBlocked: 'extraction_disabled' }); expect(calls).toBe(0);
  await engine.setConfig('facts.extraction_enabled', 'true');
  const ready = await service.discover(bearer, lease);
  expect(ready).toMatchObject({ state: 'waiting-children', publicationBlocked: 'extraction_disabled', snapshotDigest: started.snapshotDigest }); expect(calls).toBe(1);
  expect(await service.status(bearer, requestId)).toEqual(ready);
  await engine.setConfig('facts.extraction_enabled', 'true');
  const resumed = await service.discover(bearer, lease);
  expect(resumed.planDigest).toBe(ready.planDigest); expect(resumed.publicationBlocked).toBeUndefined(); expect(calls).toBe(1);
});

test.each(['too_short', 'dream_generated', 'subagent_namespace'] as const)('baseline eligibility %s skips provider with explicit source-bound disposition', async reason => {
  if (reason === 'subagent_namespace') { slug = `wiki/agents/${randomUUID()}`; approval = { ...approval, inputPrefixes: ['wiki/agents/'] }; }
  await engine.putPage(slug, { type: 'note', title: 'Synthetic eligibility', compiled_truth: reason === 'too_short' ? 'Short.' : 'A sufficiently long original narrative containing a meaningful synthetic decision and its supporting evidence for extraction.', frontmatter: reason === 'dream_generated' ? { dream_generated: true } : {} }, { sourceId: 'default', expectedRevision: (await engine.readPageSnapshot(slug, { sourceId: 'default' }))?.revision });
  await nativeFailure(); const service = make(empty); await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  expect(await service.discover(bearer, lease)).toMatchObject({ state: 'completed', disposition: 'skipped', skipReason: `eligibility_failed:${reason}` }); expect(calls).toBe(0);
});

test('generic v1 byte/child identities stay original and cannot be adopted as recovery-v2', async () => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: one });
  const started = await generic.start(bearer, input()); const lease = (await generic.claim(bearer))!.lease!;
  const ready = await generic.discover(bearer, lease); const snap = await artifact(started.id, SNAPSHOT_FILE); const plan = await artifact(started.id, PLAN_FILE);
  expect(snap.version).toBe(1); expect(snap.origin).toBeUndefined(); expect(plan.version).toBe(1);
  if (typeof ready.planDigest !== 'string') throw new Error('Expected actual frozen plan digest');
  expect(digest(buildExtractionPlan(snap, plan.outcome))).toBe(ready.planDigest);
  const bodyDigest = digest({ version: 1, snapshotDigest: digest(snap), outcome: plan.outcome });
  const hex = sha256(`autopilot-extraction-child-v1:${requestId}:${bodyDigest}:0`).slice(0, 32).split('');
  hex[12] = '8'; hex[16] = ((parseInt(hex.join('').charAt(16), 16) & 3) | 8).toString(16); const raw = hex.join('');
  expect(ready.reservations![0].requestId).toBe(`${raw.slice(0, 8)}-${raw.slice(8, 12)}-${raw.slice(12, 16)}-${raw.slice(16, 20)}-${raw.slice(20)}`);
  await expect(make(one).start(bearer, input())).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(snap);
});

test.each([
  { v1First: true, expired: false }, { v1First: false, expired: false },
  { v1First: true, expired: true }, { v1First: false, expired: true },
])('v1/v2 claim coexistence preserves both protocols %j', async ({ v1First, expired }) => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const service = make(empty); const genericInput = { ...input(), requestId: randomUUID() }; await nativeFailure();
  let old; let started;
  if (v1First) { old = await generic.start(bearer, genericInput); started = await service.start(bearer, input()); }
  else { started = await service.start(bearer, input()); old = await generic.start(bearer, genericInput); }
  const bytes = await artifact(old.id, SNAPSHOT_FILE);
  expect(started.id).not.toBe(old.id); expect((await artifact(started.id, SNAPSHOT_FILE)).version).toBe(2);
  expect(await artifact(old.id, SNAPSHOT_FILE)).toEqual(bytes); expect(calls).toBe(0);
  const first = v1First ? generic : service;
  const stale = expired ? (await first.claim(bearer))!.lease! : undefined;
  if (stale) await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()-interval '1 second' WHERE id=$1", [stale.jobId]);
  // Opposite-protocol claim goes first, so the older foreign row is waiting or
  // expired. Filtering after selecting LIMIT1 would deny and strand this job.
  const secondClaim = await (v1First ? service : generic).claim(bearer);
  const firstClaim = await first.claim(bearer);
  const v1Lease = (v1First ? firstClaim : secondClaim)!.lease!;
  const v2Lease = (v1First ? secondClaim : firstClaim)!.lease!;
  expect(v1Lease.jobId).toBe(old.id); expect(v2Lease.jobId).toBe(started.id);
  if (stale) await expect(first.discover(bearer, stale)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await service.discover(bearer, v2Lease)).toMatchObject({ id: started.id, state: 'completed', disposition: 'provider-empty' });
  expect(await generic.discover(bearer, v1Lease)).toMatchObject({ id: old.id, state: 'completed', disposition: 'provider-empty' });
  expect(await artifact(old.id, SNAPSHOT_FILE)).toEqual(bytes); expect(calls).toBe(2);
});

test('legacy validator retains candidate refusal while indexed producer ignores unrelated generic history', async () => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const first = await generic.start(bearer, input());
  for (let i = 1; i < 65; i++) await historicalCopy(first.id);
  await nativeFailure(); requestId = randomUUID();
  const service = make(empty); const started = await service.start(bearer, input());
  await expect(assertRealtimeOriginOwnership(engine, await artifact(started.id, SNAPSHOT_FILE), started.id)).rejects.toMatchObject({ code: 'recovery_origin_capacity' });
  expect(calls).toBe(0);
  expect(await engine.executeRaw("SELECT id FROM minion_jobs WHERE data->>'slug'=$1 AND queue=$2", [slug, EXTRACTION_QUEUE])).toHaveLength(66);
  expect(await service.discover(bearer, (await service.claim(bearer))!.lease!)).toMatchObject({ state: 'completed' });
  expect(calls).toBe(1);
});

test.each([63, 64])('legacy validator keeps its %s-history boundary without bounding indexed producer history', async count => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const first = await generic.start(bearer, input()); await generic.discover(bearer, (await generic.claim(bearer))!.lease!);
  for (let i = 1; i < count; i++) await historicalCopy(first.id, { completed: true });
  calls = 0; requestId = randomUUID(); await nativeFailure(); const service = make(empty);
  const started = await service.start(bearer, input()); const snapshot = await artifact(started.id, SNAPSHOT_FILE);
  if (count === 64) await expect(assertRealtimeOriginOwnership(engine, snapshot, started.id)).rejects.toMatchObject({ code: 'recovery_origin_capacity' });
  else await assertRealtimeOriginOwnership(engine, snapshot, started.id);
  expect(calls).toBe(0);
  expect(await service.discover(bearer, (await service.claim(bearer))!.lease!)).toMatchObject({ id: started.id, state: 'completed', disposition: 'provider-empty' });
  expect(await engine.executeRaw("SELECT id FROM minion_jobs WHERE data->>'slug'=$1 AND queue=$2", [slug, EXTRACTION_QUEUE])).toHaveLength(count + 1);
  expect(calls).toBe(1);
});

test.each([0, 1])('legacy validator keeps sixteen MiB plus %s boundary independently of exact indexed ownership', async overflow => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const first = await generic.start(bearer, input()); await generic.discover(bearer, (await generic.claim(bearer))!.lease!);
  const firstBytes = jsonBytes(await artifact(first.id, SNAPSHOT_FILE));
  requestId = randomUUID(); await nativeFailure(); const service = make(empty);
  // Keep the authentic indexed owner. No deleting a live parent to pretend the
  // event was never owned; only unrelated generic history grows in this fixture.
  const probe = await service.start(bearer, input()); const ownBytes = jsonBytes(await artifact(probe.id, SNAPSHOT_FILE));
  calls = 0;
  for (let i = 0; i < 3; i++) await historicalCopy(first.id, { encodedBytes: 4194304, completed: true });
  await historicalCopy(first.id, { encodedBytes: 4194304 - firstBytes - ownBytes + overflow, completed: true });
  const [sum] = await engine.executeRaw<{ bytes: string }>(`SELECT sum(octet_length(a.content))::text AS bytes FROM minion_attachments a
    JOIN minion_jobs j ON j.id=a.job_id WHERE j.data->>'slug'=$1 AND a.filename=$2`, [slug, SNAPSHOT_FILE]);
  expect(Number(sum.bytes)).toBe(16 * 1024 * 1024 + overflow);
  const snapshot = await artifact(probe.id, SNAPSHOT_FILE);
  if (overflow) await expect(assertRealtimeOriginOwnership(engine, snapshot, probe.id)).rejects.toMatchObject({ code: 'recovery_origin_capacity' });
  else await assertRealtimeOriginOwnership(engine, snapshot, probe.id);
  expect(calls).toBe(0);
  expect(await service.discover(bearer, (await service.claim(bearer))!.lease!)).toMatchObject({ state: 'completed', disposition: 'provider-empty' });
  expect(calls).toBe(1);
});

test('legacy actual-byte budget refuses excess snapshots but indexed producer never loads unrelated bodies', async () => {
  const page = await engine.readPageSnapshot(slug, { sourceId: 'default' });
  await engine.putPage(slug, { ...page!.page, compiled_truth: 'x'.repeat(1024 * 1024) }, { sourceId: 'default', expectedRevision: page!.revision });
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const first = await generic.start(bearer, input());
  for (let i = 1; i < 9; i++) await historicalCopy(first.id);
  const [sum] = await engine.executeRaw<{ bytes: string }>(`SELECT sum(octet_length(a.content))::text AS bytes FROM minion_attachments a
    JOIN minion_jobs j ON j.id=a.job_id WHERE j.data->>'slug'=$1 AND a.filename=$2`, [slug, SNAPSHOT_FILE]);
  expect(Number(sum.bytes)).toBeGreaterThan(16 * 1024 * 1024);
  await nativeFailure(); requestId = randomUUID();
  const service = make(empty); const started = await service.start(bearer, input());
  await expect(assertRealtimeOriginOwnership(engine, await artifact(started.id, SNAPSHOT_FILE), started.id)).rejects.toMatchObject({ code: 'recovery_origin_capacity' });
  expect(calls).toBe(0);
  expect(await service.discover(bearer, (await service.claim(bearer))!.lease!)).toMatchObject({ state: 'completed' });
  expect(calls).toBe(1);
});

test('bounded artifact read excludes oversized actual BYTEA despite forged small size metadata', async () => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const started = await generic.start(bearer, input());
  await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=1 WHERE job_id=$1 AND filename=$2',
    [started.id, SNAPSHOT_FILE, Buffer.alloc(4194305, 120)]);
  let returnedBytes = 0; const execute = engine.executeRaw;
  engine.executeRaw = new Proxy(execute, { apply(target, self, args) {
    return Promise.resolve(Reflect.apply(target, self, args)).then(rows => {
      if (String(args[0]).includes('FROM minion_attachments')) for (const row of rows) {
        if (row.content instanceof Uint8Array) returnedBytes += row.content.byteLength;
      }
      return rows;
    });
  } });
  try {
    await expect(readExtractionArtifact(engine, started.id, SNAPSHOT_FILE, started.snapshotDigest)).rejects.toMatchObject({ code: 'extraction_integrity' });
    expect(returnedBytes).toBe(0);
  } finally { engine.executeRaw = execute; }
});

test('invalid encoded read budget is a caller TypeError before SQL, not retained integrity authority', async () => {
  const execute = engine.executeRaw; let queries = 0;
  engine.executeRaw = new Proxy(execute, { apply() { queries++; throw new Error('Unexpected SQL for invalid caller budget'); } });
  try {
    for (const limit of [0, -1, 4194305, NaN, Infinity]) {
      await expect(readExtractionArtifact(engine, 1, SNAPSHOT_FILE, '0'.repeat(64), limit)).rejects.toBeInstanceOf(TypeError);
    }
    expect(queries).toBe(0);
  } finally { engine.executeRaw = execute; }
});

test.each(['index-missing', 'presence-missing', 'binding-changed'] as const)('post-provider %s preserves private outcome custody and blocks all publication', async mode => {
  await nativeFailure(); let startedId: number;
  const service = make(async snap => {
    const outcome = await one(snap);
    const [row] = await engine.executeRaw<{ submission_authority: { ownership: { indexId: number; gateId: number } } }>('SELECT submission_authority FROM minion_jobs WHERE id=$1', [startedId]);
    const pointers = row.submission_authority.ownership;
    if (mode === 'index-missing') await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [pointers.indexId]);
    else if (mode === 'presence-missing') await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2',
      [pointers.gateId, ownerPresenceFile(snap.origin!.failure.id)]);
    else await engine.executeRaw("UPDATE minion_jobs SET data=jsonb_set(data,'{tipSnapshotDigest}',$2::text::jsonb) WHERE id=$1", [pointers.indexId, JSON.stringify('0'.repeat(64))]);
    return outcome;
  });
  const started = await service.start(bearer, input()); startedId = started.id;
  const lease = (await service.claim(bearer))!.lease!;
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  const capsule = await artifact(started.id, QUARANTINE_FILE);
  expect(capsule).toMatchObject({ condition: mode === 'index-missing' ? 'owner_index_missing' : mode === 'presence-missing' ? 'owner_presence_missing' : 'owner_binding_changed',
    outcome: { ok: true, facts: [{ fact: 'A synthetic origin-bound fact.' }] } });
  expect(await service.status(bearer, requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure', quarantineDigest: digest(capsule) });
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE parent_job_id=$1', [started.id])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, PLAN_FILE])).toHaveLength(0);
  expect(calls).toBe(1); expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('indexed producer ignores unrelated damaged generic history; historical validator still refuses it', async () => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const history = await generic.start(bearer, input()); await generic.discover(bearer, (await generic.claim(bearer))!.lease!);
  requestId = randomUUID(); calls = 0; await nativeFailure();
  const service = make(one); const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [history.id, SNAPSHOT_FILE]);
  await expect(assertRealtimeOriginOwnership(engine, await artifact(started.id, SNAPSHOT_FILE), started.id)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(calls).toBe(0);
  expect(await service.discover(bearer, lease)).toMatchObject({ state: 'waiting-children' });
  expect(calls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, QUARANTINE_FILE])).toHaveLength(0);
});

test('legacy refusal is isolated from indexed claims across live and expired leases', async () => {
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const history = await generic.start(bearer, input()); await generic.discover(bearer, (await generic.claim(bearer))!.lease!);
  requestId = randomUUID(); calls = 0; await nativeFailure();
  const service = make(empty); const blocked = await service.start(bearer, input()); const blockedLease = (await service.claim(bearer))!.lease!;
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [history.id, SNAPSHOT_FILE]);
  await expect(assertRealtimeOriginOwnership(engine, await artifact(blocked.id, SNAPSHOT_FILE), blocked.id)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  const addHealthy = async () => {
    const nextSlug = `input/${randomUUID()}`;
    await engine.putPage(nextSlug, { type: 'note', title: 'Synthetic healthy input', compiled_truth:
      'A different sufficiently long synthetic page with an independent decision and supporting evidence for extraction.' }, { sourceId: 'default' });
    await nativeFailure(nextSlug);
    return service.start(bearer, { ...input(), requestId: randomUUID(), slug: nextSlug });
  };
  const healthy = await addHealthy(); const healthyLease = (await service.claim(bearer))!.lease!;
  expect(healthyLease.jobId).toBe(healthy.id); // blocked active/unexpired is excluded
  const later = await addHealthy();
  await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()-interval '1 second' WHERE id=$1", [blocked.id]);
  const selectedAgain = (await service.claim(bearer))!.lease!;
  expect(selectedAgain.jobId).toBe(blocked.id); // expired oldest consumes this slot
  await expect(service.discover(bearer, blockedLease)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await service.discover(bearer, selectedAgain)).toMatchObject({ id: blocked.id, state: 'completed' });
  const laterLease = (await service.claim(bearer))!.lease!;
  expect(laterLease.jobId).toBe(later.id); // its renewed live lease permits progress
  expect(await service.discover(bearer, healthyLease)).toMatchObject({ id: healthy.id, state: 'completed' });
  expect(await service.discover(bearer, laterLease)).toMatchObject({ id: later.id, state: 'completed' });
  expect(calls).toBe(3); expect((await service.status(bearer, requestId))!.state).toBe('completed');
});

test('post-provider ownership SQL failure is not classified as custody permission', async () => {
  const failureId = await nativeFailure(); const transaction = engine.transaction.bind(engine); let providerFinished = false;
  const unavailable = new Error('SYNTHETIC_OWNER_READ_DATABASE_FAILURE');
  engine.transaction = fn => transaction(async tx => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      if (providerFinished && String(args[0]).includes('WHERE idempotency_key=$1 LIMIT 2') && args[1]?.[0] === ownerEventKey(domain.sourceIncarnation, failureId)) throw unavailable;
      return Reflect.apply(target, self, args);
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
  });
  try {
    const service = make(async snap => { const outcome = await one(snap); providerFinished = true; return outcome; });
    const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
    await expect(service.discover(bearer, lease)).rejects.toBe(unavailable);
    providerFinished = false; // permit the independent read-only status observation
    expect((await service.status(bearer, requestId))!.state).toBe('active'); expect(calls).toBe(1);
    expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, QUARANTINE_FILE])).toHaveLength(0);
  } finally { engine.transaction = transaction; }
});

test('checked own-snapshot proof rejects post-provider damage before entering the ownership loop', async () => {
  await nativeFailure(); let ownId: number;
  const service = make(async snap => {
    const outcome = await one(snap);
    await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [ownId, SNAPSHOT_FILE]);
    return outcome;
  });
  const started = await service.start(bearer, input()); ownId = started.id; const lease = (await service.claim(bearer))!.lease!;
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  expect(await service.status(bearer, requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [ownId, QUARANTINE_FILE])).toHaveLength(0);
  expect(calls).toBe(1);
});

test('unindexed copied job cannot adopt an indexed owner; historical duplicate proof remains a refusal', async () => {
  await nativeFailure(); const service = make(one); const started = await service.start(bearer, input());
  const duplicate = await historicalCopy(started.id); const original = await artifact(started.id, SNAPSHOT_FILE);
  const other = await artifact(duplicate, SNAPSHOT_FILE); const lease = (await service.claim(bearer))!.lease!;
  await expect(service.start(bearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_owned' });
  await expect(assertRealtimeOriginOwnership(engine, original, started.id)).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(await service.discover(bearer, lease)).toMatchObject({ state: 'waiting-children' });
  const [copied] = await engine.executeRaw<{ data: { requestId: string } }>('SELECT data FROM minion_jobs WHERE id=$1', [duplicate]);
  const before = await engine.executeRaw('SELECT * FROM minion_jobs WHERE id=$1', [duplicate]);
  await expect(service.start(bearer, { ...input(), requestId: copied.data.requestId })).rejects.toMatchObject({ code: 'ownership_domain_unqualified' });
  expect(await service.status(bearer, copied.data.requestId)).toMatchObject({ publicationBlocked: 'ownership_domain_unqualified' });
  expect(await engine.executeRaw('SELECT * FROM minion_jobs WHERE id=$1', [duplicate])).toEqual(before);
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(original); expect(await artifact(duplicate, SNAPSHOT_FILE)).toEqual(other);
  expect(calls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, QUARANTINE_FILE])).toHaveLength(0);
  expect((await service.status(bearer, requestId))!.state).toBe('waiting-children');
});

test('legacy owner beyond scan limit remains refused; missing indexed parent cannot become a new owner', async () => {
  await nativeFailure(); const service = make(one); const original = await service.start(bearer, input());
  const generic = createExtractionProducer(engine, { enabled: true, approvals: [approval], provider: empty });
  const history = await generic.start(bearer, { ...input(), requestId: randomUUID() });
  await generic.discover(bearer, (await generic.claim(bearer))!.lease!);
  for (let i = 1; i < 65; i++) await historicalCopy(history.id, { completed: true });
  const lastOwner = await historicalCopy(original.id);
  await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [original.id]);
  const [row] = await engine.executeRaw<{ data: { requestId: string } }>('SELECT data FROM minion_jobs WHERE id=$1', [lastOwner]);
  requestId = row.data.requestId; calls = 0;
  await expect(assertRealtimeOriginOwnership(engine, await artifact(lastOwner, SNAPSHOT_FILE), lastOwner)).rejects.toMatchObject({ code: 'recovery_origin_capacity' });
  await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'ownership_domain_unqualified' });
  await expect(service.start(bearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect((await service.status(bearer, requestId))!.state).toBe('waiting'); expect(calls).toBe(0);
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [lastOwner, QUARANTINE_FILE])).toHaveLength(0);
});

test('malformed native origin metadata refuses before task admission with bounded origin classification', async () => {
  const id = await nativeFailure(); await engine.executeRaw("UPDATE ingest_log SET pages_updated='null'::jsonb WHERE id=$1", [id]);
  await expect(make(empty).start(bearer, input())).rejects.toMatchObject({ code: 'recovery_origin_invalid' });
  expect(calls).toBe(0);
});

test('out-of-contract native page type reports origin invalid before admission', async () => {
  await nativeFailure(); await engine.executeRaw('UPDATE pages SET type=$2 WHERE source_id=$1 AND slug=$3', ['default', 'x'.repeat(256), slug]);
  await expect(make(empty).start(bearer, input())).rejects.toMatchObject({ code: 'recovery_origin_invalid' });
  expect(calls).toBe(0);
});

test('real default native parser freezes a valid origin plan, not a seeded positive provenance object', async () => {
  await nativeFailure(); let transportCalls = 0;
  __setChatTransportForTests(async () => { transportCalls++; return { text: '{"facts":[]}', blocks: [], stopReason: 'end',
    usage: { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0 }, model: 'test:responder', providerId: 'test' }; });
  const service = make(); const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  expect(await service.discover(bearer, lease)).toMatchObject({ state: 'completed', disposition: 'provider-empty' });
  expect((await artifact(started.id, SNAPSHOT_FILE)).origin.failure.sourceRef).toBe(slug); expect(transportCalls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test.each(['task', 'provenance', 'visibility'] as const)('v2 factory refuses unsupported %s before any task/provider', field => {
  const changed = field === 'task' ? { ...approval, task: 'unqualified-task' }
    : { ...approval, recipe: { ...approval.recipe, ...(field === 'provenance' ? { provenance: 'mcp:extract_facts' } : { visibility: 'world' as const }) } };
  expect(() => createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [changed], provider: empty }))
    .toThrow(expect.objectContaining({ code: 'invalid_params' }));
  expect(calls).toBe(0);
});

test('two actual approved clients concurrently request one native event; exactly one owner/provider survives', async () => {
  await nativeFailure();
  const other = await oauth.registerClientManual('second-native-recovery', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  await oauth.rescopeClient(other.clientId, { allowedOperations: ['get_page', 'extract_facts'] });
  const otherBearer = (await oauth.exchangeClientCredentials(other.clientId, other.clientSecret!, 'read write')).access_token;
  const first = make(one); const second = createRealtimeRecoveryProducer(engine, { enabled: true,
    approvals: [{ ...approval, clientId: other.clientId }], provider: one, ownerDomains: [domain] });
  const secondInput = { ...input(), requestId: randomUUID() };
  const outcomes = await Promise.allSettled([first.start(bearer, input()), second.start(otherBearer, secondInput)]);
  expect(outcomes.filter(v => v.status === 'fulfilled')).toHaveLength(1);
  const rejected = outcomes.find(v => v.status === 'rejected') as PromiseRejectedResult;
  expect(rejected.reason).toMatchObject({ code: 'recovery_origin_owned' }); expect(calls).toBe(0);
  const index = outcomes[0].status === 'fulfilled' ? 0 : 1;
  const owner = index === 0 ? first : second; const ownerBearer = index === 0 ? bearer : otherBearer;
  const ownerInput = index === 0 ? input() : secondInput;
  const started = await owner.start(ownerBearer, ownerInput);
  const lease = (await owner.claim(ownerBearer))!.lease!;
  expect(await owner.discover(ownerBearer, lease)).toMatchObject({ state: 'waiting-children', factCount: 1 }); expect(calls).toBe(1);
  await expect(first.start(bearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_owned' });
  await expect(second.start(otherBearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_owned' });
  expect((await owner.start(ownerBearer, ownerInput)).snapshotDigest).toBe(started.snapshotDigest); expect(calls).toBe(1);
});

test.each(['completed', 'failed'] as const)('retained %s owner cannot be implicitly replaced by a changed request', async state => {
  await nativeFailure(); const service = make(state === 'completed' ? empty : async () => { calls++; return { ok: false, reason: 'provider_error' }; });
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  expect((await service.discover(bearer, lease)).state).toBe(state);
  const before = await artifact(started.id, SNAPSHOT_FILE);
  await expect(service.start(bearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_owned' });
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(before); expect(calls).toBe(1);
});

test.each(['originFailureId', 'originDigest'] as const)('corrupt owner %s refuses a new intent instead of hiding the old owner', async field => {
  await nativeFailure(); const service = make(empty); const started = await service.start(bearer, input());
  await engine.executeRaw('UPDATE minion_jobs SET submission_authority=jsonb_set(submission_authority,$2::text[],$3::text::jsonb) WHERE id=$1',
    [started.id, [field], JSON.stringify(field === 'originFailureId' ? 999999999 : '0'.repeat(64))]);
  await expect(service.start(bearer, { ...input(), requestId: randomUUID() })).rejects.toMatchObject({ code: 'recovery_origin_integrity' });
  expect(calls).toBe(0);
  expect(await engine.executeRaw("SELECT id FROM minion_jobs WHERE data->>'slug'=$1 AND queue=$2", [slug, EXTRACTION_QUEUE])).toHaveLength(1);
});

test.each(['deleted', 'tampered'] as const)('post-provider native marker %s retains sanitized private quarantine and no accepted effects', async mode => {
  const id = await nativeFailure();
  const service = make(async snap => {
    const outcome = await one(snap);
    if (mode === 'deleted') await engine.executeRaw('DELETE FROM ingest_log WHERE id=$1', [id]);
    else await engine.executeRaw("UPDATE ingest_log SET summary='changed after provider' WHERE id=$1", [id]);
    return outcome;
  });
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  let failure: unknown;
  try { await service.discover(bearer, lease); } catch (error) { failure = error; }
  expect(failure).toMatchObject({ code: 'extraction_integrity' });
  expect(JSON.stringify(failure)).not.toContain('A synthetic origin-bound fact.');
  expect(Object.prototype.hasOwnProperty.call(failure, 'artifact')).toBe(false);
  const quarantine = await artifact(started.id, QUARANTINE_FILE);
  expect(quarantine).toMatchObject({ condition: mode === 'deleted' ? 'origin_missing' : 'origin_changed', retention: 'full-sanitized-outcome',
    snapshotDigest: started.snapshotDigest, outcome: { ok: true, facts: [{ confidence: 0.37, source: 'mcp:put_page' }] } });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, PLAN_FILE])).toHaveLength(0);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE parent_job_id=$1', [started.id])).toHaveLength(0);
  expect(await service.status(bearer, requestId)).toMatchObject({ state: 'failed', disposition: 'integrity-failure', quarantineDigest: digest(quarantine) });
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' }); expect(calls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
});

test('oversized post-provider quarantine is explicit digest/size-only refusal, never claims full output recovery', async () => {
  const id = await nativeFailure(); approval = { ...approval, recipe: { ...approval.recipe, maxFacts: 25 } };
  const service = make(async snap => {
    const outcome = await one(snap); if (!outcome.ok || outcome.completion !== 'provider') throw new Error('Expected fact');
    await engine.executeRaw('DELETE FROM ingest_log WHERE id=$1', [id]);
    return { ...outcome, facts: Array.from({ length: 25 }, () => ({ ...outcome.facts[0], fact: '\u6e2c'.repeat(16000), context: '\u6e2c'.repeat(65536) })) };
  });
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'extraction_integrity' });
  const quarantine = await artifact(started.id, QUARANTINE_FILE);
  expect(quarantine).toMatchObject({ retention: 'digest-only-capacity-refusal', reason: 'artifact_capacity', fullOutcomeRetained: false });
  expect(quarantine.encodedOutcomeBytes).toBeGreaterThan(4194304); expect(quarantine.outcomeDigest).toMatch(/^[0-9a-f]{64}$/);
  expect(quarantine.outcome).toBeUndefined(); expect(JSON.stringify(quarantine).length).toBeLessThan(1024); expect(calls).toBe(1);
});

test('revoked actor cannot use marker damage to obtain a quarantine write', async () => {
  const id = await nativeFailure(); const client = await oauth.clientsStore.getClient(approval.clientId);
  const service = make(async snap => {
    const outcome = await one(snap); await engine.executeRaw('DELETE FROM ingest_log WHERE id=$1', [id]);
    await oauth.revokeToken(client!, { token: bearer }); return outcome;
  });
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  await expect(service.discover(bearer, lease)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, QUARANTINE_FILE])).toHaveLength(0);
  expect(calls).toBe(1);
});

test('database failure at the post-provider marker read propagates without an origin-missing quarantine', async () => {
  await nativeFailure(); const transaction = engine.transaction.bind(engine);
  const unavailable = new Error('SYNTHETIC_MARKER_READ_DATABASE_FAILURE'); let providerFinished = false;
  engine.transaction = fn => transaction(async tx => {
    const execute = tx.executeRaw;
    tx.executeRaw = new Proxy(execute, { apply(target, self, args) {
      if (providerFinished && String(args[0]).includes('FROM ingest_log f')) throw unavailable;
      return Reflect.apply(target, self, args);
    } });
    try { return await fn(tx); } finally { tx.executeRaw = execute; }
  });
  try {
    const service = make(async snap => { const outcome = await one(snap); providerFinished = true; return outcome; });
    const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
    await expect(service.discover(bearer, lease)).rejects.toBe(unavailable);
    expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, QUARANTINE_FILE])).toHaveLength(0);
    expect(await engine.executeRaw('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2', [started.id, PLAN_FILE])).toHaveLength(0);
    expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [started.id]))[0].status).toBe('active');
    expect(calls).toBe(1);
  } finally { engine.transaction = transaction; }
});

test('projected ineligibility is explicitly non-permanent and never widens the private input read', async () => {
  const full = `Visible.\n${TAKES_FENCE_BEGIN}\n${'PRIVATE_BODY_CANARY '.repeat(20)}\n${TAKES_FENCE_END}`;
  expect(isFactsBackstopEligible(slug, { type: 'note', compiled_truth: full, frontmatter: {} })).toEqual({ ok: true });
  const before = await engine.readPageSnapshot(slug, { sourceId: 'default' });
  await engine.putPage(slug, { ...before!.page, compiled_truth: full }, { sourceId: 'default', expectedRevision: before!.revision });
  await nativeFailure(); const service = make(empty); const started = await service.start(bearer, input());
  const snap = await artifact(started.id, SNAPSHOT_FILE);
  expect(snap.prompt).not.toContain('PRIVATE_BODY_CANARY'); expect(snap.prompt.trim().length).toBeLessThan(80);
  expect(snap.origin.policy).toMatchObject({ eligibilityInput: 'authenticated-get_page-projection', permanentEligibilityAcknowledgment: false,
    eligibility: { ok: false, reason: 'too_short' } });
  const lease = (await service.claim(bearer))!.lease!;
  expect(await service.discover(bearer, lease)).toMatchObject({ disposition: 'skipped', skipReason: 'eligibility_failed:too_short' }); expect(calls).toBe(0);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
});

test('disabled claim refuses distinctly before a candidate/locking transaction and preserves the original task', async () => {
  await nativeFailure(); const service = make(empty); const started = await service.start(bearer, input());
  await engine.setConfig('facts.extraction_enabled', 'false'); const before = await engine.executeRaw('SELECT * FROM minion_jobs WHERE id=$1', [started.id]);
  const transaction = engine.transaction.bind(engine); let transactions = 0;
  engine.transaction = async fn => { transactions++; return transaction(fn); };
  try { await expect(service.claim(bearer)).rejects.toMatchObject({ code: 'extraction_disabled' }); }
  finally { engine.transaction = transaction; }
  expect(transactions).toBe(0); expect(await engine.executeRaw('SELECT * FROM minion_jobs WHERE id=$1', [started.id])).toEqual(before); expect(calls).toBe(0);
});

test.each(['missing', 'truthy', 'extra', 'long-reason', 'selectedAt'] as const)('origin validator rejects exact malformed %s metadata', async mode => {
  await nativeFailure(); const service = make(empty); const started = await service.start(bearer, input());
  const snap = await artifact(started.id, SNAPSHOT_FILE);
  if (mode === 'missing') delete snap.origin.policy.eligibility;
  if (mode === 'truthy') snap.origin.policy.eligibility = { ok: 'true' };
  if (mode === 'extra') snap.origin.policy.eligibility = { ok: true, reason: 'unexpected' };
  if (mode === 'long-reason') snap.origin.policy.eligibility = { ok: false, reason: 'x'.repeat(513) };
  if (mode === 'selectedAt') snap.origin.selectedAt = 'not-a-native-time';
  expect(() => validateRealtimeRecoveryOrigin(snap)).toThrow(expect.objectContaining({ code: 'extraction_integrity' }));
  expect(calls).toBe(0);
});

test('origin capture itself derives current enabled state after an earlier true observation', async () => {
  await nativeFailure(); const service = make(empty); const started = await service.start(bearer, input());
  const snap = await artifact(started.id, SNAPSHOT_FILE);
  await engine.transaction(async tx => {
    expect(await isFactsExtractionEnabled(tx)).toBe(true);
    await tx.setConfig('facts.extraction_enabled', 'false');
    await expect(captureRealtimeRecoveryOrigin(tx, snap)).rejects.toMatchObject({ code: 'extraction_disabled' });
  });
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(snap); expect(calls).toBe(0);
});

test('status with absent enabled flag is read-only and never materializes a config default', async () => {
  await nativeFailure(); const service = make(empty); const started = await service.start(bearer, input());
  await engine.executeRaw("DELETE FROM config WHERE key='facts.extraction_enabled'");
  expect(await service.status(bearer, requestId)).toEqual(started);
  expect(await engine.executeRaw("SELECT key FROM config WHERE key='facts.extraction_enabled'")).toHaveLength(0); expect(calls).toBe(0);
});

test('fresh process resumes native OAuth and original v2 origin before its first provider, then replays without another run', async () => {
  const failureId = await nativeFailure(); const service = make(empty);
  const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  const original = await artifact(started.id, SNAPSHOT_FILE);
  await disposePersistenceConsumer(engine); await engine.disconnect(); open = false;
  const program = `
    import {createOperatorEngine} from './src/core/engine-factory.ts';
    import {createRealtimeRecoveryProducer} from './src/core/autopilot-service/extraction-producer.ts';
    const input=await Bun.stdin.json(); const engine=await createOperatorEngine(input.config); await engine.connect(input.config);
    let calls=0, failureId=null;
    try {
      const service=createRealtimeRecoveryProducer(engine,{enabled:true,approvals:[input.approval],ownerDomains:[input.domain],provider:async snap=>{
        calls++; failureId=snap.origin.failure.id; return {ok:true,completion:'provider',facts:[]};
      }});
      const first=await service.discover(input.bearer,input.lease); const replay=await service.discover(input.bearer,input.lease);
      process.stdout.write(JSON.stringify({first,replay,calls,failureId,pid:process.pid}));
    } finally { await engine.disconnect(); }
  `;
  try {
    const child = Bun.spawn([process.execPath, '-e', program], { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe', cwd: process.cwd() });
    child.stdin.write(JSON.stringify({ config, approval, domain, bearer, lease })); child.stdin.end();
    const [output, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
    expect(code).toBe(0); expect(stderr).not.toContain(bearer);
    const result = JSON.parse(output);
    expect(result.pid).not.toBe(process.pid); expect(result.calls).toBe(1); expect(result.failureId).toBe(failureId);
    expect(result.first).toEqual(result.replay); expect(result.first).toMatchObject({ state: 'completed', disposition: 'provider-empty', snapshotDigest: started.snapshotDigest });
  } finally { engine = await createOperatorEngine(config); await engine.connect(config); open = true; }
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(original);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
}, 60000);

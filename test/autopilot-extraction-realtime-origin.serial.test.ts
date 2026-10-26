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
import type { ExtractionApproval, ExtractionProvider, ExtractionSnapshot } from '../src/core/autopilot-service/extraction-contract.ts';
import { REALTIME_RECOVERY_TASK } from '../src/core/autopilot-service/extraction-realtime-origin.ts';
import { PLAN_FILE, SNAPSHOT_FILE, buildExtractionPlan } from '../src/core/autopilot-service/extraction-plan.ts';
import { writeFactsAbsorbFailure } from '../src/core/facts/absorb-log.ts';
import { digest, sha256 } from '../src/core/persistence/digest.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { __setChatTransportForTests, resetGateway } from '../src/core/ai/gateway.ts';

let engine: BrainEngine; let oauth: GBrainOAuthProvider; let approval: ExtractionApproval;
let bearer: string; let slug: string; let requestId: string; let calls: number;
let directory: string; let config: { engine: 'pglite'; database_path: string }; let open = false;
const input = () => ({ requestId, slug, task: REALTIME_RECOVERY_TASK });
const make = (provider?: ExtractionProvider) => createRealtimeRecoveryProducer(engine, { enabled: true, approvals: [approval], provider });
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
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), 'autopilot-recovery-origin-'));
  config = { engine: 'pglite', database_path: join(directory, 'db') };
  engine = await createOperatorEngine(config); await engine.connect(config); await engine.initSchema();
  open = true;
  await engine.setConfig('sync.write_through', 'false');
  oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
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
  const failureId = await nativeFailure(); let observed: ExtractionSnapshot | undefined;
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

test('real default native parser freezes a valid origin plan, not a seeded positive provenance object', async () => {
  await nativeFailure(); let transportCalls = 0;
  __setChatTransportForTests(async () => { transportCalls++; return { text: '{"facts":[]}', blocks: [], stopReason: 'end',
    usage: { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0 }, model: 'test:responder', providerId: 'test' }; });
  const service = make(); const started = await service.start(bearer, input()); const lease = (await service.claim(bearer))!.lease!;
  expect(await service.discover(bearer, lease)).toMatchObject({ state: 'completed', disposition: 'provider-empty' });
  expect((await artifact(started.id, SNAPSHOT_FILE)).origin.failure.sourceRef).toBe(slug); expect(transportCalls).toBe(1);
  expect(await engine.executeRaw('SELECT id FROM persistence_requests')).toHaveLength(0);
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
      const service=createRealtimeRecoveryProducer(engine,{enabled:true,approvals:[input.approval],provider:async snap=>{
        calls++; failureId=snap.origin.failure.id; return {ok:true,completion:'provider',facts:[]};
      }});
      const first=await service.discover(input.bearer,input.lease); const replay=await service.discover(input.bearer,input.lease);
      process.stdout.write(JSON.stringify({first,replay,calls,failureId,pid:process.pid}));
    } finally { await engine.disconnect(); }
  `;
  try {
    const child = Bun.spawn([process.execPath, '-e', program], { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe', cwd: process.cwd() });
    child.stdin.write(JSON.stringify({ config, approval, bearer, lease })); child.stdin.end();
    const [output, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
    expect(code).toBe(0); expect(stderr).not.toContain(bearer);
    const result = JSON.parse(output);
    expect(result.pid).not.toBe(process.pid); expect(result.calls).toBe(1); expect(result.failureId).toBe(failureId);
    expect(result.first).toEqual(result.replay); expect(result.first).toMatchObject({ state: 'completed', disposition: 'provider-empty', snapshotDigest: started.snapshotDigest });
  } finally { engine = await createOperatorEngine(config); await engine.connect(config); open = true; }
  expect(await artifact(started.id, SNAPSHOT_FILE)).toEqual(original);
  expect(await engine.executeRaw("SELECT id FROM ingest_log WHERE source_ref=$1 AND source_type='facts:absorb-recovered'", [slug])).toHaveLength(0);
}, 60000);

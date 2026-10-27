/**
 * Actual native PGLite worker + real `jobs` handler registration + genuine OAuth
 * permits + real retrieval-maintenance enrollment. Only the embedding SDK
 * transport is replaced (native model/dimension/budget resolution retained);
 * no vendor execution is claimed. The protected extraction pump needs the
 * root-owned owner files and is qualified separately in the owner sandbox.
 *
 * Tests are ORDERED: the binding is immutable per engine, so the file first
 * proves the unbound refusals, then binds the pump, then the verifier.
 */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { ServiceApproval } from '../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval, WorkerControlPort } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { bindWorkerEmbeddingMaintenancePump } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion } from '../src/core/autopilot-service/worker-completion.ts';
import { createWorkerCompletionVerifier, createWorkerEmbeddingPump } from '../src/core/autopilot-service/worker-runtime-binding.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { installPageProjection, readProjectionSnapshot, rebuildPendingPageProjections } from '../src/core/page-state/projections.ts';
import { runPersistenceAdministration } from '../src/core/persistence/administration.ts';
import { registerLocalWriter, withVerifiedLocalRegistration, localHostId } from '../src/core/persistence/identity.ts';
import { claimNextWrite } from '../src/core/persistence/journal.ts';
import { prepareRetrievalMaintenance } from '../src/core/persistence/retrieval-maintenance-prepare.ts';
import { publishMutation } from '../src/core/persistence/coordinator.ts';
import type { PersistenceEffect } from '../src/core/persistence/effect-model.ts';
import { configureGateway, getEmbeddingDimensions, getEmbeddingModel, resetGateway, __setEmbedTransportForTests } from '../src/core/ai/gateway.ts';
import { quoteIdentifier, resolveActiveEmbeddingColumnFromEngine } from '../src/core/search/embedding-column.ts';
import { embedBackfillLockId } from '../src/core/embed-backfill-lock.ts';
import { hashToken } from '../src/core/utils.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { WorkerTaskParkedError } from '../src/core/autopilot-service/worker-task-parked.ts';
import { createExtractionProducer } from '../src/core/autopilot-service/extraction-producer.ts';
import type { ExtractionApproval, ExtractionProvider } from '../src/core/autopilot-service/extraction-contract.ts';

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string;
let model: string; let dimensions: number; let priorKey: string | undefined;
let transport: (texts: string[]) => Promise<void> = async () => {};
let transportCalls = 0; let lastDaemonError: unknown; let perCallUsd = 0;
const config = { engine: 'pglite', embedding_model: '', embedding_dimensions: 0 } as unknown as GBrainConfig;

beforeAll(async () => {
  engine = await createOperatorEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite' }); await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  [{ brain_id: brainId }] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  // Keep the pinned suite shape (model + active vector width); add only a
  // synthetic key so native credential diagnosis resolves without a network.
  model = getEmbeddingModel(); dimensions = getEmbeddingDimensions();
  // The worker refreshes its gateway from the process environment before
  // embedding jobs; a synthetic key is all it needs with the transport stubbed.
  priorKey = process.env.OPENAI_API_KEY; process.env.OPENAI_API_KEY = 'synthetic-no-network';
  configureGateway({ embedding_model: model, embedding_dimensions: dimensions, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
  Object.assign(config, { embedding_model: model, embedding_dimensions: dimensions });
  __setEmbedTransportForTests(async ({ values }) => {
    transportCalls++;
    await transport(values as string[]);
    // Large reported usage makes the actual native price accounting non-trivial.
    return { embeddings: (values as string[]).map(() => { const v = Array(dimensions).fill(0); v[0] = 1; return v; }), usage: { tokens: 1_000_000 } } as never;
  });
}, 60_000);
afterAll(async () => {
  if (priorKey === undefined) delete process.env.OPENAI_API_KEY; else process.env.OPENAI_API_KEY = priorKey;
  __setEmbedTransportForTests(null); resetGateway(); await disposePersistenceConsumer(engine); await engine.disconnect(); }, 60_000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw("DELETE FROM config WHERE key='embed.backfill_max_usd'");
  // Operator-declared price for the pinned model: $0.01/token makes spend exact and nontrivial.
  await engine.setConfig('pricing.overrides', JSON.stringify({ [getEmbeddingModel()]: 10_000 }));
  transport = async () => {}; transportCalls = 0;
});

const authored = (body: string) => ({ type: 'note', title: 'Synthetic retrieval', compiled_truth: body, timeline: 'Original timeline', frontmatter: {} });
const budget = { version: 1, max_page_attempts: 2, max_input_bytes: 1024 * 1024 };

async function fixture() {
  const sourceId = `bind-${randomUUID().replaceAll('-', '').slice(0, 20)}`;
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const registration = await registerLocalWriter(engine, 'cli');
  const admin = (params: Record<string, unknown>) => withVerifiedLocalRegistration(engine, registration, () => runPersistenceAdministration(engine, 'retrieval_rebuild', params));
  const client = await provider.registerClientManual(`synthetic-bind-${sourceId}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
  const bearer = (await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  const tasks = ['autopilot-cycle', 'embed-backfill'].map(name => ({ name, requiresPublication: false, publicationOperations: [] as string[] }));
  const approval: ServiceApproval = { clientId: client.clientId, sourceId, roles: ['scheduler', 'worker'], tasks };
  const worker: WorkerControlApproval = { version: 1, protocol: 'worker-control-v1', clientId: client.clientId, sourceId,
    sourceIncarnation: incarnation, queues: ['default'], tasks };
  const control = createWorkerControlPort(engine, { enabled: true, approval: worker, credential: { async prepare() {}, current: () => bearer },
    privateDomains: { serviceApprovals: [approval], extractionApprovals: [], ownerDomains: [] } });
  const service = createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue: 'default' });
  /** Real admitted retrieval maintenance with an armed finite attempt budget. */
  async function enroll(slug: string, rebuild = true) {
    const body = `Original synthetic science content for ${slug}`;
    await engine.putPage(slug, authored(body), { sourceId });
    const unsealed = (await readProjectionSnapshot(engine, slug, sourceId, { allowUnsealed: true }))!;
    await installPageProjection(engine, unsealed, [{ chunk_index: 0, chunk_text: body, chunk_source: 'compiled_truth' }], { seal: true });
    await engine.executeRaw('UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id=$1 AND slug=$2', [sourceId, slug]);
    await engine.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason) SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation'
      FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1 AND p.slug=$2 ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation'`, [sourceId, slug]);
    const preview = await admin({ action: 'preview', source_id: sourceId, slug });
    const input: Record<string, unknown> = { ...preview, action: 'admit', request_id: randomUUID(), plan_sha256: 'a'.repeat(64), attempt_budget: budget };
    delete input.provider_calls;
    await admin(input);
    const claimed = await claimNextWrite(engine, localHostId());
    if (!claimed) throw new Error('Missing native maintenance claim');
    expect((await publishMutation(engine, claimed, await prepareRetrievalMaintenance(engine, claimed), localHostId())).state).toBe('committed');
    if (rebuild) await rebuildPendingPageProjections(engine, 100);
    const [effect] = await engine.executeRaw<PersistenceEffect>("SELECT * FROM persistence_effects WHERE request_id=$1::uuid AND kind='embedding'", [claimed.id]);
    if (!effect) throw new Error('Missing native maintenance effect');
    return effect;
  }
  const schedule = (task: string, input: Record<string, unknown>) => service.schedule(bearer, { requestId: randomUUID(), task, input, publications: [] });
  return { sourceId, incarnation, client, bearer, control, enroll, schedule };
}

/** The actual MinionWorker loop over the finite protected port and the REAL jobs.ts handlers. */
async function runWorker(control: WorkerControlPort, jobId: number, maxMs = 20_000) {
  const daemon = new MinionWorker(deploymentRuntime(engine), { workerControl: control, queue: 'default', concurrency: 1,
    pollInterval: 10, healthCheckInterval: 0, stalledInterval: 100000 });
  await registerBuiltinHandlers(daemon, deploymentRuntime(engine), { quiet: true });
  let daemonError: unknown; let settled = false;
  const running = daemon.start().catch(error => { daemonError = error; }).finally(() => { settled = true; });
  try {
    for (let waited = 0; waited < maxMs && !settled; waited += 50) {
      const [row] = await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [jobId]);
      if (row && !['waiting', 'active'].includes(row.status)) break;
      await Bun.sleep(50);
    }
  } finally { daemon.stop(); await running; }
  lastDaemonError = daemonError;
  const [row] = await engine.executeRaw<{ status: string; attempts_made: number; result: Record<string, unknown> | null; error_text: string | null }>(
    'SELECT status,attempts_made,result,error_text FROM minion_jobs WHERE id=$1', [jobId]);
  return row;
}
const effectFor = async (id: string | number) => (await engine.executeRaw<PersistenceEffect>('SELECT * FROM persistence_effects WHERE id=$1', [id]))[0];
const attempts = (effect: PersistenceEffect) => effect.data.maintenance?.version === 2 ? effect.data.maintenance.attempts : [];
async function vectors(sourceId: string, slug: string) {
  const column = await resolveActiveEmbeddingColumnFromEngine(engine);
  const name = quoteIdentifier(column.name);
  return engine.executeRaw<{ has_vector: boolean; dims: number | null; model: string; hashed: boolean }>(`SELECT c.${name} IS NOT NULL AS has_vector,
    CASE WHEN c.${name} IS NULL THEN NULL ELSE vector_dims(c.${name}) END AS dims,c.model,COALESCE(c.embedded_text_hash=md5(c.chunk_text),false) AS hashed
    FROM content_chunks c JOIN pages p ON p.id=c.page_id WHERE p.source_id=$1 AND p.slug=$2 ORDER BY c.chunk_index`, [sourceId, slug]);
}
const sourceConfig = async (sourceId: string) => (await engine.executeRaw<{ config: Record<string, unknown> }>('SELECT config FROM sources WHERE id=$1', [sourceId]))[0].config;
const spendCents = async (clientId: string) => Number((await engine.executeRaw<{ cents: string | null }>(
  "SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1 AND operation='embed-backfill'", [clientId]))[0].cents ?? 0);
const lockHeld = async (sourceId: string) => (await engine.executeRaw('SELECT id FROM gbrain_cycle_locks WHERE id=$1', [embedBackfillLockId(sourceId)])).length > 0;

test('unbound pumps refuse protected cycle and embedding work before any reservation, provider call or freshness', async () => {
  const f = await fixture(); const effect = await f.enroll('item');
  const embed = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  const before = await sourceConfig(f.sourceId); const globalBefore = await engine.getConfig('autopilot.last_global_at');
  const embedRow = await runWorker(f.control, embed.id);
  expect(embedRow.status).not.toBe('completed'); expect(embedRow.error_text).toContain('no installed protected embedding maintenance pump');
  expect(transportCalls).toBe(0); expect(attempts(await effectFor(effect.id))).toEqual([]);
  expect(await lockHeld(f.sourceId)).toBe(false);
  const cycle = await f.schedule('autopilot-cycle', { source_id: f.sourceId });
  const cycleRow = await runWorker(f.control, cycle.id);
  expect(cycleRow.status).not.toBe('completed'); expect(cycleRow.error_text).toContain('no installed protected extraction pump');
  expect(await sourceConfig(f.sourceId)).toEqual(before); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
});

test('a bound pump without the completion verifier performs native work but can never complete or stamp', async () => {
  bindWorkerEmbeddingMaintenancePump(engine, createWorkerEmbeddingPump(engine, config));
  const f = await fixture(); const effect = await f.enroll('item');
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  const before = await sourceConfig(f.sourceId);
  const row = await runWorker(f.control, job.id);
  expect(transportCalls).toBe(1); expect((await effectFor(effect.id)).state).toBe('committed');
  expect(row.status).not.toBe('completed'); expect(row.error_text).toContain('no installed full-phase native completion verifier');
  expect(row.result).toBeNull(); expect(await sourceConfig(f.sourceId)).toEqual(before);
});

test('bound runtime drains every assigned maintenance effect, settles spend and completes with freshness none', async () => {
  bindWorkerTaskCompletion(engine, createWorkerCompletionVerifier(engine, brainId));
  const f = await fixture(); const first = await f.enroll('p-aaa'); const second = await f.enroll('p-bbb');
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  const before = await sourceConfig(f.sourceId); const globalBefore = await engine.getConfig('autopilot.last_global_at');
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  expect(row.result).toMatchObject({ status: 'success', sourceId: f.sourceId, embedded: 2, chunksProcessed: 2 });
  expect(transportCalls).toBe(2);
  for (const [effect, slug] of [[first, 'p-aaa'], [second, 'p-bbb']] as const) {
    const done = await effectFor(effect.id);
    expect(done.state).toBe('committed'); expect(done.outcome).toMatchObject({ embedding: 'installed', model });
    expect(attempts(done)).toHaveLength(1);
    const rows = await vectors(f.sourceId, slug);
    expect(rows.length).toBeGreaterThan(0);
    for (const v of rows) expect(v).toEqual({ has_vector: true, dims: dimensions, model, hashed: true });
  }
  // Native price accounting of the job's existing tracker (equal-size inputs at
  // the operator-declared price), settled against the authenticated principal.
  const spent = Number(row.result?.spentUsd);
  expect(spent).toBeGreaterThan(0.02); perCallUsd = spent / 2;
  expect(await spendCents(f.client.clientId)).toBe(Math.ceil(spent * 100));
  expect(await sourceConfig(f.sourceId)).toEqual(before); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
  expect(await lockHeld(f.sourceId)).toBe(false);
});

test('a pending projection rebuild parks the original job with no attempt, reservation, call or completion', async () => {
  const f = await fixture(); const effect = await f.enroll('item', false);
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  const row = await runWorker(f.control, job.id);
  expect(row).toMatchObject({ status: 'delayed', attempts_made: 0, result: null });
  expect(row.error_text).toContain('projection_pending');
  const parked = await effectFor(effect.id);
  expect(transportCalls).toBe(0); expect(parked.state).toBe('queued'); expect(parked.error_code).toBe('projection_pending');
  expect(attempts(parked)).toEqual([]);
});

test('budget exhaustion returns the existing budget_exhausted result with settled spend and no further paid call', async () => {
  expect(perCallUsd).toBeGreaterThan(0);
  const f = await fixture(); const first = await f.enroll('p-ccc'); const second = await f.enroll('p-ddd'); const third = await f.enroll('p-eee');
  const cap = Number((perCallUsd * 1.5).toFixed(6));
  await engine.setConfig('embed.backfill_max_usd', String(cap));
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  const row = await runWorker(f.control, job.id);
  // The first page fits the cap; the second page's durable reservation is made,
  // then the native tracker refuses its dispatch. No later page is attempted.
  expect(lastDaemonError).toBeUndefined();
  expect(transportCalls).toBe(1);
  expect(row.status).toBe('completed');
  expect(row.result).toMatchObject({ status: 'budget_exhausted', sourceId: f.sourceId, budgetCapUsd: cap });
  expect(Number(row.result?.spentUsd)).toBeCloseTo(perCallUsd, 6);
  expect(await spendCents(f.client.clientId)).toBe(Math.ceil(Number(row.result?.spentUsd) * 100));
  expect((await effectFor(first.id)).state).toBe('committed');
  const stopped = await effectFor(second.id);
  expect(stopped.state).toBe('queued'); expect(stopped.error_code).toBe('job_budget_exhausted'); expect(attempts(stopped)).toHaveLength(1);
  expect((await vectors(f.sourceId, 'p-ddd')).every(v => !v.has_vector)).toBe(true);
  const untouched = await effectFor(third.id);
  expect(untouched.state).toBe('queued'); expect(attempts(untouched)).toEqual([]);
  expect(await lockHeld(f.sourceId)).toBe(false);
});

test('revoking the worker credential mid-drain refuses the next paid enrollment and completion', async () => {
  const f = await fixture(); const first = await f.enroll('alpha'); const second = await f.enroll('beta');
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  transport = async () => {
    if (transportCalls === 1) await engine.executeRaw('UPDATE oauth_tokens SET expires_at=$2 WHERE token_hash=$1', [hashToken(f.bearer), Math.floor(Date.now() / 1000) - 1]);
  };
  const row = await runWorker(f.control, job.id, 4000);
  expect(transportCalls).toBe(1);
  // The revoked principal can neither enroll the next page, nor complete or fail
  // the job, nor claim again: the original job stays active under its lease.
  expect(row.status).toBe('active'); expect(row.result).toBeNull();
  expect(lastDaemonError).toMatchObject({ code: 'permission_denied' });
  expect((await effectFor(first.id)).state).toBe('committed');
  const refused = await effectFor(second.id);
  expect(refused.state).toBe('queued'); expect(attempts(refused)).toEqual([]);
});

test('a job admitted before the work owns it; later-admitted effects are outside its completion proof', async () => {
  const f = await fixture();
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  await Bun.sleep(5);
  const later = await f.enroll('later', false); // projection pending: would park if assigned
  const row = await runWorker(f.control, job.id);
  expect(row.status).toBe('completed'); expect(row.result).toMatchObject({ status: 'success', embedded: 0, chunksProcessed: 0 });
  expect(transportCalls).toBe(0);
  const unassigned = await effectFor(later.id);
  expect(unassigned.state).toBe('queued'); expect(attempts(unassigned)).toEqual([]);
});

test('the embed verifier itself refuses a handler-claimed completion while assigned effects remain open', async () => {
  const f = await fixture(); const effect = await f.enroll('p-fff');
  const job = await f.schedule('embed-backfill', { sourceId: f.sourceId });
  expect(await f.control.startup({ queue: 'default', registeredNames: ['embed-backfill'] })).toMatchObject({ state: 'ready' });
  expect((await f.control.claim('direct-embed', 30000, 'default', ['embed-backfill']))?.id).toBe(job.id);
  await expect(f.control.completeJob(job.id, 'direct-embed', { status: 'success', embedded: 1 })).rejects.toBeInstanceOf(WorkerTaskParkedError);
  const [held] = await engine.executeRaw<{ status: string; result: unknown }>('SELECT status,result FROM minion_jobs WHERE id=$1', [job.id]);
  expect(held).toEqual({ status: 'active', result: null });
  expect((await effectFor(effect.id)).state).toBe('queued'); expect(transportCalls).toBe(0);
});

test('the cycle verifier parks on publication-pending protected parents, ignores skips and never stamps cycle freshness', async () => {
  const f = await fixture();
  const extraction: ExtractionApproval = { clientId: f.client.clientId, sourceId: f.sourceId, roles: ['scheduler', 'worker'], task: 'synthetic-facts',
    inputPrefixes: ['input/'], recipe: { version: 1, model: 'synthetic:fixed', maxFacts: 2, maxTokens: 1000, promptAppendix: null,
      junkFilter: true, notability: ['high'], visibility: 'private', provenance: 'synthetic:runtime-binding' } };
  let outcome: Awaited<ReturnType<ExtractionProvider>> = { ok: true, completion: 'skipped', skipReason: 'empty_input', facts: [] };
  const producer = createExtractionProducer(engine, { enabled: true, approvals: [extraction], provider: async () => outcome });
  const discover = async (slug: string) => {
    await engine.putPage(slug, authored('A sufficiently long original synthetic input for extraction discovery.'), { sourceId: f.sourceId });
    const parent = await producer.start(f.bearer, { requestId: randomUUID(), task: extraction.task, slug });
    return { parent, status: await producer.discover(f.bearer, (await producer.claim(f.bearer))!.lease!) };
  };
  const skipped = await discover('input/skipped');
  expect(skipped.status).toMatchObject({ state: 'completed', disposition: 'skipped' });
  const before = await sourceConfig(f.sourceId);
  expect(await f.control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  const first = await f.schedule('autopilot-cycle', { source_id: f.sourceId });
  await f.control.claim('cycle-one', 30000, 'default', ['autopilot-cycle']);
  // Only an intentional skip is in scope: nothing to publish, and the protected
  // phase proof alone never claims the full configured cycle.
  expect(await f.control.completeJob(first.id, 'cycle-one', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  expect(await sourceConfig(f.sourceId)).toEqual(before);
  outcome = { ok: true, completion: 'provider', facts: [{ fact: 'Synthetic measured claim', kind: 'event', confidence: .5, notability: 'high',
    entity_slug: null, source: 'synthetic:runtime-binding', source_session: null, embedding: null } as never] };
  const pending = await discover('input/pending');
  expect(pending.status).toMatchObject({ state: 'waiting-children', disposition: 'facts-prepared' });
  const second = await f.schedule('autopilot-cycle', { source_id: f.sourceId });
  await f.control.claim('cycle-two', 30000, 'default', ['autopilot-cycle']);
  await expect(f.control.completeJob(second.id, 'cycle-two', { status: 'native_phase_completed' })).rejects.toMatchObject({ reason: 'native_receipts_pending' });
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [second.id]))[0].status).toBe('active');
  expect(await sourceConfig(f.sourceId)).toEqual(before);
});

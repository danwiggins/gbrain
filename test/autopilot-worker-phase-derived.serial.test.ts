/**
 * Track D3: protected derived-metadata adapters (resolve_symbol_edges,
 * recompute_emotional_weight) and the read-only orphans diagnostic, behind the
 * B3 pause switch. Actual MinionWorker loop over the finite protected port, the
 * REAL jobs.ts handlers, genuine OAuth clients/permits, the deployment writer
 * guard ENABLED (persistence_brain.enabled) and the real completion verifier.
 * No provider transport is reachable: the chat/embed seams count and throw.
 *
 * Backend: PGLite by default; GBRAIN_TEST_PHASE_BACKEND=postgres with
 * DATABASE_URL runs the same file against PostgreSQL (harness only).
 */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { ServiceApproval } from '../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval, WorkerControlPort } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { bindWorkerExtractionPump, bindWorkerPhasePump, type WorkerExecutionBinding } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion } from '../src/core/autopilot-service/worker-completion.ts';
import { createWorkerCompletionVerifier, createWorkerExtractionPump } from '../src/core/autopilot-service/worker-runtime-binding.ts';
import { createWorkerPhasePump, verifyProtectedPhase } from '../src/core/autopilot-service/worker-phase-pump.ts';
import { bindProtectedRetentionPolicySource } from '../src/core/autopilot-service/worker-phase-purge.ts';
import { outcomeFile, PHASE_ARTIFACT_PREFIX, PROTECTED_PHASES, readPhaseArtifact, type ProtectedPhase } from '../src/core/autopilot-service/worker-phase-contract.ts';
import { EMOTION_PAGE_LIMIT, SYMBOL_CHUNK_LIMIT, weighWindow } from '../src/core/autopilot-service/worker-phase-derived.ts';
import { parseEmotionalWeightSettings, readEmotionalWeightSettingsSnapshot } from '../src/core/cycle/recompute-emotional-weight.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { computeEmotionalWeight } from '../src/core/cycle/emotional-weight.ts';
import { EDGE_EXTRACTOR_VERSION_TS, readEdgeResolution, resolveSymbolEdgesIncremental } from '../src/core/chunkers/symbol-resolver.ts';
import { findOrphans } from '../src/commands/orphans.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { ALL_PHASES, cycleLockIdFor } from '../src/core/cycle.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { installSyntheticPacks } from './helpers/synthetic-schema-pack.ts';
import { bindProtectedPackSource } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { measureCyclePack } from '../src/core/cycle/phase-gates.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const NO_PHASE_PACK = 'synthetic-no-pack-phases';
const SINCE = '2026-10-28T00:00:00.000Z';
const pauseOf = (allow_phases: string[]) => resolveAutopilotPause({ engine: BACKEND,
  autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);
const DERIVED = ['resolve_symbol_edges', 'recompute_emotional_weight', 'orphans'];

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string;
const bearers = new Map<string, string>();
const config = { engine: BACKEND } as unknown as GBrainConfig;
let providerCalls = 0;
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK };
const pool = Array.from({ length: 12 }, () => `derived-${randomUUID().replaceAll('-', '').slice(0, 16)}`);
let restorePacks: () => void;

beforeAll(async () => {
  if (BACKEND === 'postgres') assertSafeE2eDatabaseUrl(process.env.DATABASE_URL ?? '');
  engine = await createOperatorEngine({ engine: BACKEND } as never);
  await engine.connect(BACKEND === 'postgres' ? { engine: 'postgres', database_url: process.env.DATABASE_URL } as never : { engine: 'pglite' } as never);
  await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  [{ brain_id: brainId }] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  process.env.ANTHROPIC_API_KEY = 'synthetic-no-network';
  __setChatTransportForTests(async () => { providerCalls++; throw new Error('no provider call is expected in derived adapters'); });
  __setEmbedTransportForTests(async () => { providerCalls++; throw new Error('no provider call is expected in derived adapters'); });
  restorePacks = installSyntheticPacks({ [NO_PHASE_PACK]: [] });
  process.env.GBRAIN_SCHEMA_PACK = NO_PHASE_PACK; // extract_atoms is a genuine pack skip here
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  for (const id of pool) await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [id]);
  await engine.executeRaw("UPDATE sources SET local_path=NULL WHERE id='default'");
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  bindWorkerExtractionPump(engine, createWorkerExtractionPump(engine, {} as never, {} as never));
  bindWorkerPhasePump(engine, createWorkerPhasePump(engine, { config, credential: {
    async prepare() {}, current: clientId => { const b = bearers.get(clientId); if (!b) throw new Error('unknown client'); return b; } } }));
  bindWorkerTaskCompletion(engine, createWorkerCompletionVerifier(engine, brainId));
  // The owner's pack measurement (D2): the default source's whole plan proves the synthesize_concepts pack skip with it.
  bindProtectedPackSource(engine, measureCyclePack);
  // D6: the default source's plan also runs purge; a trusted operator hold policy (nothing is ever deleted).
  bindProtectedRetentionPolicySource(engine, () => ({ policy: { version: 1, state: 'hold' } }));
}, 120_000);
afterAll(async () => {
  for (const [key, value] of Object.entries(priorEnv)) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  __setChatTransportForTests(null); __setEmbedTransportForTests(null); restorePacks();
  await disposePersistenceConsumer(engine);
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  // A shared PostgreSQL test database outlives this file: remove the pages this suite put in the default source
  // (later suites run default-source cycles over it; extract_atoms would see them).
  await engine.executeRaw("DELETE FROM pages WHERE source_id='default' AND (slug LIKE 'src/derived-%' OR slug LIKE 'notes/d3-%')");
  await engine.executeRaw("DELETE FROM config WHERE key='cycle.propose_takes.enabled'"); // D4 switch set by beforeEach
  const clients = [...bearers.keys()];
  await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=ANY($1::text[])', [clients]);
  await engine.executeRaw('DELETE FROM oauth_clients WHERE client_id=ANY($1::text[])', [clients]);
  await engine.disconnect();
}, 60_000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  // D4: the default source's plan also runs propose_takes (a provider phase); these derived cases expect no provider call.
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  providerCalls = 0;
});

let poolNext = 0;
async function fixture(sourceId = pool[poolNext++], pause?: AutopilotPauseState) {
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-derived-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
  const bearer = (await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  bearers.set(client.clientId, bearer);
  const tasks = [{ name: 'autopilot-cycle', requiresPublication: false, publicationOperations: [] as string[] }];
  const approval: ServiceApproval = { clientId: client.clientId, sourceId, roles: ['scheduler', 'worker'], tasks };
  const workerApproval: WorkerControlApproval = { version: 1, protocol: 'worker-control-v1', clientId: client.clientId, sourceId,
    sourceIncarnation: incarnation, queues: ['default'], tasks };
  const port = (state?: AutopilotPauseState) => createWorkerControlPort(engine, { enabled: true, approval: workerApproval,
    credential: { async prepare() {}, current: () => bearer }, privateDomains: { serviceApprovals: [approval], extractionApprovals: [], ownerDomains: [] },
    ...(state ? { pause: state } : {}) });
  const service = createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue: 'default' });
  // The default source's production shape: no source_id, implicit plan (ALL_PHASES).
  const schedule = (input: Record<string, unknown> = sourceId === 'default' ? {} : { source_id: sourceId }) =>
    service.schedule(bearer, { requestId: randomUUID(), task: 'autopilot-cycle', input, publications: [] });
  return { sourceId, control: port(pause), port, schedule };
}
type Fixture = Awaited<ReturnType<typeof fixture>>;

async function runWorker(control: WorkerControlPort, jobId: number, maxMs = 60_000) {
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
  expect(daemonError).toBeUndefined();
  const [row] = await engine.executeRaw<{ status: string; attempts_made: number; result: Record<string, any> | null; error_text: string | null }>(
    'SELECT status,attempts_made,result,error_text FROM minion_jobs WHERE id=$1', [jobId]);
  return row;
}
async function directClaim(f: Fixture, token: string, control = f.control) {
  const job = await f.schedule();
  expect(await control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect((await control.claim(token, 120000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
  return job;
}

const coordinated = <T>(sourceId: string, fn: (tx: BrainEngine) => Promise<T>) =>
  engine.transaction(tx => withCoordinatedWrite(tx, [sourceId], () => fn(tx)));
async function seedPage(sourceId: string, slug: string, opts: { tags?: string[]; type?: string; frontmatter?: Record<string, unknown> } = {}) {
  await coordinated(sourceId, async tx => {
    await tx.putPage(slug, { type: opts.type ?? 'note', title: slug, compiled_truth: `Body of ${slug}.`, timeline: '',
      frontmatter: opts.frontmatter ?? {} }, { sourceId });
    for (const tag of opts.tags ?? []) await tx.addTag(slug, tag, { sourceId });
  });
}
async function bindingOf(jobId: number): Promise<WorkerExecutionBinding> {
  const [row] = await engine.executeRaw<{ id: number; name: string; queue: string; claim_generation: string | number; a: Record<string, any> }>(
    'SELECT id,name,queue,claim_generation,submission_authority AS a FROM minion_jobs WHERE id=$1', [jobId]);
  const a = row.a;
  return { jobId: Number(row.id), requestId: a.requestId, task: row.name, queue: row.queue, clientId: a.clientId, sourceId: a.sourceId,
    sourceIncarnation: a.sourceIncarnation, inputDigest: a.inputDigest, policyDigest: digest(a.policy), generation: String(row.claim_generation), deadlineAtMs: null };
}
const verifyPhase = (phase: ProtectedPhase, b: WorkerExecutionBinding) => engine.transaction(tx => verifyProtectedPhase(phase, tx, b));
const outcomeOf = async (jobId: number, phase: ProtectedPhase) =>
  readPhaseArtifact<Record<string, any>>(engine, jobId, outcomeFile(phase, (await bindingOf(jobId)).generation));
const derived = <T extends { phases: { phase: string }[] }>(r: T | undefined | null) => r && { ...r, phases: r.phases.filter(p => DERIVED.includes(p.phase)) };
const sourceConfig = async (sourceId: string) => (await engine.executeRaw<{ config: Record<string, unknown> }>('SELECT config FROM sources WHERE id=$1', [sourceId]))[0].config;
const artifacts = async (jobId: number) => (await engine.executeRaw<{ filename: string }>(
  'SELECT filename FROM minion_attachments WHERE job_id=$1 ORDER BY filename', [jobId])).map(r => r.filename);
const weights = async (sourceId: string) => Object.fromEntries((await engine.executeRaw<{ slug: string; w: number }>(
  'SELECT slug,emotional_weight::float8 AS w FROM pages WHERE source_id=$1 ORDER BY slug', [sourceId])).map(r => [r.slug, Number(r.w)]));
const f32 = (tags: string[], takes: { holder: string; weight: number }[] = []) => Math.fround(computeEmotionalWeight(
  { tags, takes: takes.map(t => ({ ...t, kind: 'take', active: true })) }));
/**
 * Takeover AFTER a successful lock refresh: once the armed row is written, the
 * next heartbeat refresh succeeds and only then is the acquisition token
 * replaced, so the heartbeat cannot notice it and the next batch's in-transaction
 * fence is the only thing that can refuse the write.
 */
async function installSteal(table: string, column: string, when: string) {
  await engine.executeRaw('CREATE TABLE IF NOT EXISTS d3_test_armed(x int)');
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d3_test_arm() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF ${when} THEN INSERT INTO d3_test_armed VALUES (1); END IF; RETURN NEW; END $fn$`);
  await engine.executeRaw(`CREATE TRIGGER d3_test_arm AFTER UPDATE OF ${column} ON ${table} FOR EACH ROW EXECUTE FUNCTION d3_test_arm()`);
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d3_test_steal() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF EXISTS (SELECT 1 FROM d3_test_armed) THEN
      DELETE FROM d3_test_armed;
      UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=NEW.id;
    END IF; RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d3_test_steal AFTER UPDATE OF ttl_expires_at ON gbrain_cycle_locks FOR EACH ROW EXECUTE FUNCTION d3_test_steal()');
}
async function dropSteal(table: string, sourceId: string) {
  await engine.executeRaw(`DROP TRIGGER IF EXISTS d3_test_arm ON ${table}`);
  await engine.executeRaw('DROP TRIGGER IF EXISTS d3_test_steal ON gbrain_cycle_locks');
  await engine.executeRaw('DROP FUNCTION IF EXISTS d3_test_arm()');
  await engine.executeRaw('DROP FUNCTION IF EXISTS d3_test_steal()');
  await engine.executeRaw('DROP TABLE IF EXISTS d3_test_armed');
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor(sourceId)]);
}

// ── Code-graph seeding (content_chunks / code_edges_symbol are derived tables, not canonical writers) ──
async function codePage(sourceId: string, slug: string): Promise<number> {
  await seedPage(sourceId, slug, { type: 'code' });
  const [{ id }] = await engine.executeRaw<{ id: number }>('SELECT id FROM pages WHERE source_id=$1 AND slug=$2', [sourceId, slug]);
  return Number(id);
}
async function chunk(pageId: number, index: number, symbol: string): Promise<number> {
  const [{ id }] = await engine.executeRaw<{ id: number }>(`INSERT INTO content_chunks(page_id,chunk_index,chunk_text,chunk_source,language,symbol_name_qualified,symbol_type)
    VALUES($1,$2,$3,'compiled_truth','typescript',$4,'function') RETURNING id`, [pageId, index, `// ${symbol}`, symbol]);
  return Number(id);
}
async function edge(fromChunk: number, to: string, sourceId: string, meta: Record<string, unknown> = {}): Promise<number> {
  const [{ id }] = await engine.executeRaw<{ id: number }>(`INSERT INTO code_edges_symbol(from_chunk_id,from_symbol_qualified,to_symbol_qualified,edge_type,source_id,edge_metadata)
    VALUES($1,'caller',$2,'calls',$3,$4::text::jsonb) RETURNING id`, [fromChunk, to, sourceId, JSON.stringify(meta)]);
  return Number(id);
}
const metaOf = async (edgeId: number) => (await engine.executeRaw<{ m: Record<string, unknown> }>(
  'SELECT edge_metadata AS m FROM code_edges_symbol WHERE id=$1', [edgeId]))[0].m;
const staleChunks = async (sourceId: string) => Number((await engine.executeRaw<{ n: number }>(`SELECT count(*)::int AS n
  FROM content_chunks cc JOIN pages p ON p.id=cc.page_id WHERE p.source_id=$1
   AND (cc.edges_backfilled_at IS NULL OR cc.edges_backfilled_at < $2::timestamptz)`, [sourceId, EDGE_EXTRACTOR_VERSION_TS]))[0].n);

// ── recompute_emotional_weight ──────────────────────────────────────────

test('recompute_emotional_weight: bound-source only, idempotent, no provider call; the verifier re-measures settings and every stored weight', async () => {
  const f = await fixture();
  const other = pool[poolNext++];
  await seedPage(f.sourceId, 'people/a-family', { tags: ['family'] });
  await seedPage(f.sourceId, 'people/b-plain');
  await seedPage(f.sourceId, 'people/c-takes');
  const [{ id: takesPage }] = await engine.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id=$1 AND slug='people/c-takes'", [f.sourceId]);
  await coordinated(f.sourceId, tx => tx.addTakesBatch([
    { page_id: Number(takesPage), row_num: 1, claim: 'Synthetic claim one', kind: 'take', holder: 'self', weight: 0.8 },
    { page_id: Number(takesPage), row_num: 2, claim: 'Synthetic claim two', kind: 'take', holder: 'someone-else', weight: 0.4 }]));
  await seedPage(other, 'people/a-family', { tags: ['family'] });
  // Adapter phases run in original cycle order: PROTECTED_PHASES is an ordered subsequence of ALL_PHASES.
  expect(ALL_PHASES.filter(p => (PROTECTED_PHASES as readonly string[]).includes(p))).toEqual([...PROTECTED_PHASES]);
  const before = await sourceConfig(f.sourceId); const globalBefore = await engine.getConfig('autopilot.last_global_at');
  const job = await f.schedule(); // non-default source: implicit freshness plan, which includes recompute_emotional_weight
  const row = await runWorker(f.control, job.id);
  expect(row.status).toBe('completed');
  expect(derived(row.result?.phases)).toEqual({ state: 'completed', phases: [
    { phase: 'resolve_symbol_edges', state: 'excluded' }, { phase: 'orphans', state: 'excluded' }, // global: not in a source's freshness plan
    { phase: 'recompute_emotional_weight', state: 'ran', disposition: 'complete' }] });
  expect(await weights(f.sourceId)).toEqual({ 'people/a-family': f32(['family']), 'people/b-plain': 0,
    'people/c-takes': f32([], [{ holder: 'self', weight: 0.8 }, { holder: 'someone-else', weight: 0.4 }]) });
  expect(await weights(other)).toEqual({ 'people/a-family': 0 }); // another source is never touched
  expect(await outcomeOf(job.id, 'recompute_emotional_weight')).toMatchObject({ disposition: 'complete', evaluated: 3, updated: 2,
    cursorStart: '', nextAfter: null, settings: { highTags: null, userHolder: null } });
  expect(providerCalls).toBe(0);
  expect(await verifyPhase('recompute_emotional_weight', await bindingOf(job.id))).toBe(true);
  // Idempotent: a second cycle computes the same values and rewrites nothing.
  const second = await f.schedule();
  expect((await runWorker(f.control, second.id)).status).toBe('completed');
  expect(await outcomeOf(second.id, 'recompute_emotional_weight')).toMatchObject({ disposition: 'complete', evaluated: 3, updated: 0 });
  const b2 = await bindingOf(second.id);
  expect(await verifyPhase('recompute_emotional_weight', b2)).toBe(true);
  // With D5 composed every cycle phase has a verifier: a fully proven source plan stamps source-cycle freshness
  // (never global: autopilot-global-maintenance has no adapter path).
  const stamped = await sourceConfig(f.sourceId); expect(typeof stamped.last_source_cycle_at).toBe('string');
  expect(stamped.last_source_cycle_at).not.toBe(before.last_source_cycle_at); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
  // The verifier's statement bound never outlives it: the same transaction keeps its own timeout.
  await engine.transaction(async tx => {
    await tx.executeRaw("SELECT set_config('statement_timeout','0',true)");
    expect(await verifyProtectedPhase('recompute_emotional_weight', tx, b2)).toBe(true);
    expect((await tx.executeRaw<{ t: string }>("SELECT current_setting('statement_timeout') AS t"))[0].t).toBe('0');
    if (BACKEND === 'postgres') await tx.executeRaw('SELECT pg_sleep(5.5)'); // longer than the verifier's 5 s bound
  });
  // A stored weight that no longer equals the derivation is not proven.
  await engine.executeRaw("UPDATE pages SET emotional_weight=0.9 WHERE source_id=$1 AND slug='people/b-plain'", [f.sourceId]);
  expect(await verifyPhase('recompute_emotional_weight', b2)).toBe(false);
  await engine.executeRaw("UPDATE pages SET emotional_weight=0 WHERE source_id=$1 AND slug='people/b-plain'", [f.sourceId]);
  expect(await verifyPhase('recompute_emotional_weight', b2)).toBe(true);
  // Settings the walk did not weigh with: not proven, even where no weight would change.
  await engine.setConfig('emotional_weight.user_holder', 'self');
  try { expect(await verifyPhase('recompute_emotional_weight', b2)).toBe(false); }
  finally { await engine.executeRaw("DELETE FROM config WHERE key='emotional_weight.user_holder'"); }
  // New input since the walk (a tag added): the stored value is stale, not proven.
  await coordinated(f.sourceId, tx => tx.addTag('people/b-plain', 'grief', { sourceId: f.sourceId }));
  expect(await verifyPhase('recompute_emotional_weight', b2)).toBe(false);
  // A forged generation has no outcome; another task is never an exclusion proof.
  expect(await verifyPhase('recompute_emotional_weight', { ...b2, generation: String(Number(b2.generation) + 1) })).toBe(false);
  expect(await verifyPhase('orphans', { ...b2, task: 'autopilot-global-maintenance' })).toBe(false);
}, 180_000);

test('recompute_emotional_weight: a source above one claim walks bounded windows, resumes from its cursor, and the verifier re-proves the whole source', async () => {
  const f = await fixture();
  await coordinated(f.sourceId, async tx => {
    for (let i = 0; i <= EMOTION_PAGE_LIMIT; i++) {
      const slug = `notes/w-${String(i).padStart(5, '0')}`;
      await tx.putPage(slug, { type: 'note', title: slug, compiled_truth: 'Body.', timeline: '', frontmatter: {} }, { sourceId: f.sourceId });
      if (i % 500 === 0) await tx.addTag(slug, 'family', { sourceId: f.sourceId });
    }
  });
  const only = { source_id: f.sourceId, phases: ['recompute_emotional_weight'] };
  const first = await f.schedule(only);
  expect((await runWorker(f.control, first.id, 180_000)).status).toBe('completed');
  const last = `notes/w-${String(EMOTION_PAGE_LIMIT - 1).padStart(5, '0')}`;
  expect(await outcomeOf(first.id, 'recompute_emotional_weight')).toMatchObject({ disposition: 'backlog', cursorStart: '',
    nextAfter: last, evaluated: EMOTION_PAGE_LIMIT, updated: 4 });
  expect(await verifyPhase('recompute_emotional_weight', await bindingOf(first.id))).toBe(false);
  const second = await f.schedule(only);
  expect((await runWorker(f.control, second.id, 180_000)).status).toBe('completed');
  expect(await outcomeOf(second.id, 'recompute_emotional_weight')).toMatchObject({ disposition: 'complete', cursorStart: last,
    nextAfter: null, evaluated: 1, updated: 1 });
  const b = await bindingOf(second.id);
  expect(await verifyPhase('recompute_emotional_weight', b)).toBe(true);
  // The first job's walk did not reach the end: its record never proves the phase, even though the state now holds.
  expect(await verifyPhase('recompute_emotional_weight', await bindingOf(first.id))).toBe(false);
  // The proof covers windows an EARLIER job wrote: drift there is not proven.
  await engine.executeRaw("UPDATE pages SET emotional_weight=0 WHERE source_id=$1 AND slug='notes/w-00000'", [f.sourceId]);
  expect(await verifyPhase('recompute_emotional_weight', b)).toBe(false);
}, 600_000);

test('recompute_emotional_weight: a cycle-lock takeover mid-walk refuses every later window and records nothing', async () => {
  const f = await fixture();
  await coordinated(f.sourceId, async tx => {
    for (let i = 0; i < 260; i++) {
      const slug = `people/t-${String(i).padStart(3, '0')}`;
      await tx.putPage(slug, { type: 'person', title: slug, compiled_truth: 'Body.', timeline: '', frontmatter: {} }, { sourceId: f.sourceId });
      await tx.addTag(slug, 'family', { sourceId: f.sourceId });
    }
  });
  await installSteal('pages', 'emotional_weight', "NEW.slug='people/t-000'");
  try {
    const job = await directClaim(f, 'takeover');
    expect(derived(await f.control.runPhases(job.id, 'takeover'))).toEqual({ state: 'parked', reason: 'cycle_lock_lost',
      phases: [{ phase: 'resolve_symbol_edges', state: 'excluded' }, { phase: 'orphans', state: 'excluded' }] });
    const w = Object.values(await weights(f.sourceId));
    expect(w.filter(x => x > 0)).toHaveLength(250); // the first window committed under the lock it held
    expect(w.filter(x => x === 0)).toHaveLength(10); // refused after the takeover
    expect((await artifacts(job.id)).filter(n => n.includes('recompute_emotional_weight'))).toEqual([]);
  } finally { await dropSteal('pages', f.sourceId); }
}, 180_000);

// ── resolve_symbol_edges ────────────────────────────────────────────────

test('resolve_symbol_edges (default source, production plan): legacy derivation for the bound source only; verifier re-derives and checks the high-water', async () => {
  const f = await fixture('default');
  const other = pool[poolNext++];
  const page = await codePage('default', 'src/derived-a.ts');
  const caller = await chunk(page, 0, 'caller');
  const single = await chunk(page, 1, 'parseThing');
  const amb1 = await chunk(page, 2, 'render'); const amb2 = await chunk(page, 3, 'render');
  const resolvedEdge = await edge(caller, 'parseThing', 'default');
  const ambiguousEdge = await edge(caller, 'render', 'default');
  const unmatchedEdge = await edge(caller, 'elsewhere', 'default');
  const otherPage = await codePage(other, 'src/derived-a.ts');
  const otherCaller = await chunk(otherPage, 0, 'caller'); await chunk(otherPage, 1, 'parseThing');
  const otherEdge = await edge(otherCaller, 'parseThing', other);
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(row.status).toBe('completed');
  expect(derived(row.result?.phases)?.phases).toEqual([
    { phase: 'resolve_symbol_edges', state: 'ran', disposition: 'complete' },
    { phase: 'recompute_emotional_weight', state: 'ran', disposition: 'complete' },
    { phase: 'orphans', state: 'ran', disposition: 'diagnosed' }]);
  expect(await metaOf(resolvedEdge)).toEqual({ resolved_chunk_id: single });
  const amb = await metaOf(ambiguousEdge);
  expect(amb.ambiguous).toBe(true); expect([...(amb.candidates as number[])].sort((a, b) => a - b)).toEqual([amb1, amb2].sort((a, b) => a - b));
  expect(await metaOf(unmatchedEdge)).toEqual({});
  expect(await staleChunks('default')).toBe(0);
  expect(await metaOf(otherEdge)).toEqual({}); expect(await staleChunks(other)).toBe(2); // another source is never touched
  const outcome = await outcomeOf(job.id, 'resolve_symbol_edges');
  expect(outcome).toMatchObject({ disposition: 'complete', extractorVersion: EDGE_EXTRACTOR_VERSION_TS, resolved: 1, ambiguous: 1, unmatched: 1 });
  expect([...outcome!.walked].sort((a: number, b: number) => a - b)).toEqual([caller, single, amb1, amb2]);
  expect(providerCalls).toBe(0);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
  // A chunk added after the walk's high-water belongs to the next walk.
  const later = await chunk(page, 4, 'laterThing');
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
  // Edge metadata that no longer carries the derivation: not proven.
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata='{}'::jsonb WHERE id=$1", [resolvedEdge]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(false);
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=jsonb_build_object('resolved_chunk_id',$2::int) WHERE id=$1", [resolvedEdge, single]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
  // A stale chunk at or below the high-water is unfinished work.
  await engine.executeRaw('UPDATE content_chunks SET edges_backfilled_at=NULL WHERE id=$1', [amb2]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(false);
  // The next cycle resumes from the watermark: only the stale chunks are walked, and nothing else is rewritten.
  const second = await f.schedule();
  expect((await runWorker(f.control, second.id)).status).toBe('completed');
  expect((await outcomeOf(second.id, 'resolve_symbol_edges'))?.walked.sort()).toEqual([amb2, later].sort());
  expect(await metaOf(resolvedEdge)).toEqual({ resolved_chunk_id: single });
  expect(await verifyPhase('resolve_symbol_edges', await bindingOf(second.id))).toBe(true);
}, 180_000);

test('resolve_symbol_edges: a backlog above SYMBOL_CHUNK_LIMIT is bounded per claim and drains through the watermark', async () => {
  const f = await fixture('default');
  const page = await codePage('default', 'src/derived-big.ts');
  await engine.executeRaw(`INSERT INTO content_chunks(page_id,chunk_index,chunk_text,chunk_source,language,symbol_name_qualified,symbol_type)
    SELECT $1,g,'// s','compiled_truth','typescript','s'||g,'function' FROM generate_series(0,$2::int) g`, [page, SYMBOL_CHUNK_LIMIT]);
  const before = await staleChunks('default');
  expect(before).toBeGreaterThan(SYMBOL_CHUNK_LIMIT);
  const first = await f.schedule();
  expect((await runWorker(f.control, first.id, 120_000)).status).toBe('completed');
  expect(await outcomeOf(first.id, 'resolve_symbol_edges')).toMatchObject({ disposition: 'backlog' });
  expect((await outcomeOf(first.id, 'resolve_symbol_edges'))?.walked).toHaveLength(SYMBOL_CHUNK_LIMIT);
  expect(await staleChunks('default')).toBe(before - SYMBOL_CHUNK_LIMIT);
  expect(await verifyPhase('resolve_symbol_edges', await bindingOf(first.id))).toBe(false);
  const second = await f.schedule();
  expect((await runWorker(f.control, second.id, 120_000)).status).toBe('completed');
  expect(await outcomeOf(second.id, 'resolve_symbol_edges')).toMatchObject({ disposition: 'complete' });
  expect(await staleChunks('default')).toBe(0);
  expect(await verifyPhase('resolve_symbol_edges', await bindingOf(second.id))).toBe(true);
  // A backlog record never proves the phase, even once the watermark has drained.
  expect(await verifyPhase('resolve_symbol_edges', await bindingOf(first.id))).toBe(false);
}, 300_000);

test('resolve_symbol_edges: a cycle-lock takeover mid-walk refuses every later batch and records nothing', async () => {
  const f = await fixture('default');
  const page = await codePage('default', 'src/derived-steal.ts');
  await engine.executeRaw(`INSERT INTO content_chunks(page_id,chunk_index,chunk_text,chunk_source,language,symbol_name_qualified,symbol_type)
    SELECT $1,g,'// s','compiled_truth','typescript','t'||g,'function' FROM generate_series(0,259) g`, [page]);
  const [{ first }] = await engine.executeRaw<{ first: number }>('SELECT min(id) AS first FROM content_chunks WHERE page_id=$1', [page]);
  await installSteal('content_chunks', 'edges_backfilled_at', `NEW.id=${Number(first)}`);
  try {
    const job = await directClaim(f, 'takeover-edges');
    expect(await f.control.runPhases(job.id, 'takeover-edges')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect(await staleChunks('default')).toBe(60); // first batch (200) committed under the lock it held; later ones refused
    expect((await artifacts(job.id)).filter(n => n.includes('resolve_symbol_edges'))).toEqual([]);
  } finally { await dropSteal('content_chunks', 'default'); }
}, 180_000);

// ── orphans ─────────────────────────────────────────────────────────────

test('orphans: diagnostic under the remote read projection, counts only in the record, no write; the verifier requires it to still be true', async () => {
  const f = await fixture('default');
  await seedPage('default', 'notes/d3-linked-from'); await seedPage('default', 'notes/d3-linked-to');
  await seedPage('default', 'notes/d3-island');
  await seedPage('default', 'notes/d3-private-island', { frontmatter: { visibility: 'private' } });
  await engine.addLink('notes/d3-linked-from', 'notes/d3-linked-to', 'synthetic', 'mentions', undefined, undefined, undefined,
    { fromSourceId: 'default', toSourceId: 'default' });
  const linksBefore = await engine.executeRaw('SELECT * FROM links ORDER BY id');
  const job = await f.schedule();
  expect((await runWorker(f.control, job.id)).status).toBe('completed');
  const expected = await findOrphans(engine, { sourceId: 'default', excludePrivate: true });
  expect(expected.orphans.map(o => o.slug)).toContain('notes/d3-island');
  expect(expected.orphans.map(o => o.slug)).not.toContain('notes/d3-private-island');
  const outcome = await outcomeOf(job.id, 'orphans');
  // Counts only: no slug, slug digest or policy-exclusion count in the record.
  expect(outcome?.measured).toEqual({ sourceId: 'default', excludePrivate: true,
    totalOrphans: expected.total_orphans, totalPages: expected.total_pages, totalLinkable: expected.total_linkable });
  expect(outcome?.disposition).toBe('diagnosed');
  const [{ content }] = await engine.executeRaw<{ content: Uint8Array }>('SELECT content FROM minion_attachments WHERE job_id=$1 AND filename=$2',
    [job.id, outcomeFile('orphans', (await bindingOf(job.id)).generation)]);
  expect(Buffer.from(content).toString('utf8')).not.toContain('notes/');
  expect(await engine.executeRaw('SELECT * FROM links ORDER BY id')).toEqual(linksBefore);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('orphans', b)).toBe(true);
  // A private page never moves the diagnostic; a new public orphan makes the record untrue.
  await seedPage('default', 'notes/d3-private-two', { frontmatter: { visibility: 'private' } });
  expect(await verifyPhase('orphans', b)).toBe(true);
  await seedPage('default', 'notes/d3-island-two');
  expect(await verifyPhase('orphans', b)).toBe(false);
  // Exposing private pages to remote principals changes the projection: not proven.
  await coordinated('default', tx => tx.executeRaw("UPDATE pages SET deleted_at=now() WHERE source_id='default' AND slug='notes/d3-island-two'"));
  expect(await verifyPhase('orphans', b)).toBe(true);
  await engine.setConfig('search.remote_private_pages', 'visible');
  try { expect(await verifyPhase('orphans', b)).toBe(false); }
  finally { await engine.executeRaw("DELETE FROM config WHERE key='search.remote_private_pages'"); }
}, 180_000);

// ── pause ───────────────────────────────────────────────────────────────

test('pause: the pump parks before any derived write unless every planned adapter phase is allowed', async () => {
  const f = await fixture();
  await seedPage(f.sourceId, 'people/paused', { tags: ['family'] });
  const job = await directClaim(f, 'lease-p');
  for (const allow of [[], ['lint', 'backlinks', 'sync', 'extract', 'extract_facts']]) {
    const paused = f.port(pauseOf(allow));
    expect(await paused.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await paused.runPhases(job.id, 'lease-p')).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(await weights(f.sourceId)).toEqual({ 'people/paused': 0 }); expect(await artifacts(job.id)).toEqual([]);
  const allowed = f.port(pauseOf(['lint', 'backlinks', 'sync', 'extract', 'extract_facts', 'recompute_emotional_weight']));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect(derived(await allowed.runPhases(job.id, 'lease-p'))?.phases as object[]).toContainEqual(
    { phase: 'recompute_emotional_weight', state: 'ran', disposition: 'complete' });
  expect(await weights(f.sourceId)).toEqual({ 'people/paused': f32(['family']) });
  expect(await artifacts(job.id)).toContain(`${PHASE_ARTIFACT_PREFIX}recompute_emotional_weight.outcome.g${(await bindingOf(job.id)).generation}.json`);
}, 120_000);

// ── Fix round 1 regressions ─────────────────────────────────────────────

test('recompute_emotional_weight: the verifier reads both settings in ONE statement, never a torn pair', async () => {
  const f = await fixture();
  await seedPage(f.sourceId, 'people/torn', { tags: ['family'] });
  const H = 'emotional_weight.high_tags'; const U = 'emotional_weight.user_holder';
  await engine.setConfig(H, '["family"]'); await engine.setConfig(U, 'self'); // (H0,U0)
  try {
    // The one-statement snapshot reads exactly what the legacy phase's getConfig calls read.
    expect(await readEmotionalWeightSettingsSnapshot(engine)).toEqual({ highTags: await engine.getConfig(H), userHolder: await engine.getConfig(U) });
    const job = await f.schedule();
    expect((await runWorker(f.control, job.id)).status).toBe('completed');
    expect((await outcomeOf(job.id, 'recompute_emotional_weight'))?.settings).toEqual({ highTags: '["family"]', userHolder: 'self' });
    const b = await bindingOf(job.id);
    expect(await verifyPhase('recompute_emotional_weight', b)).toBe(true);
    await engine.setConfig(U, 'other'); // live (H0,U1): the recorded pair no longer holds
    // Injected reader: right after the first statement that reads a setting, a
    // "concurrent commit" moves the brain to (H1,U0). A per-key reader would see
    // (H0,U0), a pair that never co-existed, and verify.
    const torn = await engine.transaction(async tx => {
      let flipped = false;
      const flip = async () => {
        if (flipped) return; flipped = true;
        await tx.executeRaw('UPDATE config SET value=$2 WHERE key=$1', [H, '["grief"]']);
        await tx.executeRaw('UPDATE config SET value=$2 WHERE key=$1', [U, 'self']);
      };
      const view = Object.create(tx) as BrainEngine;
      view.executeRaw = (async (sql: string, params?: unknown[]) => {
        const rows = await tx.executeRaw(sql, params as never);
        if (String(sql).includes('emotional_weight.')) await flip();
        return rows;
      }) as BrainEngine['executeRaw'];
      view.getConfig = async (key: string) => { const v = await tx.getConfig(key); if (key.startsWith('emotional_weight.')) await flip(); return v; };
      return verifyProtectedPhase('recompute_emotional_weight', view, b);
    });
    expect(torn).toBe(false);
    expect(await readEmotionalWeightSettingsSnapshot(engine)).toEqual({ highTags: '["grief"]', userHolder: 'self' });
  } finally { await engine.executeRaw('DELETE FROM config WHERE key=ANY($1::text[])', [[H, U]]); }
}, 120_000);

test('recompute_emotional_weight: the protected window reads exactly the legacy batch inputs (tags, active takes, soft-deleted pages)', async () => {
  const sourceId = pool[poolNext++];
  await seedPage(sourceId, 'people/p-tags', { tags: ['family', 'health', 'work'] });
  await seedPage(sourceId, 'people/p-takes');
  await seedPage(sourceId, 'people/p-deleted', { tags: ['grief'] });
  const [{ id }] = await engine.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id=$1 AND slug='people/p-takes'", [sourceId]);
  await coordinated(sourceId, async tx => {
    await tx.addTakesBatch([
      { page_id: Number(id), row_num: 1, claim: 'Active synthetic take', kind: 'take', holder: 'self', weight: 0.9 },
      { page_id: Number(id), row_num: 2, claim: 'Inactive synthetic take', kind: 'take', holder: 'self', weight: 0.1, active: false }]);
    await tx.executeRaw("UPDATE pages SET deleted_at=now() WHERE source_id=$1 AND slug='people/p-deleted'", [sourceId]);
  });
  const settings = await readEmotionalWeightSettingsSnapshot(engine);
  const legacy = (await engine.batchLoadEmotionalInputs(['people/p-tags', 'people/p-takes', 'people/p-deleted']))
    .filter(r => r.source_id === sourceId).sort((a, c) => a.slug.localeCompare(c.slug))
    .map(r => ({ slug: r.slug, source_id: r.source_id, weight: computeEmotionalWeight({ tags: r.tags, takes: r.takes }, parseEmotionalWeightSettings(settings)) }));
  expect(legacy).toHaveLength(3);
  expect(await weighWindow(engine, sourceId, '', 100, settings)).toEqual(legacy);
}, 120_000);

test('recompute_emotional_weight: a source archived mid-walk refuses every later window (in-transaction source re-check)', async () => {
  const f = await fixture();
  await coordinated(f.sourceId, async tx => {
    for (let i = 0; i < 260; i++) {
      const slug = `people/l-${String(i).padStart(3, '0')}`;
      await tx.putPage(slug, { type: 'person', title: slug, compiled_truth: 'Body.', timeline: '', frontmatter: {} }, { sourceId: f.sourceId });
      await tx.addTag(slug, 'family', { sourceId: f.sourceId });
    }
  });
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d3_test_archive() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF NEW.slug='people/l-000' THEN PERFORM set_config('gbrain.topology_change','on',true);
      UPDATE sources SET archived=true WHERE id=NEW.source_id; END IF;
    RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d3_test_archive AFTER UPDATE OF emotional_weight ON pages FOR EACH ROW EXECUTE FUNCTION d3_test_archive()');
  try {
    const job = await directClaim(f, 'archived');
    await expect(f.control.runPhases(job.id, 'archived')).rejects.toMatchObject({ code: 'permission_denied' });
    const w = Object.values(await weights(f.sourceId));
    expect(w.filter(x => x > 0)).toHaveLength(250); expect(w.filter(x => x === 0)).toHaveLength(10);
    expect((await artifacts(job.id)).filter(n => n.includes('recompute_emotional_weight'))).toEqual([]);
  } finally {
    await engine.executeRaw('DROP TRIGGER IF EXISTS d3_test_archive ON pages');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d3_test_archive()');
    await engine.transaction(async tx => {
      await tx.executeRaw("SELECT set_config('gbrain.topology_change','on',true)");
      await tx.executeRaw('UPDATE sources SET archived=false WHERE id=$1', [f.sourceId]);
    });
    await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor(f.sourceId)]);
  }
}, 180_000);

test('resolve_symbol_edges: the protected writer leaves exactly one outcome per edge; the verifier checks every edge, unmatched ones included', async () => {
  const f = await fixture('default');
  const page = await codePage('default', 'src/derived-exclusive.ts');
  const caller = await chunk(page, 0, 'caller');
  const r1 = await chunk(page, 1, 'render'); const r2 = await chunk(page, 2, 'render');
  const parse = await chunk(page, 3, 'parse');
  // Earlier outcomes that are no longer true: render was unique, parse was ambiguous, gone's target was deleted.
  const nowAmbiguous = await edge(caller, 'render', 'default', { resolved_chunk_id: r1 });
  const nowResolved = await edge(caller, 'parse', 'default', { ambiguous: true, candidates: [r1, r2] });
  const nowUnmatched = await edge(caller, 'gone', 'default', { resolved_chunk_id: 999_999, note: 'kept' });
  const job = await f.schedule();
  expect((await runWorker(f.control, job.id)).status).toBe('completed');
  const amb = await metaOf(nowAmbiguous);
  expect(Object.keys(amb).sort()).toEqual(['ambiguous', 'candidates']);
  expect([...(amb.candidates as number[])].sort((a, c) => a - c)).toEqual([r1, r2].sort((a, c) => a - c));
  expect(readEdgeResolution(amb).kind).toBe('ambiguous');
  expect(await metaOf(nowResolved)).toEqual({ resolved_chunk_id: parse });
  expect(await metaOf(nowUnmatched)).toEqual({ note: 'kept' }); // stale resolution removed, other metadata kept
  const b = await bindingOf(job.id);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
  // Conflicting keys (the legacy merge shape) are never proof.
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=edge_metadata || jsonb_build_object('resolved_chunk_id',$2::int) WHERE id=$1", [nowAmbiguous, r1]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(false);
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=edge_metadata - 'resolved_chunk_id' WHERE id=$1", [nowAmbiguous]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=edge_metadata || jsonb_build_object('ambiguous',true) WHERE id=$1", [nowResolved]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(false);
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=edge_metadata - 'ambiguous' WHERE id=$1", [nowResolved]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
  // A leftover resolution on an edge that now has no candidate is never proof.
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=edge_metadata || jsonb_build_object('resolved_chunk_id',$2::int) WHERE id=$1", [nowUnmatched, r1]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(false);
  await engine.executeRaw("UPDATE code_edges_symbol SET edge_metadata=edge_metadata - 'resolved_chunk_id' WHERE id=$1", [nowUnmatched]);
  expect(await verifyPhase('resolve_symbol_edges', b)).toBe(true);
}, 180_000);

test('E2: the legacy resolver uses the same exclusive writer on this backend; unchanged edges keep byte-identical metadata', async () => {
  const sourceId = pool[poolNext++];
  const page = await codePage(sourceId, 'src/derived-legacy-exclusive.ts');
  const caller = await chunk(page, 0, 'caller'); const caller2 = await chunk(page, 1, 'caller2');
  const r1 = await chunk(page, 2, 'render'); const r2 = await chunk(page, 3, 'render');
  const parse = await chunk(page, 4, 'parse');
  const nowAmbiguous = await edge(caller, 'render', sourceId, { resolved_chunk_id: r1 });
  const nowResolved = await edge(caller, 'parse', sourceId, { ambiguous: true, candidates: [r1, r2], note: 'kept' });
  const nowUnmatched = await edge(caller, 'gone', sourceId, { resolved_chunk_id: 999_999, note: 'kept' });
  const torn = await edge(caller2, 'parse', sourceId, { resolved_chunk_id: parse, ambiguous: true, candidates: [r1, r2] });
  const plain = await edge(caller2, 'elsewhere', sourceId, { note: 'kept' });
  const stats = await resolveSymbolEdgesIncremental(engine, { sourceId });
  expect(stats).toMatchObject({ edges_resolved: 2, edges_ambiguous: 1, edges_unmatched: 2 });
  const amb = await metaOf(nowAmbiguous);
  expect(Object.keys(amb).sort()).toEqual(['ambiguous', 'candidates']);
  expect(readEdgeResolution(amb).kind).toBe('ambiguous');
  expect(await metaOf(nowResolved)).toEqual({ resolved_chunk_id: parse, note: 'kept' });
  expect(await metaOf(nowUnmatched)).toEqual({ note: 'kept' });
  expect(await metaOf(torn)).toEqual({ resolved_chunk_id: parse });
  expect(await metaOf(plain)).toEqual({ note: 'kept' });
  const text = async () => engine.executeRaw<{ id: number; t: string }>(
    'SELECT id, edge_metadata::text AS t FROM code_edges_symbol WHERE source_id=$1 ORDER BY id', [sourceId]);
  const settled = await text();
  await engine.executeRaw(`UPDATE content_chunks SET edges_backfilled_at=NULL WHERE page_id=$1`, [page]);
  const again = await resolveSymbolEdgesIncremental(engine, { sourceId });
  expect({ ...again, ms: 0, batches: 0 }).toEqual({ ...stats, ms: 0, batches: 0 });
  expect(await text()).toEqual(settled);
  expect(await staleChunks(sourceId)).toBe(0);
}, 60_000);

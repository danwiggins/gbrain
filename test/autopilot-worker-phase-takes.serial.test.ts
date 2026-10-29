/**
 * Track D4: protected consolidate + propose_takes phase adapters behind the B3
 * pause switch. Same harness shape as the D1 suite: genuine OAuth clients and
 * permits, the deployment writer guard ENABLED, the REAL jobs.ts handlers and
 * worker-control port, native `takes_add` publication, the real completion
 * verifier. Only the chat transport is replaced (no network, no real keys).
 *
 * Both phases appear only in the `default` source's plan, so every case runs on
 * `default` and the suite resets that source's pages/facts/takes per case.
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
import type { WorkerControlApproval } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { bindWorkerExtractionPump, bindWorkerPhasePump, type WorkerExecutionBinding } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion } from '../src/core/autopilot-service/worker-completion.ts';
import { createWorkerCompletionVerifier, createWorkerExtractionPump } from '../src/core/autopilot-service/worker-runtime-binding.ts';
import { createWorkerPhasePump, verifyProtectedPhase } from '../src/core/autopilot-service/worker-phase-pump.ts';
import { bindProtectedRetentionPolicySource } from '../src/core/autopilot-service/worker-phase-purge.ts';
import { artifactFile, jobHeader, outcomeFile, PROTECTED_PHASES, readPhaseArtifact, writePhaseArtifact } from '../src/core/autopilot-service/worker-phase-contract.ts';
import { WorkerTaskParkedError } from '../src/core/autopilot-service/worker-task-parked.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { cycleLockIdFor } from '../src/core/cycle.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer, persistenceConsumerStatus } from '../src/core/persistence/service.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { runPhaseConsolidate } from '../src/core/cycle/phases/consolidate.ts';
import { contentHash, PROPOSE_TAKES_PROMPT_VERSION } from '../src/core/cycle/propose-takes.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { installSyntheticPacks } from './helpers/synthetic-schema-pack.ts';
import { bindProtectedPackSource } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { measureCyclePack } from '../src/core/cycle/phase-gates.ts';
import { hasAIInvocationGuard } from '../src/core/ai/invocation-guard.ts';
import { proposeAttemptGuard } from '../src/core/autopilot-service/worker-phase-propose.ts';
import { costForUsage } from '../src/core/budget/budget-tracker.ts';
import { prepareCanonicalProjections } from '../src/core/persistence/canonical-projections.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests, type ChatOpts, type ChatResult } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const MODEL = 'anthropic:claude-haiku-4-5';
const SINCE = '2026-10-28T00:00:00.000Z';
const pauseOf = (allow_phases: string[]) => resolveAutopilotPause({ engine: BACKEND,
  autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string; let vecType = 'vector'; let dims = 0;
const bearers = new Map<string, string>();
const config = { engine: BACKEND } as unknown as GBrainConfig & Record<string, unknown>;
let chatCalls = 0; let embedCalls = 0; let lastDaemonError: unknown; 
const guardSeen: boolean[] = []; let truncate = false;
const chatInputs: string[] = []; let onChat: ((content: string) => Promise<void>) | null = null;
/** Declares no pack phase: extract_atoms and synthesize_concepts are genuine pack skips (D2 preflight passes). */
const NO_PACK_PHASES = 'synthetic-no-cycle-phases';
let restorePacks: () => void = () => {};
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK };

function reply(content: string): string {
  if (!content.includes('Extract gradeable claims')) return 'unexpected prompt';
  if (content.includes('PROPOSE-TWO')) return JSON.stringify([
    { claim_text: 'The synthetic cohort will renew next year', kind: 'take', holder: 'brain', weight: 0.7, domain: 'retention' },
    { claim_text: 'I bet annual plans keep winning', kind: 'bet', holder: 'brain', weight: 0.8 },
  ]);
  if (content.includes('PROPOSE-NONE')) return '[]';
  return 'this is not a takes array';
}

beforeAll(async () => {
  if (BACKEND === 'postgres') assertSafeE2eDatabaseUrl(process.env.DATABASE_URL ?? '');
  engine = await createOperatorEngine({ engine: BACKEND } as never);
  await engine.connect(BACKEND === 'postgres' ? { engine: 'postgres', database_url: process.env.DATABASE_URL } as never : { engine: 'pglite' } as never);
  await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  [{ brain_id: brainId }] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  const [col] = await engine.executeRaw<{ t: string }>("SELECT format_type(atttypid,atttypmod) AS t FROM pg_attribute WHERE attrelid='facts'::regclass AND attname='embedding'");
  const m = /^(\w+)\((\d+)\)$/.exec(col.t)!; vecType = m[1]; dims = Number(m[2]);
  process.env.ANTHROPIC_API_KEY = 'synthetic-no-network';
  __setChatTransportForTests(async (opts: ChatOpts): Promise<ChatResult> => {
    chatCalls++;
    const content = String(opts.messages[0]?.content ?? '');
    chatInputs.push(content);
    guardSeen.push(hasAIInvocationGuard());
    if (onChat) await onChat(content);
    if (content.includes('PROPOSE-FAIL')) throw new Error('socket hang up (synthetic transport failure, no usage)');
    const text = reply(content);
    return { text, blocks: [{ type: 'text', text }], stopReason: truncate ? 'length' : 'end', model: MODEL, providerId: 'anthropic',
      usage: { input_tokens: 100, output_tokens: 50, cache_read_tokens: 0, cache_creation_tokens: 0 } } as ChatResult;
  });
  __setEmbedTransportForTests(async () => { embedCalls++; throw new Error('no embedding call is expected in these adapters'); });
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  await engine.executeRaw("UPDATE sources SET local_path=NULL WHERE id='default'");
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  await engine.setConfig('models.chat', MODEL);
  bindWorkerExtractionPump(engine, createWorkerExtractionPump(engine, {} as never, {} as never));
  bindWorkerPhasePump(engine, createWorkerPhasePump(engine, { config, credential: {
    async prepare() {}, current: clientId => { const b = bearers.get(clientId); if (!b) throw new Error('unknown client'); return b; } } }));
  restorePacks = installSyntheticPacks({ [NO_PACK_PHASES]: [] });
  bindProtectedPackSource(engine, measureCyclePack);
  bindWorkerTaskCompletion(engine, createWorkerCompletionVerifier(engine, brainId));
  // D6: the default source's plan also runs purge; a trusted operator hold policy (nothing is ever deleted).
  bindProtectedRetentionPolicySource(engine, () => ({ policy: { version: 1, state: 'hold' } }));
}, 120_000);
afterAll(async () => {
  for (const [key, value] of Object.entries(priorEnv)) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  __setChatTransportForTests(null); __setEmbedTransportForTests(null); restorePacks();
  const step = (name: string) => console.error(`[d4-afterAll] ${new Date().toISOString()} ${name}`);
  const json = (v: unknown) => JSON.stringify(v, (_k, x) => typeof x === 'bigint' ? String(x) : x);
  // Diagnostics for a shared PostgreSQL database (other suites' rows are visible to this process's consumer).
  step(`requests ${json(await engine.executeRaw("SELECT state,operation,count(*)::int AS n FROM persistence_requests GROUP BY 1,2 ORDER BY 1,2"))}`);
  step(`effects ${json(await engine.executeRaw("SELECT kind,state,count(*)::int AS n FROM persistence_effects GROUP BY 1,2 ORDER BY 1,2"))}`);
  step(`consumer ${json(persistenceConsumerStatus(engine))}`);
  step('dispose consumer');
  const slow = setInterval(() => { void (async () => {
    step(`still disposing: consumer ${json(persistenceConsumerStatus(engine))}`);
    try {
      step(`open effects ${json(await engine.executeRaw("SELECT id,kind,state,updated_at FROM persistence_effects WHERE state IN ('queued','running') ORDER BY id LIMIT 4"))}`);
      step(`projection jobs ${json(await engine.executeRaw('SELECT count(*)::int AS n FROM page_projection_jobs'))}`);
      if (BACKEND === 'postgres') step(`activity ${json(await engine.executeRaw(`SELECT state,wait_event_type,wait_event,left(query,160) AS q
        FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()`))}`);
    } catch (error) { step(`diagnostics failed: ${String(error)}`); }
  })(); }, 15_000);
  try { await disposePersistenceConsumer(engine); } finally { clearInterval(slow); }
  try {
    step('reset default source'); await resetDefault();
    await engine.executeRaw("DELETE FROM config WHERE key IN ('cycle.propose_takes.enabled','models.chat')");
    step('disable writer guard'); await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
    const clients = [...bearers.keys()];
    step('delete oauth fixtures');
    await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=ANY($1::text[])', [clients]);
    await engine.executeRaw('DELETE FROM oauth_clients WHERE client_id=ANY($1::text[])', [clients]);
  } finally { step('disconnect'); await engine.disconnect(); step('done'); }
}, 120_000);

const coordinated = <T>(sourceId: string, fn: (tx: BrainEngine) => Promise<T>) =>
  engine.transaction(tx => withCoordinatedWrite(tx, [sourceId], () => fn(tx)));
async function resetDefault() {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw("DELETE FROM take_proposals WHERE source_id='default'");
  await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
  await engine.executeRaw("DELETE FROM gbrain_cycle_locks WHERE id=$1", [cycleLockIdFor('default')]);
  await coordinated('default', async tx => {
    await tx.executeRaw("DELETE FROM takes WHERE page_id IN (SELECT id FROM pages WHERE source_id='default')");
    await tx.executeRaw("UPDATE facts SET superseded_by=NULL WHERE source_id='default'");
    await tx.executeRaw("DELETE FROM facts WHERE source_id='default'");
    await tx.executeRaw("DELETE FROM pages WHERE source_id='default'");
  });
}
beforeEach(async () => {
  await resetDefault();
  chatCalls = 0; embedCalls = 0; onChat = null; truncate = false; guardSeen.length = 0; chatInputs.length = 0; process.env.GBRAIN_SCHEMA_PACK = NO_PACK_PHASES;
  delete config['cycle.propose_takes.budget_usd'];
  await engine.executeRaw("DELETE FROM config WHERE key='cycle.propose_takes.enabled'");
});

async function fixture(pause?: AutopilotPauseState) {
  const sourceId = 'default';
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-takes-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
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
  const schedule = () => service.schedule(bearer, { requestId: randomUUID(), task: 'autopilot-cycle', input: {}, publications: [] });
  const control = port(pause);
  /** Claim directly through the controlled port (deterministic, no daemon). */
  const claim = async (token: string) => {
    const job = await schedule();
    expect(await control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect((await control.claim(token, 120000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
    return job;
  };
  return { sourceId, incarnation, client, bearer, control, port, schedule, claim };
}

async function runWorker(control: ReturnType<typeof createWorkerControlPort>, jobId: number, maxMs = 30_000) {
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
  const [row] = await engine.executeRaw<{ status: string; attempts_made: number; result: Record<string, any> | null }>(
    'SELECT status,attempts_made,result FROM minion_jobs WHERE id=$1', [jobId]);
  return row;
}

async function bindingOf(jobId: number): Promise<WorkerExecutionBinding> {
  const [row] = await engine.executeRaw<{ id: number; name: string; queue: string; claim_generation: string | number; a: Record<string, any> }>(
    'SELECT id,name,queue,claim_generation,submission_authority AS a FROM minion_jobs WHERE id=$1', [jobId]);
  const a = row.a;
  return { jobId: Number(row.id), requestId: a.requestId, task: row.name, queue: row.queue, clientId: a.clientId, sourceId: a.sourceId,
    sourceIncarnation: a.sourceIncarnation, inputDigest: a.inputDigest, policyDigest: digest(a.policy), generation: String(row.claim_generation), deadlineAtMs: null };
}
type D4Phase = 'consolidate' | 'propose_takes';
const verifyPhase = (phase: D4Phase, b: WorkerExecutionBinding) => engine.transaction(tx => verifyProtectedPhase(phase, tx, b, engine));
const outcomeOf = async (jobId: number, phase: D4Phase) =>
  readPhaseArtifact<Record<string, any>>(engine, jobId, outcomeFile(phase, (await bindingOf(jobId)).generation));
/** Simulate a native change inside a transaction that is always rolled back. */
async function inRollback<T>(fn: (tx: BrainEngine) => Promise<T>): Promise<T> {
  let out!: T;
  await engine.transaction(async tx => { out = await fn(tx); throw new Error('rollback-simulation'); })
    .catch(error => { if ((error as Error).message !== 'rollback-simulation') throw error; });
  return out;
}

async function seedPage(slug: string, body: string, frontmatter: Record<string, unknown> = {}) {
  await coordinated('default', tx => tx.putPage(slug, { type: 'person', title: slug, compiled_truth: body, timeline: '', frontmatter }, { sourceId: 'default' }));
}
const vec = (axis: number) => `[${Array.from({ length: dims }, (_, i) => (i === axis ? 1 : 0)).join(',')}]`;
const DAY = 24 * 3600 * 1000;
interface SeedFact { fact: string; entity: string; daysAgo: number; confidence?: number; axis?: number | null; visibility?: string;
  validUntilDays?: number | null; source?: string; }
async function seedFacts(rows: SeedFact[]): Promise<number[]> {
  return coordinated('default', async tx => {
    const ids: number[] = [];
    for (const r of rows) {
      const [row] = await tx.executeRaw<{ id: number }>(`INSERT INTO facts(source_id,entity_slug,fact,kind,visibility,valid_from,valid_until,
          source,source_session,confidence,embedding)
        VALUES('default',$1,$2,'fact',$3,$4::timestamptz,$5::timestamptz,$6,$7,$8,$9::text::${vecType}) RETURNING id`,
      [r.entity, r.fact, r.visibility ?? 'world', new Date(Date.now() - r.daysAgo * DAY).toISOString(),
        r.validUntilDays == null ? null : new Date(Date.now() + r.validUntilDays * DAY).toISOString(),
        r.source ?? 'mcp:extract_facts', `session-${r.daysAgo}`, r.confidence ?? 0.9, r.axis === null ? null : vec(r.axis ?? 0)]);
      ids.push(Number(row.id));
    }
    return ids;
  });
}
const factRows = (ids: number[]) => engine.executeRaw<{ id: number; consolidated_into: number | null; valid_until: Date | null }>(
  'SELECT id,consolidated_into,valid_until FROM facts WHERE id=ANY($1::bigint[]) ORDER BY id', [ids]);
const takesOf = (slug: string) => engine.executeRaw<{ id: number; row_num: number; claim: string; kind: string; holder: string; weight: number }>(
  `SELECT t.id,t.row_num,t.claim,t.kind,t.holder,t.weight FROM takes t JOIN pages p ON p.id=t.page_id
    WHERE p.source_id='default' AND p.slug=$1 ORDER BY t.row_num`, [slug]);
const receiptsOf = (clientId: string) => engine.executeRaw<{ state: string; operation: string; slug: string }>(
  "SELECT state,operation,slug FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1 ORDER BY slug", [clientId]);

/** Cluster of three world facts about one entity, old enough, plus noise the legacy rules exclude. */
async function seedConsolidation() {
  await seedPage('people/alice-example', '# Alice\n\nSynthetic person page.');
  const cluster = await seedFacts([
    { fact: 'Alice leads the synthetic platform team', entity: 'people/alice-example', daysAgo: 30, confidence: 0.7 },
    { fact: 'Alice runs the synthetic platform group', entity: 'people/alice-example', daysAgo: 20, confidence: 0.95, validUntilDays: 400 },
    { fact: 'Alice heads platform for the synthetic org', entity: 'people/alice-example', daysAgo: 10, confidence: 0.8 },
  ]);
  // Never promoted: a private fact (excluded from the bucket), and a young bucket.
  const [privateFact] = await seedFacts([{ fact: 'Alice private note', entity: 'people/alice-example', daysAgo: 25, visibility: 'private' }]);
  await seedPage('people/bob-example', '# Bob\n\nSynthetic person page.');
  const young = await seedFacts([
    { fact: 'Bob a', entity: 'people/bob-example', daysAgo: 0.1 }, { fact: 'Bob b', entity: 'people/bob-example', daysAgo: 0.1 },
    { fact: 'Bob c', entity: 'people/bob-example', daysAgo: 0.1 }]);
  return { cluster, privateFact, young };
}

test('native consolidate is refused by the writer guard; the protected adapter publishes the take via takes_add and marks its facts', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster, privateFact, young } = await seedConsolidation();
  await expect(runPhaseConsolidate(engine, {})).rejects.toThrow(/writer_coordinator_required/);
  const f = await fixture();
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  const phases = row.result?.phases.phases as Array<Record<string, string>>;
  expect(phases).toContainEqual({ phase: 'consolidate', state: 'ran', disposition: 'complete' });
  expect(phases).toContainEqual({ phase: 'propose_takes', state: 'ran', disposition: 'disabled' });
  expect(await receiptsOf(f.client.clientId)).toEqual([{ state: 'committed', operation: 'takes_add', slug: 'people/alice-example' }]);
  const takes = await takesOf('people/alice-example');
  // Highest-confidence claim, kind fact, the only holder an OAuth principal may write.
  expect(takes).toMatchObject([{ row_num: 1, claim: 'Alice runs the synthetic platform group', kind: 'fact', holder: 'world' }]);
  expect(Number(takes[0].weight)).toBeCloseTo(0.8, 5); // mean 0.8167 sent; the fence stores weights on its own grid
  // The take is in the canonical Markdown fence (publication), not only the index.
  const [page] = await engine.executeRaw<{ compiled_truth: string }>("SELECT compiled_truth FROM pages WHERE source_id='default' AND slug='people/alice-example'");
  expect(page.compiled_truth).toContain('Alice runs the synthetic platform group');
  const facts = await factRows(cluster);
  expect(facts.map(f => Number(f.consolidated_into))).toEqual([takes[0].id, takes[0].id, takes[0].id].map(Number));
  // Chronological bounds: the oldest gets the next fact's valid_from; an existing bound is kept, never moved.
  expect(new Date(facts[0].valid_until!).getTime()).toBeLessThan(Date.now() - 19 * DAY);
  expect(new Date(facts[1].valid_until!).getTime()).toBeGreaterThan(Date.now() + 399 * DAY);
  expect(facts[2].valid_until).toBeNull();
  expect((await factRows([privateFact, ...young])).every(f => f.consolidated_into === null)).toBe(true);
  const outcome = await outcomeOf(job.id, 'consolidate');
  expect(outcome).toMatchObject({ disposition: 'complete', planned: 1, consolidated: 1, published: 1, factsMarked: 3, boundsFilled: 1, boundsKept: 1 });
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('consolidate', b)).toBe(true);
  expect(await verifyPhase('propose_takes', b)).toBe(true); // disabled, still disabled
  // Tampered marker at the recorded take: integrity, not a quiet false.
  await expect(inRollback(tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.executeRaw('UPDATE facts SET consolidated_into=consolidated_into+1000 WHERE id=$1', [cluster[0]]);
    return verifyProtectedPhase('consolidate', tx, b);
  }))).rejects.toMatchObject({ code: 'phase_integrity' });
  // A filled bound that no longer holds is not proven.
  expect(await inRollback(tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.executeRaw('UPDATE facts SET valid_until=NULL WHERE id=$1', [cluster[0]]);
    return verifyProtectedPhase('consolidate', tx, b);
  }))).toBe(false);
  // A pending receipt parks completion.
  const parked = await inRollback(async tx => {
    await tx.executeRaw("UPDATE persistence_requests SET state='queued' WHERE principal_id=$1", [f.client.clientId]);
    return verifyProtectedPhase('consolidate', tx, b).catch(error => error);
  });
  expect(parked).toBeInstanceOf(WorkerTaskParkedError);
  // The young bucket ages into eligibility: the recorded measurement no longer holds (re-measured, real work).
  expect(await inRollback(tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.executeRaw("UPDATE facts SET valid_from=valid_from-interval '3 days' WHERE id=ANY($1::bigint[])", [young]);
    return verifyProtectedPhase('consolidate', tx, b);
  }))).toBe(false);
  // Second cycle: nothing eligible, measured and re-proven; no new receipt.
  const second = await f.schedule();
  const again = await runWorker(f.control, second.id);
  expect(again.result?.phases.phases).toContainEqual({ phase: 'consolidate', state: 'ran', disposition: 'no_eligible' });
  expect(await receiptsOf(f.client.clientId)).toHaveLength(1);
  expect(await verifyPhase('consolidate', await bindingOf(second.id))).toBe(true);
  // New eligible facts after the measurement: the no_eligible proof no longer holds.
  await seedFacts([{ fact: 'Alice x', entity: 'people/alice-example', daysAgo: 5, axis: 3 }, { fact: 'Alice y', entity: 'people/alice-example', daysAgo: 4, axis: 3 },
    { fact: 'Alice z', entity: 'people/alice-example', daysAgo: 3, axis: 7 }]);
  expect(await verifyPhase('consolidate', await bindingOf(second.id))).toBe(false);
}, 180_000);

test('consolidate reuses an existing same-claim fact take (world or legacy self) and publishes nothing new', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster } = await seedConsolidation();
  // An existing canonical take with the same claim, written through the fence (local trusted publication).
  const fence = `# Alice\n\nSynthetic person page.\n\n## Takes\n\n<!--- gbrain:takes:begin -->
| # | claim | kind | who | weight | since | source |
|---|-------|------|-----|--------|-------|--------|
| 1 | Alice runs the synthetic platform group | fact | self | 0.9 | 2026-01 | legacy |
<!--- gbrain:takes:end -->
`;
  await coordinated('default', async tx => {
    await tx.putPage('people/alice-example', { type: 'person', title: 'Alice', compiled_truth: fence, timeline: '', frontmatter: {} }, { sourceId: 'default' });
    const [p] = await tx.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug='people/alice-example'");
    await tx.addTakesBatch([{ page_id: p.id, row_num: 1, claim: 'Alice runs the synthetic platform group', kind: 'fact', holder: 'self', weight: 0.9,
      since_date: '2026-01', source: 'legacy', active: true }]);
  });
  const [existing] = await takesOf('people/alice-example');
  const f = await fixture();
  const job = await f.claim('reuse');
  expect(await f.control.runPhases(job.id, 'reuse')).toMatchObject({ state: 'completed' });
  expect(await outcomeOf(job.id, 'consolidate')).toMatchObject({ disposition: 'complete', reused: 1, published: 0, factsMarked: 3 });
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  expect(await takesOf('people/alice-example')).toHaveLength(1);
  expect((await factRows(cluster)).map(r => Number(r.consolidated_into))).toEqual([existing.id, existing.id, existing.id].map(Number));
  expect(await verifyPhase('consolidate', await bindingOf(job.id))).toBe(true);
  // Same claim generation: recorded outcomes replay; nothing re-runs.
  expect(await f.control.runPhases(job.id, 'reuse')).toMatchObject({ state: 'completed' });
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
}, 120_000);

test('propose_takes: provider sees only rebuilt world text, proposals land pending (never accepted), tombstone + cache + spend', async () => {
  const f = await fixture();
  const takesFence = `<!--- gbrain:takes:begin -->
| # | claim | kind | who | weight | since | source |
|---|-------|------|-----|--------|-------|--------|
| 1 | World view take | take | world | 0.6 | 2026-01 | s |
| 2 | Brain-only take SECRET-HOLDER | take | brain | 0.6 | 2026-01 | s |
<!--- gbrain:takes:end -->`;
  const factsFence = `<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
| 1 | Public synthetic fact | fact | 1.0 | world | high | 2020-01-01 |  | s |  |
| 2 | SECRET-PRIVATE-FACT | fact | 1.0 | private | high | 2020-01-01 |  | s |  |
<!--- gbrain:facts:end -->`;
  await seedPage('notes/two', `# Two\n\nPROPOSE-TWO prose about renewals.\n\n${factsFence}\n\n${takesFence}\n`);
  await seedPage('notes/none', '# None\n\nPROPOSE-NONE plain prose.');
  await seedPage('notes/private', '# Private\n\nPROPOSE-TWO SECRET-PRIVATE-PAGE.', { visibility: 'private' });
  await seedPage('notes/unsafe', '# Unsafe\n\nPROPOSE-TWO <!-- gbrain:facts mention --> SECRET-UNSAFE.');
  const takesBefore = await engine.executeRaw('SELECT id,claim,active,resolved_at FROM takes ORDER BY id');
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  expect(row.result?.phases.phases).toContainEqual({ phase: 'propose_takes', state: 'ran', disposition: 'complete' });
  expect(chatCalls).toBe(2); // two + none; private and unsafe are withheld
  // Every provider attempt ran under the per-attempt invocation guard (which also forces SDK maxRetries: 0).
  expect(guardSeen).toEqual([true, true]);
  const sent = chatInputs.join('\n');
  for (const secret of ['SECRET-PRIVATE-FACT', 'SECRET-HOLDER', 'SECRET-PRIVATE-PAGE', 'SECRET-UNSAFE']) expect(sent).not.toContain(secret);
  expect(sent).toContain('Public synthetic fact'); expect(sent).toContain('World view take');
  const proposals = await engine.executeRaw<{ page_slug: string; status: string; claim_text: string; content_hash: string; prompt_version: string }>(
    "SELECT page_slug,status,claim_text,content_hash,prompt_version FROM take_proposals WHERE source_id='default' ORDER BY page_slug,claim_text");
  expect(proposals.map(p => [p.page_slug, p.status, p.claim_text])).toEqual([
    ['notes/none', 'rejected', '(no gradeable claims)'],
    ['notes/two', 'pending', 'I bet annual plans keep winning'],
    ['notes/two', 'pending', 'The synthetic cohort will renew next year'],
  ]);
  const [twoPage] = await engine.executeRaw<{ compiled_truth: string }>("SELECT compiled_truth FROM pages WHERE source_id='default' AND slug='notes/two'");
  expect(proposals[1]).toMatchObject({ content_hash: contentHash(twoPage.compiled_truth), prompt_version: PROPOSE_TAKES_PROMPT_VERSION });
  // No auto-acceptance: canonical takes untouched.
  expect(await engine.executeRaw('SELECT id,claim,active,resolved_at FROM takes ORDER BY id')).toEqual(takesBefore);
  const [spend] = await engine.executeRaw<{ cents: string | null }>("SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1 AND operation='propose_takes'", [f.client.clientId]);
  expect(Number(spend.cents)).toBeGreaterThan(0);
  expect(await engine.executeRaw("SELECT 1 FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path LIKE 'gbrain-protected-propose-attempt:%'")).toEqual([]);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('propose_takes', b)).toBe(true);
  // A deleted proposal row: the recorded claim no longer holds.
  expect(await inRollback(async tx => { await tx.executeRaw("DELETE FROM take_proposals WHERE claim_text='I bet annual plans keep winning'"); return verifyProtectedPhase('propose_takes', tx, b); })).toBe(false);
  // User review acting on a proposal is not a contradiction.
  expect(await inRollback(async tx => { await tx.executeRaw("UPDATE take_proposals SET status='rejected' WHERE page_slug='notes/two'"); return verifyProtectedPhase('propose_takes', tx, b); })).toBe(true);
  // Second cycle: every page is a cache hit or withheld: no provider call, still proven.
  chatCalls = 0;
  const second = await f.schedule();
  await runWorker(f.control, second.id);
  expect(chatCalls).toBe(0);
  expect(await verifyPhase('propose_takes', await bindingOf(second.id))).toBe(true);
  // An edited page re-enters the window needing a call: the window re-measurement refuses.
  await seedPage('notes/none', '# None\n\nPROPOSE-NONE edited prose.');
  expect(await verifyPhase('propose_takes', await bindingOf(second.id))).toBe(false);
}, 180_000);

test('propose_takes: disabled switch is a measured skip; budget, unpriced, attempt bound and ambiguous attempts make no call', async () => {
  await seedPage('notes/two', '# Two\n\nPROPOSE-TWO prose.');
  const f = await fixture();
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const off = await f.schedule();
  await runWorker(f.control, off.id);
  expect(await outcomeOf(off.id, 'propose_takes')).toMatchObject({ disposition: 'disabled', measured: { key: 'cycle.propose_takes.enabled', value: 'false' } });
  expect(await verifyPhase('propose_takes', await bindingOf(off.id))).toBe(true);
  await engine.setConfig('cycle.propose_takes.enabled', 'true');
  expect(await verifyPhase('propose_takes', await bindingOf(off.id))).toBe(false); // re-measured, no longer a skip
  // Budget below one page's settled estimate: no call, backlog.
  config['cycle.propose_takes.budget_usd'] = 0.000001;
  const capped = await f.schedule();
  await runWorker(f.control, capped.id);
  expect(await outcomeOf(capped.id, 'propose_takes')).toMatchObject({ disposition: 'backlog', budgetExhausted: true });
  expect(await verifyPhase('propose_takes', await bindingOf(capped.id))).toBe(false);
  delete config['cycle.propose_takes.budget_usd'];
  // Unpriced model: never called.
  // An AVAILABLE model with no price: refused, never called.
  await engine.setConfig('models.chat', 'anthropic:claude-synthetic-unpriced-9');
  const unpriced = await f.schedule();
  await runWorker(f.control, unpriced.id);
  expect((await outcomeOf(unpriced.id, 'propose_takes'))!.disposition).toBe('provider_unpriced');
  expect(await verifyPhase('propose_takes', await bindingOf(unpriced.id))).toBe(false);
  await engine.setConfig('models.chat', MODEL);
  // Cross-job: ONE unresolved attempt on identical content (another job crashed after its marker) blocks the call.
  const [page] = await engine.executeRaw<{ compiled_truth: string }>("SELECT compiled_truth FROM pages WHERE source_id='default' AND slug='notes/two'");
  const hash = contentHash(page.compiled_truth);
  await engine.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
    VALUES('default','gbrain-protected-propose-attempt:notes/two',$1,1,false,now())`, [hash.slice(0, 16)]);
  const bounded = await f.schedule();
  await runWorker(f.control, bounded.id);
  expect(await outcomeOf(bounded.id, 'propose_takes')).toMatchObject({ disposition: 'backlog' });
  expect(await readPhaseArtifact(engine, bounded.id, artifactFile('propose_takes', 'item-0'))).toMatchObject({ state: 'attempt_bound', spendUsd: 0 });
  await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
  expect(chatCalls).toBe(0);
  // A marker committed by an earlier claim with no frozen result: ambiguous, never re-called in that job.
  const job = await f.claim('ambiguous');
  const b = await bindingOf(job.id);
  const header = jobHeader('propose_takes', b);
  await engine.transaction(async tx => {
    // The plan and marker an interrupted claim would have left (same shapes the adapter writes).
    await writePhaseArtifact(tx, job.id, artifactFile('propose_takes', 'plan'), { ...header, limit: 100,
      settings: { model: MODEL, budgetCap: 5, maxTokens: 2048, retryMaxTokens: 4096, promptVersion: PROPOSE_TAKES_PROMPT_VERSION },
      items: [{ ordinal: 0, slug: 'notes/two', contentHash: hash }] });
    await writePhaseArtifact(tx, job.id, artifactFile('propose_takes', 'attempt-0'), { ...header, ordinal: 0, slug: 'notes/two', contentHash: hash,
      promptDigest: 'x', estimateUsd: 0.01 });
  });
  expect(await f.control.runPhases(job.id, 'ambiguous')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(job.id, 'propose_takes')).toMatchObject({ disposition: 'backlog', spendUsd: 0.01 });
  expect(await verifyPhase('propose_takes', b)).toBe(false);
}, 180_000);

test('pause: the pump parks before any takes write unless both D4 phases are allowed; a lock takeover during a provider call parks', async () => {
  const { cluster } = await seedConsolidation();
  await seedPage('notes/two', '# Two\n\nPROPOSE-TWO prose.');
  const f = await fixture();
  const job = await f.claim('lease-a');
  // Every other planned adapter phase (D1, D2 skips) allowed; the D4 phases are the missing ones.
  const others = PROTECTED_PHASES.filter(p => p !== 'consolidate' && p !== 'propose_takes');
  for (const allow of [[], others, [...others, 'consolidate']]) {
    const paused = f.port(pauseOf(allow));
    expect(await paused.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await paused.runPhases(job.id, 'lease-a')).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(await receiptsOf(f.client.clientId)).toEqual([]); expect(chatCalls).toBe(0);
  expect((await factRows(cluster)).every(r => r.consolidated_into === null)).toBe(true);
  // Every planned adapter phase allowed: consolidate runs; the lock is stolen during propose's provider call.
  onChat = async () => { await engine.executeRaw('UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=$1', [cycleLockIdFor('default')]); };
  const allowed = f.port(pauseOf([...PROTECTED_PHASES]));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  const res = await allowed.runPhases(job.id, 'lease-a');
  expect(res).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  expect(res.phases).toContainEqual({ phase: 'consolidate', state: 'ran', disposition: 'complete' });
  expect(chatCalls).toBe(1);
  // The provider result after the takeover was never recorded: no proposal row, the marker stays (ambiguous on resume).
  expect(await engine.executeRaw("SELECT 1 FROM take_proposals WHERE source_id='default'")).toEqual([]);
  const files = (await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [job.id])).map(r => r.filename);
  expect(files.some(n => n.includes('propose_takes.attempt-'))).toBe(true);
  expect(files.some(n => n.includes('propose_takes.item-'))).toBe(false);
}, 180_000);

/** Steal the default source's cycle lock from inside a native write (fires after the writer's own fence check). */
async function withStealTrigger(table: string, when: string, fn: () => Promise<void>) {
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d4_test_steal() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id='${cycleLockIdFor('default')}'; RETURN NEW; END $fn$`);
  await engine.executeRaw(`CREATE TRIGGER d4_test_steal AFTER INSERT OR UPDATE ON ${table} FOR EACH ROW WHEN (${when}) EXECUTE FUNCTION d4_test_steal()`);
  try { await fn(); } finally {
    await engine.executeRaw(`DROP TRIGGER IF EXISTS d4_test_steal ON ${table}`);
    await engine.executeRaw('DROP FUNCTION IF EXISTS d4_test_steal()');
  }
}

test('fencing: a lock takeover after a plan freeze or after the native take commit refuses every later takes write', async () => {
  const { cluster } = await seedConsolidation();
  await seedPage('notes/two', '# Two\n\nPROPOSE-TWO prose.');
  const f = await fixture();
  // 1. Taken over while the consolidate plan commits: no publication, no marker.
  await withStealTrigger('minion_attachments', "NEW.filename LIKE '%consolidate.plan.json'", async () => {
    const job = await f.claim('steal-plan');
    expect(await f.control.runPhases(job.id, 'steal-plan')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  });
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  expect((await factRows(cluster)).every(r => r.consolidated_into === null)).toBe(true);
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  // 2. Taken over inside the native takes_add commit: the take is canonical, the marker transaction is refused.
  await withStealTrigger('persistence_requests', "NEW.state='committed' AND NEW.operation='takes_add'", async () => {
    const job = await f.claim('steal-commit');
    expect(await f.control.runPhases(job.id, 'steal-commit')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  });
  expect(await receiptsOf(f.client.clientId)).toMatchObject([{ state: 'committed', operation: 'takes_add' }]);
  expect((await factRows(cluster)).every(r => r.consolidated_into === null)).toBe(true);
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  // 3. Next claim: consolidate resumes on the already-canonical take (reused, never duplicated) and marks the
  // facts; the takeover lands while the propose plan commits: no provider call, nothing recorded.
  let third = 0;
  await withStealTrigger('minion_attachments', "NEW.filename LIKE '%propose_takes.plan.json'", async () => {
    const job = await f.claim('steal-propose'); third = job.id;
    const res = await f.control.runPhases(job.id, 'steal-propose');
    expect(res).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect(res.phases).toContainEqual({ phase: 'consolidate', state: 'ran', disposition: 'complete' });
  });
  expect(await outcomeOf(third, 'consolidate')).toMatchObject({ disposition: 'complete', reused: 1, published: 0, factsMarked: 3 });
  expect(await takesOf('people/alice-example')).toHaveLength(1);
  expect(chatCalls).toBe(0);
  expect(await engine.executeRaw("SELECT 1 FROM take_proposals WHERE source_id='default'")).toEqual([]);
  expect(await verifyPhase('consolidate', await bindingOf(third))).toBe(true);
}, 180_000);

test('fencing: a takeover right after the pre-call heartbeat is refused by the fenced disclosure gate (no marker, no call)', async () => {
  await seedPage('notes/two', '# Two\n\nPROPOSE-TWO prose.');
  const f = await fixture();
  await engine.executeRaw('CREATE TABLE IF NOT EXISTS d4_test_once(fired int)');
  await engine.executeRaw('DELETE FROM d4_test_once');
  // Steal ONCE, inside the first lock refresh after the propose plan exists (the heartbeat itself succeeds).
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d4_test_steal_after_refresh() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF pg_trigger_depth() > 1 THEN RETURN NEW; END IF;
    IF EXISTS (SELECT 1 FROM minion_attachments WHERE filename LIKE '%propose_takes.plan.json') AND NOT EXISTS (SELECT 1 FROM d4_test_once) THEN
      INSERT INTO d4_test_once VALUES (1);
      UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=NEW.id;
    END IF;
    RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d4_test_steal_after_refresh AFTER UPDATE ON gbrain_cycle_locks FOR EACH ROW EXECUTE FUNCTION d4_test_steal_after_refresh()');
  try {
    const job = await f.claim('steal-gate');
    expect(await f.control.runPhases(job.id, 'steal-gate')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect((await engine.executeRaw('SELECT 1 FROM d4_test_once')).length).toBe(1);
    expect(chatCalls).toBe(0);
    const files = (await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [job.id])).map(r => r.filename);
    expect(files.some(n => n.includes('propose_takes.attempt-'))).toBe(false);
    expect(await engine.executeRaw("SELECT 1 FROM mcp_spend_log WHERE client_id=$1", [f.client.clientId])).toEqual([]);
  } finally {
    await engine.executeRaw('DROP TRIGGER IF EXISTS d4_test_steal_after_refresh ON gbrain_cycle_locks');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d4_test_steal_after_refresh()');
    await engine.executeRaw('DROP TABLE IF EXISTS d4_test_once');
  }
}, 120_000);

const ALICE_CLAIM = 'Alice runs the synthetic platform group';
const takesFenceBody = (rows: string) => `# Alice\n\nSynthetic person page.\n\n## Takes\n\n<!--- gbrain:takes:begin -->
| # | claim | kind | who | weight | since | source |
|---|-------|------|-----|--------|-------|--------|
${rows}
<!--- gbrain:takes:end -->
`;
/** A trusted canonical publication of the entity page (body + its takes projection), as publication applies it. */
async function publishAlice(body: string) {
  await coordinated('default', async tx => {
    await tx.putPage('people/alice-example', { type: 'person', title: 'Alice', compiled_truth: body, timeline: '', frontmatter: {} }, { sourceId: 'default' });
    await prepareCanonicalProjections({ compiled_truth: body, timeline: '' } as never, 'people/alice-example', 'default')(tx);
  });
}

test('consolidate never reuses an index-only legacy take; it publishes a canonical world take instead', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster } = await seedConsolidation();
  // A legacy direct INSERT: in the takes index, absent from the page's Markdown fence.
  await coordinated('default', async tx => {
    const [p] = await tx.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug='people/alice-example'");
    await tx.addTakesBatch([{ page_id: p.id, row_num: 7, claim: ALICE_CLAIM, kind: 'fact', holder: 'self', weight: 0.9, since_date: '2026-01', source: 'legacy', active: true }]);
  });
  const f = await fixture();
  const job = await f.claim('index-only');
  expect(await f.control.runPhases(job.id, 'index-only')).toMatchObject({ state: 'completed' });
  expect(await outcomeOf(job.id, 'consolidate')).toMatchObject({ disposition: 'complete', consolidated: 1, reused: 0, published: 1 });
  const world = (await takesOf('people/alice-example')).find(t => t.holder === 'world')!;
  expect(world).toMatchObject({ claim: ALICE_CLAIM, kind: 'fact' });
  expect((await factRows(cluster)).map(r => Number(r.consolidated_into))).toEqual([world.id, world.id, world.id].map(Number));
  const b = await bindingOf(job.id);
  expect(await verifyPhase('consolidate', b)).toBe(true);
  // The next publication of the page drops the index-only row and keeps the canonical take: still proven.
  const [page] = await engine.executeRaw<{ compiled_truth: string }>("SELECT compiled_truth FROM pages WHERE source_id='default' AND slug='people/alice-example'");
  await publishAlice(page.compiled_truth);
  expect((await takesOf('people/alice-example')).map(t => t.holder)).toEqual(['world']);
  expect(await verifyPhase('consolidate', b)).toBe(true);
  // A publication that drops the take from the fence: no longer proven (by the fence, not the row id).
  await publishAlice(takesFenceBody('| 1 | Unrelated world take | take | world | 0.5 | 2026-01 | s |'));
  expect(await verifyPhase('consolidate', b)).toBe(false);
}, 120_000);

test('consolidate: a fence edit between the native commit and the resume falls back to the canonical world take', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster } = await seedConsolidation();
  const f = await fixture();
  const job = await f.claim('renumber');
  await withStealTrigger('persistence_requests', "NEW.state='committed' AND NEW.operation='takes_add'", async () => {
    expect(await f.control.runPhases(job.id, 'renumber')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  });
  // A benign user edit: the take moves to row 2 behind a new row 1 (same claim, still world/fact).
  await publishAlice(takesFenceBody(`| 1 | Unrelated world take | take | world | 0.5 | 2026-01 | s |
| 2 | ${ALICE_CLAIM} | fact | world | 0.8 | 2026-01 | s |`));
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  expect(await f.control.runPhases(job.id, 'renumber')).toMatchObject({ state: 'completed' });
  expect(await outcomeOf(job.id, 'consolidate')).toMatchObject({ disposition: 'complete', consolidated: 1, published: 1 });
  const moved = (await takesOf('people/alice-example')).find(t => t.row_num === 2)!;
  expect((await factRows(cluster)).map(r => Number(r.consolidated_into))).toEqual([moved.id, moved.id, moved.id].map(Number));
  expect(await verifyPhase('consolidate', await bindingOf(job.id))).toBe(true);
  expect(await receiptsOf(f.client.clientId)).toHaveLength(1);
}, 120_000);

test('fencing: a re-claim of the job after permit preparation is refused at the consolidate gate (no publication)', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster } = await seedConsolidation();
  const f = await fixture();
  const job = await f.claim('reclaimed');
  // Re-claim lands exactly when the adapter opens its first transaction after the plan exists (the per-cluster gate).
  const own = Object.prototype.hasOwnProperty.call(engine, 'transaction');
  const prior = (engine as any).transaction; let fired = false;
  // Receiver preserved: transaction clones inherit this property and must keep their own same-connection nesting.
  const original = (self: unknown, fn: any) => prior.call(self, fn);
  (engine as any).transaction = async function (this: unknown, fn: any) {
    if (this !== engine) return original(this, fn); // a transaction clone's nested call: untouched
    const caller = (new Error().stack ?? '').split('\n')[2] ?? '';
    if (!fired && caller.includes('runProtectedConsolidate')
      && (await engine.executeRaw("SELECT 1 FROM minion_attachments WHERE job_id=$1 AND filename LIKE '%consolidate.plan.json'", [job.id])).length) {
      fired = true;
      await engine.executeRaw("UPDATE minion_jobs SET lock_token='reclaimed-elsewhere',claim_generation=claim_generation+1 WHERE id=$1", [job.id]);
    }
    return original(this, fn);
  };
  try {
    const result = await f.control.runPhases(job.id, 'reclaimed').catch(error => error);
    expect(fired).toBe(true);
    expect(result).toMatchObject({ code: 'permission_denied' });
  } finally { if (own) (engine as any).transaction = prior; else delete (engine as any).transaction; }
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  expect((await factRows(cluster)).every(r => r.consolidated_into === null)).toBe(true);
}, 120_000);

test('propose_takes: per-attempt guard admits only the settled two attempts; truncation retries once; the switch is re-read per page', async () => {
  // Unit: the guard refuses a third attempt, an unpriced/fallback model and an attempt past the settled estimate.
  const bytes = 1000;
  const est = costForUsage(MODEL, bytes, 2048, 'chat')! + costForUsage(MODEL, bytes, 4096, 'chat')!;
  const g = proposeAttemptGuard(bytes, est, undefined);
  await g({ operation: 'gateway.chat', kind: 'chat', model: MODEL, maxOutputTokens: 2048 });
  await g({ operation: 'gateway.chat', kind: 'chat', model: MODEL, maxOutputTokens: 4096 });
  await expect(g({ operation: 'gateway.chat', kind: 'chat', model: MODEL, maxOutputTokens: 1 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(proposeAttemptGuard(bytes, est, undefined)({ operation: 'x', kind: 'chat', model: 'anthropic:claude-synthetic-unpriced-9', maxOutputTokens: 1 }))
    .rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(proposeAttemptGuard(bytes, costForUsage(MODEL, bytes, 2048, 'chat')!, undefined)({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 4096 }))
    .rejects.toMatchObject({ code: 'budget_exhausted' });
  // A zero-priced (local) model: the attempt count alone bounds it to the two settled attempts.
  const free = proposeAttemptGuard(bytes, 0, undefined);
  await free({ operation: 'x', kind: 'chat', model: 'ollama:llama3', maxOutputTokens: 2048 });
  await free({ operation: 'x', kind: 'chat', model: 'ollama:llama3', maxOutputTokens: 4096 });
  await expect(free({ operation: 'x', kind: 'chat', model: 'ollama:llama3', maxOutputTokens: 4096 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  // Integration: a truncated answer is retried exactly once (two guarded attempts), then recorded malformed (never tombstoned).
  await seedPage('notes/a', '# A\n\nPROPOSE-TWO first page.');
  const f = await fixture();
  truncate = true;
  const t = await f.schedule();
  await runWorker(f.control, t.id);
  expect(chatCalls).toBe(2); expect(guardSeen).toEqual([true, true]);
  expect(await outcomeOf(t.id, 'propose_takes')).toMatchObject({ disposition: 'backlog' });
  expect(await engine.executeRaw("SELECT 1 FROM take_proposals WHERE source_id='default'")).toEqual([]);
  truncate = false; chatCalls = 0;
  // The switch flips off during the first call: the next page's gate re-reads it and stops before its call.
  await seedPage('notes/b', '# B\n\nPROPOSE-NONE second page.');
  onChat = async () => { await engine.setConfig('cycle.propose_takes.enabled', 'false'); };
  const job = await f.schedule();
  await runWorker(f.control, job.id);
  expect(chatCalls).toBe(1);
  expect(await outcomeOf(job.id, 'propose_takes')).toMatchObject({ disposition: 'disabled', measured: { value: 'false' } });
  expect(await verifyPhase('propose_takes', await bindingOf(job.id))).toBe(true);
}, 180_000);

test('consolidate: the marking transaction re-validates the target take under the page lock (removed take: nothing marked)', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster } = await seedConsolidation();
  await publishAlice(takesFenceBody(`| 1 | ${ALICE_CLAIM} | fact | world | 0.8 | 2026-01 | s |`));
  const f = await fixture();
  const job = await f.claim('vanish');
  // Between the reuse gate and the marking transaction, an authorized publication removes the take from the fence.
  const own = Object.prototype.hasOwnProperty.call(engine, 'transaction');
  const prior = (engine as any).transaction; let direct = 0; let fired = false;
  const original = (self: unknown, fn: any) => prior.call(self, fn);
  (engine as any).transaction = async function (this: unknown, fn: any) {
    if (this !== engine) return original(this, fn); // a transaction clone's nested call: untouched
    const caller = (new Error().stack ?? '').split('\n')[2] ?? '';
    if (!fired && caller.includes('runProtectedConsolidate')
      && (await engine.executeRaw("SELECT 1 FROM minion_attachments WHERE job_id=$1 AND filename LIKE '%consolidate.plan.json'", [job.id])).length
      && ++direct === 2) {
      fired = true;
      // What publication's projection does for a fence without the take (body + takes rows), in one canonical write.
      await original(engine, async (tx: BrainEngine) => {
        await tx.executeRaw(`SELECT set_config('gbrain.write_sources','["default"]',true)`);
        await tx.executeRaw("UPDATE pages SET compiled_truth=$1 WHERE source_id='default' AND slug='people/alice-example'",
          [takesFenceBody('| 1 | Unrelated world take | take | world | 0.5 | 2026-01 | s |')]);
        await tx.executeRaw("DELETE FROM takes WHERE claim=$1 AND page_id=(SELECT id FROM pages WHERE source_id='default' AND slug='people/alice-example')", [ALICE_CLAIM]);
      });
    }
    return original(this, fn);
  };
  try { expect(await f.control.runPhases(job.id, 'vanish')).toMatchObject({ state: 'completed' }); }
  finally { if (own) (engine as any).transaction = prior; else delete (engine as any).transaction; }
  expect(fired).toBe(true);
  expect(await outcomeOf(job.id, 'consolidate')).toMatchObject({ disposition: 'backlog', exceptions: 1, factsMarked: 0 });
  expect((await factRows(cluster)).every(r => r.consolidated_into === null)).toBe(true);
  expect(await verifyPhase('consolidate', await bindingOf(job.id))).toBe(false);
}, 120_000);

test('propose_takes: a failed request with unknown billing stays charged and unresolved; a returned malformed answer resolves', async () => {
  const f = await fixture();
  const spendOf = async () => Number((await engine.executeRaw<{ c: string | null }>(
    "SELECT sum(spend_cents)::text AS c FROM mcp_spend_log WHERE client_id=$1 AND operation='propose_takes'", [f.client.clientId]))[0].c ?? 0);
  const counter = (slug: string) => engine.executeRaw<{ fail_count: number }>(
    "SELECT fail_count FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path=$1", [`gbrain-protected-propose-attempt:${slug}`]);
  // 1. Transport failure: no measured usage. The settled estimate stays charged, the attempt stays unresolved.
  await seedPage('notes/fail', '# Fail\n\nPROPOSE-FAIL prose.');
  const first = await f.schedule();
  await runWorker(f.control, first.id);
  expect(chatCalls).toBe(1);
  const failed = await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('propose_takes', 'item-0'));
  const attempt = await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('propose_takes', 'attempt-0'));
  expect(failed).toMatchObject({ state: 'provider_failed' });
  expect(failed!.spendUsd).toBe(attempt!.estimateUsd);
  expect(await spendOf()).toBeCloseTo(Math.round(attempt!.estimateUsd * 1_000_000) / 10_000, 4);
  expect(await counter('notes/fail')).toEqual([{ fail_count: 1 }]);
  // The next job never pays again for identical content.
  const second = await f.schedule();
  await runWorker(f.control, second.id);
  expect(chatCalls).toBe(1);
  expect(await readPhaseArtifact(engine, second.id, artifactFile('propose_takes', 'item-0'))).toMatchObject({ state: 'attempt_bound' });
  await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
  await engine.executeRaw("DELETE FROM mcp_spend_log WHERE client_id=$1", [f.client.clientId]);
  await coordinated('default', tx => tx.executeRaw("DELETE FROM pages WHERE source_id='default' AND slug='notes/fail'"));
  // 2. A returned malformed answer carries measured usage: resolved, reconciled to actual, counter cleared.
  await seedPage('notes/bad', '# Bad\n\nPROPOSE-BAD prose.');
  chatCalls = 0;
  const third = await f.schedule();
  await runWorker(f.control, third.id);
  expect(chatCalls).toBe(1);
  const bad = await readPhaseArtifact<Record<string, any>>(engine, third.id, artifactFile('propose_takes', 'item-0'));
  const badAttempt = await readPhaseArtifact<Record<string, any>>(engine, third.id, artifactFile('propose_takes', 'attempt-0'));
  expect(bad).toMatchObject({ state: 'malformed' });
  expect(bad!.spendUsd).toBeGreaterThan(0);
  expect(bad!.spendUsd).toBeLessThan(badAttempt!.estimateUsd);
  expect(await counter('notes/bad')).toEqual([]);
}, 180_000);

test('consolidate: an unreadable takes fence on the entity page is unpublishable (no take, never re-published)', async () => {
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  const { cluster } = await seedConsolidation();
  // A body whose takes fence cannot be parsed losslessly (unknown kind); written directly, as legacy content can be.
  await coordinated('default', tx => tx.putPage('people/alice-example', { type: 'person', title: 'Alice',
    compiled_truth: takesFenceBody('| 1 | Some claim | nonsense | world | 0.5 | 2026-01 | s |'), timeline: '', frontmatter: {} }, { sourceId: 'default' }));
  const f = await fixture();
  for (const token of ['unreadable-1', 'unreadable-2']) {
    const job = await f.claim(token);
    expect(await f.control.runPhases(job.id, token)).toMatchObject({ state: 'completed' });
    expect(await outcomeOf(job.id, 'consolidate')).toMatchObject({ disposition: 'backlog', exceptions: 1, published: 0 });
    expect(await verifyPhase('consolidate', await bindingOf(job.id))).toBe(false);
    await engine.executeRaw('DELETE FROM minion_jobs');
  }
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  expect(await takesOf('people/alice-example')).toEqual([]);
  expect((await factRows(cluster)).every(r => r.consolidated_into === null)).toBe(true);
}, 120_000);

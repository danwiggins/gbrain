/**
 * Track D1: protected extract_facts + extract_atoms phase adapters behind the
 * B3 pause switch. Actual MinionWorker loop over the finite protected port, the
 * REAL jobs.ts handlers, genuine OAuth clients/permits, the deployment writer
 * guard ENABLED (persistence_brain.enabled), native put_page publication and the
 * real completion verifier. Only the chat transport is replaced (no network).
 *
 * The extraction pump is the real createWorkerExtractionPump: no protected
 * extraction parent exists here, so it never reaches its owner/facts ports.
 *
 * Backend: PGLite by default; GBRAIN_TEST_PHASE_BACKEND=postgres with
 * DATABASE_URL runs the same file against PostgreSQL (harness only).
 */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { ServiceApproval } from '../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval, WorkerControlPort } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { bindWorkerExtractionPump, bindWorkerPhasePump } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion } from '../src/core/autopilot-service/worker-completion.ts';
import { createWorkerCompletionVerifier, createWorkerExtractionPump } from '../src/core/autopilot-service/worker-runtime-binding.ts';
import { createWorkerPhasePump } from '../src/core/autopilot-service/worker-phase-pump.ts';
import { bindProtectedRetentionPolicySource } from '../src/core/autopilot-service/worker-phase-purge.ts';
import { PHASE_ARTIFACT_PREFIX, outcomeFile, readPhaseArtifact } from '../src/core/autopilot-service/worker-phase-contract.ts';
import { verifyProtectedPhase } from '../src/core/autopilot-service/worker-phase-pump.ts';
import { WorkerTaskParkedError } from '../src/core/autopilot-service/worker-task-parked.ts';
import type { WorkerExecutionBinding } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { tryAcquireDbLock } from '../src/core/db-lock.ts';
import { cycleLockIdFor } from '../src/core/cycle.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { computeAutopilotPauseCheck } from '../src/commands/doctor/checks/autopilot-pause.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { applyCanonicalFactRows, compileCanonicalFactRows } from '../src/core/persistence/canonical-projections.ts';
import { runExtractFacts } from '../src/core/cycle/extract-facts.ts';
import { EXTRACT_PROMPT, protectedPageCheckpointKey } from '../src/core/cycle/extract-atoms.ts';
import { providerSafeText } from '../src/core/autopilot-service/worker-phase-atoms.ts';
import { costForUsage } from '../src/core/budget/budget-tracker.ts';
import { FACTS_PAGE_LIMIT } from '../src/core/autopilot-service/worker-phase-facts.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { ATOMS_ONLY_PACK, installSyntheticPacks } from './helpers/synthetic-schema-pack.ts';
import { bindProtectedPackSource } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { measureCyclePack } from '../src/core/cycle/phase-gates.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests, type ChatOpts, type ChatResult } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const MODEL = 'anthropic:claude-haiku-4-5';
const SINCE = '2026-10-28T00:00:00.000Z';
const pauseOf = (allow_phases: string[] | 'invalid') => resolveAutopilotPause({ engine: BACKEND, autopilot: { pause: allow_phases === 'invalid'
  ? { paused: true, reason: 'engine-cutover', since: 'yesterday', allow_phases: [] }
  : { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string;
const bearers = new Map<string, string>();
const config = { engine: BACKEND } as unknown as GBrainConfig;
let chatCalls = 0; let embedCalls = 0; let lastDaemonError: unknown;
const chatInputs: string[] = []; let onChat: ((content: string) => Promise<void>) | null = null;
let checkoutDir: string;
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK };
const pool = Array.from({ length: 16 }, () => `phase-${randomUUID().replaceAll('-', '').slice(0, 16)}`);
let checkoutSource: string;
let restorePacks: () => void;

function reply(content: string): string {
  if (content.includes('ATOMS-TWO')) return JSON.stringify([
    { title: 'Synthetic retention insight', atom_type: 'insight', body: 'Weekly check-ins kept the synthetic cohort engaged.',
      source_quote: 'weekly check-ins kept the cohort engaged', concepts: ['cohort-engagement'] },
    { title: 'Synthetic pricing statistic', atom_type: 'statistic', body: 'Seventy percent of the synthetic users chose annual plans.' },
  ]);
  if (content.includes('ATOMS-NONE')) return '[]';
  return 'this is not an atoms array';
}

beforeAll(async () => {
  if (BACKEND === 'postgres') assertSafeE2eDatabaseUrl(process.env.DATABASE_URL ?? '');
  engine = await createOperatorEngine({ engine: BACKEND } as never);
  await engine.connect(BACKEND === 'postgres' ? { engine: 'postgres', database_url: process.env.DATABASE_URL } as never : { engine: 'pglite' } as never);
  await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  [{ brain_id: brainId }] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  process.env.ANTHROPIC_API_KEY = 'synthetic-no-network';
  __setChatTransportForTests(async (opts: ChatOpts): Promise<ChatResult> => {
    chatCalls++;
    const content = String(opts.messages[0]?.content ?? '');
    chatInputs.push(`${opts.system ?? ''}\n${content}`);
    if (onChat) await onChat(content);
    const text = reply(content);
    return { text, blocks: [{ type: 'text', text }], stopReason: 'end', model: MODEL, providerId: 'anthropic',
      usage: { input_tokens: 100, output_tokens: 50, cache_read_tokens: 0, cache_creation_tokens: 0 } } as ChatResult;
  });
  __setEmbedTransportForTests(async () => { embedCalls++; throw new Error('no embedding call is expected in these adapters'); });
  restorePacks = installSyntheticPacks();
  checkoutDir = mkdtempSync(join(tmpdir(), 'gbrain-d1-checkout-'));
  checkoutSource = `phase-co-${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  // Sources are topology; create them before the writer guard is enabled.
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  for (const id of pool) await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [id]);
  await engine.executeRaw('INSERT INTO sources(id,name,local_path) VALUES($1,$1,$2)', [checkoutSource, checkoutDir]);
  await engine.executeRaw("UPDATE sources SET local_path=NULL WHERE id='default'");
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  await engine.setConfig('models.dream.extract_atoms', MODEL);
  // The REAL owner pumps/verifier, bound once per raw engine.
  bindWorkerExtractionPump(engine, createWorkerExtractionPump(engine, {} as never, {} as never));
  bindWorkerPhasePump(engine, createWorkerPhasePump(engine, { config, credential: {
    async prepare() {}, current: clientId => { const b = bearers.get(clientId); if (!b) throw new Error('unknown client'); return b; } } }));
  bindProtectedPackSource(engine, measureCyclePack); // fresh per call: this suite switches packs by env
  bindWorkerTaskCompletion(engine, createWorkerCompletionVerifier(engine, brainId));
  // D6: the default source's plan also runs purge; a trusted operator hold policy (nothing is ever deleted).
  bindProtectedRetentionPolicySource(engine, () => ({ policy: { version: 1, state: 'hold' } }));
}, 120_000);
afterAll(async () => {
  for (const [key, value] of Object.entries(priorEnv)) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  __setChatTransportForTests(null); __setEmbedTransportForTests(null); restorePacks();
  await disposePersistenceConsumer(engine);
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  try {
    // A shared PostgreSQL test database outlives this file: remove what this suite left in the default
    // source (later suites run default-source cycles over it; extract_atoms would see these pages)...
    await engine.executeRaw(`DELETE FROM pages WHERE source_id='default'
      AND (slug LIKE 'meetings/%' OR (type='atom' AND frontmatter->>'source_slug' LIKE 'meetings/%'))`);
    await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
    await engine.executeRaw("DELETE FROM config WHERE key IN ('models.dream.extract_atoms','cycle.extract_atoms.budget_usd')");
    await engine.executeRaw("DELETE FROM config WHERE key='cycle.propose_takes.enabled'"); // D4 switch set by beforeEach
    // ...and leave no OAuth client referencing a fixture source (e2e setup truncates sources, not clients).
    const clients = [...bearers.keys()];
    await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=ANY($1::text[])', [clients]);
    await engine.executeRaw('DELETE FROM oauth_clients WHERE client_id=ANY($1::text[])', [clients]);
  } finally {
    await engine.disconnect();
    rmSync(checkoutDir, { recursive: true, force: true });
  }
}, 60_000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  chatCalls = 0; embedCalls = 0; delete process.env.GBRAIN_SCHEMA_PACK; onChat = null; chatInputs.length = 0;
  await engine.executeRaw("DELETE FROM config WHERE key='cycle.extract_atoms.budget_usd'");
  // D4: the default source's plan now also runs propose_takes; keep this suite's provider-call counts about extract_atoms.
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
});

let poolNext = 0;
async function fixture(sourceId = pool[poolNext++], pause?: AutopilotPauseState) {
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-phase-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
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
  const schedule = (input: Record<string, unknown> = { source_id: sourceId }) =>
    service.schedule(bearer, { requestId: randomUUID(), task: 'autopilot-cycle', input, publications: [] });
  return { sourceId, incarnation, client, bearer, control: port(pause), port, schedule };
}

async function runWorker(control: WorkerControlPort, jobId: number, maxMs = 30_000) {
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
  const [row] = await engine.executeRaw<{ status: string; attempts_made: number; result: Record<string, any> | null; error_text: string | null }>(
    'SELECT status,attempts_made,result,error_text FROM minion_jobs WHERE id=$1', [jobId]);
  return row;
}

const coordinated = <T>(sourceId: string, fn: (tx: BrainEngine) => Promise<T>) =>
  engine.transaction(tx => withCoordinatedWrite(tx, [sourceId], () => fn(tx)));
const FENCE = (rows: string) => `# Page\n\nBody.\n\n## Facts\n\n<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
${rows}
<!--- gbrain:facts:end -->
`;
async function seedPage(sourceId: string, slug: string, body: string, opts: { project?: boolean; type?: string; frontmatter?: Record<string, unknown> } = {}) {
  await coordinated(sourceId, async tx => {
    await tx.putPage(slug, { type: opts.type ?? 'person', title: slug, compiled_truth: body, timeline: '', frontmatter: opts.frontmatter ?? {} }, { sourceId });
    if (opts.project) await applyCanonicalFactRows(tx, compileCanonicalFactRows({ compiled_truth: body, timeline: '' }, slug, sourceId), slug, sourceId);
  });
}
const factsOf = (sourceId: string, slug: string) => engine.executeRaw<{ row_num: number | null; fact: string; source: string; expired: boolean }>(
  `SELECT row_num,fact,source,expired_at IS NOT NULL AS expired FROM facts WHERE source_id=$1 AND source_markdown_slug=$2 ORDER BY fact`, [sourceId, slug]);
const artifacts = async (jobId: number) => (await engine.executeRaw<{ filename: string }>(
  'SELECT filename FROM minion_attachments WHERE job_id=$1 ORDER BY filename', [jobId])).map(r => r.filename);
const sourceConfig = async (sourceId: string) => (await engine.executeRaw<{ config: Record<string, unknown> }>('SELECT config FROM sources WHERE id=$1', [sourceId]))[0].config;
const factsSnapshot = (sourceId: string) => engine.executeRaw('SELECT id,row_num,fact,expired_at,source FROM facts WHERE source_id=$1 ORDER BY id', [sourceId]);


/** The binding a permit for this job's claim would carry (verifiers read only it, never the permit). */
async function bindingOf(jobId: number): Promise<WorkerExecutionBinding> {
  const [row] = await engine.executeRaw<{ id: number; name: string; queue: string; claim_generation: string | number; a: Record<string, any> }>(
    'SELECT id,name,queue,claim_generation,submission_authority AS a FROM minion_jobs WHERE id=$1', [jobId]);
  const a = row.a;
  return { jobId: Number(row.id), requestId: a.requestId, task: row.name, queue: row.queue, clientId: a.clientId, sourceId: a.sourceId,
    sourceIncarnation: a.sourceIncarnation, inputDigest: a.inputDigest, policyDigest: digest(a.policy), generation: String(row.claim_generation), deadlineAtMs: null };
}
const verifyPhase = (phase: 'extract_facts' | 'extract_atoms', b: WorkerExecutionBinding) => engine.transaction(tx => verifyProtectedPhase(phase, tx, b, engine));
/** Every plan now also carries the D2 skip adapters (test/autopilot-worker-phase-skips.serial.test.ts); these assertions cover D1's. */
const D1_PHASES = ['extract_facts', 'extract_atoms'];
const d1 = <T extends { phases: { phase: string }[] }>(r: T | undefined | null) => r && { ...r, phases: r.phases.filter(p => D1_PHASES.includes(p.phase)) };
const d1Artifacts = (names: string[]) => names.filter(n => D1_PHASES.some(p => n.startsWith(`${PHASE_ARTIFACT_PREFIX}${p}.`)));

async function seedDriftSource(sourceId: string, malformed = true) {
  await seedPage(sourceId, 'people/in-sync', FENCE('| 1 | Synced claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'), { project: true });
  await seedPage(sourceId, 'people/missing', FENCE(`| 1 | Missing one | fact | 1.0 | world | high | 2020-01-01 |  | s |  |
| 2 | Missing two | fact | 0.9 | private | medium | 2020-01-01 |  | s |  |`));
  await seedPage(sourceId, 'people/stale', FENCE('| 1 | Current claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  await seedPage(sourceId, 'people/cli', FENCE('| 1 | Fence claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  if (malformed) await seedPage(sourceId, 'people/malformed', FENCE('| 1 | Broken row | fact | not-a-number | world | high | 2020-01-01 |  | s |  |'));
  // Index-side bounds at the SAME revision (cross-page supersession, consolidation) are never re-opened.
  if (malformed) await seedPage(sourceId, 'people/db-bounded', FENCE(`| 1 | Bounded in the index | fact | 1.0 | world | high | 2020-01-01 |  | s |  |
| 2 | Missing beside it | fact | 1.0 | world | high | 2020-01-01 |  | s |  |`), { project: true });
  await coordinated(sourceId, async tx => {
    await tx.insertFacts([{ fact: 'Old stale claim', source: 's', visibility: 'world', row_num: 2, source_markdown_slug: 'people/stale', entity_slug: 'people/stale' }], { source_id: sourceId });
    await tx.insertFacts([{ fact: 'Conversation claim', source: 'cli:conversation', visibility: 'private', row_num: 5, source_markdown_slug: 'people/cli', entity_slug: 'people/cli' }], { source_id: sourceId });
    if (malformed) await tx.insertFacts([{ fact: 'Untouched legacy index row', source: 's', visibility: 'world', row_num: 3, source_markdown_slug: 'people/malformed', entity_slug: 'people/malformed' }], { source_id: sourceId });
    if (malformed) {
      await tx.executeRaw("UPDATE facts SET expired_at=now(),valid_until=now() WHERE source_id=$1 AND source_markdown_slug='people/db-bounded' AND row_num=1", [sourceId]);
      await tx.executeRaw("DELETE FROM facts WHERE source_id=$1 AND source_markdown_slug='people/db-bounded' AND row_num=2", [sourceId]); // drift: repaired
    }
  });
}

test('the writer guard refuses the legacy destructive reconcile; the protected adapter repairs drift through the canonical projection', async () => {
  const f = await fixture();
  await seedDriftSource(f.sourceId);
  await expect(runExtractFacts(engine, { sourceId: f.sourceId, slugs: ['people/missing'] })).rejects.toThrow(/writer_coordinator_required/);
  const before = await sourceConfig(f.sourceId); const globalBefore = await engine.getConfig('autopilot.last_global_at');
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  expect(d1(row.result?.phases)).toEqual({ state: 'completed', phases: [
    { phase: 'extract_atoms', state: 'excluded' }, // non-default source: implicit plan is the freshness set
    { phase: 'extract_facts', state: 'ran', disposition: 'complete_with_exceptions' }, // the malformed fence
  ] });
  expect(await factsOf(f.sourceId, 'people/missing')).toEqual([
    { row_num: 1, fact: 'Missing one', source: 's', expired: false }, { row_num: 2, fact: 'Missing two', source: 's', expired: false }]);
  // Stale row is expired and detached (receipt-stable fact id), never deleted.
  expect(await factsOf(f.sourceId, 'people/stale')).toEqual([
    { row_num: 1, fact: 'Current claim', source: 's', expired: false }, { row_num: null, fact: 'Old stale claim', source: 's', expired: true }]);
  // cli:-origin conversation fact preserved untouched; fence row inserted.
  expect(await factsOf(f.sourceId, 'people/cli')).toEqual([
    { row_num: 5, fact: 'Conversation claim', source: 'cli:conversation', expired: false }, { row_num: 1, fact: 'Fence claim', source: 's', expired: false }]);
  // A fence that cannot be projected losslessly preserves its existing index.
  expect(await factsOf(f.sourceId, 'people/malformed')).toEqual([{ row_num: 3, fact: 'Untouched legacy index row', source: 's', expired: false }]);
  expect(d1Artifacts(await artifacts(job.id))).toEqual([`${PHASE_ARTIFACT_PREFIX}extract_facts.outcome.g1.json`]);
  // With D5 composed every cycle phase has a verifier: the fully proven freshness plan stamps the source (never global).
  const stamped = await sourceConfig(f.sourceId); expect(typeof stamped.last_source_cycle_at).toBe('string');
  expect(stamped.last_source_cycle_at).not.toBe(before.last_source_cycle_at); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0);
  // The page is repaired (row 2) without re-opening row 1's index-side bound.
  expect(await factsOf(f.sourceId, 'people/db-bounded')).toEqual([
    { row_num: 1, fact: 'Bounded in the index', source: 's', expired: true }, { row_num: 2, fact: 'Missing beside it', source: 's', expired: false }]);
  const b = await bindingOf(job.id);
  // The only exception is a fence proven still unprojectable at its recorded revision.
  expect(await verifyPhase('extract_facts', b)).toBe(true);
  expect(await verifyPhase('extract_atoms', b)).toBe(true); // excluded by the original plan
  // Repair the malformed fence through publication's projection; the next cycle is complete.
  await seedPage(f.sourceId, 'people/malformed', FENCE('| 3 | Untouched legacy index row | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'), { project: true });
  const snapshot = await factsSnapshot(f.sourceId);
  const secondJob = await f.schedule();
  const second = await runWorker(f.control, secondJob.id);
  // db-bounded keeps its index-only expiry (provenance unknown): an exception, still provable.
  expect(second.result?.phases.phases).toContainEqual({ phase: 'extract_facts', state: 'ran', disposition: 'complete_with_exceptions' });
  // A second cycle finds nothing to repair and writes no fact row; the index-side bound stays.
  expect(await factsSnapshot(f.sourceId)).toEqual(snapshot);
  const b2 = await bindingOf(secondJob.id);
  expect(await verifyPhase('extract_facts', b2)).toBe(true);
  // A forged generation has no recorded outcome: not proven.
  expect(await verifyPhase('extract_facts', { ...b2, generation: String(Number(b2.generation) + 1) })).toBe(false);
}, 120_000);

test('the completion verifier re-proves the index natively and refuses a tampered repaired page', async () => {
  const f = await fixture();
  await seedDriftSource(f.sourceId, false);
  const job = await f.schedule();
  expect(await f.control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect((await f.control.claim('direct-cycle', 60000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
  expect(await f.control.runPhases(job.id, 'direct-cycle')).toMatchObject({ state: 'completed' });
  // Same claim generation: the recorded outcome is replayed, never re-run.
  expect(d1(await f.control.runPhases(job.id, 'direct-cycle'))).toMatchObject({ state: 'completed',
    phases: [{ phase: 'extract_atoms', state: 'excluded' }, { phase: 'extract_facts', state: 'replayed', disposition: 'complete' }] });
  // Drift reintroduced at the SAME page revision contradicts the recorded proof.
  await coordinated(f.sourceId, tx => tx.executeRaw("DELETE FROM facts WHERE source_id=$1 AND source_markdown_slug='people/missing' AND row_num=2", [f.sourceId]));
  await expect(f.control.completeJob(job.id, 'direct-cycle', { status: 'native_phase_completed' })).rejects.toMatchObject({ code: 'phase_integrity' });
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [job.id]))[0].status).toBe('active');
  // A later write at a NEW revision is outside this claim's proof (publication
  // projects atomically itself); only the revision the adapter observed is vouched for.
  await seedPage(f.sourceId, 'people/missing', FENCE('| 1 | Rewritten later | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  expect(await f.control.completeJob(job.id, 'direct-cycle', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
}, 120_000);

test('a checkout-backed source is an explicit unmigrated disposition with no fact or filesystem write', async () => {
  const f = await fixture(checkoutSource);
  await seedPage(f.sourceId, 'people/checkout', FENCE('| 1 | Needs repair | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  // Only extract_facts: a full plan parks at lint on a checkout (D2 skip suite).
  const job = await f.schedule({ source_id: f.sourceId, phases: ['extract_facts'] });
  const row = await runWorker(f.control, job.id);
  expect(row.status).toBe('completed');
  expect(row.result?.phases.phases).toContainEqual({ phase: 'extract_facts', state: 'ran', disposition: 'unmigrated_checkout' });
  expect(await factsOf(f.sourceId, 'people/checkout')).toEqual([]);
  expect(readdirSync(checkoutDir)).toEqual([]);
  expect(await verifyPhase('extract_facts', await bindingOf(job.id))).toBe(false);
}, 120_000);

test('paused autopilot claims nothing and writes nothing; doctor stays fail-loud even with both adapter phases allowed', async () => {
  for (const allow of [[], ['extract_atoms', 'extract_facts']]) {
    const f = await fixture(undefined, pauseOf(allow));
    await seedDriftSource(f.sourceId);
    const before = await factsSnapshot(f.sourceId);
    const job = await f.schedule();
    const row = await runWorker(f.control, job.id, 1500);
    // A whole cycle needs EVERY cycle phase allowed: two adapters are not enough.
    expect(row).toMatchObject({ status: 'waiting', attempts_made: 0, result: null });
    expect(await factsSnapshot(f.sourceId)).toEqual(before);
    expect(await artifacts(job.id)).toEqual([]);
    expect(chatCalls).toBe(0);
    const pausedConfig = { engine: BACKEND, autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases: allow } } } as unknown as GBrainConfig;
    const check = await computeAutopilotPauseCheck(engine, { config: pausedConfig });
    expect(check.status).toBe('warn');
    expect(check.message).toContain(`allow_phases=[${[...allow].sort().join(',')}]`);
    expect(check.details).toMatchObject({ state: 'paused', parked_by_name: { 'autopilot-cycle': 1 } });
    await engine.executeRaw('DELETE FROM minion_jobs');
  }
  const invalid = await computeAutopilotPauseCheck(engine, { config: { engine: BACKEND, autopilot: { pause: { paused: 'yes' } } } as unknown as GBrainConfig });
  expect(invalid.status).toBe('fail');
}, 120_000);

test('the phase pump itself refuses to run any adapter write under a pause snapshot that does not allow it', async () => {
  const f = await fixture();
  await seedDriftSource(f.sourceId, false);
  const before = await factsSnapshot(f.sourceId);
  const job = await f.schedule();
  const running = f.control;
  expect(await running.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect((await running.claim('lease-a', 60000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
  for (const state of [pauseOf([]), pauseOf(['extract_atoms']), pauseOf('invalid')]) {
    const pausedPort = f.port(state);
    expect(await pausedPort.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await pausedPort.runPhases(job.id, 'lease-a')).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(await factsSnapshot(f.sourceId)).toEqual(before); expect(await artifacts(job.id)).toEqual([]);
  // Per-phase re-enable: the plan's only adapter phase allowed -> it runs.
  const allowed = f.port(pauseOf(['lint', 'backlinks', 'sync', 'extract', 'extract_facts', 'recompute_emotional_weight']));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect(d1(await allowed.runPhases(job.id, 'lease-a'))).toMatchObject({ state: 'completed',
    phases: [{ phase: 'extract_atoms', state: 'excluded' }, { phase: 'extract_facts', state: 'ran', disposition: 'complete' }] });
  expect(await factsOf(f.sourceId, 'people/missing')).toHaveLength(2);
}, 120_000);

test('a busy per-source cycle lock parks the original job before any adapter write', async () => {
  const f = await fixture();
  await seedDriftSource(f.sourceId);
  const before = await factsSnapshot(f.sourceId);
  const held = await tryAcquireDbLock(engine, cycleLockIdFor(f.sourceId), 5);
  expect(held).not.toBeNull();
  try {
    const job = await f.schedule();
    expect(await f.control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect((await f.control.claim('locked', 60000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
    expect(d1(await f.control.runPhases(job.id, 'locked'))).toEqual({ state: 'parked', reason: 'cycle_already_running',
      phases: [{ phase: 'extract_atoms', state: 'excluded' }] });
    expect(await factsSnapshot(f.sourceId)).toEqual(before); expect(await artifacts(job.id)).toEqual([]);
  } finally { await held!.release(); }
}, 120_000);

test('extract_atoms: frozen plan, native put_page receipts, checkpoints, exact replay and bounded malformed tombstone', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
  const f = await fixture('default');
  const prose = (marker: string) => `Synthetic meeting notes ${marker}. ` + 'In the synthetic study, weekly check-ins kept the cohort engaged and the team reviewed pricing. '.repeat(8);
  await seedPage('default', 'meetings/two', prose('ATOMS-TWO'), { type: 'meeting' });
  await seedPage('default', 'meetings/none', prose('ATOMS-NONE'), { type: 'meeting' });
  await seedPage('default', 'meetings/bad', prose('ATOMS-BAD'), { type: 'meeting' });
  // Private input never reaches the provider: no private-input permit here.
  await seedPage('default', 'meetings/private', prose('ATOMS-TWO private'), { type: 'meeting', frontmatter: { visibility: 'private' } });
  const job = await f.schedule({});
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  expect(d1(row.result?.phases)?.phases).toEqual([
    { phase: 'extract_facts', state: 'ran', disposition: 'complete' },
    { phase: 'extract_atoms', state: 'ran', disposition: 'backlog' }, // malformed item stays work
  ]);
  expect(chatCalls).toBe(3);
  const receipts = await engine.executeRaw<{ state: string; operation: string; slug: string }>(`SELECT state,operation,slug FROM persistence_requests
    WHERE principal_kind='oauth_client' AND principal_id=$1 ORDER BY slug`, [f.client.clientId]);
  expect(receipts).toHaveLength(2);
  for (const r of receipts) expect(r).toMatchObject({ state: 'committed', operation: 'put_page' });
  const [twoHash] = await engine.executeRaw<{ h: string }>("SELECT substring(content_hash from 1 for 16) AS h FROM pages WHERE source_id='default' AND slug='meetings/two'");
  const atoms = await engine.executeRaw<{ slug: string; type: string; fm: Record<string, unknown> }>(
    "SELECT slug,type,frontmatter AS fm FROM pages WHERE source_id='default' AND type='atom' ORDER BY slug");
  expect(atoms.map(a => a.slug)).toEqual(receipts.map(r => r.slug));
  for (const a of atoms) expect(a.fm).toMatchObject({ source_slug: 'meetings/two', source_hash: twoHash.h, extracted_by: 'extract_atoms-v0.41.2.1' });
  const states = await engine.executeRaw<{ file_path: string; fail_count: number; tombstoned: boolean }>(
    "SELECT file_path,fail_count,tombstoned FROM extract_atoms_transcript_state WHERE source_id='default' ORDER BY file_path");
  expect(states).toEqual([
    { file_path: protectedPageCheckpointKey('meetings/bad'), fail_count: 1, tombstoned: false },
    { file_path: protectedPageCheckpointKey('meetings/none'), fail_count: 0, tombstoned: true },
  ]);
  const [spend] = await engine.executeRaw<{ cents: string | null }>("SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1 AND operation='extract_atoms'", [f.client.clientId]);
  expect(Number(spend.cents)).toBeGreaterThan(0);
  // Source pages are never edited by the adapter (no frontmatter stamps).
  const sources = await engine.executeRaw<{ fm: Record<string, unknown> }>("SELECT frontmatter AS fm FROM pages WHERE source_id='default' AND slug LIKE 'meetings/%'");
  for (const s of sources) { expect(s.fm.atoms_scan_hash).toBeUndefined(); expect(s.fm.atoms_fail_count).toBeUndefined(); }

  const first = await bindingOf(job.id);
  expect(await verifyPhase('extract_atoms', first)).toBe(false); // backlog: the malformed item stays discoverable
  // A frozen publication whose native receipt is not terminal parks completion.
  // (Simulated inside a rolled-back transaction so no consumer ever observes it.)
  const [one] = await engine.executeRaw<{ id: string }>("SELECT id FROM persistence_requests WHERE principal_id=$1 ORDER BY slug LIMIT 1", [f.client.clientId]);
  let parkedError: unknown;
  await engine.transaction(async tx => {
    await tx.executeRaw("UPDATE persistence_requests SET state='queued' WHERE id=$1::uuid", [one.id]);
    parkedError = await verifyProtectedPhase('extract_atoms', tx, first).catch(error => error);
    throw new Error('rollback-simulation');
  }).catch(error => { if ((error as Error).message !== 'rollback-simulation') throw error; });
  expect(parkedError).toBeInstanceOf(WorkerTaskParkedError);
  expect((parkedError as WorkerTaskParkedError).reason).toBe('native_receipts_pending');
  expect((await engine.executeRaw<{ state: string }>('SELECT state FROM persistence_requests WHERE id=$1::uuid', [one.id]))[0].state).toBe('committed');
  // Crash simulation after every item record but before the outcome: the
  // re-run re-submits the identical frozen intents; no provider call, no new receipt.
  await seedPage('default', 'meetings/three', prose('ATOMS-TWO second source'), { type: 'meeting' });
  const replay = await f.schedule({});
  expect(await f.control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect((await f.control.claim('replay', 60000, 'default', ['autopilot-cycle']))?.id).toBe(replay.id);
  chatCalls = 0;
  expect(await f.control.runPhases(replay.id, 'replay')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(2); // meetings/bad (second strike) + meetings/three; two and none are done
  const receiptCount = async () => (await engine.executeRaw('SELECT 1 FROM persistence_requests WHERE principal_id=$1', [f.client.clientId])).length;
  expect(await receiptCount()).toBe(4);
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename LIKE $2', [replay.id, '%.outcome.%']);
  expect(await f.control.runPhases(replay.id, 'replay')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(2); expect(await receiptCount()).toBe(4);
  expect(await f.control.completeJob(replay.id, 'replay', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  // Third strike on identical content tombstones it; then nothing is left.
  chatCalls = 0;
  expect((await runWorker(f.control, (await f.schedule({})).id)).status).toBe('completed');
  expect(chatCalls).toBe(1);
  expect((await engine.executeRaw<{ tombstoned: boolean }>("SELECT tombstoned FROM extract_atoms_transcript_state WHERE file_path=$1", [protectedPageCheckpointKey('meetings/bad')]))[0].tombstoned).toBe(true);
  chatCalls = 0;
  const idleJob = await f.schedule({});
  const idle = await runWorker(f.control, idleJob.id);
  expect(idle.result?.phases.phases).toContainEqual({ phase: 'extract_atoms', state: 'ran', disposition: 'complete' });
  expect(await verifyPhase('extract_atoms', await bindingOf(idleJob.id))).toBe(true);
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0);
  expect((await engine.executeRaw("SELECT 1 FROM pages WHERE source_id='default' AND type='atom' AND frontmatter->>'source_slug'='meetings/private'")).length).toBe(0);
}, 180_000);

test('extract_atoms: pack-gated skip and budget stop make no provider call and publish nothing', async () => {
  const f = await fixture('default');
  await seedPage('default', 'meetings/budget', `Synthetic budget meeting ATOMS-TWO. ${'A long enough synthetic paragraph about pricing reviews. '.repeat(12)}`, { type: 'meeting' });
  const gatedJob = await f.schedule({});
  const gated = await runWorker(f.control, gatedJob.id);
  expect(gated.result?.phases.phases).toContainEqual({ phase: 'extract_atoms', state: 'ran', disposition: 'not_in_active_pack' });
  expect(await verifyPhase('extract_atoms', await bindingOf(gatedJob.id))).toBe(true);
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
  // The genuine skip is re-checked against the CURRENT pack, not trusted from the record.
  expect(await verifyPhase('extract_atoms', await bindingOf(gatedJob.id))).toBe(false);
  // An unreadable pack is never "not declared": strict read, no skip proof.
  process.env.GBRAIN_SCHEMA_PACK = 'no-such-pack-d1';
  expect(await verifyPhase('extract_atoms', await bindingOf(gatedJob.id))).toBe(false);
  // A full default plan also plans synthesize_concepts, whose D2 preflight refuses an unresolved pack before
  // ANY adapter runs (extract_atoms' own pack_unavailable disposition is then never reached).
  const unreadableJob = await f.schedule({});
  const unreadable = await runWorker(f.control, unreadableJob.id);
  expect(unreadable).toMatchObject({ status: 'delayed', attempts_made: 0, result: null });
  expect(unreadable.error_text).toContain('synthesize_concepts_pack_unresolved');
  expect(await artifacts(unreadableJob.id)).toEqual([]);
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  // An unpriced model gets no ambiguity budget: never called.
  await engine.setConfig('models.dream.extract_atoms', 'litellm:d1-unpriced-model');
  const unpriced = await runWorker(f.control, (await f.schedule({})).id);
  expect(unpriced.result?.phases.phases).toContainEqual({ phase: 'extract_atoms', state: 'ran', disposition: 'provider_unpriced' });
  await engine.setConfig('models.dream.extract_atoms', MODEL);
  await engine.setConfig('cycle.extract_atoms.budget_usd', '0.000001');
  const capped = await runWorker(f.control, (await f.schedule({})).id);
  expect(capped.result?.phases.phases).toContainEqual({ phase: 'extract_atoms', state: 'ran', disposition: 'backlog' });
  expect(chatCalls).toBe(0);
  expect((await engine.executeRaw('SELECT 1 FROM persistence_requests WHERE principal_id=$1', [f.client.clientId])).length).toBe(0);
}, 120_000);

test('extract_facts walks a source larger than one claim in bounded windows and never claims completion for it', async () => {
  const f = await fixture();
  await coordinated(f.sourceId, async tx => {
    for (let i = 0; i <= FACTS_PAGE_LIMIT; i++) await tx.putPage(`notes/n-${String(i).padStart(5, '0')}`,
      { type: 'note', title: `n${i}`, compiled_truth: 'No facts fence here.', timeline: '', frontmatter: {} }, { sourceId: f.sourceId });
  });
  const outcomes = [];
  for (let run = 0; run < 4; run++) {
    const job = await f.schedule();
    expect((await runWorker(f.control, job.id, 120_000)).status).toBe('completed');
    const b = await bindingOf(job.id);
    outcomes.push(await readPhaseArtifact<Record<string, any>>(engine, job.id, outcomeFile('extract_facts', b.generation)));
    expect(await verifyPhase('extract_facts', b)).toBe(false);
    // After run 2: corrupt its outcome bytes. That is job 2's integrity problem;
    // run 3 must restart the walk instead of failing forever.
    if (run === 1) await engine.executeRaw("UPDATE minion_attachments SET content=convert_to('{}','UTF8'),size_bytes=2 WHERE job_id=$1", [job.id]);
  }
  const last = `notes/n-${String(FACTS_PAGE_LIMIT - 1).padStart(5, '0')}`;
  expect(outcomes.map(o => [o!.disposition, o!.cursorStart, o!.nextAfter, o!.pages.length])).toEqual([
    ['backlog', '', last, FACTS_PAGE_LIMIT],
    ['backlog', last, null, 1], // resumed after the recorded cursor, reached the end
    ['backlog', '', last, FACTS_PAGE_LIMIT], // corrupt prior ignored (restart); a whole walk never fits one claim here
    ['backlog', last, null, 1],
  ]);
}, 300_000);

test('extract_facts: a source of exactly FACTS_PAGE_LIMIT pages completes in one claim (full final window probe)', async () => {
  const f = await fixture();
  await coordinated(f.sourceId, async tx => {
    for (let i = 0; i < FACTS_PAGE_LIMIT; i++) await tx.putPage(`notes/e-${String(i).padStart(5, '0')}`,
      { type: 'note', title: `e${i}`, compiled_truth: 'No facts fence here.', timeline: '', frontmatter: {} }, { sourceId: f.sourceId });
  });
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id, 120_000);
  expect(row.result?.phases.phases).toContainEqual({ phase: 'extract_facts', state: 'ran', disposition: 'complete' });
  expect(await verifyPhase('extract_facts', await bindingOf(job.id))).toBe(true);
}, 300_000);

// ── Fix round 1 regressions ──────────────────────────────────────────────

const steal = (sourceId: string) => engine.executeRaw('UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=$1', [cycleLockIdFor(sourceId)]);
async function directClaim(f: Awaited<ReturnType<typeof fixture>>, token: string) {
  const job = await f.schedule(f.sourceId === 'default' ? {} : undefined);
  expect(await f.control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect((await f.control.claim(token, 120000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
  return job;
}
const outcomeOf = async (jobId: number, phase: 'extract_facts' | 'extract_atoms') =>
  readPhaseArtifact<Record<string, any>>(engine, jobId, outcomeFile(phase, (await bindingOf(jobId)).generation));
const prose = (marker: string) => `Synthetic meeting notes ${marker}. ` + 'In the synthetic study, weekly check-ins kept the cohort engaged and the team reviewed pricing. '.repeat(8);

test('extract_facts: a cycle-lock takeover mid-walk refuses every later write and parks the job', async () => {
  const f = await fixture();
  for (const slug of ['people/a-drift', 'people/b-drift', 'people/c-drift']) {
    await seedPage(f.sourceId, slug, FENCE(`| 1 | Claim for ${slug} | fact | 1.0 | world | high | 2020-01-01 |  | s |  |`));
  }
  // Takeover lands while repairing people/b-drift (inside its own already-fenced transaction).
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d1_test_steal() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF NEW.source_markdown_slug='people/b-drift' THEN UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id='gbrain-cycle:'||NEW.source_id; END IF;
    RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d1_test_steal AFTER INSERT ON facts FOR EACH ROW EXECUTE FUNCTION d1_test_steal()');
  try {
    const job = await directClaim(f, 'takeover');
    expect(d1(await f.control.runPhases(job.id, 'takeover'))).toEqual({ state: 'parked', reason: 'cycle_lock_lost',
      phases: [{ phase: 'extract_atoms', state: 'excluded' }] });
    expect(await factsOf(f.sourceId, 'people/a-drift')).toHaveLength(1);
    expect(await factsOf(f.sourceId, 'people/b-drift')).toHaveLength(1); // committed under the lock it held
    expect(await factsOf(f.sourceId, 'people/c-drift')).toEqual([]); // refused after the takeover
    expect(d1Artifacts(await artifacts(job.id))).toEqual([]);
  } finally {
    await engine.executeRaw('DROP TRIGGER IF EXISTS d1_test_steal ON facts');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d1_test_steal()');
    await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor(f.sourceId)]);
  }
}, 120_000);

test('extract_facts: revision CAS supersedes a page republished between observation and repair; refusal vs transient contention', async () => {
  const f = await fixture();
  await seedPage(f.sourceId, 'people/cas', FENCE('| 1 | Observed claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  await seedPage(f.sourceId, 'people/defer', FENCE('| 1 | Contended claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  await seedPage(f.sourceId, 'people/ok', FENCE('| 1 | Repairable claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  await seedPage(f.sourceId, 'people/refuse', FENCE('| 1 | Refused claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d1_test_refuse() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF NEW.source_markdown_slug='people/refuse' THEN RAISE EXCEPTION USING ERRCODE='P0001', MESSAGE='synthetic guard refusal'; END IF;
    IF NEW.source_markdown_slug='people/defer' THEN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='synthetic serialization failure'; END IF;
    RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d1_test_refuse BEFORE INSERT ON facts FOR EACH ROW EXECUTE FUNCTION d1_test_refuse()');
  // Republish people/cas right after the adapter's unlocked observation of it.
  const original = engine.readPageSnapshot;
  let bumped = false;
  (engine as any).readPageSnapshot = async function (this: BrainEngine, slug: string, opts?: any) {
    const result = await original.call(this, slug, opts);
    if (!bumped && this === engine && slug === 'people/cas') {
      bumped = true;
      await coordinated(f.sourceId, tx => tx.executeRaw("UPDATE pages SET knowledge_revision=gen_random_uuid() WHERE source_id=$1 AND slug='people/cas'", [f.sourceId]));
    }
    return result;
  };
  try {
    const job = await directClaim(f, 'cas');
    expect(await f.control.runPhases(job.id, 'cas')).toMatchObject({ state: 'completed' });
    const outcome = await outcomeOf(job.id, 'extract_facts');
    expect(outcome!.disposition).toBe('complete_with_exceptions');
    expect(Object.fromEntries(outcome!.pages.map((p: { slug: string; d: string }) => [p.slug, p.d]))).toEqual({
      'people/cas': 'superseded', 'people/defer': 'repair_deferred', 'people/ok': 'repaired', 'people/refuse': 'repair_refused' });
    expect(await factsOf(f.sourceId, 'people/cas')).toEqual([]);
    expect(await factsOf(f.sourceId, 'people/ok')).toHaveLength(1);
    expect(await verifyPhase('extract_facts', await bindingOf(job.id))).toBe(false);
  } finally {
    (engine as any).readPageSnapshot = original;
    await engine.executeRaw('DROP TRIGGER IF EXISTS d1_test_refuse ON facts');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d1_test_refuse()');
  }
  expect(bumped).toBe(true);
}, 120_000);

test('extract_atoms: non-world fence rows and takes never reach the provider or an atom; private/variant pages are not disclosed', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  const fenced = `${prose('ATOMS-TWO fenced-source')}\n\n## Facts\n\n<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
| 1 | WORLD-ROW-OK visible claim | fact | 1.0 | world | high | 2020-01-01 |  | s |  |
| 2 | SECRET-PRIVATE-ROW weekly check-ins kept the cohort engaged | fact | 1.0 | private | high | 2020-01-01 |  | s |  |
<!--- gbrain:facts:end -->

<!--- gbrain:takes:begin -->
| # | claim | kind | who | weight | since | source |
|---|-------|------|-----|--------|-------|--------|
| 1 | SECRET-TAKE-ROW holder opinion | take | alice-example | 0.5 | 2020-01 | s |
<!--- gbrain:takes:end -->
`;
  await seedPage('default', 'meetings/fenced', fenced, { type: 'meeting' });
  await seedPage('default', 'meetings/spaced-private', prose('ATOMS-TWO SECRET-SPACED-PRIVATE'), { type: 'meeting', frontmatter: { visibility: ' Private ' } });
  await seedPage('default', 'meetings/two-fences', `${prose('ATOMS-TWO SECRET-DOUBLE-FENCE')}\n<!--- gbrain:facts:begin -->\n<!--- gbrain:facts:end -->\n<!--- gbrain:facts:begin -->\n<!--- gbrain:facts:end -->\n`, { type: 'meeting' });
  const job = await f.schedule({});
  expect((await runWorker(f.control, job.id)).status).toBe('completed');
  // Page-level privacy is normalized (lower/trim) already at discovery: never even planned.
  const planned = (await readPhaseArtifact<{ items: Array<{ slug: string }> }>(engine, job.id, `${PHASE_ARTIFACT_PREFIX}extract_atoms.plan.json`))!.items.map(i => i.slug);
  expect(planned).toContain('meetings/fenced'); expect(planned).not.toContain('meetings/spaced-private');
  const seen = chatInputs.join('\n');
  expect(seen).toContain('WORLD-ROW-OK'); // row-level strip, not a whole-page skip
  for (const secret of ['SECRET-PRIVATE-ROW', 'SECRET-TAKE-ROW', 'SECRET-SPACED-PRIVATE', 'SECRET-DOUBLE-FENCE']) expect(seen).not.toContain(secret);
  const atoms = await engine.executeRaw<{ compiled_truth: string; fm: Record<string, unknown> }>(
    "SELECT compiled_truth,frontmatter AS fm FROM pages WHERE source_id='default' AND type='atom'");
  expect(atoms.some(a => a.fm.source_slug === 'meetings/fenced')).toBe(true);
  for (const a of atoms) expect(JSON.stringify(a)).not.toMatch(/SECRET-/);
  // The variant-fence page is withheld and checkpointed (not re-attempted until edited).
  expect((await engine.executeRaw<{ tombstoned: boolean }>('SELECT tombstoned FROM extract_atoms_transcript_state WHERE file_path=$1',
    [protectedPageCheckpointKey('meetings/two-fences')]))[0]?.tombstoned).toBe(true);
}, 180_000);

test('extract_atoms: source made private after disclosure, or republished before publication, is never published', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  await seedPage('default', 'meetings/flip-next', prose('ATOMS-TWO flip-next-source'), { type: 'meeting' });
  await seedPage('default', 'meetings/flip', prose('ATOMS-TWO flip-source'), { type: 'meeting' }); // newest: processed first
  onChat = async content => {
    if (!content.includes('flip-source')) return;
    // Visibility flips while the provider call is in flight (frontmatter only), for this
    // page AND for an already-planned page not yet disclosed (gate must re-check it).
    await coordinated('default', tx => tx.executeRaw(`UPDATE pages SET frontmatter=frontmatter||'{"visibility":"private"}'::jsonb
      WHERE source_id='default' AND slug IN ('meetings/flip','meetings/flip-next')`));
  };
  const job = await directClaim(f, 'flip');
  expect(await f.control.runPhases(job.id, 'flip')).toMatchObject({ state: 'completed' });
  onChat = null;
  const receipts = async () => (await engine.executeRaw('SELECT 1 FROM persistence_requests WHERE principal_id=$1', [f.client.clientId])).length;
  expect(await receipts()).toBe(0);
  expect((await outcomeOf(job.id, 'extract_atoms'))!.withheldPublications).toBeGreaterThan(0);
  expect(chatInputs.some(c => c.includes('flip-next-source'))).toBe(false); // re-checked at the disclosure gate
  // Crash before the outcome, source public again but at a NEW revision: the
  // recorded item is re-validated on resume and still not published.
  await coordinated('default', tx => tx.executeRaw(`UPDATE pages SET frontmatter=frontmatter-'visibility',knowledge_revision=gen_random_uuid()
    WHERE source_id='default' AND slug='meetings/flip'`));
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename LIKE $2', [job.id, '%.outcome.%']);
  const before = chatCalls;
  expect(await f.control.runPhases(job.id, 'flip')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(before); expect(await receipts()).toBe(0);
}, 180_000);

test('extract_atoms: an interrupted provider attempt (lock lost before its record) is never repeated; its estimate is charged', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  await seedPage('default', 'meetings/crash', prose('ATOMS-TWO crash-source'), { type: 'meeting' });
  onChat = async content => { if (content.includes('crash-source')) await steal('default'); };
  const job = await directClaim(f, 'crash');
  expect(await f.control.runPhases(job.id, 'crash')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  onChat = null;
  const files = await artifacts(job.id);
  const crashOrdinal = (await readPhaseArtifact<{ items: Array<{ ordinal: number; slug: string }> }>(engine, job.id,
    `${PHASE_ARTIFACT_PREFIX}extract_atoms.plan.json`))!.items.find(i => i.slug === 'meetings/crash')!.ordinal;
  expect(files).toContain(`${PHASE_ARTIFACT_PREFIX}extract_atoms.attempt-${crashOrdinal}.json`);
  expect(files).not.toContain(`${PHASE_ARTIFACT_PREFIX}extract_atoms.item-${crashOrdinal}.json`); // refused after takeover
  expect(chatInputs.filter(c => c.includes('crash-source'))).toHaveLength(1);
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]); // the taker is gone
  expect(await f.control.runPhases(job.id, 'crash')).toMatchObject({ state: 'completed' });
  expect(chatInputs.filter(c => c.includes('crash-source'))).toHaveLength(1); // ambiguous: never re-asked
  const record = await readPhaseArtifact<Record<string, any>>(engine, job.id, `${PHASE_ARTIFACT_PREFIX}extract_atoms.item-${crashOrdinal}.json`);
  // Ambiguous attempts are NOT deterministic failures: no content strike; a separate cross-job counter instead.
  expect(record).toMatchObject({ state: 'ambiguous_attempt', failCount: 0, pages: [] });
  expect(record!.spendUsd).toBeGreaterThan(0);
  const [spend] = await engine.executeRaw<{ cents: string | null }>("SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1 AND operation='extract_atoms'", [f.client.clientId]);
  expect(Number(spend.cents)).toBeGreaterThan(0);
  expect(await engine.executeRaw('SELECT 1 FROM extract_atoms_transcript_state WHERE file_path=$1', [protectedPageCheckpointKey('meetings/crash')])).toHaveLength(0);
  expect((await engine.executeRaw<{ fail_count: number }>('SELECT fail_count FROM extract_atoms_transcript_state WHERE file_path=$1',
    ['gbrain-protected-attempt:meetings/crash']))[0].fail_count).toBe(1);
}, 180_000);

// ── Fix round 2 regressions ──────────────────────────────────────────────

const markDead = (jobId: number) => engine.executeRaw("UPDATE minion_jobs SET status='dead',lock_token=NULL WHERE id=$1", [jobId]);

test('extract_atoms: crossing fences, unreadable private rows and variant visibility cells withhold the page; nothing reaches the provider', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  const header = '| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |\n|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|';
  const shapes: Record<string, string> = {
    crossing: `<!--- gbrain:takes:begin -->\n<!--- gbrain:facts:begin -->\n<!--- gbrain:takes:end -->\n${header}\n| 2 | SECRET-CROSSING private | fact | 1.0 | private | high | 2020-01-01 |  | s |  |\n<!--- gbrain:facts:end -->`,
    unreadable: `<!--- gbrain:facts:begin -->\n${header}\n| 2 | SECRET-UNREADABLE row | fact | not-a-number | private | high | 2020-01-01 |  | s |  |\n<!--- gbrain:facts:end -->`,
    variant: `<!--- gbrain:facts:begin -->\n${header}\n| 2 | SECRET-VARIANT row | fact | 1.0 | privte | high | 2020-01-01 |  | s |  |\n<!--- gbrain:facts:end -->`,
    short: `<!--- gbrain:facts:begin -->\n${header}\n| 2 | SECRET-SHORT row | fact | 1.0 | private |\n<!--- gbrain:facts:end -->`,
    comment: `<!--- gbrain:facts:begin -->\n${header}\n<!-- SECRET-COMMENT note -->\n<!--- gbrain:facts:end -->`,
  };
  for (const [name, fence] of Object.entries(shapes)) {
    expect(providerSafeText(`Prose ATOMS-TWO.\n\n${fence}\n`)).toBeNull();
    await seedPage('default', `meetings/shape-${name}`, `${prose(`ATOMS-TWO shape-${name}`)}\n\n${fence}\n`, { type: 'meeting' });
  }
  // A well-formed fence keeps world rows (re-rendered canonically); private rows, even spelled ' PRIVATE ', are dropped.
  const ok = providerSafeText(`Prose.\n\n<!--- gbrain:facts:begin -->\n${header}\n| 1 | WORLD-KEPT | fact | 1.0 | world | high | 2020-01-01 |  | s |  |\n| 2 | SECRET-SPELLED | fact | 1.0 |  PRIVATE  | high | 2020-01-01 |  | s |  |\n<!--- gbrain:facts:end -->\n`);
  expect(ok).toContain('WORLD-KEPT'); expect(ok).not.toContain('SECRET');
  const job = await f.schedule({});
  expect((await runWorker(f.control, job.id)).status).toBe('completed');
  const seen = chatInputs.join('\n');
  expect(seen).not.toContain('SECRET-');
  for (const name of Object.keys(shapes)) {
    expect(seen).not.toContain(`shape-${name}`);
    expect((await engine.executeRaw<{ tombstoned: boolean }>('SELECT tombstoned FROM extract_atoms_transcript_state WHERE file_path=$1',
      [protectedPageCheckpointKey(`meetings/shape-${name}`)]))[0]?.tombstoned).toBe(true);
  }
}, 180_000);

test('extract_atoms: interrupted attempts are counted across jobs (dead jobs too) and bound new calls; estimates settle with the marker', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  await seedPage('default', 'meetings/xjob', prose('ATOMS-TWO xjob-source'), { type: 'meeting' });
  onChat = async content => { if (content.includes('xjob-source')) await steal('default'); };
  const spent = async () => Number((await engine.executeRaw<{ cents: string | null }>(
    "SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1 AND operation='extract_atoms'", [f.client.clientId]))[0].cents ?? 0);
  for (let n = 1; n <= 3; n++) {
    const job = await directClaim(f, `xjob-${n}`);
    expect(await f.control.runPhases(job.id, `xjob-${n}`)).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
    await markDead(job.id); // e.g. a wall-clock timeout dead-letters it: no resume ever settles it
    expect(await spent()).toBeGreaterThan(0); // the estimate settled with the marker, before the call
  }
  expect(chatInputs.filter(c => c.includes('xjob-source'))).toHaveLength(3);
  onChat = null;
  const fourth = await directClaim(f, 'xjob-4');
  expect(await f.control.runPhases(fourth.id, 'xjob-4')).toMatchObject({ state: 'completed' });
  expect(chatInputs.filter(c => c.includes('xjob-source'))).toHaveLength(3); // bound reached: no fourth paid call
  const plan = (await readPhaseArtifact<{ items: Array<{ ordinal: number; slug: string }> }>(engine, fourth.id,
    `${PHASE_ARTIFACT_PREFIX}extract_atoms.plan.json`))!;
  const ordinal = plan.items.find(i => i.slug === 'meetings/xjob')!.ordinal;
  expect(await readPhaseArtifact(engine, fourth.id, `${PHASE_ARTIFACT_PREFIX}extract_atoms.item-${ordinal}.json`)).toMatchObject({ state: 'attempt_bound' });
  // Crashes alone never tombstone content.
  expect(await engine.executeRaw('SELECT 1 FROM extract_atoms_transcript_state WHERE file_path=$1 AND tombstoned', [protectedPageCheckpointKey('meetings/xjob')])).toHaveLength(0);
}, 240_000);

test('extract_atoms: the per-job cap counts an earlier claim\'s unrecorded attempt before admitting the next call', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  await seedPage('default', 'meetings/cap-second', prose('ATOMS-TWO cap-second-source'), { type: 'meeting' });
  await seedPage('default', 'meetings/cap-first', prose('ATOMS-TWO cap-first-source'), { type: 'meeting' }); // newest: first
  const estimate = (slug: string, body: string) => costForUsage(MODEL, Buffer.byteLength(EXTRACT_PROMPT)
    + Buffer.byteLength(`Source: ${slug}\n\n---\n\n${providerSafeText(body)!}`), 4096, 'chat')!;
  const first = estimate('meetings/cap-first', prose('ATOMS-TWO cap-first-source'));
  await engine.setConfig('cycle.extract_atoms.budget_usd', String(first * 1.5));
  onChat = async content => { if (content.includes('cap-first-source')) await steal('default'); };
  const job = await directClaim(f, 'cap');
  expect(await f.control.runPhases(job.id, 'cap')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  onChat = null;
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  expect(await f.control.runPhases(job.id, 'cap')).toMatchObject({ state: 'completed' });
  expect(chatInputs.some(c => c.includes('cap-second-source'))).toBe(false); // first's estimate + second's > cap
  const outcome = await outcomeOf(job.id, 'extract_atoms');
  expect(outcome).toMatchObject({ budgetExhausted: true, disposition: 'backlog' });
  expect(outcome!.spendUsd).toBeCloseTo(first, 10); // prior-claim estimate included
}, 180_000);

test('extract_atoms: a source flipped private between two atom publications stops the second', async () => {
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; // declares extract_atoms only (D2: synthesize_concepts would park)
  const f = await fixture('default');
  await seedPage('default', 'meetings/pubflip', prose('ATOMS-TWO pubflip-source'), { type: 'meeting' });
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d1_test_pubflip() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF NEW.type='atom' AND NEW.frontmatter->>'source_slug'='meetings/pubflip' THEN
      UPDATE pages SET frontmatter=frontmatter||'{"visibility":"private"}'::jsonb WHERE source_id=NEW.source_id AND slug='meetings/pubflip';
    END IF; RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d1_test_pubflip AFTER INSERT ON pages FOR EACH ROW EXECUTE FUNCTION d1_test_pubflip()');
  try {
    const job = await directClaim(f, 'pubflip');
    expect(await f.control.runPhases(job.id, 'pubflip')).toMatchObject({ state: 'completed' });
    const published = await engine.executeRaw("SELECT 1 FROM pages WHERE source_id='default' AND type='atom' AND frontmatter->>'source_slug'='meetings/pubflip'");
    expect(published).toHaveLength(1);
    expect((await outcomeOf(job.id, 'extract_atoms'))!.withheldPublications).toBe(1);
  } finally {
    await engine.executeRaw('DROP TRIGGER IF EXISTS d1_test_pubflip ON pages');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d1_test_pubflip()');
  }
}, 180_000);

test('extract_facts: index bounds — never moved later, index-only bounds always kept (owner decision), index-only expiry reported as an exception', async () => {
  const f = await fixture();
  await seedPage(f.sourceId, 'people/bounds', FENCE(`| 1 | Fence ends early | fact | 1.0 | world | high | 2020-01-01 | 2025-01-01 | s |  |
| 2 | Fence ends late | fact | 1.0 | world | high | 2020-01-01 | 2030-01-01 | s |  |
| 3 | Index-only expiry | fact | 1.0 | world | high | 2020-01-01 |  | s |  |
| 4 | Consolidated earlier claim | fact | 1.0 | world | high | 2018-01-01 |  | s |  |
| 5 | Future index bound | fact | 1.0 | world | high | 2020-01-01 |  | s |  |`), { project: true });
  await coordinated(f.sourceId, async tx => {
    await tx.executeRaw("UPDATE facts SET valid_until='2030-01-01' WHERE source_id=$1 AND source_markdown_slug='people/bounds' AND row_num=1", [f.sourceId]);
    await tx.executeRaw("UPDATE facts SET valid_until='2025-06-01' WHERE source_id=$1 AND source_markdown_slug='people/bounds' AND row_num=2", [f.sourceId]);
    await tx.executeRaw("UPDATE facts SET expired_at='2001-01-01' WHERE source_id=$1 AND source_markdown_slug='people/bounds' AND row_num=3", [f.sourceId]);
    // consolidate.ts: valid_until = the next fact's historical valid_from (a past business date).
    await tx.executeRaw("UPDATE facts SET valid_until='2019-01-01' WHERE source_id=$1 AND source_markdown_slug='people/bounds' AND row_num=4", [f.sourceId]);
    // A future-dated bound with no fence counterpart: kept, no automatic clearing.
    await tx.executeRaw("UPDATE facts SET valid_until='2030-06-01' WHERE source_id=$1 AND source_markdown_slug='people/bounds' AND row_num=5", [f.sourceId]);
  });
  // A timestamp-only page bump (no re-projection) must change nothing.
  await coordinated(f.sourceId, tx => tx.executeRaw("UPDATE pages SET updated_at=now()+interval '1 day' WHERE source_id=$1 AND slug='people/bounds'", [f.sourceId]));
  const job = await directClaim(f, 'bounds');
  expect(await f.control.runPhases(job.id, 'bounds')).toMatchObject({ state: 'completed' });
  const rows = await engine.executeRaw<{ row_num: number; until: string | null; expired: boolean }>(`SELECT row_num,to_char(valid_until,'YYYY-MM-DD') AS until,
    expired_at IS NOT NULL AS expired FROM facts WHERE source_id=$1 AND source_markdown_slug='people/bounds' ORDER BY row_num`, [f.sourceId]);
  expect(rows).toEqual([
    { row_num: 1, until: '2025-01-01', expired: false }, // index 2030 later than fence 2025: moved earlier
    { row_num: 2, until: '2025-06-01', expired: false }, // index earlier than fence 2030: kept (never later)
    { row_num: 3, until: null, expired: true },          // index-only expiry: kept, never cleared
    { row_num: 4, until: '2019-01-01', expired: false }, // consolidated past-dated bound preserved
    { row_num: 5, until: '2030-06-01', expired: false }, // future-dated index-only bound preserved
  ]);
  const outcome = await outcomeOf(job.id, 'extract_facts');
  expect(outcome).toMatchObject({ disposition: 'complete_with_exceptions' });
  expect(outcome!.pages).toEqual([expect.objectContaining({ slug: 'people/bounds', d: 'non_authoritative' })]);
  expect(await verifyPhase('extract_facts', await bindingOf(job.id))).toBe(true); // still provably index-only-expired
}, 120_000);

test('extract_facts: a non_authoritative page verifies only while it is still provably unprojectable at its revision', async () => {
  const f = await fixture();
  await seedPage(f.sourceId, 'people/blocked', FENCE('| 1 | Fence claim at row one | fact | 1.0 | world | high | 2020-01-01 |  | s |  |'));
  await coordinated(f.sourceId, tx => tx.insertFacts([{ fact: 'Conversation row holding position one', source: 'cli:conversation',
    visibility: 'private', row_num: 1, source_markdown_slug: 'people/blocked', entity_slug: 'people/blocked' }], { source_id: f.sourceId }));
  const job = await directClaim(f, 'blocked');
  expect(await f.control.runPhases(job.id, 'blocked')).toMatchObject({ state: 'completed' });
  const outcome = await outcomeOf(job.id, 'extract_facts');
  expect(outcome).toMatchObject({ disposition: 'complete_with_exceptions' });
  expect(outcome!.pages).toEqual([expect.objectContaining({ slug: 'people/blocked', d: 'non_authoritative' })]);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('extract_facts', b)).toBe(true);
  // The blocking row goes away at the SAME revision: the page is now projectable, so the record no longer proves it.
  await coordinated(f.sourceId, tx => tx.executeRaw("DELETE FROM facts WHERE source_id=$1 AND source_markdown_slug='people/blocked'", [f.sourceId]));
  expect(await verifyPhase('extract_facts', b)).toBe(false);
}, 120_000);

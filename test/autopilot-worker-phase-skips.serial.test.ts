/**
 * Track D2: protected genuine-skip phase adapters (lint, backlinks, sync,
 * synthesize, extract, patterns, synthesize_concepts, drift, enrich_thin,
 * skillopt) behind the B3 pause switch.
 *
 * Same harness as the D1 suite: actual MinionWorker loop over the finite
 * protected port, the REAL jobs.ts handlers, genuine OAuth clients/permits, the
 * deployment writer guard ENABLED, the real phase pump and completion verifier.
 * No skip is asserted without asserting the measured condition it recorded.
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
import { bindWorkerExtractionPump, bindWorkerPhasePump, type WorkerExecutionBinding } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion } from '../src/core/autopilot-service/worker-completion.ts';
import { createWorkerCompletionVerifier, createWorkerExtractionPump, protectedPhaseVerifierCoverage } from '../src/core/autopilot-service/worker-runtime-binding.ts';
import { createWorkerPhasePump, verifyProtectedPhase } from '../src/core/autopilot-service/worker-phase-pump.ts';
import { bindProtectedRetentionPolicySource } from '../src/core/autopilot-service/worker-phase-purge.ts';
import { PHASE_ARTIFACT_PREFIX, PROTECTED_PHASES, outcomeFile, readPhaseArtifact, type ProtectedPhase } from '../src/core/autopilot-service/worker-phase-contract.ts';
import { bindProtectedPackSource, ownerPackSource, SKIP_PHASES, skipRefusal, type SkipMeasurement, type SkipOutcome,
  type SkipPhase } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { PARK_BASE_MS, PARK_REPEAT } from '../src/core/autopilot-service/worker-task-parked.ts';
import { digest, sha256, stableJson } from '../src/core/persistence/digest.ts';
import { ALL_PHASES, MAINTENANCE_PHASES, packDeclaresPhase, PHASE_SCOPE, SOURCE_FRESHNESS_PHASES } from '../src/core/cycle.ts';
import { legacyCycleBrainDir, legacyCycleCheckoutInputs, measureCyclePack, PHASE_ENABLE_GATES,
  type PackMeasurement } from '../src/core/cycle/phase-gates.ts';
import { runPhaseDrift } from '../src/core/cycle/drift.ts';
import { runPhaseEnrichThin } from '../src/core/cycle/enrich-thin.ts';
import { runPhaseSkillopt } from '../src/core/skillopt/cycle-phase.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { computeAutopilotPauseCheck } from '../src/commands/doctor/checks/autopilot-pause.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { ATOMS_ONLY_PACK, installSyntheticPacks, rewriteSyntheticPack } from './helpers/synthetic-schema-pack.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const SINCE = '2026-10-28T00:00:00.000Z';
const CONCEPTS_PACK = 'synthetic-atoms-and-concepts';
const NO_LENS_PACK = 'synthetic-no-lens-phases';
const EDITABLE_PACK = 'synthetic-editable';
const CHECKOUT = ['lint', 'backlinks', 'sync', 'synthesize', 'extract', 'patterns'] as const;
const FLAGS = { enrich_thin: 'cycle.enrich_thin.enabled', skillopt: 'cycle.skillopt.enabled', drift: 'dream.drift.enabled' } as const;
const pauseOf = (allow_phases: string[]) => resolveAutopilotPause({ engine: BACKEND,
  autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string;
const bearers = new Map<string, string>();
const config = { engine: BACKEND } as unknown as GBrainConfig;
let chatCalls = 0; let embedCalls = 0;
let checkoutDir: string; let checkoutSource: string; let restorePacks: () => void;
/** Test seam over the owner pack source: null = resolve fresh per call (packs switch by env here). */
let packHook: (() => Promise<PackMeasurement>) | null = null;
/** When set, the REAL production owner source (resolved once, frozen) is the bound baseline. */
let ownerBaseline: (() => Promise<PackMeasurement>) | null = null;
let chatReply: (() => string) | null = null;
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK,
  GBRAIN_SKILLS_DIR: process.env.GBRAIN_SKILLS_DIR };
const pool = Array.from({ length: 6 }, () => `skip-${randomUUID().replaceAll('-', '').slice(0, 16)}`);

/** Sources are topology: change them with the writer guard off, as the fixtures create them. */
async function topology(sql: string, params: unknown[]) {
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  try { await engine.executeRaw(sql, params); } finally { await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1'); }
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
  __setChatTransportForTests(async () => {
    chatCalls++;
    if (!chatReply) throw new Error('no provider call is expected in skip adapters');
    const text = chatReply();
    return { text, blocks: [{ type: 'text', text }], stopReason: 'end', model: 'anthropic:claude-haiku-4-5', providerId: 'anthropic',
      usage: { input_tokens: 100, output_tokens: 50, cache_read_tokens: 0, cache_creation_tokens: 0 } } as never;
  });
  __setEmbedTransportForTests(async () => { embedCalls++; throw new Error('no embedding call is expected in skip adapters'); });
  restorePacks = installSyntheticPacks({ [CONCEPTS_PACK]: ['extract_atoms', 'synthesize_concepts'], [NO_LENS_PACK]: [], [EDITABLE_PACK]: ['extract_atoms'] });
  checkoutDir = mkdtempSync(join(tmpdir(), 'gbrain-d2-checkout-'));
  checkoutSource = `skip-co-${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  for (const id of pool) await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [id]);
  await engine.executeRaw('INSERT INTO sources(id,name,local_path) VALUES($1,$1,$2)', [checkoutSource, checkoutDir]);
  await engine.executeRaw("UPDATE sources SET local_path=NULL WHERE id='default'");
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  bindWorkerExtractionPump(engine, createWorkerExtractionPump(engine, {} as never, {} as never));
  bindWorkerPhasePump(engine, createWorkerPhasePump(engine, { config, credential: {
    async prepare() {}, current: clientId => { const b = bearers.get(clientId); if (!b) throw new Error('unknown client'); return b; } } }));
  bindProtectedPackSource(engine, () => packHook ? packHook() : ownerBaseline ? ownerBaseline() : measureCyclePack());
  bindWorkerTaskCompletion(engine, createWorkerCompletionVerifier(engine, brainId));
  // D6: the default source's plan also runs purge; a trusted operator hold policy (nothing is ever deleted).
  bindProtectedRetentionPolicySource(engine, () => ({ policy: { version: 1, state: 'hold' } }));
}, 120_000);
afterAll(async () => {
  for (const [key, value] of Object.entries(priorEnv)) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  __setChatTransportForTests(null); __setEmbedTransportForTests(null); restorePacks();
  await disposePersistenceConsumer(engine);
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  await engine.executeRaw("DELETE FROM config WHERE key='cycle.propose_takes.enabled'"); // D4 switch set by beforeEach
  const clients = [...bearers.keys()];
  await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=ANY($1::text[])', [clients]);
  await engine.executeRaw('DELETE FROM oauth_clients WHERE client_id=ANY($1::text[])', [clients]);
  await engine.disconnect();
  rmSync(checkoutDir, { recursive: true, force: true });
}, 60_000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw('DELETE FROM config WHERE key=ANY($1::text[])', [[...Object.values(FLAGS), 'sync.repo_path']]);
  chatCalls = 0; embedCalls = 0; process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; packHook = null; ownerBaseline = null; chatReply = null;
  // D4: the default source's plan also runs propose_takes; keep this suite's provider-call counts about extract_atoms.
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
});

let poolNext = 0;
async function fixture(sourceId = pool[poolNext++], pause?: AutopilotPauseState) {
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-skip-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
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
  const claim = async (input?: Record<string, unknown>, control: WorkerControlPort = port(pause)) => {
    const job = await schedule(input);
    expect(await control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect((await control.claim(`lease-${job.id}`, 60000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
    return { job, token: `lease-${job.id}`, control };
  };
  return { sourceId, incarnation, client, control: port(pause), port, schedule, claim };
}

async function runWorker(control: WorkerControlPort, jobId: number, maxMs = 30_000) {
  const daemon = new MinionWorker(deploymentRuntime(engine), { workerControl: control, queue: 'default', concurrency: 1,
    pollInterval: 10, healthCheckInterval: 0, stalledInterval: 100000 });
  await registerBuiltinHandlers(daemon, deploymentRuntime(engine), { quiet: true });
  let settled = false; let daemonError: unknown;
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

async function bindingOf(jobId: number): Promise<WorkerExecutionBinding> {
  const [row] = await engine.executeRaw<{ id: number; name: string; queue: string; claim_generation: string | number; a: Record<string, any> }>(
    'SELECT id,name,queue,claim_generation,submission_authority AS a FROM minion_jobs WHERE id=$1', [jobId]);
  const a = row.a;
  return { jobId: Number(row.id), requestId: a.requestId, task: row.name, queue: row.queue, clientId: a.clientId, sourceId: a.sourceId,
    sourceIncarnation: a.sourceIncarnation, inputDigest: a.inputDigest, policyDigest: digest(a.policy), generation: String(row.claim_generation), deadlineAtMs: null };
}
const verify = (phase: ProtectedPhase, b: WorkerExecutionBinding, owner: BrainEngine | null = engine) =>
  engine.transaction(tx => verifyProtectedPhase(phase, tx, b, owner ?? undefined));
const artifacts = async (jobId: number) => (await engine.executeRaw<{ filename: string }>(
  'SELECT filename FROM minion_attachments WHERE job_id=$1 ORDER BY filename', [jobId])).map(r => r.filename);
const outcomeOf = (jobId: number, phase: SkipPhase, generation: string) => readPhaseArtifact<SkipOutcome>(engine, jobId, outcomeFile(phase, generation));
const sourceConfig = async (sourceId: string) => (await engine.executeRaw<{ config: Record<string, unknown> }>('SELECT config FROM sources WHERE id=$1', [sourceId]))[0].config;
/** Rewrite a recorded outcome consistently (size + sha) so only its CONTENT is wrong. */
async function rewriteOutcome(jobId: number, phase: SkipPhase, generation: string, edit: (o: SkipOutcome) => SkipOutcome) {
  const current = (await outcomeOf(jobId, phase, generation))!;
  const bytes = Buffer.from(stableJson(edit(structuredClone(current))));
  await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4,sha256=$5 WHERE job_id=$1 AND filename=$2',
    [jobId, outcomeFile(phase, generation), bytes, bytes.length, sha256(bytes)]);
  return async () => {
    const original = Buffer.from(stableJson(current));
    await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4,sha256=$5 WHERE job_id=$1 AND filename=$2',
      [jobId, outcomeFile(phase, generation), original, original.length, sha256(original)]);
  };
}

test('registry: skip adapters are ten census phases in original cycle order; legacy gates share the same predicates', async () => {
  expect(ALL_PHASES.filter(p => (PROTECTED_PHASES as readonly string[]).includes(p))).toEqual([...PROTECTED_PHASES]);
  expect(SKIP_PHASES).toEqual(['lint', 'backlinks', 'sync', 'synthesize', 'extract', 'patterns', 'synthesize_concepts', 'drift', 'enrich_thin', 'skillopt']);
  expect(Object.fromEntries(Object.entries(PHASE_ENABLE_GATES).map(([p, g]) => [p, g.key]))).toEqual(FLAGS);
  for (const off of [null, 'false', ' OFF ', '0', 'no', '']) expect(PHASE_ENABLE_GATES.enrich_thin.enabled(off)).toBe(false);
  for (const on of ['true', 'yes', '1']) expect(PHASE_ENABLE_GATES.enrich_thin.enabled(on)).toBe(true);
  for (const p of ['skillopt', 'drift'] as const) {
    expect(PHASE_ENABLE_GATES[p].enabled('true')).toBe(true);
    for (const off of [null, 'TRUE', 'yes', '1']) expect(PHASE_ENABLE_GATES[p].enabled(off)).toBe(false);
  }
  // Pack resolution: one resolver. The legacy gate maps an unresolvable pack to "not declared"; the strict read throws.
  process.env.GBRAIN_SCHEMA_PACK = 'synthetic-missing-pack';
  await expect(measureCyclePack()).rejects.toThrow();
  expect(await packDeclaresPhase(engine, 'synthesize_concepts')).toBe(false);
  for (const [pack, declares] of [[CONCEPTS_PACK, true], [ATOMS_ONLY_PACK, false]] as const) {
    process.env.GBRAIN_SCHEMA_PACK = pack;
    expect(await packDeclaresPhase(engine, 'synthesize_concepts')).toBe(declares);
    const m = await measureCyclePack();
    expect(m.declared.includes('synthesize_concepts')).toBe(declares);
    expect(m.identity).toStartWith(`${pack}@`); expect(m.manifestSha8).toMatch(/^[0-9a-f]{8}$/);
  }
  // DB-plane `schema_pack` is not a tier of the cycle gate: both ignore it, so they agree.
  delete process.env.GBRAIN_SCHEMA_PACK;
  const fileOnly = await measureCyclePack();
  await engine.setConfig('schema_pack', CONCEPTS_PACK);
  try {
    expect(await packDeclaresPhase(engine, 'synthesize_concepts')).toBe(false);
    expect(await measureCyclePack()).toEqual(fileOnly);
    expect(fileOnly.declared).not.toContain('synthesize_concepts');
  } finally { await engine.executeRaw("DELETE FROM config WHERE key='schema_pack'"); }
  // The owner source resolves once and is then frozen (no manifest re-read per adapter/verify).
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
  const owner = ownerPackSource(); const first = await owner();
  process.env.GBRAIN_SCHEMA_PACK = CONCEPTS_PACK;
  expect(await owner()).toBe(first);
  expect(first.declared).toEqual(['extract_atoms']);
});

test('the checkout inputs are the legacy handler\'s own: null/empty source_id and repoPath, sync.repo_path only when consulted', async () => {
  const reads: string[] = [];
  const config = { async getConfig(key: string) { reads.push(key); return key === 'sync.repo_path' ? '/configured' : null; } };
  expect(await legacyCycleCheckoutInputs({}, config)).toEqual({ sourceBound: false, inputRepoPath: null, configRepoPath: '/configured' });
  expect(await legacyCycleCheckoutInputs({ source_id: null, repoPath: null }, config))
    .toEqual({ sourceBound: false, inputRepoPath: null, configRepoPath: '/configured' }); // null source_id is unbound in the handler
  expect(await legacyCycleCheckoutInputs({ source_id: '', repoPath: '' }, config))
    .toEqual({ sourceBound: true, inputRepoPath: '', configRepoPath: null }); // '' is "set" (the handler then dead-letters it)
  expect(await legacyCycleCheckoutInputs({ repo_path: '/x', brainDir: '/y' }, config))
    .toEqual({ sourceBound: false, inputRepoPath: null, configRepoPath: '/configured' }); // other spellings are not read
  expect(reads).toEqual(['sync.repo_path', 'sync.repo_path', 'sync.repo_path']);
  expect(legacyCycleBrainDir({ sourceBound: false, inputRepoPath: '', configRepoPath: null }, null)).toBe('');
  expect(legacyCycleBrainDir({ sourceBound: true, inputRepoPath: '/in', configRepoPath: null }, '')).toBeNull();
  expect(legacyCycleBrainDir({ sourceBound: true, inputRepoPath: null, configRepoPath: '/c' }, '/src')).toBe('/src');
  // jobs.ts's autopilot-cycle handler calls these same two helpers (behaviour: test/jobs-autopilot-cycle-braindir.serial.test.ts).
});

test('refusal predicate: every gate refuses a flipped or malformed measurement (no skip without its condition)', () => {
  const checkout = { gate: 'checkout', sourceBound: true, sourceLocalPath: null, inputRepoPath: null, configRepoPath: '/ignored/for/bound' } as SkipMeasurement;
  expect(skipRefusal('lint', { ...checkout, inputRepoPath: '/in' } as SkipMeasurement)).toBe('lint_measurement_invalid'); // config is not read when input has one
  expect(skipRefusal('lint', checkout)).toBeNull(); // source-bound input: legacy ignores sync.repo_path
  expect(skipRefusal('lint', { ...checkout, sourceLocalPath: '/x' } as SkipMeasurement)).toBe('lint_checkout_present');
  const unbound = { gate: 'checkout', sourceBound: false, sourceLocalPath: null, inputRepoPath: null, configRepoPath: null } as SkipMeasurement;
  expect(skipRefusal('sync', unbound)).toBeNull();
  expect(skipRefusal('sync', { ...unbound, configRepoPath: '/repo' } as SkipMeasurement)).toBe('sync_checkout_present');
  expect(skipRefusal('sync', { ...unbound, inputRepoPath: '' } as SkipMeasurement)).toBe('sync_checkout_present');
  expect(skipRefusal('sync', { ...unbound, sourceLocalPath: '/x' } as SkipMeasurement)).toBe('sync_checkout_present');
  expect(skipRefusal('sync', { ...unbound, extra: 1 } as unknown as SkipMeasurement)).toBe('sync_measurement_invalid');
  expect(skipRefusal('sync', { gate: 'flag', key: FLAGS.drift, value: null })).toBe('sync_measurement_invalid');
  expect(skipRefusal('patterns', null)).toBe('patterns_measurement_invalid');
  const m = { identity: 'p@1+x', manifestSha8: '0badc0de', aliasClosureHash: 'h', declared: ['extract_atoms'] };
  expect(skipRefusal('synthesize_concepts', { gate: 'pack', pack: m })).toBeNull();
  expect(skipRefusal('synthesize_concepts', { gate: 'pack', pack: { ...m, declared: ['synthesize_concepts'] } })).toBe('synthesize_concepts_declared_by_pack');
  expect(skipRefusal('synthesize_concepts', { gate: 'pack', pack: null })).toBe('synthesize_concepts_pack_unresolved');
  expect(skipRefusal('synthesize_concepts', { gate: 'pack', pack: { ...m, extra: 1 } } as unknown as SkipMeasurement)).toBe('synthesize_concepts_measurement_invalid');
  expect(skipRefusal('synthesize_concepts', { gate: 'pack', pack: { ...m, declared: [1] } } as unknown as SkipMeasurement)).toBe('synthesize_concepts_measurement_invalid');
  for (const [phase, key] of Object.entries(FLAGS) as [SkipPhase, string][]) {
    expect(skipRefusal(phase, { gate: 'flag', key, value: null })).toBeNull();
    expect(skipRefusal(phase, { gate: 'flag', key, value: 'true' })).toBe(`${phase}_enabled`);
    expect(skipRefusal(phase, { gate: 'flag', key: 'some.other.key', value: null })).toBe(`${phase}_measurement_invalid`);
  }
});

test('checkoutless source, freshness plan: four no_brain_dir skips recorded with their measurement; no filesystem, provider or freshness', async () => {
  const f = await fixture();
  const before = await sourceConfig(f.sourceId); const globalBefore = await engine.getConfig('autopilot.last_global_at');
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(row.status).toBe('completed');
  const reports = row.result?.phases.phases as { phase: string; state: string; disposition?: string }[];
  for (const phase of ['lint', 'backlinks', 'sync', 'extract']) expect(reports).toContainEqual({ phase, state: 'ran', disposition: 'no_brain_dir' });
  for (const phase of ['synthesize', 'patterns', 'synthesize_concepts', 'drift', 'enrich_thin', 'skillopt', 'extract_atoms']) {
    expect(reports).toContainEqual({ phase, state: 'excluded' }); // not in the implicit non-default plan
  }
  const b = await bindingOf(job.id);
  for (const phase of ['lint', 'backlinks', 'sync', 'extract'] as const) {
    const outcome = await outcomeOf(job.id, phase, b.generation);
    expect(outcome).toMatchObject({ phase, jobId: job.id, generation: b.generation, inputDigest: b.inputDigest, disposition: 'no_brain_dir',
      measured: { gate: 'checkout', sourceBound: true, sourceLocalPath: null, inputRepoPath: null, configRepoPath: null } });
    expect(await verify(phase, b)).toBe(true);
    expect(await verify(phase, { ...b, generation: String(Number(b.generation) + 1) })).toBe(false); // another claim: unproven
    expect(await verify(phase, { ...b, task: 'autopilot-global-maintenance' })).toBe(false); // no maintenance adapter path
  }
  // Excluded by the original plan: a genuine exclusion, with no outcome recorded.
  expect(await verify('synthesize', b)).toBe(true);
  expect(await outcomeOf(job.id, 'synthesize', b.generation)).toBeNull();
  expect((await artifacts(job.id)).filter(n => n.includes('.outcome.')).sort()).toEqual(
    ['backlinks', 'extract', 'extract_facts', 'lint', 'recompute_emotional_weight', 'sync'].map(p => `${PHASE_ARTIFACT_PREFIX}${p}.outcome.g${b.generation}.json`));
  // With D5 composed every cycle phase has a verifier: the fully proven freshness plan stamps the source (never global).
  const stamped = await sourceConfig(f.sourceId); expect(typeof stamped.last_source_cycle_at).toBe('string');
  expect(stamped.last_source_cycle_at).not.toBe(before.last_source_cycle_at); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0); expect(readdirSync(checkoutDir)).toEqual([]);
}, 120_000);

test('default source, whole plan: all ten skips recorded and proven; replay never re-measures; completion stamps the source, never global', async () => {
  const f = await fixture('default');
  const { job, token, control } = await f.claim({});
  const first = await control.runPhases(job.id, token);
  expect(first.state).toBe('completed');
  const want: Record<SkipPhase, string> = { lint: 'no_brain_dir', backlinks: 'no_brain_dir', sync: 'no_brain_dir', synthesize: 'no_brain_dir',
    extract: 'no_brain_dir', patterns: 'no_brain_dir', synthesize_concepts: 'not_in_active_pack', drift: 'disabled', enrich_thin: 'disabled', skillopt: 'disabled' };
  expect(first.phases.filter(p => (SKIP_PHASES as readonly string[]).includes(p.phase)))
    .toEqual(SKIP_PHASES.map(phase => ({ phase, state: 'ran', disposition: want[phase] })));
  const b = await bindingOf(job.id);
  for (const phase of CHECKOUT) {
    expect((await outcomeOf(job.id, phase, b.generation))?.measured).toEqual(
      { gate: 'checkout', sourceBound: false, sourceLocalPath: null, inputRepoPath: null, configRepoPath: null });
  }
  const pack = (await outcomeOf(job.id, 'synthesize_concepts', b.generation))!.measured;
  expect(pack).toEqual({ gate: 'pack', pack: await measureCyclePack() });
  expect((pack as { pack: PackMeasurement }).pack).toMatchObject({ declared: ['extract_atoms'] });
  expect((pack as { pack: PackMeasurement }).pack.identity).toStartWith(`${ATOMS_ONLY_PACK}@`);
  for (const [phase, key] of Object.entries(FLAGS) as [SkipPhase, string][]) {
    expect((await outcomeOf(job.id, phase, b.generation))?.measured).toEqual({ gate: 'flag', key, value: null });
  }
  for (const phase of SKIP_PHASES) expect(await verify(phase, b)).toBe(true);
  expect(await verify('synthesize_concepts', b, null)).toBe(false); // no owner pack measurement: unproven
  // Same generation: replayed from the record, nothing re-written.
  const files = await artifacts(job.id);
  const again = await control.runPhases(job.id, token);
  expect(again.phases.filter(p => p.phase === 'lint')).toEqual([{ phase: 'lint', state: 'replayed', disposition: 'no_brain_dir' }]);
  expect(await artifacts(job.id)).toEqual(files);
  const globalBefore = await engine.getConfig('autopilot.last_global_at'); const before = await sourceConfig('default');
  expect(await control.completeJob(job.id, token, { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  // The default source's whole plan is fully proven too (D5 composed): it stamps the source, never global.
  const stamped = await sourceConfig('default'); expect(typeof stamped.last_source_cycle_at).toBe('string');
  expect(stamped.last_source_cycle_at).not.toBe(before.last_source_cycle_at); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0);
}, 120_000);

test('mutation: flipping each measured condition (live or recorded) makes its verifier false; restoring it makes it true', async () => {
  const f = await fixture('default');
  const { job, token, control } = await f.claim({});
  expect((await control.runPhases(job.id, token)).state).toBe('completed');
  const b = await bindingOf(job.id);
  for (const phase of SKIP_PHASES) expect(await verify(phase, b)).toBe(true);
  // Live flips, measured again in the completion transaction.
  await topology("UPDATE sources SET local_path=$1 WHERE id='default'", [checkoutDir]);
  for (const phase of CHECKOUT) expect(await verify(phase, b)).toBe(false);
  await topology("UPDATE sources SET local_path=NULL WHERE id='default'", []);
  await engine.setConfig('sync.repo_path', checkoutDir); // input has no source_id: the legacy handler would use it
  for (const phase of CHECKOUT) expect(await verify(phase, b)).toBe(false);
  await engine.executeRaw("DELETE FROM config WHERE key='sync.repo_path'");
  for (const phase of CHECKOUT) expect(await verify(phase, b)).toBe(true);
  process.env.GBRAIN_SCHEMA_PACK = CONCEPTS_PACK;
  expect(await verify('synthesize_concepts', b)).toBe(false);
  process.env.GBRAIN_SCHEMA_PACK = 'synthetic-missing-pack';
  expect(await verify('synthesize_concepts', b)).toBe(false); // unresolvable is not proof
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
  expect(await verify('synthesize_concepts', b)).toBe(true);
  for (const [phase, key] of Object.entries(FLAGS) as [SkipPhase, string][]) {
    await engine.setConfig(key, 'true');
    expect(await verify(phase, b)).toBe(false);
    await engine.setConfig(key, 'false');
    expect(await verify(phase, b)).toBe(true);
    await engine.executeRaw('DELETE FROM config WHERE key=$1', [key]);
  }
  expect(await verify('enrich_thin', b)).toBe(true);
  await engine.setConfig(FLAGS.enrich_thin, 'yes'); // enrich_thin's own spelling rule
  expect(await verify('enrich_thin', b)).toBe(false);
  await engine.executeRaw('DELETE FROM config WHERE key=$1', [FLAGS.enrich_thin]);
  // Recorded flips: a consistent (size/sha-valid) record whose measurement does not prove the skip.
  const recorded: Record<SkipPhase, (m: any) => any> = {
    lint: m => ({ ...m, configRepoPath: '/repo' }), backlinks: m => ({ ...m, inputRepoPath: '/repo' }), sync: m => ({ ...m, sourceLocalPath: '/repo' }),
    synthesize: m => ({ ...m, sourceBound: 'yes' }), extract: m => ({ ...m, extra: true }), patterns: m => ({ ...m, gate: 'flag' }),
    synthesize_concepts: m => ({ ...m, pack: { ...m.pack, declared: [...m.pack.declared, 'synthesize_concepts'] } }),
    drift: m => ({ ...m, value: 'true' }), enrich_thin: m => ({ ...m, value: 'on' }), skillopt: m => ({ ...m, key: 'cycle.other.enabled' }),
  };
  for (const phase of SKIP_PHASES) {
    const restore = await rewriteOutcome(job.id, phase, b.generation, o => ({ ...o, measured: recorded[phase](o.measured) }));
    expect(await verify(phase, b)).toBe(false);
    await restore();
    expect(await verify(phase, b)).toBe(true);
  }
  const restore = await rewriteOutcome(job.id, 'lint', b.generation, o => ({ ...o, disposition: 'disabled' }));
  expect(await verify('lint', b)).toBe(false); await restore();
  // A pack record must equal the owner's CURRENT measurement exactly (another manifest version is not this proof).
  const digestFlip = await rewriteOutcome(job.id, 'synthesize_concepts', b.generation, o => ({ ...o,
    measured: { gate: 'pack', pack: { ...(o.measured as { pack: PackMeasurement }).pack, manifestSha8: 'ffffffff' } } }));
  expect(await verify('synthesize_concepts', b)).toBe(false); await digestFlip();
  expect(await verify('synthesize_concepts', b)).toBe(true);
  // A header bound to another job/claim is an integrity failure, not a quiet false.
  const forged = await rewriteOutcome(job.id, 'lint', b.generation, o => ({ ...o, inputDigest: '0'.repeat(64) }));
  await expect(verify('lint', b)).rejects.toMatchObject({ code: 'phase_integrity' }); await forged();
}, 120_000);

test('condition does not hold: the job parks with a bounded reason before ANY adapter runs and records nothing', async () => {
  const cases: { name: string; source?: string; input?: Record<string, unknown>; arrange: () => Promise<void>; reason: string }[] = [
    { name: 'checkout source', source: checkoutSource, arrange: async () => {}, reason: 'lint_checkout_present' },
    { name: 'input repoPath', source: 'default', input: { repoPath: checkoutDir }, arrange: async () => {}, reason: 'lint_checkout_present' },
    { name: 'pack declares concepts', source: 'default', input: {}, arrange: async () => { process.env.GBRAIN_SCHEMA_PACK = CONCEPTS_PACK; }, reason: 'synthesize_concepts_declared_by_pack' },
    { name: 'pack unresolved', source: 'default', input: {}, arrange: async () => { process.env.GBRAIN_SCHEMA_PACK = 'synthetic-missing-pack'; }, reason: 'synthesize_concepts_pack_unresolved' },
    { name: 'drift enabled', source: 'default', input: {}, arrange: () => engine.setConfig(FLAGS.drift, 'true'), reason: 'drift_enabled' },
    { name: 'enrich_thin enabled', source: 'default', input: {}, arrange: () => engine.setConfig(FLAGS.enrich_thin, 'yes'), reason: 'enrich_thin_enabled' },
    { name: 'skillopt enabled', source: 'default', input: {}, arrange: () => engine.setConfig(FLAGS.skillopt, 'true'), reason: 'skillopt_enabled' },
  ];
  for (const c of cases) {
    await engine.executeRaw('DELETE FROM minion_jobs');
    await engine.executeRaw('DELETE FROM config WHERE key=ANY($1::text[])', [Object.values(FLAGS)]);
    process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
    const f = await fixture(c.source);
    await c.arrange();
    const job = await f.schedule(c.input);
    const row = await runWorker(f.control, job.id);
    expect({ name: c.name, status: row.status, attempts: row.attempts_made }).toEqual({ name: c.name, status: 'delayed', attempts: 0 });
    expect(row.error_text).toContain(c.reason);
    expect(await artifacts(job.id)).toEqual([]); // not even extract_facts ran
    expect(chatCalls).toBe(0);
  }
  expect(readdirSync(checkoutDir)).toEqual([]);
}, 240_000);

test('pause: the pump parks before any skip-adapter write unless every planned adapter phase is allowed', async () => {
  const f = await fixture();
  const { job, token } = await f.claim();
  for (const allow of [[], ['extract_facts'], ['lint', 'backlinks', 'sync', 'extract_facts']]) {
    const paused = f.port(pauseOf(allow));
    expect(await paused.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await paused.runPhases(job.id, token)).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(await artifacts(job.id)).toEqual([]);
  const allowed = f.port(pauseOf(['lint', 'backlinks', 'sync', 'extract', 'extract_facts', 'recompute_emotional_weight']));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  const result = await allowed.runPhases(job.id, token);
  expect(result.state).toBe('completed');
  expect(result.phases).toContainEqual({ phase: 'lint', state: 'ran', disposition: 'no_brain_dir' });
  const b = await bindingOf(job.id);
  expect((await outcomeOf(job.id, 'lint', b.generation))?.measured).toMatchObject({ gate: 'checkout', sourceLocalPath: null });
}, 120_000);

test('doctor: phase readiness lists verified vs unverified phases per protected task; only the cycle task can stamp freshness', async () => {
  const coverage = await protectedPhaseVerifierCoverage();
  const cycle = coverage.find(c => c.task === 'autopilot-cycle')!;
  expect(cycle.verified).toEqual([...PROTECTED_PHASES]);
  expect(cycle.unverified).toEqual(ALL_PHASES.filter(p => !(PROTECTED_PHASES as readonly string[]).includes(p)));
  expect(cycle.verified).toEqual(expect.arrayContaining(['grade_takes', 'calibration_profile'])); // D4b: the takes trio is verified
  // D3: every source-freshness phase now has a verifier; the required set is still the full superset, so freshness never stamps.
  expect(SOURCE_FRESHNESS_PHASES.filter(p => cycle.unverified.includes(p))).toEqual([]);
  expect(coverage.find(c => c.task === 'autopilot-global-maintenance')).toEqual(
    { task: 'autopilot-global-maintenance', verified: [], unverified: [...MAINTENANCE_PHASES] });
  const running = await computeAutopilotPauseCheck(engine, { config: { engine: BACKEND } as GBrainConfig });
  expect(running).toMatchObject({ status: 'ok', message: 'autopilot: running (no pause control)' });
  expect(running.details?.phase_verifiers).toMatchObject({
    'autopilot-cycle': { verified: [...PROTECTED_PHASES], freshness_can_stamp: true }, // D5 composed: every cycle phase verified
    'autopilot-global-maintenance': { verified: [], freshness_can_stamp: false } });
  const paused = await computeAutopilotPauseCheck(engine, { config: { engine: BACKEND, autopilot: { pause: {
    paused: true, reason: 'engine-cutover', since: SINCE, allow_phases: [] } } } as unknown as GBrainConfig });
  expect(paused.status).toBe('warn');
  expect(paused.message).toContain(`Protected phase verifiers: autopilot-cycle ${PROTECTED_PHASES.length}/${ALL_PHASES.length}, `
    + `autopilot-global-maintenance 0/${MAINTENANCE_PHASES.length}; protected completion never stamps freshness`);
});

test('interleaving: the live pack changing between the preflight and the permit-checked read parks; a later change voids the proof', async () => {
  // Baseline N declares no lens phase, so extract_atoms is a pack skip with exactly one read whatever pages
  // the default source holds (order-independent on a shared database); B declares synthesize_concepts.
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; const N = await measureCyclePack();
  process.env.GBRAIN_SCHEMA_PACK = CONCEPTS_PACK; const B = await measureCyclePack();
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK;
  expect(N.declared).toEqual([]); expect(B.declared).toContain('synthesize_concepts');
  const f = await fixture('default');
  // Baseline N throughout; the LIVE pack switches to B on the 3rd read: preflight (1), extract_atoms' gate (2),
  // then synthesize_concepts' read inside its permit-checked transaction (3).
  let calls = 0; packHook = async () => { if (++calls === 3) process.env.GBRAIN_SCHEMA_PACK = CONCEPTS_PACK; return N; };
  const { job, token, control } = await f.claim({});
  expect(await control.runPhases(job.id, token)).toMatchObject({ state: 'parked', reason: 'synthesize_concepts_pack_changed_restart_required' });
  expect(calls).toBe(3);
  const b = await bindingOf(job.id);
  expect(await outcomeOf(job.id, 'synthesize_concepts', b.generation)).toBeNull(); // N's skip was never recorded
  // Recorded under N; then the live pack or the baseline changes: not proven.
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; packHook = async () => N;
  const second = await f.claim({});
  expect((await second.control.runPhases(second.job.id, second.token)).state).toBe('completed');
  const b2 = await bindingOf(second.job.id);
  expect((await outcomeOf(second.job.id, 'synthesize_concepts', b2.generation))?.measured).toEqual({ gate: 'pack', pack: N });
  process.env.GBRAIN_SCHEMA_PACK = CONCEPTS_PACK;
  expect(await verify('synthesize_concepts', b2)).toBe(false);
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK;
  packHook = async () => ({ ...N, manifestSha8: 'ffffffff' });
  expect(await verify('synthesize_concepts', b2)).toBe(false);
  packHook = async () => N;
  expect(await verify('synthesize_concepts', b2)).toBe(true);
  expect(chatCalls).toBe(0);
}, 120_000);

test('production owner source (resolved once, frozen): a mid-runtime pack switch parks new jobs and voids proofs, both directions', async () => {
  const f = await fixture('default');
  // Direction 1: baseline declares extract_atoms only; the live pack later declares no lens phase at all.
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; ownerBaseline = ownerPackSource();
  const one = await f.claim({});
  expect((await one.control.runPhases(one.job.id, one.token)).state).toBe('completed');
  const b1 = await bindingOf(one.job.id);
  expect(await verify('synthesize_concepts', b1)).toBe(true);
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK;
  expect(await verify('synthesize_concepts', b1)).toBe(false); // stale baseline: not proof
  const parked = await f.claim({});
  expect(await parked.control.runPhases(parked.job.id, parked.token)).toMatchObject({ state: 'parked',
    reason: 'synthesize_concepts_pack_changed_restart_required' });
  expect(await artifacts(parked.job.id)).toEqual([]); expect(chatCalls).toBe(0);
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
  expect(await verify('synthesize_concepts', b1)).toBe(true);
  // Direction 2 (a restart: new baseline): no lens phase declared, then the live pack declares both.
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; ownerBaseline = ownerPackSource();
  const two = await f.claim({});
  const ran = await two.control.runPhases(two.job.id, two.token);
  expect(ran.phases).toContainEqual({ phase: 'extract_atoms', state: 'ran', disposition: 'not_in_active_pack' });
  expect(ran.phases).toContainEqual({ phase: 'synthesize_concepts', state: 'ran', disposition: 'not_in_active_pack' });
  const b2 = await bindingOf(two.job.id);
  expect(await verify('extract_atoms', b2)).toBe(true); expect(await verify('synthesize_concepts', b2)).toBe(true);
  for (const live of [CONCEPTS_PACK, 'synthetic-missing-pack']) {
    process.env.GBRAIN_SCHEMA_PACK = live; // a later declaration, or an unreadable pack
    expect(await verify('extract_atoms', b2)).toBe(false); expect(await verify('synthesize_concepts', b2)).toBe(false);
  }
  process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK;
  expect(await verify('extract_atoms', b2)).toBe(true); expect(await verify('synthesize_concepts', b2)).toBe(true);
}, 120_000);

test('checkout inputs: the values the shared helper reads differently are unreachable (legacy dead-letters them, protected input refuses them)', async () => {
  const handlers = new Map<string, (job: any) => Promise<any>>();
  await registerBuiltinHandlers({ register(name: string, fn: (job: any) => Promise<any>) { handlers.set(name, fn); } } as never, engine, { quiet: true });
  const legacy = handlers.get('autopilot-cycle')!;
  // Validation precedes any use of the checkout inputs: '' / 0 / false never reach legacyCycleBrainDir as "bound".
  for (const [source_id, why] of [['', 'regex'], [0, 'not a string'], [false, 'not a string'], ['Not A Valid Id!', 'regex']] as const) {
    await expect(legacy({ id: 1, data: { source_id }, signal: new AbortController().signal }))
      .rejects.toThrow(`autopilot-cycle: invalid source_id (${why}): ${JSON.stringify(source_id)}`);
  }
  const f = await fixture();
  const outcomes: Record<string, string> = {};
  for (const source_id of [null, '', 0, false]) {
    outcomes[JSON.stringify(source_id)] = await f.claim({ source_id }).then(({ job, token, control }) => control.runPhases(job.id, token))
      .then(() => 'ran', (error: { code?: string; message?: string }) => error?.code ?? `uncoded:${error?.message}`);
    await engine.executeRaw('DELETE FROM minion_jobs');
  }
  // The protected input binds the approval's source: any other source_id is a contradicted original job.
  expect(outcomes).toEqual({ null: 'phase_integrity', '""': 'phase_integrity', 0: 'phase_integrity', false: 'phase_integrity' });
});

test('liveness: a refused job backs off (delayed 60 s, no attempt, no re-claim spin) and doctor reports it by reason', async () => {
  const f = await fixture(checkoutSource);
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(row).toMatchObject({ status: 'delayed', attempts_made: 0 });
  const timing = async () => (await engine.executeRaw<{ wait_s: number | string; started: number; trail: number }>(
    `SELECT extract(epoch from delay_until - now()) AS wait_s, attempts_started AS started, jsonb_array_length(stacktrace) AS trail
       FROM minion_jobs WHERE id=$1`, [job.id]))[0];
  const first = await timing();
  expect(Number(first.wait_s)).toBeGreaterThan(50);
  // A second worker for 1.5 s: the delayed row is not claimed again (no hot loop).
  const daemon = new MinionWorker(deploymentRuntime(engine), { workerControl: f.control, queue: 'default', concurrency: 1,
    pollInterval: 10, healthCheckInterval: 0, stalledInterval: 100000 });
  await registerBuiltinHandlers(daemon, deploymentRuntime(engine), { quiet: true });
  const running = daemon.start(); await Bun.sleep(1500); daemon.stop(); await running;
  const later = await timing();
  expect({ started: later.started, trail: later.trail }).toEqual({ started: first.started, trail: first.trail });
  const check = await computeAutopilotPauseCheck(engine, { config: { engine: BACKEND } as GBrainConfig });
  expect(check.status).toBe('warn');
  expect(check.message).toContain('Parked protected jobs by reason: autopilot-cycle:lint_checkout_present=1.');
  expect(check.details?.parked_by_reason).toEqual({ 'autopilot-cycle:lint_checkout_present': 1 });
  // The same reason again (the real worker path): the backoff doubles; the trail grows by one.
  await engine.executeRaw("UPDATE minion_jobs SET status='waiting', delay_until=NULL WHERE id=$1", [job.id]);
  expect((await runWorker(f.control, job.id)).status).toBe('delayed');
  const second = await timing();
  expect(Number(second.wait_s)).toBeGreaterThan(110); expect(Number(second.wait_s)).toBeLessThanOrEqual(120);
  expect(Number(second.trail)).toBe(Number(first.trail) + 1);
}, 120_000);

test('park release policy: identical consecutive reasons back off exponentially to 1 h; a new reason resets; the trail keeps 20', async () => {
  const f = await fixture();
  const job = await f.schedule();
  expect(await f.control.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  const park = async (n: number, reason: string) => {
    await engine.executeRaw("UPDATE minion_jobs SET status='waiting', delay_until=NULL WHERE id=$1", [job.id]);
    expect((await f.control.claim(`park-${n}`, 60000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
    await f.control.releaseLeaseFullJob(job.id, `park-${n}`, `Protected native task parked: ${reason}`, PARK_BASE_MS, PARK_REPEAT);
    const [row] = await engine.executeRaw<{ wait_s: number | string; trail: number; last: string; attempts: number }>(
      `SELECT extract(epoch from delay_until - now()) AS wait_s, jsonb_array_length(stacktrace) AS trail,
         stacktrace->>(jsonb_array_length(stacktrace)-1) AS last, attempts_made AS attempts FROM minion_jobs WHERE id=$1`, [job.id]);
    return { wait: Math.round(Number(row.wait_s)), trail: Number(row.trail), last: row.last, attempts: Number(row.attempts) };
  };
  const waits: number[] = [];
  for (let n = 0; n < 9; n++) waits.push((await park(n, 'lint_checkout_present')).wait);
  expect(waits).toEqual([60, 120, 240, 480, 960, 1920, 3600, 3600, 3600]);
  const reset = await park(9, 'drift_enabled');
  expect(reset).toMatchObject({ wait: 60, last: 'Protected native task parked: drift_enabled', attempts: 0 });
  for (let n = 10; n < 30; n++) await park(n, `reason-${n % 2}`); // alternating: no repeat growth, trail capped
  const last = await park(30, 'reason-1');
  expect(last.trail).toBe(PARK_REPEAT.keep); // 31 parks, newest 20 kept
  expect(last.wait).toBe(120); // n=29 was reason-1 too: one consecutive repeat
}, 120_000);

test('config equivalence: the proof and the legacy wrapper decide the same for every value, read through engine.getConfig', async () => {
  // engine.getConfig is a plain `SELECT value FROM config WHERE key=$1` on both engines (no env, file-plane,
  // source or default layer), so the DB config table is the only layer to drive.
  const skillsDir = mkdtempSync(join(tmpdir(), 'gbrain-d2-noskills-'));
  process.env.GBRAIN_SKILLS_DIR = skillsDir; // skillopt enabled then stops at no_skills_dir (no skill work)
  const aborted = AbortSignal.abort();
  const legacyDisabled: Record<'drift' | 'enrich_thin' | 'skillopt', () => Promise<boolean>> = {
    drift: async () => (await runPhaseDrift(engine, { dryRun: true })).detail === 'dream.drift.enabled is false',
    enrich_thin: async () => (await runPhaseEnrichThin(engine, { dryRun: true, signal: aborted })
      .catch(() => ({ details: { reason: 'ran' } })) as { details?: { reason?: string } }).details?.reason === 'disabled',
    skillopt: async () => (await runPhaseSkillopt({ engine, dryRun: true }) as { details?: { reason?: string } }).details?.reason === 'feature_flag_off',
  };
  const f = await fixture('default');
  try {
    for (const [phase, key] of Object.entries(FLAGS) as ['drift' | 'enrich_thin' | 'skillopt', string][]) {
      for (const value of [null, 'false', 'true', 'TRUE', 'yes', '', ' off ', '0']) {
        await engine.executeRaw('DELETE FROM minion_jobs');
        if (value === null) await engine.executeRaw('DELETE FROM config WHERE key=$1', [key]); else await engine.setConfig(key, value);
        const disabled = await legacyDisabled[phase]();
        const { job, token, control } = await f.claim({});
        const result = await control.runPhases(job.id, token);
        const b = await bindingOf(job.id);
        if (disabled) {
          expect({ phase, value, state: result.state }).toEqual({ phase, value, state: 'completed' });
          expect((await outcomeOf(job.id, phase, b.generation))?.measured).toEqual({ gate: 'flag', key, value });
        } else {
          expect({ phase, value, result }).toEqual({ phase, value, result: { state: 'parked', phases: expect.any(Array), reason: `${phase}_enabled` } });
        }
      }
      await engine.executeRaw('DELETE FROM config WHERE key=$1', [key]);
    }
  } finally {
    rmSync(skillsDir, { recursive: true, force: true });
    if (priorEnv.GBRAIN_SKILLS_DIR === undefined) delete process.env.GBRAIN_SKILLS_DIR; else process.env.GBRAIN_SKILLS_DIR = priorEnv.GBRAIN_SKILLS_DIR;
  }
}, 240_000);

test('doctor: a paused message names the allow_phases a cycle job needs to run at all', async () => {
  const paused = await computeAutopilotPauseCheck(engine, { config: { engine: BACKEND, autopilot: { pause: {
    paused: true, reason: 'engine-cutover', since: SINCE, allow_phases: ['extract_facts'] } } } as unknown as GBrainConfig });
  const missing = Object.keys(PHASE_SCOPE).filter(p => p !== 'extract_facts');
  expect(paused.message).toContain(`autopilot-cycle jobs run only when allow_phases covers every cycle phase; missing ${missing.length}: ${missing.join(',')}.`);
  expect(paused.details?.cycle_allow_phases_missing).toEqual(missing);
});

test('extract_atoms never makes a paid call on a stale baseline: the live pack is re-read inside each pre-call transaction', async () => {
  const f = await fixture('default');
  await engine.setConfig('models.dream.extract_atoms', 'anthropic:claude-haiku-4-5');
  const body = 'Synthetic meeting notes about weekly check-ins and pricing reviews. '.repeat(10);
  await engine.transaction(tx => withCoordinatedWrite(tx, ['default'], () => tx.putPage('meetings/d2-stale-pack',
    { type: 'meeting', title: 'd2', compiled_truth: body, timeline: '', frontmatter: {} }, { sourceId: 'default' })));
  try {
  // Baseline A (declares extract_atoms); reads: preflight (1), atoms' gate (2), the first pre-call transaction (3).
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; const A = await measureCyclePack();
  let calls = 0; packHook = async () => { if (++calls === 3) process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; return A; };
  const { job, token, control } = await f.claim({});
  expect(await control.runPhases(job.id, token)).toMatchObject({ state: 'parked', reason: 'extract_atoms_pack_changed_restart_required' });
  expect(calls).toBe(3); expect(chatCalls).toBe(0);
  const files = await artifacts(job.id);
  expect(files.some(n => n.includes('extract_atoms.plan'))).toBe(true); // the plan was frozen before the gate tx
  expect(files.some(n => n.includes('extract_atoms.attempt'))).toBe(false); // no attempt marker: nothing disclosed
  // The live pack changing before extract_atoms' own gate (read 2): parked before any plan or provider work.
  process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
  calls = 0; packHook = async () => { if (++calls === 2) process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; return A; };
  const early = await f.claim({});
  expect(await early.control.runPhases(early.job.id, early.token)).toMatchObject({ state: 'parked', reason: 'extract_atoms_pack_changed_restart_required' });
  expect((await artifacts(early.job.id)).some(n => n.includes('extract_atoms.'))).toBe(false);
  expect(chatCalls).toBe(0);
  } finally {
    // A shared PostgreSQL test database outlives this file: leave no extractable page or model key behind.
    await topology("DELETE FROM pages WHERE source_id='default' AND slug='meetings/d2-stale-pack'", []);
    await engine.executeRaw("DELETE FROM config WHERE key='models.dream.extract_atoms'");
  }
}, 120_000);

test('the live pack read bypasses the registry cache: a same-name manifest edit inside the stat TTL is seen at once', async () => {
  const priorTtl = process.env.GBRAIN_PACK_STAT_TTL_MS; process.env.GBRAIN_PACK_STAT_TTL_MS = '600000';
  try {
    process.env.GBRAIN_SCHEMA_PACK = EDITABLE_PACK;
    const baseline = await measureCyclePack();
    expect(await packDeclaresPhase(engine, 'extract_atoms')).toBe(true); // warms the stat-TTL cache
    rewriteSyntheticPack(EDITABLE_PACK, []); // same name, extract_atoms removed, well inside the TTL
    expect(await packDeclaresPhase(engine, 'extract_atoms')).toBe(true); // witness: the cached legacy read is stale
    expect((await measureCyclePack()).declared).toEqual([]); // the protected read is not
    packHook = async () => baseline;
    const f = await fixture('default');
    const { job, token, control } = await f.claim({});
    expect(await control.runPhases(job.id, token)).toMatchObject({ state: 'parked', reason: 'synthesize_concepts_pack_changed_restart_required' });
    expect(chatCalls).toBe(0);
  } finally {
    rewriteSyntheticPack(EDITABLE_PACK, ['extract_atoms']); await measureCyclePack();
    if (priorTtl === undefined) delete process.env.GBRAIN_PACK_STAT_TTL_MS; else process.env.GBRAIN_PACK_STAT_TTL_MS = priorTtl;
  }
}, 120_000);

test('a resumed prepared item re-proves the pack before publication; a restart whose pack drops extract_atoms keeps the pending plan parked', async () => {
  const f = await fixture('default');
  const SLUG = 'meetings/d2-resume';
  await engine.setConfig('models.dream.extract_atoms', 'anthropic:claude-haiku-4-5');
  const body = 'Synthetic meeting notes. In the synthetic study, weekly check-ins kept the cohort engaged and the team reviewed pricing. '.repeat(8);
  await engine.transaction(tx => withCoordinatedWrite(tx, ['default'], () => tx.putPage(SLUG,
    { type: 'meeting', title: 'd2 resume', compiled_truth: body, timeline: '', frontmatter: {} }, { sourceId: 'default' })));
  chatReply = () => JSON.stringify([{ title: 'Synthetic resume insight', atom_type: 'insight', body: 'Weekly check-ins kept the synthetic cohort engaged.' }]);
  const requests = async () => (await engine.executeRaw('SELECT 1 FROM persistence_requests WHERE principal_id=$1', [f.client.clientId])).length;
  const embeddings = async () => (await engine.executeRaw("SELECT 1 FROM persistence_effects WHERE kind='embedding' AND source_id='default'")).length;
  try {
    process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; const A = await measureCyclePack();
    // Run 1, reads: preflight (1), atoms' gate (2), pre-call (3), publication (4) — the live pack changes at 4.
    let calls = 0; packHook = async () => { if (++calls === 4) process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; return A; };
    const { job, token, control } = await f.claim({});
    const before = await embeddings();
    expect(await control.runPhases(job.id, token)).toMatchObject({ state: 'parked', reason: 'extract_atoms_pack_changed_restart_required' });
    expect(calls).toBe(4); expect(chatCalls).toBe(1); expect(await requests()).toBe(0);
    expect((await artifacts(job.id)).filter(n => /extract_atoms\.(attempt|item)-0/.test(n))).toHaveLength(2); // prepared, unpublished
    // Run 2: the RESUMED item skips the paid gate; the live pack changes at its publication read (3).
    process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK;
    calls = 0; packHook = async () => { if (++calls === 3) process.env.GBRAIN_SCHEMA_PACK = NO_LENS_PACK; return A; };
    expect(await control.runPhases(job.id, token)).toMatchObject({ state: 'parked', reason: 'extract_atoms_pack_changed_restart_required' });
    expect(calls).toBe(3); expect(chatCalls).toBe(1);
    expect(await requests()).toBe(0); expect(await embeddings()).toBe(before); // no publication, no embedding queued
    // A restart whose baseline drops extract_atoms: the pending plan is never abandoned as a pack skip.
    packHook = null; ownerBaseline = ownerPackSource(); // live = baseline = the no-lens pack
    expect(await control.runPhases(job.id, token)).toMatchObject({ state: 'parked', reason: 'extract_atoms_plan_pending_pack_changed' });
    expect((await artifacts(job.id)).some(n => n.includes('extract_atoms.outcome'))).toBe(false);
    // Back on the admitting pack: the resumed item reaches publication (no second paid call).
    process.env.GBRAIN_SCHEMA_PACK = ATOMS_ONLY_PACK; ownerBaseline = null;
    await control.runPhases(job.id, token);
    expect(await requests()).toBeGreaterThan(0); expect(chatCalls).toBe(1);
  } finally {
    // A shared PostgreSQL test database outlives this file.
    await topology(`DELETE FROM pages WHERE source_id='default' AND (slug=$1 OR (type='atom' AND frontmatter->>'source_slug'=$1))`, [SLUG]);
    await engine.executeRaw('DELETE FROM extract_atoms_transcript_state WHERE file_path LIKE $1', ['%d2-resume%']);
    await engine.executeRaw("DELETE FROM config WHERE key='models.dream.extract_atoms'");
  }
}, 180_000);

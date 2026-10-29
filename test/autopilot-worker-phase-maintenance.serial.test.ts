/**
 * Track D6: protected maintenance phase adapters (embed verifier,
 * schema-suggest candidate artifact, bound-source purge under the operator
 * retention policy) behind the B3 pause switch. Same harness as D1-D4: actual
 * MinionWorker loop / finite protected port, REAL jobs.ts handlers, genuine
 * OAuth clients and permits, the deployment writer guard ENABLED, the real
 * phase pump and completion verifier. Provider transports are counted: no
 * cycle adapter may call one, and every embedding call must run inside a
 * BudgetTracker (only the native embed-backfill pump makes them).
 *
 * The operator retention policy is read through the owner-bound policy source.
 * The real root-owned file decides every actual delete (withAutomaticRetention):
 * the approved-window case runs only where the harness mounts the synthetic
 * fixture (Linux, UID 0); natively the file is missing and a fake window must
 * park without deleting.
 *
 * Backend: PGLite by default; GBRAIN_TEST_PHASE_BACKEND=postgres with
 * DATABASE_URL runs the same file against PostgreSQL (harness only).
 */
import { afterAll, afterEach, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, readdirSync, readFileSync, renameSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { ServiceApproval } from '../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval, WorkerControlPort } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { bindWorkerEmbeddingMaintenancePump, bindWorkerExtractionPump, bindWorkerPhasePump,
  type WorkerExecutionBinding } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion } from '../src/core/autopilot-service/worker-completion.ts';
import { createWorkerCompletionVerifier, createWorkerEmbeddingPump, createWorkerExtractionPump,
  protectedPhaseVerifierCoverage } from '../src/core/autopilot-service/worker-runtime-binding.ts';
import { createWorkerPhasePump, verifyProtectedPhase } from '../src/core/autopilot-service/worker-phase-pump.ts';
import { outcomeFile, PHASE_ARTIFACT_PREFIX, phaseHeader, PROTECTED_PHASES, readPhaseArtifact, type ProtectedPhase } from '../src/core/autopilot-service/worker-phase-contract.ts';
import { embedDisposition, type EmbedMeasurement } from '../src/core/autopilot-service/worker-phase-embed.ts';
import { __setD6PolicyFileForTests, bindProtectedRetentionPolicySource, fitPurgeOutcome, plannedPurgeRefusal, policyFileFingerprint, PURGE_PROOF_LIMIT,
  PURGE_SCOPED_CLASSES, purgeDecisions, readProtectedRetentionPolicy, type PurgeOutcome,
  type RetentionPolicySource } from '../src/core/autopilot-service/worker-phase-purge.ts';
import { SCHEMA_SUGGEST_ARTIFACT_BYTES, schemaSuggestOutcome, type SchemaSuggestCandidates } from '../src/core/autopilot-service/worker-phase-schema-suggest.ts';
import { MAX_ARTIFACT_BYTES } from '../src/core/autopilot-service/extraction-plan.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { bindProtectedPackSource } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { measureCyclePack } from '../src/core/cycle/phase-gates.ts';
import { inspectRetentionPolicy, RETENTION_CLASSES, withAutomaticRetention, type RetentionPolicy } from '../src/core/retention-policy.ts';
import { runSuggest } from '../src/core/schema-pack/suggest.ts';
import { digest, sha256, stableJson } from '../src/core/persistence/digest.ts';
import { ALL_PHASES, cycleLockIdFor, SOURCE_FRESHNESS_PHASES } from '../src/core/cycle.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { localHostId, registerLocalWriter, withVerifiedLocalRegistration } from '../src/core/persistence/identity.ts';
import { installPageProjection, readProjectionSnapshot, rebuildPendingPageProjections } from '../src/core/page-state/projections.ts';
import { runPersistenceAdministration } from '../src/core/persistence/administration.ts';
import { claimNextWrite } from '../src/core/persistence/journal.ts';
import { prepareRetrievalMaintenance } from '../src/core/persistence/retrieval-maintenance-prepare.ts';
import { publishMutation } from '../src/core/persistence/coordinator.ts';
import { quoteIdentifier, resolveActiveEmbeddingColumnFromEngine } from '../src/core/search/embedding-column.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { installSyntheticPacks } from './helpers/synthetic-schema-pack.ts';
import { resolveAuditDir } from '../src/core/minions/handlers/shell-audit.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests, configureGateway, getCurrentBudgetTracker,
  getEmbeddingDimensions, getEmbeddingModel, resetGateway } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const NO_PHASE_PACK = 'synthetic-d6-no-pack-phases';
const SINCE = '2026-10-28T00:00:00.000Z';
const D6 = ['embed', 'schema-suggest', 'purge'] as const;
/** Phases other Track D lanes (D4b grade/calibration, D5 conversation facts) own; unverified on this branch alone. */
const OTHER_LANES = ['grade_takes', 'calibration_profile', 'conversation_facts_backfill'];
const HOLD: RetentionPolicy = { version: 1, state: 'hold' };
const WINDOW: RetentionPolicy = { version: 1, state: 'approved-window',
  approval: { record: 'synthetic-d6-only', approvedBy: 'fixture', approvedAt: '2026-10-25T00:00:00Z' },
  classes: { pages: { hours: 96, backupRecoveryDependency: 'synthetic' } } };
const pauseOf = (allow_phases: string[]) => resolveAutopilotPause({ engine: BACKEND,
  autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string;
const bearers = new Map<string, string>();
const config = { engine: BACKEND, embedding_model: '', embedding_dimensions: 0 } as unknown as GBrainConfig;
let chatCalls = 0; let embedCalls = 0; let embedOutsideTracker = 0;
let model: string; let dimensions: number;
/** Test seam over the owner policy source; null = the real root-owned loader. */
let policyHook: RetentionPolicySource | null = null;
/** Test seam (createWorkerCompletionVerifier's missingPhaseVerifiers): proves the phases no lane has built yet. */
let fillMissing = false;
/** Hang triage: the last top-level SQL and the running test ordinal, dumped to stderr by a per-test watchdog. */
let lastSql = ''; let testOrdinal = 0; let watchdog: ReturnType<typeof setTimeout> | undefined;
const WATCHDOG_MS = 90_000;
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, OPENAI_API_KEY: process.env.OPENAI_API_KEY,
  GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK };
const pool = Array.from({ length: 4 }, () => `maint-${randomUUID().replaceAll('-', '').slice(0, 16)}`);
let restorePacks: () => void;
const realPolicy = inspectRetentionPolicy();
const realClasses = !realPolicy.problem && realPolicy.policy.state === 'approved-window' ? realPolicy.policy.classes : {};
/** The mounted fixture grants a pages window (test/fixtures/retention-d6-scoped-window.json). */
const realWindow = !!realClasses.pages;
/** The mounted fixture grants ONLY a volunteer-telemetry window (E2's test/fixtures/volunteer-retention-approved.json, 2160 h). */
const realVolunteerOnly = !realClasses.pages && !!realClasses['volunteer-telemetry'];

async function guardOff<T>(fn: () => Promise<T>): Promise<T> {
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  try { return await fn(); } finally { await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1'); }
}

beforeAll(async () => {
  if (BACKEND === 'postgres') assertSafeE2eDatabaseUrl(process.env.DATABASE_URL ?? '');
  engine = await createOperatorEngine({ engine: BACKEND } as never);
  await engine.connect(BACKEND === 'postgres' ? { engine: 'postgres', database_url: process.env.DATABASE_URL } as never : { engine: 'pglite' } as never);
  await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  [{ brain_id: brainId }] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  process.env.ANTHROPIC_API_KEY = 'synthetic-no-network'; // a chat provider is AVAILABLE: schema-suggest still never calls it
  process.env.OPENAI_API_KEY = 'synthetic-no-network';
  model = getEmbeddingModel(); dimensions = getEmbeddingDimensions();
  configureGateway({ embedding_model: model, embedding_dimensions: dimensions, env: { OPENAI_API_KEY: 'synthetic-no-network' } });
  Object.assign(config, { embedding_model: model, embedding_dimensions: dimensions });
  __setChatTransportForTests(async () => { chatCalls++; throw new Error('no chat call is expected in maintenance adapters'); });
  __setEmbedTransportForTests(async ({ values }) => {
    embedCalls++;
    if (!getCurrentBudgetTracker()) embedOutsideTracker++;
    return { embeddings: (values as string[]).map(() => { const v = Array(dimensions).fill(0); v[0] = 1; return v; }), usage: { tokens: 10 } } as never;
  });
  restorePacks = installSyntheticPacks({ [NO_PHASE_PACK]: [] });
  process.env.GBRAIN_SCHEMA_PACK = NO_PHASE_PACK; // extract_atoms / synthesize_concepts are genuine pack skips here
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  for (const id of pool) await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [id]);
  await engine.executeRaw("UPDATE sources SET local_path=NULL WHERE id='default'");
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  bindWorkerExtractionPump(engine, createWorkerExtractionPump(engine, {} as never, {} as never));
  bindWorkerPhasePump(engine, createWorkerPhasePump(engine, { config, credential: {
    async prepare() {}, current: clientId => { const b = bearers.get(clientId); if (!b) throw new Error('unknown client'); return b; } } }));
  bindWorkerEmbeddingMaintenancePump(engine, createWorkerEmbeddingPump(engine, config));
  const [coverage] = await protectedPhaseVerifierCoverage();
  bindWorkerTaskCompletion(engine, createWorkerCompletionVerifier(engine, brainId,
    new Map(coverage.unverified.map(phase => [phase, async () => fillMissing] as const))));
  // Unbound wrapper: a transaction engine derived from this instance must keep its OWN receiver (this).
  const executeRaw = engine.executeRaw;
  engine.executeRaw = (function (this: BrainEngine, sql: string, params?: unknown[]) {
    lastSql = sql.replace(/\s+/g, ' ').slice(0, 200); return executeRaw.call(this, sql, params as never);
  }) as never;
  bindProtectedPackSource(engine, measureCyclePack);
  bindProtectedRetentionPolicySource(engine, () => policyHook ? policyHook() : inspectRetentionPolicy());
}, 120_000);
afterAll(async () => {
  for (const [key, value] of Object.entries(priorEnv)) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  __setChatTransportForTests(null); __setEmbedTransportForTests(null); resetGateway(); restorePacks();
  await disposePersistenceConsumer(engine);
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  // A shared PostgreSQL test database outlives this file: remove what this suite put in the default source.
  await engine.executeRaw("DELETE FROM pages WHERE source_id='default' AND slug LIKE 'd6-%'");
  await engine.executeRaw("DELETE FROM context_volunteer_events WHERE slug LIKE 'd6-%'").catch(() => undefined);
  await engine.executeRaw("DELETE FROM config WHERE key IN ('cycle.propose_takes.enabled','pricing.overrides')");
  await engine.executeRaw('DROP TRIGGER IF EXISTS d6_test_arm ON minion_attachments').catch(() => undefined);
  await engine.executeRaw('DROP TRIGGER IF EXISTS d6_test_steal ON gbrain_cycle_locks').catch(() => undefined);
  const clients = [...bearers.keys()];
  await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=ANY($1::text[])', [clients]);
  await engine.executeRaw('DELETE FROM oauth_clients WHERE client_id=ANY($1::text[])', [clients]);
  await engine.disconnect();
}, 60_000);
beforeEach(() => {
  testOrdinal++;
  const ordinal = testOrdinal; const started = Date.now();
  process.stderr.write(`D6_TEST_START #${ordinal} ${new Date(started).toISOString()}\n`);
  watchdog = setTimeout(() => process.stderr.write(`D6_HANG #${ordinal} after ${Date.now() - started} ms; last top-level SQL: ${lastSql}; `
    + `rss=${process.memoryUsage().rss}\n${new Error('D6 watchdog stack (test runner side)').stack}\n`), WATCHDOG_MS);
});
afterEach(() => { if (watchdog) clearTimeout(watchdog); process.stderr.write(`D6_TEST_END #${testOrdinal} ${new Date().toISOString()}\n`); });
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.setConfig('cycle.propose_takes.enabled', 'false'); // D4 provider phase on the default plan: off here
  await engine.setConfig('pricing.overrides', JSON.stringify({ [model]: 1 }));
  chatCalls = 0; embedCalls = 0; embedOutsideTracker = 0; policyHook = () => ({ policy: HOLD }); fillMissing = false; __setD6PolicyFileForTests(null);
  await guardOff(async () => {
    await engine.executeRaw("DELETE FROM pages WHERE source_id='default' AND slug LIKE 'd6-%'");
    await engine.executeRaw("DELETE FROM persistence_effects WHERE source_id='default'");
  });
  await engine.executeRaw("DELETE FROM context_volunteer_events WHERE source_id='default'").catch(() => undefined);
});

let poolNext = 0;
async function fixture(sourceId = pool[poolNext++], pause?: AutopilotPauseState) {
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-d6-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
  const bearer = (await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  bearers.set(client.clientId, bearer);
  const tasks = ['autopilot-cycle', 'embed-backfill'].map(name => ({ name, requiresPublication: false, publicationOperations: [] as string[] }));
  const approval: ServiceApproval = { clientId: client.clientId, sourceId, roles: ['scheduler', 'worker'], tasks };
  const workerApproval: WorkerControlApproval = { version: 1, protocol: 'worker-control-v1', clientId: client.clientId, sourceId,
    sourceIncarnation: incarnation, queues: ['default'], tasks };
  const port = (state?: AutopilotPauseState) => createWorkerControlPort(engine, { enabled: true, approval: workerApproval,
    credential: { async prepare() {}, current: () => bearer }, privateDomains: { serviceApprovals: [approval], extractionApprovals: [], ownerDomains: [] },
    ...(state ? { pause: state } : {}) });
  const service = createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue: 'default' });
  const schedule = (input: Record<string, unknown> = sourceId === 'default' ? {} : { source_id: sourceId }, task = 'autopilot-cycle') =>
    service.schedule(bearer, { requestId: randomUUID(), task, input, publications: [] });
  const control = port(pause);
  const claim = async (token: string, c: WorkerControlPort = control) => {
    const job = await schedule();
    expect(await c.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect((await c.claim(token, 120000, 'default', ['autopilot-cycle']))?.id).toBe(job.id);
    return job;
  };
  return { sourceId, incarnation, client, control, port, schedule, claim };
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
  const [row] = await engine.executeRaw<{ status: string; result: Record<string, any> | null; error_text: string | null }>(
    'SELECT status,result,error_text FROM minion_jobs WHERE id=$1', [jobId]);
  return row;
}
async function bindingOf(jobId: number): Promise<WorkerExecutionBinding> {
  const [row] = await engine.executeRaw<{ id: number; name: string; queue: string; claim_generation: string | number; a: Record<string, any> }>(
    'SELECT id,name,queue,claim_generation,submission_authority AS a FROM minion_jobs WHERE id=$1', [jobId]);
  const a = row.a;
  return { jobId: Number(row.id), requestId: a.requestId, task: row.name, queue: row.queue, clientId: a.clientId, sourceId: a.sourceId,
    sourceIncarnation: a.sourceIncarnation, inputDigest: a.inputDigest, policyDigest: digest(a.policy), generation: String(row.claim_generation), deadlineAtMs: null };
}
const verifyPhase = (phase: ProtectedPhase, b: WorkerExecutionBinding, owner: BrainEngine | undefined = engine) =>
  engine.transaction(tx => verifyProtectedPhase(phase, tx, b, owner));
const outcomeOf = async (jobId: number, phase: ProtectedPhase) =>
  readPhaseArtifact<Record<string, any>>(engine, jobId, outcomeFile(phase, (await bindingOf(jobId)).generation));
const artifacts = async (jobId: number) => (await engine.executeRaw<{ filename: string }>(
  'SELECT filename FROM minion_attachments WHERE job_id=$1 ORDER BY filename', [jobId])).map(r => r.filename);
/** Rewrite a recorded outcome consistently (size + sha) so only its CONTENT is wrong. */
async function rewriteOutcome(jobId: number, phase: ProtectedPhase, edit: (o: Record<string, any>) => Record<string, any>) {
  const file = outcomeFile(phase, (await bindingOf(jobId)).generation);
  const current = (await readPhaseArtifact<Record<string, any>>(engine, jobId, file))!;
  const write = async (value: unknown) => {
    const bytes = Buffer.from(stableJson(value));
    await engine.executeRaw('UPDATE minion_attachments SET content=$3,size_bytes=$4,sha256=$5 WHERE job_id=$1 AND filename=$2',
      [jobId, file, bytes, bytes.length, sha256(bytes)]);
  };
  await write(edit(structuredClone(current)));
  return () => write(current);
}
const coordinated = <T>(sourceId: string, fn: (tx: BrainEngine) => Promise<T>) =>
  engine.transaction(tx => withCoordinatedWrite(tx, [sourceId], () => fn(tx)));
async function seedPage(sourceId: string, slug: string, frontmatter: Record<string, unknown> = {}, type = 'note') {
  await coordinated(sourceId, tx => tx.putPage(slug, { type, title: slug, compiled_truth: `Body of ${slug}.`, timeline: '', frontmatter }, { sourceId }));
  const [{ id }] = await engine.executeRaw<{ id: number }>('SELECT id FROM pages WHERE source_id=$1 AND slug=$2', [sourceId, slug]);
  return Number(id);
}
async function tombstone(sourceId: string, slug: string, ageHours: number) {
  const id = await seedPage(sourceId, slug);
  await coordinated(sourceId, tx => tx.executeRaw("UPDATE pages SET deleted_at=now()-($1::double precision*interval '1 hour') WHERE id=$2", [ageHours, id]));
  return id;
}
async function volunteer(sourceId: string, slug: string, ageHours: number) {
  await engine.executeRaw(`INSERT INTO context_volunteer_events(source_id,slug,confidence,match_arm,volunteered_at)
    VALUES($1,$2,0.9,'title',now()-($3::double precision*interval '1 hour'))`, [sourceId, slug, ageHours]);
}
const pageExists = async (id: number) => (await engine.executeRaw('SELECT 1 FROM pages WHERE id=$1', [id])).length === 1;
const sourceConfig = async (sourceId: string) => (await engine.executeRaw<{ config: Record<string, unknown> }>('SELECT config FROM sources WHERE id=$1', [sourceId]))[0].config;
/** Bring every sealed page of the default source to a verified installed state (fixture-only projection writes). */
async function settleDefaultProjections() {
  await guardOff(async () => {
    await rebuildPendingPageProjections(engine, 1000);
    const column = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
    const vec = `[${[1, ...Array(dimensions - 1).fill(0)].join(',')}]`;
    await engine.executeRaw(`UPDATE content_chunks c SET ${column}=$1::vector,model=$2,embedded_text_hash=md5(c.chunk_text),embedded_at=now()
      FROM pages p WHERE p.id=c.page_id AND p.source_id='default'`, [vec, model]);
    await engine.executeRaw("UPDATE pages SET embedding_signature=$1 WHERE source_id='default' AND deleted_at IS NULL", [`${model}:${dimensions}`]);
    await engine.executeRaw("DELETE FROM persistence_effects WHERE source_id='default' AND kind='embedding' AND state IN ('queued','running')");
  });
}
/** Real admitted retrieval maintenance (B6 enrollment) of one default-source page; the native pump installs it. */
async function enroll(slug: string) {
  const body = `Original synthetic content for ${slug}`;
  const registration = await registerLocalWriter(engine, 'cli');
  await guardOff(async () => {
    await engine.putPage(slug, { type: 'note', title: slug, compiled_truth: body, timeline: '', frontmatter: {} }, { sourceId: 'default' });
    const unsealed = (await readProjectionSnapshot(engine, slug, 'default', { allowUnsealed: true }))!;
    await installPageProjection(engine, unsealed, [{ chunk_index: 0, chunk_text: body, chunk_source: 'compiled_truth' }], { seal: true });
    await engine.executeRaw("UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id='default' AND slug=$1", [slug]);
    await engine.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason) SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation'
      FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id='default' AND p.slug=$1 ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation'`, [slug]);
  });
  const admin = (params: Record<string, unknown>) => withVerifiedLocalRegistration(engine, registration, () => runPersistenceAdministration(engine, 'retrieval_rebuild', params));
  const preview = await admin({ action: 'preview', source_id: 'default', slug });
  const input: Record<string, unknown> = { ...preview, action: 'admit', request_id: randomUUID(), plan_sha256: 'a'.repeat(64),
    attempt_budget: { version: 1, max_page_attempts: 2, max_input_bytes: 1024 * 1024 } };
  delete input.provider_calls;
  await admin(input);
  const claimed = await claimNextWrite(engine, localHostId());
  if (!claimed) throw new Error('Missing native maintenance claim');
  expect((await publishMutation(engine, claimed, await prepareRetrievalMaintenance(engine, claimed), localHostId())).state).toBe('committed');
  await guardOff(() => rebuildPendingPageProjections(engine, 100));
}
/** Steal the cycle lock at the heartbeat that follows `phase`'s outcome commit (the next phase's fence must refuse). */
async function stealAfter(phase: ProtectedPhase) {
  await engine.executeRaw('CREATE TABLE IF NOT EXISTS d6_test_armed(x int)');
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d6_test_arm() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF NEW.filename LIKE '${PHASE_ARTIFACT_PREFIX}${phase}.outcome.%' THEN INSERT INTO d6_test_armed VALUES (1); END IF; RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d6_test_arm AFTER INSERT ON minion_attachments FOR EACH ROW EXECUTE FUNCTION d6_test_arm()');
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d6_test_steal() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF EXISTS (SELECT 1 FROM d6_test_armed) THEN
      DELETE FROM d6_test_armed;
      UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=NEW.id;
    END IF; RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d6_test_steal AFTER UPDATE OF ttl_expires_at ON gbrain_cycle_locks FOR EACH ROW EXECUTE FUNCTION d6_test_steal()');
}
async function dropSteal() {
  await engine.executeRaw('DROP TRIGGER IF EXISTS d6_test_arm ON minion_attachments');
  await engine.executeRaw('DROP TRIGGER IF EXISTS d6_test_steal ON gbrain_cycle_locks');
  await engine.executeRaw('DROP FUNCTION IF EXISTS d6_test_arm()');
  await engine.executeRaw('DROP FUNCTION IF EXISTS d6_test_steal()');
  await engine.executeRaw('DROP TABLE IF EXISTS d6_test_armed');
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
}
const d6 = (r: { phases: { phase: string; state: string; disposition?: string }[] }) => r.phases.filter(p => (D6 as readonly string[]).includes(p.phase));

// ── registration / coverage ─────────────────────────────────────────────────

test('D6 phases are registered in cycle order with verifiers; coverage names only other lanes as unverified', async () => {
  const order = (phases: readonly string[]) => phases.filter(p => (PROTECTED_PHASES as readonly string[]).includes(p));
  expect([...PROTECTED_PHASES] as string[]).toEqual(order(ALL_PHASES)); // cycle order, additive
  for (const phase of D6) expect(PROTECTED_PHASES).toContain(phase);
  const [cycle, global] = await protectedPhaseVerifierCoverage();
  expect(cycle.task).toBe('autopilot-cycle');
  for (const phase of D6) expect(cycle.verified).toContain(phase);
  for (const phase of cycle.unverified) expect(OTHER_LANES).toContain(phase);
  expect(global).toMatchObject({ task: 'autopilot-global-maintenance', verified: [] }); // no global adapter path (D3 follow-up)
});

// ── embed ───────────────────────────────────────────────────────────────────

test('embed: no stale work is a measured genuine skip; the verifier re-proves installation and fails on any stale chunk or open effect', async () => {
  await seedPage('default', 'd6-embed-a');
  await settleDefaultProjections();
  const f = await fixture('default');
  const job = await f.claim('embed-skip');
  const run = await f.control.runPhases(job.id, 'embed-skip');
  expect(run.state).toBe('completed');
  expect(d6(run)).toEqual([{ phase: 'embed', state: 'ran', disposition: 'no_stale_work' },
    { phase: 'schema-suggest', state: 'ran', disposition: 'suggested' }, { phase: 'purge', state: 'ran', disposition: 'held' }]);
  const outcome = (await outcomeOf(job.id, 'embed'))!;
  expect(outcome.measured).toMatchObject({ sourceId: 'default', profile: { signature: `${model}:${dimensions}`, dimensions },
    openEffects: 0, pendingProjections: 0, unsealedPages: 0, signatureMismatch: 0, committedPages: [], committedTruncated: false });
  expect(outcome.measured.sealedChunks).toBeGreaterThan(0);
  expect(outcome.measured.verifiedChunks).toBe(outcome.measured.sealedChunks);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('embed', b)).toBe(true);
  // Strict active-column proof: wrong model, missing hash, missing timestamp each fail; restoring passes.
  for (const corruption of ["model='other:model'", 'embedded_text_hash=NULL', 'embedded_at=NULL']) {
    await guardOff(() => engine.executeRaw(`UPDATE content_chunks c SET ${corruption} FROM pages p WHERE p.id=c.page_id AND p.slug='d6-embed-a'`));
    expect(await verifyPhase('embed', b)).toBe(false);
    await settleDefaultProjections();
    expect(await verifyPhase('embed', b)).toBe(true);
  }
  // New published content (an open embedding effect / pending projection) is native work: not proven.
  await seedPage('default', 'd6-embed-b');
  expect(await verifyPhase('embed', b)).toBe(false);
  await settleDefaultProjections();
  expect(await verifyPhase('embed', b)).toBe(true);
  // A recorded non-proof disposition never verifies, even when the brain is installed now.
  const restore = await rewriteOutcome(job.id, 'embed', o => ({ ...o, disposition: 'native_pending', measured: { ...o.measured, openEffects: 1 } }));
  expect(await verifyPhase('embed', b)).toBe(false);
  await restore();
  expect(await verifyPhase('embed', b)).toBe(true);
  expect(embedCalls).toBe(0); expect(chatCalls).toBe(0);
}, 120_000);

test('embed: enrolled maintenance is the native pump\'s work; the cycle records native_pending, then proves the pages the pump installed during the claim', async () => {
  await settleDefaultProjections();
  await enroll('d6-embed-enrolled');
  const f = await fixture('default');
  const job = await f.claim('embed-enrolled');
  const pending = await f.control.runPhases(job.id, 'embed-enrolled');
  expect(pending.state).toBe('completed');
  expect(d6(pending)[0]).toEqual({ phase: 'embed', state: 'ran', disposition: 'native_pending' });
  expect(await verifyPhase('embed', await bindingOf(job.id))).toBe(false);
  expect(embedCalls).toBe(0); // the cycle adapter never embeds
  // The native embed-backfill pump installs it (inside its own BudgetTracker) while the cycle claim is live.
  const backfill = await f.schedule({ sourceId: 'default' }, 'embed-backfill');
  expect((await runWorker(f.port(), backfill.id)).status).toBe('completed'); // its own worker process
  expect(embedCalls).toBeGreaterThan(0); expect(embedOutsideTracker).toBe(0);
  // Next claim generation of the same cycle job (fresh outcome) sees the committed effect.
  await engine.executeRaw("DELETE FROM minion_attachments WHERE job_id=$1 AND filename LIKE $2", [job.id, `${PHASE_ARTIFACT_PREFIX}embed.outcome.%`]);
  const again = await f.control.runPhases(job.id, 'embed-enrolled');
  expect(d6(again)[0]).toEqual({ phase: 'embed', state: 'ran', disposition: 'installed' });
  const [{ id: pageId }] = await engine.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug='d6-embed-enrolled'");
  expect((await outcomeOf(job.id, 'embed'))!.measured.committedPages).toEqual([Number(pageId)]);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('embed', b)).toBe(true);
  // The installed vector of a committed page is re-proven chunk by chunk.
  const column = quoteIdentifier((await resolveActiveEmbeddingColumnFromEngine(engine)).name);
  await guardOff(() => engine.executeRaw(`UPDATE content_chunks SET ${column}=NULL WHERE page_id=$1`, [pageId]));
  expect(await verifyPhase('embed', b)).toBe(false);
  // Only the per-page proof covers a committed NON-markdown page (the source-wide readiness counts markdown pages).
  await settleDefaultProjections();
  await guardOff(async () => {
    await engine.executeRaw("UPDATE pages SET page_kind='code' WHERE id=$1", [pageId]);
    await engine.executeRaw('UPDATE pages SET text_projection_revision=knowledge_revision,embedding_signature=$2 WHERE id=$1', [pageId, `${model}:${dimensions}`]);
  });
  expect(await verifyPhase('embed', b)).toBe(true);
  await guardOff(() => engine.executeRaw(`UPDATE content_chunks SET ${column}=NULL WHERE page_id=$1`, [pageId]));
  expect(await verifyPhase('embed', b)).toBe(false);
  // A SUBSEQUENT job (the page's effect predates it, so it is not a committed page there) still refuses the proof.
  const next = await f.claim('embed-next');
  expect(d6(await f.control.runPhases(next.id, 'embed-next'))[0]).toEqual({ phase: 'embed', state: 'ran', disposition: 'unsupported_kind_unverified' });
  expect((await outcomeOf(next.id, 'embed'))!.measured).toMatchObject({ committedPages: [], otherKindUnverified: 1 });
  expect(await verifyPhase('embed', await bindingOf(next.id))).toBe(false);
  // Chunks verified again but the code page's signature is not the profile's: only the per-page proof sees it.
  await settleDefaultProjections();
  expect(await verifyPhase('embed', b)).toBe(true);
  await guardOff(() => engine.executeRaw('UPDATE pages SET embedding_signature=NULL WHERE id=$1', [pageId]));
  expect(await verifyPhase('embed', b)).toBe(false);
}, 180_000);

test('embed: pages the pump commits AFTER the record are re-proven too (a fresh non-markdown page with a stale signature)', async () => {
  await settleDefaultProjections();
  const f = await fixture('default');
  const job = await f.claim('embed-fresh');
  expect(d6(await f.control.runPhases(job.id, 'embed-fresh'))[0]).toEqual({ phase: 'embed', state: 'ran', disposition: 'no_stale_work' });
  const b = await bindingOf(job.id);
  expect((await outcomeOf(job.id, 'embed'))!.measured.committedPages).toEqual([]);
  await enroll('d6-embed-late');
  const backfill = await f.schedule({ sourceId: 'default' }, 'embed-backfill');
  expect((await runWorker(f.port(), backfill.id)).status).toBe('completed');
  const [{ id: pageId }] = await engine.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug='d6-embed-late'");
  expect(await verifyPhase('embed', b)).toBe(true); // committed after the record, verified chunks: still installed
  // As a non-markdown page (outside B6's readiness) whose signature is not the profile's, only the per-page proof sees it.
  await guardOff(async () => {
    await engine.executeRaw("UPDATE pages SET page_kind='code' WHERE id=$1", [pageId]);
    await engine.executeRaw('UPDATE pages SET text_projection_revision=knowledge_revision,embedding_signature=NULL WHERE id=$1', [pageId]);
  });
  expect(await verifyPhase('embed', b)).toBe(false);
  await guardOff(() => engine.executeRaw('UPDATE pages SET embedding_signature=$2 WHERE id=$1', [pageId, `${model}:${dimensions}`]));
  expect(await verifyPhase('embed', b)).toBe(true);
}, 180_000);

test('embed: a live non-markdown page that is unsealed or carries a stale signature refuses the proof (not covered by projection jobs)', async () => {
  const id = await seedPage('default', 'd6-code-page', {}, 'code');
  await guardOff(() => engine.executeRaw("UPDATE pages SET page_kind='code' WHERE id=$1", [id]));
  await settleDefaultProjections();
  await guardOff(() => engine.executeRaw("INSERT INTO content_chunks(page_id,chunk_index,chunk_text,chunk_source) VALUES($1,0,'d6 code chunk','compiled_truth') ON CONFLICT DO NOTHING", [id]));
  await settleDefaultProjections();
  await guardOff(() => engine.executeRaw('UPDATE pages SET text_projection_revision=knowledge_revision WHERE id=$1', [id]));
  const f = await fixture('default');
  const job = await f.claim('embed-kind');
  expect(d6(await f.control.runPhases(job.id, 'embed-kind'))[0]).toEqual({ phase: 'embed', state: 'ran', disposition: 'no_stale_work' });
  const b = await bindingOf(job.id);
  expect(await verifyPhase('embed', b)).toBe(true);
  // Stale signature, chunks still verify, no projection job: refused.
  await guardOff(() => engine.executeRaw('UPDATE pages SET embedding_signature=NULL WHERE id=$1', [id]));
  expect(await verifyPhase('embed', b)).toBe(false);
  await guardOff(() => engine.executeRaw('UPDATE pages SET embedding_signature=$2 WHERE id=$1', [id, `${model}:${dimensions}`]));
  expect(await verifyPhase('embed', b)).toBe(true);
  // Unsealed (projection revision behind) with hash-matching chunks and NO pending projection job: refused.
  await guardOff(async () => {
    await engine.executeRaw('UPDATE pages SET text_projection_revision=NULL WHERE id=$1', [id]);
    await engine.executeRaw("DELETE FROM page_projection_jobs WHERE slug='d6-code-page'");
  });
  expect((await engine.executeRaw("SELECT 1 FROM page_projection_jobs WHERE slug='d6-code-page'")).length).toBe(0);
  expect(await verifyPhase('embed', b)).toBe(false);
}, 120_000);

test('embed: the pure disposition rule (unconfigured, pending, unenrolled, truncated)', () => {
  const base: EmbedMeasurement = { sourceId: 'default', profile: { signature: 'm:3', column: 'embedding', dimensions: 3 }, openEffects: 0,
    pendingProjections: 0, sealedChunks: 2, verifiedChunks: 2, unsealedPages: 0, signatureMismatch: 0, otherKindUnverified: 0,
    committedPages: [], committedTruncated: false };
  expect(embedDisposition(base)).toBe('no_stale_work');
  expect(embedDisposition({ ...base, committedPages: [7] })).toBe('installed');
  expect(embedDisposition({ ...base, profile: null })).toBe('embedding_unconfigured');
  expect(embedDisposition({ ...base, openEffects: 1 })).toBe('native_pending');
  expect(embedDisposition({ ...base, pendingProjections: 1 })).toBe('native_pending');
  expect(embedDisposition({ ...base, unsealedPages: 1 })).toBe('native_pending');
  expect(embedDisposition({ ...base, verifiedChunks: 1 })).toBe('stale_unenrolled');
  expect(embedDisposition({ ...base, signatureMismatch: 1 })).toBe('stale_unenrolled');
  expect(embedDisposition({ ...base, sealedChunks: null, verifiedChunks: null })).toBe('stale_unenrolled');
  expect(embedDisposition({ ...base, committedTruncated: true })).toBe('stale_unenrolled');
  expect(embedDisposition({ ...base, otherKindUnverified: 1 })).toBe('unsupported_kind_unverified');
  expect(embedDisposition({ ...base, otherKindUnverified: null })).toBe('unsupported_kind_unverified');
});

// ── schema-suggest ──────────────────────────────────────────────────────────

test('schema-suggest: bounded candidate artifact under the reserved prefix, remote read projection, no provider call, no local audit write', async () => {
  for (let i = 0; i < 5; i++) await seedPage('default', `d6-projects/p${i}`);
  for (let i = 0; i < 5; i++) await seedPage('default', `d6-secret/s${i}`, { visibility: 'private' });
  const auditDir = resolveAuditDir();
  const auditBefore = existsSync(auditDir) ? readdirSync(auditDir).filter(n => n.startsWith('schema-events-')) : [];
  const f = await fixture('default');
  const job = await f.claim('suggest');
  expect((await f.control.runPhases(job.id, 'suggest')).state).toBe('completed');
  const outcome = (await outcomeOf(job.id, 'schema-suggest'))!;
  expect(outcome.disposition).toBe('suggested');
  const candidates = outcome.artifact.candidates;
  expect(outcome.artifact.sha256).toBe(sha256(Buffer.from(stableJson(candidates))));
  expect(candidates).toMatchObject({ sourceId: 'default', excludePrivate: true });
  const prefixes = candidates.candidate.page_types.flatMap((t: { path_prefixes: string[] }) => t.path_prefixes);
  expect(prefixes).toContain('d6-projects/');
  expect(prefixes).not.toContain('d6-secret/'); // private pages never shape the artifact
  // Same library, same projection: the artifact is exactly the native suggestion for world pages.
  const native = await runSuggest(engine, { sourceId: 'default', excludePrivate: true });
  expect(candidates.suggestions).toEqual(native.suggestions);
  expect(outcome.suggestions).toBe(native.suggestions.length);
  expect((await artifacts(job.id)).filter(n => n.includes('schema-suggest'))).toEqual([outcomeFile('schema-suggest', (await bindingOf(job.id)).generation)]);
  expect(chatCalls).toBe(0);
  expect(existsSync(auditDir) ? readdirSync(auditDir).filter(n => n.startsWith('schema-events-')) : []).toEqual(auditBefore);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('schema-suggest', b)).toBe(true);
  // The trigger is re-measured: a new qualifying cluster makes the record stale.
  for (let i = 0; i < 5; i++) await seedPage('default', `d6-later/l${i}`);
  expect(await verifyPhase('schema-suggest', b)).toBe(false);
  await guardOff(() => engine.executeRaw("DELETE FROM pages WHERE source_id='default' AND slug LIKE 'd6-later/%'"));
  expect(await verifyPhase('schema-suggest', b)).toBe(true);
  // A tampered artifact (digest no longer matches its content) never verifies.
  const restore = await rewriteOutcome(job.id, 'schema-suggest', o => { o.artifact.candidates.totalPages += 1; return o; });
  expect(await verifyPhase('schema-suggest', b)).toBe(false);
  await restore();
  expect(await verifyPhase('schema-suggest', b)).toBe(true);
  // The digest guard alone: content still re-measures identically, only the recorded digest / size is wrong.
  for (const edit of [(o: any) => { o.artifact.sha256 = 'f'.repeat(64); return o; }, (o: any) => { o.artifact.bytes += 1; return o; }]) {
    const undo = await rewriteOutcome(job.id, 'schema-suggest', edit);
    expect(await verifyPhase('schema-suggest', b)).toBe(false);
    await undo();
  }
  expect(await verifyPhase('schema-suggest', b)).toBe(true);
}, 120_000);

test('artifact budgets are derived from MAX_ARTIFACT_BYTES: worst-case records fit, oversized ones are recorded (never thrown)', () => {
  const header = (phase: ProtectedPhase) => phaseHeader(phase, { jobId: 2147483647, requestId: randomUUID(), task: 'autopilot-cycle', queue: 'default',
    clientId: 'c'.repeat(64), sourceId: 's'.repeat(64), sourceIncarnation: randomUUID(), inputDigest: 'a'.repeat(64), policyDigest: 'b'.repeat(64),
    generation: '9223372036854775807', deadlineAtMs: null });
  const size = (v: unknown) => Buffer.byteLength(stableJson(v));
  // schema-suggest: exactly at the candidate budget fits; one byte over is `oversized` with no artifact.
  const candidates = (pad: number): SchemaSuggestCandidates => ({ ...header('schema-suggest'), sourceId: 'default', excludePrivate: true, totalPages: 1,
    typedPages: 0, untypedPages: 1, suggestions: [], candidate: { api_version: 'gbrain-schema-pack-v1', name: 'detected-candidate', version: '0.0.1',
      description: 'x'.repeat(pad), page_types: [], takes_kinds: [] } } as never);
  const pad = SCHEMA_SUGGEST_ARTIFACT_BYTES - size(candidates(0));
  expect(size(candidates(pad))).toBe(SCHEMA_SUGGEST_ARTIFACT_BYTES);
  const atCap = schemaSuggestOutcome(header('schema-suggest'), candidates(pad));
  expect(atCap.disposition).toBe('suggested'); expect(size(atCap)).toBeLessThanOrEqual(MAX_ARTIFACT_BYTES);
  const over = schemaSuggestOutcome(header('schema-suggest'), candidates(pad + 1));
  expect(over).toMatchObject({ disposition: 'oversized', artifact: null }); expect(size(over)).toBeLessThanOrEqual(MAX_ARTIFACT_BYTES);
  // purge: the derived tombstone limit at its widest ids fits; twice that is recorded held_unproven without the proof.
  const purgeOutcome = (n: number): PurgeOutcome => ({ ...header('purge'), disposition: 'held',
    classes: purgeDecisions(HOLD).map(d => ({ ...d, purged: 0 })),
    pages: { tombstones: Array(n).fill(2147483647), window: null },
    volunteer: { present: true, held: { count: 2147483647, maxId: '9223372036854775807' }, window: null } });
  const widest = fitPurgeOutcome(purgeOutcome(PURGE_PROOF_LIMIT));
  expect(widest.disposition).toBe('held'); expect(size(widest)).toBeLessThanOrEqual(MAX_ARTIFACT_BYTES);
  const tooMany = fitPurgeOutcome(purgeOutcome(PURGE_PROOF_LIMIT * 2));
  expect(tooMany).toMatchObject({ disposition: 'held_unproven', pages: { tombstones: null } });
  expect(size(tooMany)).toBeLessThanOrEqual(MAX_ARTIFACT_BYTES);
});

// ── purge ───────────────────────────────────────────────────────────────────

test('purge under hold: per-class decisions recorded, nothing deleted, other sources untouched; the verifier proves the hold still holds', async () => {
  const old = await tombstone('default', 'd6-old', 400);
  const young = await tombstone('default', 'd6-young', 1);
  const other = await tombstone(pool[0], 'd6-other', 400);
  await volunteer('default', 'd6-v1', 5000); await volunteer('default', 'd6-v2', 1);
  const f = await fixture('default');
  const job = await f.claim('hold');
  expect((await f.control.runPhases(job.id, 'hold')).state).toBe('completed');
  const outcome = (await outcomeOf(job.id, 'purge'))!;
  expect(outcome.disposition).toBe('held');
  expect(outcome.classes).toEqual(RETENTION_CLASSES.map(dataClass => ({ dataClass, status: 'retention-held', hours: null,
    scope: PURGE_SCOPED_CLASSES.includes(dataClass) ? 'bound-source' : 'out_of_scope', purged: 0 })));
  expect([...outcome.pages.tombstones].sort()).toEqual([old, young].sort());
  expect(outcome.pages.window).toBeNull();
  expect(outcome.volunteer).toMatchObject({ present: true, held: { count: 2 }, window: null });
  for (const id of [old, young, other]) expect(await pageExists(id)).toBe(true);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('purge', b)).toBe(true);
  // A restore is not a deletion; a hard delete of a recorded tombstone is.
  await coordinated('default', tx => tx.executeRaw('UPDATE pages SET deleted_at=NULL WHERE id=$1', [young]));
  expect(await verifyPhase('purge', b)).toBe(true);
  await guardOff(() => engine.executeRaw('DELETE FROM pages WHERE id=$1', [old]));
  expect(await verifyPhase('purge', b)).toBe(false);
}, 120_000);

test('purge verifier: the policy still in force must equal the record; a volunteer row deleted under hold is detected', async () => {
  await tombstone('default', 'd6-keep', 400);
  await volunteer('default', 'd6-v', 5000);
  const f = await fixture('default');
  const job = await f.claim('policy');
  expect((await f.control.runPhases(job.id, 'policy')).state).toBe('completed');
  const b = await bindingOf(job.id);
  expect(await verifyPhase('purge', b)).toBe(true);
  // An out-of-scope class gaining a window changes nothing deleted here, but the record is no longer the policy in force.
  const CHECKPOINTS: RetentionPolicy = { ...WINDOW, classes: { checkpoints: { hours: 168, backupRecoveryDependency: 'synthetic' } } } as RetentionPolicy;
  for (const changed of [() => ({ policy: CHECKPOINTS }), () => ({ policy: WINDOW }), () => ({ policy: HOLD, problem: 'untrusted' as const }),
    () => ({ policy: HOLD, problem: 'missing' as const }), () => { throw new Error('unreadable'); }]) {
    policyHook = changed;
    expect(await verifyPhase('purge', b)).toBe(false);
  }
  policyHook = () => ({ policy: HOLD });
  expect(await verifyPhase('purge', b)).toBe(true);
  expect(await engine.transaction(tx => verifyProtectedPhase('purge', tx, b, undefined))).toBe(false); // no owner policy source: unproven
  // Records that claim a purge under hold, or a changed scope, are not proof.
  for (const edit of [(o: any) => { o.classes[0].purged = 1; return o; }, (o: any) => { o.classes[3].scope = 'bound-source'; return o; },
    (o: any) => ({ ...o, disposition: 'backlog' })]) {
    const restore = await rewriteOutcome(job.id, 'purge', edit);
    expect(await verifyPhase('purge', b)).toBe(false);
    await restore();
  }
  await engine.executeRaw("DELETE FROM context_volunteer_events WHERE source_id='default'");
  expect(await verifyPhase('purge', b)).toBe(false);
}, 120_000);

test('purge refuses (parks before ANY adapter) when the operator policy is missing, untrusted, malformed or unbound', async () => {
  expect(readProtectedRetentionPolicy(undefined)).toEqual({ refusal: 'purge_policy_unbound' });
  const f = await fixture('default');
  for (const [problem, reason] of [['missing', 'purge_policy_missing'], ['untrusted', 'purge_policy_untrusted'],
    ['malformed', 'purge_policy_malformed'], ['unverifiable-platform', 'purge_policy_unverifiable_platform']] as const) {
    policyHook = () => ({ policy: HOLD, problem });
    const job = await f.claim(`refuse-${problem}`);
    expect(await f.control.runPhases(job.id, `refuse-${problem}`)).toMatchObject({ state: 'parked', reason });
    expect(await artifacts(job.id)).toEqual([]); // no adapter ran
    await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [job.id]);
  }
  for (const [name, policy] of [['shape', { version: 1, state: 'approved-window' }],
    ['no-hours', { ...WINDOW, classes: { pages: { backupRecoveryDependency: 'synthetic' } } }]] as const) {
    policyHook = () => ({ policy: policy as never }); // a window without hours is malformed, never an eternal policy change
    const job = await f.claim(`refuse-${name}`);
    expect(await f.control.runPhases(job.id, `refuse-${name}`)).toMatchObject({ state: 'parked', reason: 'purge_policy_malformed' });
    expect(await artifacts(job.id)).toEqual([]);
    await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [job.id]);
  }
  // The pump's preflight on an engine with no bound policy source.
  const unbound = await createOperatorEngine({ engine: 'pglite' } as never);
  expect(plannedPurgeRefusal(unbound, ['lint', 'purge'])).toBe('purge_policy_unbound');
  expect(plannedPurgeRefusal(unbound, ['lint'])).toBeNull();
}, 120_000);

test('policyFileFingerprint binds the root file\'s identity and bytes (rewrite, replace and symlink are all changes)', () => {
  const dir = mkdtempSync(join(process.env.TMPDIR ?? '/tmp', 'd6-policy-'));
  try {
    const file = join(dir, 'policy.json');
    writeFileSync(file, stableJson(HOLD));
    const first = policyFileFingerprint(file)!;
    expect(first).toMatchObject({ size: stableJson(HOLD).length });
    expect(policyFileFingerprint(file)).toEqual(first);
    writeFileSync(file, stableJson(WINDOW));
    expect(policyFileFingerprint(file)!.sha256).not.toBe(first.sha256);
    const replaced = join(dir, 'next.json'); writeFileSync(replaced, stableJson(WINDOW)); renameSync(replaced, file);
    expect(policyFileFingerprint(file)!.ino).not.toBe(first.ino);
    const link = join(dir, 'link.json'); symlinkSync(file, link);
    expect(policyFileFingerprint(link)).toBeNull();
    expect(policyFileFingerprint(join(dir, 'missing.json'))).toBeNull();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test.skipIf(!realVolunteerOnly)('purge: E2\'s volunteer-only 2160 h window — decisions and withAutomaticRetention agree; pages stay held with their proof', async () => {
  policyHook = null; // the real root-owned loader
  const hours = realClasses['volunteer-telemetry']!.hours;
  const kept = await tombstone('default', 'd6-held-tomb', 10_000);
  await volunteer('default', 'd6-v-expired', hours + 1); await volunteer('default', 'd6-v-recent', hours - 1);
  await volunteer(pool[1], 'd6-v-other-expired', hours + 1);
  const f = await fixture('default');
  const job = await f.claim('volunteer-only');
  expect((await f.control.runPhases(job.id, 'volunteer-only')).state).toBe('completed'); // no purge_policy_changed
  const outcome = (await outcomeOf(job.id, 'purge'))!;
  expect(outcome.disposition).toBe('purged');
  expect(outcome.classes.find((c: any) => c.dataClass === 'volunteer-telemetry')).toMatchObject({ status: 'approved-window', hours, purged: 1 });
  expect(outcome.classes.find((c: any) => c.dataClass === 'pages')).toMatchObject({ status: 'retention-held', purged: 0 });
  expect(outcome.pages).toMatchObject({ window: null }); expect(outcome.pages.tombstones).toContain(kept);
  expect(await pageExists(kept)).toBe(true);
  expect((await engine.executeRaw("SELECT slug FROM context_volunteer_events WHERE slug LIKE 'd6-v-%' ORDER BY slug")).map((r: any) => r.slug))
    .toEqual(['d6-v-other-expired', 'd6-v-recent']);
  expect(await verifyPhase('purge', await bindingOf(job.id))).toBe(true);
}, 120_000);

test.skipIf(realWindow)('purge: a window the root-owned policy does not grant parks at the delete and deletes nothing (native: file missing)', async () => {
  const old = await tombstone('default', 'd6-old-window', 400);
  const f = await fixture('default');
  policyHook = () => ({ policy: WINDOW }); // the owner source claims a window...
  const job = await f.claim('fake-window');
  // ...but withAutomaticRetention reads the real file (missing here): rolled back, parked, nothing recorded.
  expect(await f.control.runPhases(job.id, 'fake-window')).toMatchObject({ state: 'parked', reason: 'purge_policy_changed' });
  expect(await pageExists(old)).toBe(true);
  expect(await artifacts(job.id)).not.toContain(outcomeFile('purge', (await bindingOf(job.id)).generation));
}, 120_000);

test.skipIf(!realWindow)('purge: the mounted approved window deletes only the bound source\'s expired rows; the verifier proves the cutoff', async () => {
  policyHook = null; // the real root-owned loader
  const policy = realPolicy.policy as Extract<RetentionPolicy, { state: 'approved-window' }>;
  const pagesHours = policy.classes.pages!.hours;
  const old = await tombstone('default', 'd6-expired', pagesHours + 1);
  const young = await tombstone('default', 'd6-fresh', pagesHours - 1);
  const other = await tombstone(pool[1], 'd6-other-expired', pagesHours + 1);
  const volunteerHours = policy.classes['volunteer-telemetry']?.hours;
  if (volunteerHours) { await volunteer('default', 'd6-v-old', volunteerHours + 1); await volunteer('default', 'd6-v-new', 1); await volunteer(pool[1], 'd6-v-other', volunteerHours + 1); }
  const f = await fixture('default');
  const job = await f.claim('window');
  expect((await f.control.runPhases(job.id, 'window')).state).toBe('completed');
  const outcome = (await outcomeOf(job.id, 'purge'))!;
  expect(outcome.disposition).toBe('purged');
  expect(outcome.classes).toEqual(purgeDecisions(policy).map(d => ({ ...d,
    purged: d.dataClass === 'pages' ? 1 : d.dataClass === 'volunteer-telemetry' && volunteerHours ? 1 : 0 })));
  expect(outcome.pages.window).toMatchObject({ purged: [old], remaining: 0 });
  expect(await pageExists(old)).toBe(false);
  expect(await pageExists(young)).toBe(true);
  expect(await pageExists(other)).toBe(true); // another source's expired tombstone is out of scope
  if (volunteerHours) {
    expect(outcome.volunteer.window).toMatchObject({ purged: 1, remaining: 0 });
    expect((await engine.executeRaw("SELECT slug FROM context_volunteer_events WHERE slug LIKE 'd6-v-%' ORDER BY slug")).map((r: any) => r.slug))
      .toEqual(['d6-v-new', 'd6-v-other']);
  }
  const b = await bindingOf(job.id);
  expect(await verifyPhase('purge', b)).toBe(true);
  // The window record must be internally consistent: class counts equal the purged rows, no hold proof beside it.
  for (const edit of [(o: any) => { o.classes[0].purged += 1; return o; }, (o: any) => { o.pages.tombstones = []; return o; },
    ...(volunteerHours ? [(o: any) => { o.classes[RETENTION_CLASSES.indexOf('volunteer-telemetry')].purged += 1; return o; }] : [])]) {
    const undo = await rewriteOutcome(job.id, 'purge', edit);
    expect(await verifyPhase('purge', b)).toBe(false);
    await undo();
  }
  expect(await verifyPhase('purge', b)).toBe(true);
  // A tombstone older than the recorded cutoff that is still present is unfinished work.
  await coordinated('default', tx => tx.executeRaw("UPDATE pages SET deleted_at=now()-interval '10000 hours' WHERE id=$1", [young]));
  expect(await verifyPhase('purge', b)).toBe(false);
}, 120_000);

/** A tombstone with dependents: a version, a tag, a chunk and an inbound cross-source link. */
async function richTombstone(sourceId: string, slug: string, ageHours: number, linkFrom: string) {
  const id = await seedPage(sourceId, slug);
  await coordinated(sourceId, async tx => { await tx.createVersion(slug, { sourceId }); await tx.addTag(slug, 'd6-tag', { sourceId }); });
  await guardOff(() => engine.executeRaw(`INSERT INTO content_chunks(page_id,chunk_index,chunk_text,chunk_source) VALUES($1,0,'d6 chunk','compiled_truth')`, [id]));
  await coordinated(pool[3], tx => tx.addLink(linkFrom, slug, 'synthetic', 'mentions', undefined, undefined, undefined, { fromSourceId: pool[3], toSourceId: sourceId }));
  await coordinated(sourceId, tx => tx.executeRaw("UPDATE pages SET deleted_at=now()-($1::double precision*interval '1 hour') WHERE id=$2", [ageHours, id]));
  return id;
}
/** Rows still referencing a page id, per table/column that names a page. */
async function residue(pageId: number) {
  const cols = await engine.executeRaw<{ t: string; c: string }>(`SELECT table_name AS t, column_name AS c FROM information_schema.columns
    WHERE table_schema=current_schema() AND column_name IN ('page_id','from_page_id','to_page_id') ORDER BY 1,2`);
  const out: Record<string, number> = {};
  for (const { t, c } of cols) out[`${t}.${c}`] = Number((await engine.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM ${t} WHERE ${c}=$1`, [pageId]))[0].n);
  return out;
}

test.skipIf(!realWindow)('purge: the bound-source delete leaves the same residue as engine.purgeDeletedPages (the legacy path) on a twin page', async () => {
  policyHook = null;
  const hours = (realPolicy.policy as Extract<RetentionPolicy, { state: 'approved-window' }>).classes.pages!.hours;
  await seedPage(pool[3], 'd6-linker');
  const viaAdapter = await richTombstone('default', 'd6-eq-adapter', hours + 1, 'd6-linker');
  const viaEngine = await richTombstone(pool[1], 'd6-eq-engine', hours + 1, 'd6-linker');
  expect(await residue(viaAdapter)).toEqual(await residue(viaEngine)); // same dependents before
  const f = await fixture('default');
  const job = await f.claim('equivalence');
  expect((await f.control.runPhases(job.id, 'equivalence')).state).toBe('completed');
  expect(await pageExists(viaAdapter)).toBe(false); expect(await pageExists(viaEngine)).toBe(true); // bound source only
  // The legacy path is brain-wide: it may also remove earlier tests' expired tombstones in other pool sources.
  const legacy = await engine.transaction(tx => withCoordinatedWrite(tx, [...pool, 'default'],
    () => withAutomaticRetention('pages', h => tx.purgeDeletedPages(h))));
  expect('slugs' in legacy ? legacy.slugs : []).toContain('d6-eq-engine');
  const after = await residue(viaAdapter);
  expect(after).toEqual(await residue(viaEngine));
  expect(Object.values(after).every(n => n === 0)).toBe(true);
  expect((await engine.executeRaw("SELECT 1 FROM pages WHERE source_id=$1 AND slug='d6-linker'", [pool[3]])).length).toBe(1);
}, 120_000);

test.skipIf(!realWindow)('purge: HOLD taking effect between authorization and the DELETE deletes nothing (re-read immediately before the statement)', async () => {
  const old = await tombstone('default', 'd6-flip', (realPolicy.policy as any).classes.pages.hours + 1);
  const f = await fixture('default');
  // Owner source grants the root file's PAGES window only (volunteer held), so the pages pre-DELETE re-read is the
  // one place a later HOLD can be seen. Reads: preflight, adapter decision, pages authorization, pages pre-DELETE re-read.
  const window = realPolicy.policy as Extract<RetentionPolicy, { state: 'approved-window' }>;
  const pagesOnly: RetentionPolicy = { ...window, classes: { pages: window.classes.pages } };
  let reads = 0;
  policyHook = () => (++reads <= 3 ? { policy: pagesOnly } : { policy: HOLD });
  const job = await f.claim('flip');
  expect(await f.control.runPhases(job.id, 'flip')).toMatchObject({ state: 'parked', reason: 'purge_policy_changed' });
  expect(reads).toBe(4);
  expect(await pageExists(old)).toBe(true);
  expect(await artifacts(job.id)).not.toContain(outcomeFile('purge', (await bindingOf(job.id)).generation));
}, 120_000);

/** The real fixture with ONLY its pages window, so the pages checks are the only places a later change is seen. */
const pagesOnly = (): RetentionPolicy => ({ ...(realPolicy.policy as any), classes: { pages: (realPolicy.policy as any).classes.pages } });

test.skipIf(BACKEND !== 'postgres' || !realWindow)('purge: a DELETE blocked on another transaction\'s row lock that outlives a HOLD install commits nothing (PostgreSQL)', async () => {
  const f = await fixture('default');
  let hold = false;
  policyHook = () => ({ policy: hold ? HOLD : pagesOnly() });
  const job = await f.claim('blocked');
  expect((await f.control.runPhases(job.id, 'blocked')).state).toBe('completed'); // every other phase recorded; nothing to purge yet
  const id = await tombstone('default', 'd6-blocked', (realPolicy.policy as any).classes.pages.hours + 1);
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [job.id, outcomeFile('purge', (await bindingOf(job.id)).generation)]);
  let release!: () => void; const gate = new Promise<void>(r => { release = r; });
  let holding!: () => void; const held = new Promise<void>(r => { holding = r; });
  // Another transaction locks the (still eligible) tombstone and does NOT change it.
  const locker = engine.transaction(async tx => { await tx.executeRaw('SELECT id FROM pages WHERE id=$1 FOR UPDATE', [id]); holding(); await gate; });
  await held;
  const run = f.control.runPhases(job.id, 'blocked');
  let waited = false;
  for (let i = 0; i < 400 && !waited; i++) {
    const [w] = await engine.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pg_stat_activity
      WHERE datname=current_database() AND wait_event_type='Lock' AND query ILIKE 'DELETE FROM pages%'`);
    waited = Number(w.n) > 0; if (!waited) await Bun.sleep(25);
  }
  hold = true; // the operator installs HOLD while the DELETE waits
  release(); await locker;
  expect(waited).toBe(true);
  expect(await run).toMatchObject({ state: 'parked', reason: 'purge_policy_changed' });
  expect(await pageExists(id)).toBe(true);
  expect(await artifacts(job.id)).not.toContain(outcomeFile('purge', (await bindingOf(job.id)).generation));
}, 120_000);

test.skipIf(!realWindow)('purge: the root policy file replaced mid-transaction (same policy, new identity) refuses the DELETE (fingerprint)', async () => {
  const dir = mkdtempSync(join(process.env.TMPDIR ?? '/tmp', 'd6-root-'));
  try {
    const file = join(dir, 'policy.json');
    writeFileSync(file, readFileSync('/etc/gbrain/retention-policy.json')); // same bytes as the trusted root file
    __setD6PolicyFileForTests(file);
    const old = await tombstone('default', 'd6-replaced', (realPolicy.policy as any).classes.pages.hours + 1);
    const f = await fixture('default');
    let reads = 0; // preflight, adapter decision, then the pages authorization: the file is replaced right after it
    policyHook = () => {
      if (++reads === 3) { const next = join(dir, 'next.json'); writeFileSync(next, readFileSync(file)); renameSync(next, file); }
      return { policy: pagesOnly() };
    };
    const job = await f.claim('replaced');
    expect(await f.control.runPhases(job.id, 'replaced')).toMatchObject({ state: 'parked', reason: 'purge_policy_changed' });
    expect(reads).toBeGreaterThanOrEqual(4);
    expect(await pageExists(old)).toBe(true);
  } finally { __setD6PolicyFileForTests(null); rmSync(dir, { recursive: true, force: true }); }
}, 120_000);

test.skipIf(!realWindow)('purge: the decision is the policy parsed on the fingerprinted fd; bytes that differ from the trusted loader\'s policy refuse', async () => {
  const dir = mkdtempSync(join(process.env.TMPDIR ?? '/tmp', 'd6-root-'));
  try {
    const file = join(dir, 'policy.json');
    const diverged = structuredClone(realPolicy.policy) as any; // same pages window, a different OTHER class
    diverged.classes.checkpoints = { hours: 999, backupRecoveryDependency: 'diverged copy' };
    writeFileSync(file, JSON.stringify(diverged));
    __setD6PolicyFileForTests(file);
    const old = await tombstone('default', 'd6-diverged', (realPolicy.policy as any).classes.pages.hours + 1);
    const f = await fixture('default');
    policyHook = () => ({ policy: pagesOnly() });
    const job = await f.claim('diverged');
    expect(await f.control.runPhases(job.id, 'diverged')).toMatchObject({ state: 'parked', reason: 'purge_policy_changed' });
    expect(await pageExists(old)).toBe(true);
  } finally { __setD6PolicyFileForTests(null); rmSync(dir, { recursive: true, force: true }); }
}, 120_000);

test.skipIf(BACKEND !== 'postgres' || !realWindow)('purge: a restore that commits while the batch waits on its row lock is not deleted (PostgreSQL)', async () => {
  policyHook = null;
  const f = await fixture('default');
  const job = await f.claim('race');
  expect((await f.control.runPhases(job.id, 'race')).state).toBe('completed'); // every other phase recorded; nothing to purge yet
  const id = await tombstone('default', 'd6-race', (realPolicy.policy as any).classes.pages.hours + 1);
  await engine.executeRaw('DELETE FROM minion_attachments WHERE job_id=$1 AND filename=$2', [job.id, outcomeFile('purge', (await bindingOf(job.id)).generation)]);
  let release!: () => void; const gate = new Promise<void>(r => { release = r; });
  let holding!: () => void; const held = new Promise<void>(r => { holding = r; });
  const restore = engine.transaction(tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.executeRaw('UPDATE pages SET deleted_at=NULL WHERE id=$1', [id]); holding(); await gate; }));
  await held;
  const run = f.control.runPhases(job.id, 'race'); // only purge runs: the others replay
  let waited = false;
  for (let i = 0; i < 400 && !waited; i++) {
    const [w] = await engine.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pg_stat_activity
      WHERE datname=current_database() AND wait_event_type='Lock' AND query ILIKE 'DELETE FROM pages%'`);
    waited = Number(w.n) > 0; if (!waited) await Bun.sleep(25);
  }
  release(); await restore;
  expect(waited).toBe(true); // the purge DELETE really waited on the restore's row lock
  expect((await run).state).toBe('completed');
  expect(await pageExists(id)).toBe(true);
  const outcome = (await outcomeOf(job.id, 'purge'))!;
  expect(outcome.pages.window.purged).not.toContain(id);
  expect((await engine.executeRaw<{ deleted_at: unknown }>('SELECT deleted_at FROM pages WHERE id=$1', [id]))[0].deleted_at).toBeNull();
}, 120_000);

// ── pause / fencing ─────────────────────────────────────────────────────────

test('pause: the pump parks before any write unless every D6 phase is allowed; allowing all of them runs them', async () => {
  const f = await fixture('default');
  const job = await f.claim('pause');
  for (const missing of D6) {
    const paused = f.port(pauseOf(ALL_PHASES.filter(p => p !== missing)));
    expect(await paused.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await paused.runPhases(job.id, 'pause')).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(await artifacts(job.id)).toEqual([]);
  const allowed = f.port(pauseOf([...ALL_PHASES]));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  const run = await allowed.runPhases(job.id, 'pause');
  expect(run.state).toBe('completed');
  expect(d6(run).map(p => p.state)).toEqual(['ran', 'ran', 'ran']);
}, 120_000);

test('fencing: a cycle-lock takeover before each D6 phase refuses its transaction and records nothing', async () => {
  const f = await fixture('default');
  for (const [before, target] of [['skillopt', 'embed'], ['orphans', 'schema-suggest'], ['schema-suggest', 'purge']] as const) {
    await stealAfter(before);
    try {
      const job = await f.claim(`steal-${target}`);
      expect(await f.control.runPhases(job.id, `steal-${target}`)).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
      const files = await artifacts(job.id);
      const gen = (await bindingOf(job.id)).generation;
      expect(files).toContain(outcomeFile(before, gen));
      expect(files).not.toContain(outcomeFile(target, gen));
      await engine.executeRaw('DELETE FROM minion_jobs WHERE id=$1', [job.id]);
    } finally { await dropSteal(); }
  }
}, 180_000);

// ── freshness ───────────────────────────────────────────────────────────────

test('freshness: with the production verifiers a non-default source stamps only once no phase is unverified (until D5 lands: none)', async () => {
  const [cycle] = await protectedPhaseVerifierCoverage();
  expect(cycle.unverified.every(p => OTHER_LANES.includes(p))).toBe(true);
  const f = await fixture(pool[2]);
  const before = await sourceConfig(f.sourceId); // captured BEFORE any phase runs
  const job = await f.claim('fresh');
  expect((await f.control.runPhases(job.id, 'fresh')).state).toBe('completed');
  expect(await f.control.completeJob(job.id, 'fresh', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  const after = await sourceConfig(f.sourceId);
  if (cycle.unverified.length) expect(after).toEqual(before);
  else expect(after.last_source_cycle_at).not.toBe(before.last_source_cycle_at);
  console.log('D6_FRESHNESS_STAMP', JSON.stringify({ unverified: cycle.unverified, stamped: after.last_source_cycle_at !== before.last_source_cycle_at }));
}, 120_000);

test('freshness positive (seam fills the unbuilt lanes): a fully verified non-default source stamps a NEW source-cycle freshness', async () => {
  fillMissing = true;
  const f = await fixture(pool[2]);
  const before = await sourceConfig(f.sourceId); // captured BEFORE any phase runs
  const job = await f.claim('fresh-pos');
  expect((await f.control.runPhases(job.id, 'fresh-pos')).state).toBe('completed');
  const b = await bindingOf(job.id);
  for (const phase of SOURCE_FRESHNESS_PHASES) expect(await verifyPhase(phase as ProtectedPhase, b)).toBe(true);
  for (const phase of D6) expect(await verifyPhase(phase, b)).toBe(true); // excluded by the source plan: genuine exclusion
  expect(await f.control.completeJob(job.id, 'fresh-pos', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  const after = await sourceConfig(f.sourceId);
  expect(typeof after.last_source_cycle_at).toBe('string');
  expect(after.last_source_cycle_at).not.toBe(before.last_source_cycle_at);
  expect(after.last_full_cycle_at).toBe(after.last_source_cycle_at);
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0);
}, 120_000);

test('freshness negative (same seam): one corrupted outcome of a fully planned non-default source means no stamp', async () => {
  fillMissing = true;
  const f = await fixture(pool[2]);
  const before = await sourceConfig(f.sourceId);
  const job = await f.claim('fresh-neg');
  expect((await f.control.runPhases(job.id, 'fresh-neg')).state).toBe('completed');
  const b = await bindingOf(job.id);
  // The recorded lint skip now claims a checkout: its verifier refuses, so the job cannot prove its plan.
  await rewriteOutcome(job.id, 'lint', o => ({ ...o, measured: { ...o.measured, sourceLocalPath: '/synthetic/checkout' } }));
  expect(await verifyPhase('lint', b)).toBe(false);
  expect(await f.control.completeJob(job.id, 'fresh-neg', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  expect(await sourceConfig(f.sourceId)).toEqual(before);
}, 120_000);

test('default source whole plan: D6 outcomes replay within a generation and the job completes without a stamp while any phase is unverified', async () => {
  await settleDefaultProjections();
  const f = await fixture('default');
  const job = await f.claim('whole');
  expect((await f.control.runPhases(job.id, 'whole')).state).toBe('completed');
  const files = await artifacts(job.id);
  const again = await f.control.runPhases(job.id, 'whole');
  expect(d6(again).map(p => p.state)).toEqual(['replayed', 'replayed', 'replayed']);
  expect(await artifacts(job.id)).toEqual(files);
  const b = await bindingOf(job.id);
  for (const phase of D6) expect(await verifyPhase(phase, b)).toBe(true);
  const [cycle] = await protectedPhaseVerifierCoverage();
  const before = await sourceConfig('default');
  expect(await f.control.completeJob(job.id, 'whole', { status: 'native_phase_completed' })).toMatchObject({ status: 'completed' });
  if (cycle.unverified.length) expect(await sourceConfig('default')).toEqual(before);
  expect(chatCalls).toBe(0); expect(embedCalls).toBe(0);
}, 120_000);

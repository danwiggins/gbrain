/**
 * Track D4b: protected grade_takes + calibration_profile phase adapters behind
 * the B3 pause switch. Same harness as the D4 suite: genuine OAuth clients and
 * permits, the deployment writer guard ENABLED, the REAL jobs.ts handlers and
 * worker-control port, the real completion verifier. Only the chat transport
 * is replaced (no network, no real keys).
 *
 * Both phases appear only in the `default` source's plan, so every case runs on
 * `default`; the suite resets that source's pages/takes/verdicts/profiles per case.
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
import { FRAMING_MARGIN_TOKENS, normalizedPrivateFilter, settledEstimate, slotAttemptGuard } from '../src/core/autopilot-service/worker-phase-attempts.ts';
import { isPrivatePage } from '../src/core/autopilot-service/worker-phase-atoms.ts';
import { GRADE_AUTO_RESOLVE_KEY, gradeScanOverflow, takeContentKey } from '../src/core/autopilot-service/worker-phase-grade.ts';
import { computeAutopilotPauseCheck } from '../src/commands/doctor/checks/autopilot-pause.ts';
import { getLatestProfile } from '../src/commands/calibration.ts';
import { measureScorecard, profileIndexKey } from '../src/core/autopilot-service/worker-phase-calibration.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { cycleLockIdFor } from '../src/core/cycle.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { runPhaseGradeTakes } from '../src/core/cycle/grade-takes.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { installSyntheticPacks } from './helpers/synthetic-schema-pack.ts';
import { bindProtectedPackSource } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { measureCyclePack } from '../src/core/cycle/phase-gates.ts';
import { hasAIInvocationGuard } from '../src/core/ai/invocation-guard.ts';
import { costForUsage } from '../src/core/budget/budget-tracker.ts';
import { prepareCanonicalProjections } from '../src/core/persistence/canonical-projections.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests, type ChatOpts, type ChatResult } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const MODEL = 'anthropic:claude-haiku-4-5';
const SINCE = '2026-10-28T00:00:00.000Z';
const pauseOf = (allow_phases: string[]) => resolveAutopilotPause({ engine: BACKEND,
  autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string;
const bearers = new Map<string, string>();
const config = { engine: BACKEND } as unknown as GBrainConfig & Record<string, unknown>;
let chatCalls = 0; let embedCalls = 0; let lastDaemonError: unknown;
const guardSeen: boolean[] = []; const chatInputs: string[] = []; const chatModels: string[] = [];
let onChat: ((content: string) => Promise<void>) | null = null; let judgeFails = false; let biasFails = false;
const NO_PACK_PHASES = 'synthetic-no-cycle-phases';
let restorePacks: () => void = () => {};
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK };
const GRADE_MARK = 'You are grading a single forecasting take';
const PATTERN_MARK = "summarizing a forecaster's track record";
const GATE_MARK = 'You are the voice gate';
const BIAS_MARK = 'Based on the pattern statements below';

function reply(content: string): string {
  if (content.includes(GRADE_MARK)) {
    if (content.includes('GRADE-BAD')) return 'no verdict here';
    return JSON.stringify({ verdict: 'correct', confidence: 0.97, reasoning: 'synthetic evidence' });
  }
  if (content.includes(PATTERN_MARK)) return 'You called most synthetic calls right — 4 of 5 held up.\nYour hedged calls landed too — 1 of 1.';
  if (content.includes(GATE_MARK)) return '{"verdict":"conversational","reason":"friendly"}';
  if (content.includes(BIAS_MARK)) return '["hedged-correctly-on-other"]';
  return 'unexpected prompt';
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
    chatInputs.push(content); chatModels.push(String(opts.model)); guardSeen.push(hasAIInvocationGuard());
    if (onChat) await onChat(content);
    if (content.includes('GRADE-FAIL') && content.includes(GRADE_MARK)) throw new Error('socket hang up (synthetic transport failure, no usage)');
    if (biasFails && content.includes(BIAS_MARK)) throw new Error('socket hang up (synthetic bias-tags timeout, no usage)');
    if (judgeFails && content.includes(GATE_MARK)) throw new Error('socket hang up (synthetic voice judge failure, no usage)');
    const text = reply(content);
    return { text, blocks: [{ type: 'text', text }], stopReason: 'end', model: MODEL, providerId: 'anthropic',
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
  // D4's shared-database cleanup pattern: stop the consumer, reset what this suite wrote, drop its OAuth fixtures.
  await disposePersistenceConsumer(engine);
  try {
    await resetDefault();
    await engine.executeRaw("DELETE FROM config WHERE key IN ('cycle.propose_takes.enabled','models.chat','emotional_weight.user_holder')");
    await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
    const clients = [...bearers.keys()];
    await engine.executeRaw('DELETE FROM mcp_spend_log WHERE client_id=ANY($1::text[])', [clients]);
    await engine.executeRaw('DELETE FROM oauth_tokens WHERE client_id=ANY($1::text[])', [clients]);
    await engine.executeRaw('DELETE FROM oauth_clients WHERE client_id=ANY($1::text[])', [clients]);
  } finally { await engine.disconnect(); }
}, 120_000);

const coordinated = <T>(sourceId: string, fn: (tx: BrainEngine) => Promise<T>) =>
  engine.transaction(tx => withCoordinatedWrite(tx, [sourceId], () => fn(tx)));
async function resetDefault() {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw("DELETE FROM take_grade_cache WHERE take_id IN (SELECT t.id FROM takes t JOIN pages p ON p.id=t.page_id WHERE p.source_id='default')");
  await engine.executeRaw("DELETE FROM calibration_profiles WHERE source_id='default'");
  await engine.executeRaw("DELETE FROM take_proposals WHERE source_id='default'");
  await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  await coordinated('default', async tx => {
    await tx.executeRaw("DELETE FROM takes WHERE page_id IN (SELECT id FROM pages WHERE source_id='default')");
    await tx.executeRaw("UPDATE facts SET superseded_by=NULL WHERE source_id='default'");
    await tx.executeRaw("DELETE FROM facts WHERE source_id='default'");
    await tx.executeRaw("DELETE FROM pages WHERE source_id='default'");
  });
}
beforeEach(async () => {
  await resetDefault();
  chatCalls = 0; embedCalls = 0; onChat = null; judgeFails = false; biasFails = false; guardSeen.length = 0; chatInputs.length = 0; chatModels.length = 0;
  process.env.GBRAIN_SCHEMA_PACK = NO_PACK_PHASES;
  delete config['cycle.grade_takes.budget_usd']; delete config['cycle.calibration_profile.budget_usd'];
  await engine.setConfig('cycle.propose_takes.enabled', 'false'); // isolate the D4b phases (no proposal calls)
  await engine.setConfig('models.chat', MODEL);
  await engine.executeRaw("DELETE FROM config WHERE key='emotional_weight.user_holder'");
});

async function fixture(pause?: AutopilotPauseState) {
  const sourceId = 'default';
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-d4b-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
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
type D4bPhase = 'grade_takes' | 'calibration_profile';
const verifyPhase = (phase: D4bPhase, b: WorkerExecutionBinding) => engine.transaction(tx => verifyProtectedPhase(phase, tx, b, engine));
const outcomeOf = async (jobId: number, phase: D4bPhase) =>
  readPhaseArtifact<Record<string, any>>(engine, jobId, outcomeFile(phase, (await bindingOf(jobId)).generation));
async function inRollback<T>(fn: (tx: BrainEngine) => Promise<T>): Promise<T> {
  let out!: T;
  await engine.transaction(async tx => { out = await fn(tx); throw new Error('rollback-simulation'); })
    .catch(error => { if ((error as Error).message !== 'rollback-simulation') throw error; });
  return out;
}
const phaseOf = (row: { result: Record<string, any> | null }, phase: D4bPhase) =>
  (row.result?.phases.phases as Array<Record<string, string>>).find(p => p.phase === phase);

const monthsAgo = (n: number) => { const d = new Date(); d.setUTCDate(1); d.setUTCMonth(d.getUTCMonth() - n); return d.toISOString().slice(0, 7); };
const OLD = monthsAgo(18); const YOUNG = monthsAgo(0);
const TAKES_HEAD = '| # | claim | kind | who | weight | since | source |\n|---|-------|------|-----|--------|-------|--------|';
const takesFence = (rows: string) => `<!--- gbrain:takes:begin -->\n${TAKES_HEAD}\n${rows}\n<!--- gbrain:takes:end -->`;
/** A trusted canonical publication (body + its fence projections) plus one chunk carrying the body text. */
async function publish(slug: string, body: string, frontmatter: Record<string, unknown> = {}) {
  await coordinated('default', async tx => {
    await tx.putPage(slug, { type: 'person', title: slug, compiled_truth: body, timeline: '', frontmatter }, { sourceId: 'default' });
    await prepareCanonicalProjections({ compiled_truth: body, timeline: '' } as never, slug, 'default')(tx);
    await tx.upsertChunks(slug, [{ chunk_index: 0, chunk_text: body, chunk_source: 'compiled_truth' }], { sourceId: 'default' });
  });
}
const takesOn = (slug: string) => engine.executeRaw<{ id: number; page_id: number; row_num: number; claim: string; holder: string; resolved_at: unknown;
  weight: number; since_date: string | null }>(
  `SELECT t.id,t.page_id,t.row_num,t.weight,t.since_date,t.claim,t.holder,t.resolved_at FROM takes t JOIN pages p ON p.id=t.page_id
    WHERE p.source_id='default' AND p.slug=$1 ORDER BY t.row_num`, [slug]);
const verdicts = () => engine.executeRaw<{ take_id: number; verdict: string; confidence: number; applied: boolean; evidence_signature: string }>(
  "SELECT take_id,verdict,confidence,applied,evidence_signature FROM take_grade_cache WHERE take_id IN (SELECT t.id FROM takes t JOIN pages p ON p.id=t.page_id WHERE p.source_id='default') ORDER BY take_id");
const spendOf = async (clientId: string, operation: string) => Number((await engine.executeRaw<{ c: string | null }>(
  'SELECT sum(spend_cents)::text AS c FROM mcp_spend_log WHERE client_id=$1 AND operation=$2', [clientId, operation]))[0].c ?? 0);
const counterRows = (prefix: string) => engine.executeRaw<{ file_path: string; fail_count: number }>(
  "SELECT file_path,fail_count FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path LIKE $1 ORDER BY file_path", [`${prefix}%`]);

/** One gradeable world take, plus every take the adapter must NOT send. */
async function seedGrading(claim = 'Synthetic widget demand will double') {
  await publish('notes/forecasts', `# Forecasts\n\nSynthetic forecasts page.\n\n${takesFence([
    `| 1 | ${claim} | bet | world | 0.8 | ${OLD} | s |`,
    `| 2 | Young world widget call | take | world | 0.6 | ${YOUNG} | s |`,
    `| 3 | SECRET-HOLDER widget call | take | self | 0.7 | ${OLD} | s |`].join('\n'))}\n`);
  await publish('notes/private-forecasts', `# Private\n\n${takesFence(`| 1 | SECRET-PRIVATE-PAGE widget take | bet | world | 0.7 | ${OLD} | s |`)}\n`,
    { visibility: 'private' });
  const factsFence = `<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
| 1 | Public widget demand fact | fact | 1.0 | world | high | 2020-01-01 |  | s |  |
| 2 | SECRET-PRIVATE-FACT widget demand | fact | 1.0 | private | high | 2020-01-01 |  | s |  |
<!--- gbrain:facts:end -->`;
  await publish('notes/evidence', `# Evidence\n\nSynthetic widget demand doubled during the year.\n\n${factsFence}\n`);
  // A page whose only match is its facts table: the provider sees the table re-rendered from its world rows.
  await publish('notes/fact-evidence', `${factsFence}\n`);
  await publish('notes/secret-evidence', '# Secret\n\nSECRET-PRIVATE-EVIDENCE widget demand doubled.', { visibility: 'private' });
  await publish('notes/case-private', '# Case\n\nSECRET-CASE-PRIVATE widget demand doubled.', { visibility: ' Private ' });
  await publish('notes/unsafe', '# Unsafe\n\nwidget demand <!-- gbrain:facts mention --> SECRET-UNSAFE.');
  // A legacy direct INSERT: an index-only world take (never canonical) the next publication would delete.
  await coordinated('default', async tx => {
    const [p] = await tx.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug='notes/forecasts'");
    await tx.addTakesBatch([{ page_id: p.id, row_num: 9, claim: 'SECRET-INDEX-ONLY widget take', kind: 'bet', holder: 'world', weight: 0.5,
      since_date: OLD, source: 'legacy', active: true }]);
  });
}

test('native grade_takes: brain-wide over every holder and visibility, newest-first window, never auto-resolves from the cycle', async () => {
  await seedGrading();
  const seen: string[] = [];
  const judge = async ({ take }: { take: { claim: string } }) => { seen.push(take.claim); return { verdict: 'correct' as const, confidence: 0.99, reasoning: 'x' }; };
  const ctx = { engine, config: {}, logger: { info() {}, warn() {}, error() {} }, dryRun: false, remote: false, sourceId: 'default' } as never;
  const resolvedBefore = await engine.executeRaw('SELECT id FROM takes WHERE resolved_at IS NOT NULL');
  const result = await runPhaseGradeTakes(ctx, { judge, evidenceRetriever: async () => 'none' }) as any;
  // The legacy judge sees non-world holders, private pages and index-only rows (judged before any write).
  expect(seen).toEqual(expect.arrayContaining(['SECRET-HOLDER widget call', 'SECRET-PRIVATE-PAGE widget take', 'SECRET-INDEX-ONLY widget take']));
  // Cycle defaults: auto_resolve is off (the config key is never read), so no take is resolved whatever the writer guard does.
  expect(result.details).toMatchObject({ auto_resolve: false, auto_applied: 0 });
  expect(await engine.executeRaw('SELECT id FROM takes WHERE resolved_at IS NOT NULL')).toEqual(resolvedBefore);
  console.error(`[d4b] native grade_takes under the writer guard: status=${result.status} summary=${result.summary}`);
  // listTakes sortBy since_date is DESC (newest first): the young take is scanned first, the comment says oldest-first.
  // (Scoped to this suite's source: a shared database holds other suites' takes.)
  const listed = (await engine.listTakes({ resolved: false, active: true, sortBy: 'since_date', limit: 50, sourceId: 'default' }))
    .map(t => t.since_date).filter((d): d is string => d !== null);
  expect(listed).toEqual([...listed].sort().reverse());
  expect(listed[0]).toBe(YOUNG);
}, 120_000);

test('grade_takes: only canonical world takes of the bound source; provider sees rebuilt world text; verdict cache only, never resolved', async () => {
  await seedGrading();
  const takesBefore = await engine.executeRaw('SELECT id,claim,active,resolved_at,resolved_quality FROM takes ORDER BY id');
  const f = await fixture();
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  expect(phaseOf(row, 'grade_takes')).toEqual({ phase: 'grade_takes', state: 'ran', disposition: 'complete' });
  expect(phaseOf(row, 'calibration_profile')).toEqual({ phase: 'calibration_profile', state: 'ran', disposition: 'insufficient_data' });
  expect(chatCalls).toBe(1); expect(guardSeen).toEqual([true]); expect(embedCalls).toBe(0);
  const sent = chatInputs.join('\n');
  expect(sent).toContain('Synthetic widget demand will double');
  expect(sent).toContain('Synthetic widget demand doubled during the year'); expect(sent).toContain('Public widget demand fact');
  for (const secret of ['SECRET-HOLDER', 'SECRET-PRIVATE-PAGE', 'SECRET-INDEX-ONLY', 'SECRET-PRIVATE-FACT', 'SECRET-PRIVATE-EVIDENCE', 'SECRET-UNSAFE',
    'SECRET-CASE-PRIVATE']) {
    expect(sent).not.toContain(secret);
  }
  const [graded] = await takesOn('notes/forecasts');
  const cache = await verdicts();
  expect(cache).toHaveLength(1);
  // 0.97 would have auto-applied under the legacy 0.95 threshold; the protected adapter never applies.
  expect(cache[0]).toMatchObject({ verdict: 'correct', applied: false });
  expect(Number(cache[0].take_id)).toBe(Number(graded.id));
  expect(await engine.executeRaw('SELECT id,claim,active,resolved_at,resolved_quality FROM takes ORDER BY id')).toEqual(takesBefore);
  const outcome = await outcomeOf(job.id, 'grade_takes');
  expect(outcome).toMatchObject({ disposition: 'complete', planned: 1, verdicts: 1, autoResolve: { key: GRADE_AUTO_RESOLVE_KEY, consulted: false, applied: false } });
  const plan = await readPhaseArtifact<Record<string, any>>(engine, job.id, artifactFile('grade_takes', 'plan'));
  expect(plan).toMatchObject({ scanned: 3, tooRecent: 1, nonCanonical: 1, eligible: 1, truncated: false });
  expect(await spendOf(f.client.clientId, 'grade_takes')).toBeGreaterThan(0);
  expect(await counterRows('gbrain-protected-grade-attempt:')).toEqual([]);
  const b = await bindingOf(job.id);
  expect(await verifyPhase('grade_takes', b)).toBe(true);
  // A deleted verdict row: not proven. A verdict row someone applied: contradicts the record.
  expect(await inRollback(async tx => { await tx.executeRaw('DELETE FROM take_grade_cache WHERE take_id=$1', [graded.id]); return verifyProtectedPhase('grade_takes', tx, b); })).toBe(false);
  await expect(inRollback(async tx => { await tx.executeRaw('UPDATE take_grade_cache SET applied=true WHERE take_id=$1', [graded.id]); return verifyProtectedPhase('grade_takes', tx, b); }))
    .rejects.toMatchObject({ code: 'phase_integrity' });
  await expect(inRollback(async tx => { await tx.executeRaw("UPDATE take_grade_cache SET verdict='incorrect' WHERE take_id=$1", [graded.id]); return verifyProtectedPhase('grade_takes', tx, b); }))
    .rejects.toMatchObject({ code: 'phase_integrity' });
  // A recorded verdict that vanished is not proven even when its take has left the window (resolved by the user).
  expect(await inRollback(async tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.resolveTake(Number(graded.page_id), Number(graded.row_num), { quality: 'correct', resolvedBy: 'synthetic-user', source: 'synthetic' } as never);
    await tx.executeRaw('DELETE FROM take_grade_cache WHERE take_id=$1', [graded.id]);
    return verifyProtectedPhase('grade_takes', tx, b);
  }))).toBe(false);
  // Second cycle: the window is a cache hit at the same evidence signature: no call, still proven.
  const second = await f.schedule();
  const again = await runWorker(f.control, second.id);
  expect(phaseOf(again, 'grade_takes')?.disposition).toBe('complete');
  expect(chatCalls).toBe(1);
  expect(await outcomeOf(second.id, 'grade_takes')).toMatchObject({ disposition: 'complete', planned: 0, verdicts: 0 });
  expect(await readPhaseArtifact(engine, second.id, artifactFile('grade_takes', 'plan'))).toMatchObject({ eligible: 1, settled: 1, blocked: 0 });
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(true);
  // The verdict is bound to the take's content: a cosmetic whitespace edit keeps it, a real edit (same evidence) does not.
  const forecasts = (claim: string) => `# Forecasts\n\nSynthetic forecasts page.\n\n${takesFence([
    `| 1 | ${claim} | bet | world | 0.8 | ${OLD} | s |`,
    `| 2 | Young world widget call | take | world | 0.6 | ${YOUNG} | s |`,
    `| 3 | SECRET-HOLDER widget call | take | self | 0.7 | ${OLD} | s |`].join('\n'))}\n`;
  await coordinated('default', tx => tx.executeRaw("UPDATE takes SET claim='Synthetic  widget demand   will double' WHERE id=$1", [graded.id]));
  await publish('notes/forecasts', forecasts('Synthetic  widget demand   will double'));
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(true);
  await publish('notes/forecasts', forecasts('Synthetic widget demand will double by Q4'));
  expect((await takesOn('notes/forecasts'))[0]).toMatchObject({ id: graded.id, claim: 'Synthetic widget demand will double by Q4' });
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(false);
  await publish('notes/forecasts', forecasts('Synthetic widget demand will double'));
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(true);
  // New world evidence changes the take's evidence signature: the window re-measurement needs a call.
  await publish('notes/more-evidence', '# More\n\nSynthetic widget demand doubled again later.');
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(false);
  // A take that ages into the window is unfinished work too.
  await publish('notes/more-evidence', '# More\n\nUnrelated prose.');
  await coordinated('default', tx => tx.executeRaw("DELETE FROM content_chunks WHERE page_id IN (SELECT id FROM pages WHERE slug='notes/more-evidence')"));
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(true);
  await coordinated('default', tx => tx.executeRaw("UPDATE takes SET since_date=$1 WHERE claim='Young world widget call'", [OLD]));
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(false);
}, 180_000);

test('grade_takes: no eligible take is a measured no_eligible; unpriced and budget make no call', async () => {
  await publish('notes/young', `# Young\n\n${takesFence(`| 1 | Young world call | take | world | 0.6 | ${YOUNG} | s |`)}\n`);
  const f = await fixture();
  const none = await f.schedule();
  await runWorker(f.control, none.id);
  expect(await outcomeOf(none.id, 'grade_takes')).toMatchObject({ disposition: 'no_eligible', planned: 0 });
  expect(await verifyPhase('grade_takes', await bindingOf(none.id))).toBe(true);
  await coordinated('default', tx => tx.executeRaw("UPDATE takes SET since_date=$1 WHERE claim='Young world call'", [OLD]));
  expect(await verifyPhase('grade_takes', await bindingOf(none.id))).toBe(false); // re-measured: real work now
  config['cycle.grade_takes.budget_usd'] = 0.000001;
  const capped = await f.schedule();
  await runWorker(f.control, capped.id);
  expect(await outcomeOf(capped.id, 'grade_takes')).toMatchObject({ disposition: 'backlog', budgetExhausted: true });
  expect(await verifyPhase('grade_takes', await bindingOf(capped.id))).toBe(false);
  delete config['cycle.grade_takes.budget_usd'];
  await engine.setConfig('models.chat', 'anthropic:claude-synthetic-unpriced-9');
  const unpriced = await f.schedule();
  await runWorker(f.control, unpriced.id);
  expect((await outcomeOf(unpriced.id, 'grade_takes'))!.disposition).toBe('provider_unpriced');
  expect(await verifyPhase('grade_takes', await bindingOf(unpriced.id))).toBe(false);
  expect(chatCalls).toBe(0);
}, 180_000);

test('grade_takes: unknown billing stays charged and unresolved (blocks every later job); malformed resolves; an ambiguous marker is never re-called', async () => {
  await publish('notes/fail', `# Fail\n\n${takesFence(`| 1 | GRADE-FAIL widget outlook | bet | world | 0.7 | ${OLD} | s |`)}\n`);
  const f = await fixture();
  const first = await f.schedule();
  await runWorker(f.control, first.id);
  expect(chatCalls).toBe(1);
  const failed = await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('grade_takes', 'item-0'));
  const attempt = await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('grade_takes', 'attempt-0'));
  expect(failed).toMatchObject({ state: 'provider_failed' });
  expect(failed!.spendUsd).toBe(attempt!.estimateUsd);
  expect(await spendOf(f.client.clientId, 'grade_takes')).toBeCloseTo(Math.round(attempt!.estimateUsd * 1_000_000) / 10_000, 4);
  expect(await counterRows('gbrain-protected-grade-attempt:')).toMatchObject([{ fail_count: 1 }]);
  const second = await f.schedule();
  await runWorker(f.control, second.id);
  expect(chatCalls).toBe(1);
  // The blocked take never occupies the window: excluded, counted, and the phase stays backlog.
  expect(await outcomeOf(second.id, 'grade_takes')).toMatchObject({ disposition: 'backlog', planned: 0, blocked: 1 });
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(false);
  await resetDefault();
  // A returned malformed answer carries measured usage: resolved, reconciled below the estimate, counter cleared, not cached.
  await publish('notes/bad', `# Bad\n\n${takesFence(`| 1 | GRADE-BAD widget outlook | bet | world | 0.7 | ${OLD} | s |`)}\n`);
  chatCalls = 0;
  const third = await f.schedule();
  await runWorker(f.control, third.id);
  expect(chatCalls).toBe(1);
  const bad = await readPhaseArtifact<Record<string, any>>(engine, third.id, artifactFile('grade_takes', 'item-0'));
  const badAttempt = await readPhaseArtifact<Record<string, any>>(engine, third.id, artifactFile('grade_takes', 'attempt-0'));
  expect(bad).toMatchObject({ state: 'malformed' });
  expect(bad!.spendUsd).toBeGreaterThan(0); expect(bad!.spendUsd).toBeLessThan(badAttempt!.estimateUsd);
  expect(await counterRows('gbrain-protected-grade-attempt:')).toEqual([]);
  expect(await verdicts()).toEqual([]);
  // Malformed answers are strikes on that content: the second one bounds the take (no third paid call).
  expect(await counterRows('gbrain-protected-grade-malformed:')).toMatchObject([{ fail_count: 1 }]);
  const fourth = await f.schedule();
  await runWorker(f.control, fourth.id);
  expect(chatCalls).toBe(2);
  expect(await counterRows('gbrain-protected-grade-malformed:')).toMatchObject([{ fail_count: 2 }]);
  const fifth = await f.schedule();
  await runWorker(f.control, fifth.id);
  expect(chatCalls).toBe(2);
  expect(await outcomeOf(fifth.id, 'grade_takes')).toMatchObject({ disposition: 'backlog', blocked: 1, planned: 0 });
  // A marker committed by an earlier claim with no frozen result: ambiguous, never re-called in that job.
  chatCalls = 0;
  const job = await f.claim('ambiguous');
  const b = await bindingOf(job.id);
  const header = jobHeader('grade_takes', b);
  const [take] = await takesOn('notes/bad');
  await engine.transaction(async tx => {
    await writePhaseArtifact(tx, job.id, artifactFile('grade_takes', 'plan'), { ...header, measuredAt: new Date().toISOString(), scanned: 1, tooRecent: 0,
      nonCanonical: 0, eligible: 1, blocked: 0, settled: 0, truncated: false, settings: { model: MODEL, judgeModelId: 'claude-haiku-4-5', promptVersion: 'hybrid-evidence-v1',
        budgetCap: 3, maxTokens: 600, minAgeMonths: 6, takeLimit: 50 },
      items: [{ ordinal: 0, takeId: Number(take.id), pageId: 0, pageSlug: 'notes/bad', rowNum: 1, claim: take.claim, kind: 'bet', weight: 0.7, sinceDate: OLD }] });
    await writePhaseArtifact(tx, job.id, artifactFile('grade_takes', 'attempt-0'), { ...header, ordinal: 0, takeId: Number(take.id),
      promptDigest: 'x'.repeat(64), evidenceSignature: 'y', estimateUsd: 0.01, contentKey: 'z'.repeat(16) });
  });
  expect(await f.control.runPhases(job.id, 'ambiguous')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(job.id, 'grade_takes')).toMatchObject({ disposition: 'backlog', spendUsd: 0.01 });
  expect(await verifyPhase('grade_takes', b)).toBe(false);
}, 180_000);

/** Five resolved owner-holder takes (plus one on a private page and one unresolved bet) on the default source. */
async function seedResolved(n = 5, holder = 'self') {
  const rows = Array.from({ length: n }, (_, i) => `| ${i + 1} | Synthetic resolved call ${i + 1} | bet | ${holder} | 0.${6 + (i % 3)} | ${OLD} | s |`);
  rows.push(`| ${n + 1} | Synthetic open bet | bet | ${holder} | 0.5 | ${OLD} | s |`);
  await publish('notes/record', `# Record\n\n${takesFence(rows.join('\n'))}\n`);
  await publish('notes/private-record', `# Private record\n\n${takesFence(`| 1 | SECRET-PRIVATE-RESOLVED call | bet | ${holder} | 0.9 | ${OLD} | s |`)}\n`,
    { visibility: 'private' });
  // ` Private ` is private too (normalized like isPrivatePage); the shared exact SQL fragment would count it.
  await publish('notes/case-private-record', `# Case\n\n${takesFence(`| 1 | SECRET-CASE-PRIVATE-RESOLVED call | bet | ${holder} | 0.1 | ${OLD} | s |`)}\n`,
    { visibility: ' Private ' });
  await coordinated('default', async tx => {
    for (const slug of ['notes/record', 'notes/private-record', 'notes/case-private-record']) {
      const [p] = await tx.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug=$1", [slug]);
      const count = slug === 'notes/record' ? n : 1;
      for (let r = 1; r <= count; r++) {
        await tx.resolveTake(Number(p.id), r, { quality: r % 4 === 0 ? 'incorrect' : 'correct', resolvedBy: 'synthetic-user', source: 'synthetic' } as never);
      }
    }
  });
}
async function resolveOpenBet() {
  await coordinated('default', async tx => {
    const [p] = await tx.executeRaw<{ id: number }>("SELECT id FROM pages WHERE source_id='default' AND slug='notes/record'");
    const [t] = await tx.executeRaw<{ row_num: number }>("SELECT row_num FROM takes WHERE page_id=$1 AND claim='Synthetic open bet'", [p.id]);
    await tx.resolveTake(Number(p.id), Number(t.row_num), { quality: 'partial', resolvedBy: 'synthetic-user', source: 'synthetic' } as never);
  });
}
const profiles = () => engine.executeRaw<{ id: number; holder: string; total_resolved: number; pattern_statements: string[]; active_bias_tags: string[];
  voice_gate_passed: boolean; published: boolean; cost_usd: unknown }>(
  "SELECT id,holder,total_resolved,pattern_statements,active_bias_tags,voice_gate_passed,published,cost_usd FROM calibration_profiles WHERE source_id='default' ORDER BY id");

test('calibration_profile: under 5 resolved is a measured skip; at 5 ONE row per scorecard digest; cached makes no call', async () => {
  await seedResolved(4);
  const f = await fixture();
  const cold = await f.schedule();
  await runWorker(f.control, cold.id);
  expect(await outcomeOf(cold.id, 'calibration_profile')).toMatchObject({ disposition: 'insufficient_data',
    measured: { key: 'emotional_weight.user_holder', value: null, holder: 'self', resolved: 4 } });
  expect(await verifyPhase('calibration_profile', await bindingOf(cold.id))).toBe(true);
  expect(chatCalls).toBe(0);
  // The private-page take is not counted; a fifth resolution on a world page is: the skip no longer holds.
  await resolveOpenBet();
  expect(await verifyPhase('calibration_profile', await bindingOf(cold.id))).toBe(false);
  const warm = await f.schedule();
  const row = await runWorker(f.control, warm.id);
  expect(row.status).toBe('completed');
  expect(phaseOf(row, 'calibration_profile')).toEqual({ phase: 'calibration_profile', state: 'ran', disposition: 'generated' });
  // Legacy request shape: one generation, one voice-gate judgement (utility model), one bias-tags call; all guarded.
  expect(chatCalls).toBe(3); expect(guardSeen).toEqual([true, true, true]);
  expect(chatModels).toEqual([MODEL, 'anthropic:claude-haiku-4-5-20251001', MODEL]);
  const sent = chatInputs.join('\n');
  expect(sent).not.toContain('Synthetic resolved call'); expect(sent).not.toContain('SECRET-PRIVATE-RESOLVED');
  expect(sent).toContain('"holder": "self"'); expect(sent).toContain('"resolved": 5');
  const [profile] = await profiles();
  expect(await profiles()).toHaveLength(1);
  expect(profile).toMatchObject({ holder: 'self', total_resolved: 5, voice_gate_passed: true, published: false, cost_usd: null,
    active_bias_tags: ['hedged-correctly-on-other'] });
  expect(profile.pattern_statements).toHaveLength(2);
  const outcome = await outcomeOf(warm.id, 'calibration_profile');
  expect(outcome).toMatchObject({ disposition: 'generated', profileId: Number(profile.id) });
  const index = await engine.executeRaw<{ content_hash: string; fail_count: number }>(
    "SELECT content_hash,fail_count FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path=$1", [profileIndexKey('self')]);
  expect(index).toEqual([{ content_hash: outcome!.digest, fail_count: Number(profile.id) }]);
  expect(await counterRows('gbrain-protected-calibration-attempt:')).toEqual([]);
  expect(await spendOf(f.client.clientId, 'calibration_profile')).toBeGreaterThan(0);
  const b = await bindingOf(warm.id);
  expect(await verifyPhase('calibration_profile', b)).toBe(true);
  // A take on a normalized-private page is not part of the digest: editing it leaves the proof standing.
  expect(await inRollback(async tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.executeRaw("UPDATE takes SET weight=0.9 WHERE claim='SECRET-CASE-PRIVATE-RESOLVED call'");
    return verifyProtectedPhase('calibration_profile', tx, b, engine);
  }))).toBe(true);
  // A tampered row contradicts the record; a removed index row is not proven.
  await expect(inRollback(async tx => { await tx.executeRaw("UPDATE calibration_profiles SET pattern_statements=ARRAY['edited'] WHERE id=$1", [profile.id]);
    return verifyProtectedPhase('calibration_profile', tx, b, engine); })).rejects.toMatchObject({ code: 'phase_integrity' });
  expect(await inRollback(async tx => { await tx.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE file_path=$1", [profileIndexKey('self')]);
    return verifyProtectedPhase('calibration_profile', tx, b, engine); })).toBe(false);
  await expect(inRollback(async tx => { await tx.executeRaw('UPDATE extract_atoms_transcript_state SET fail_count=fail_count+1000 WHERE file_path=$1', [profileIndexKey('self')]);
    return verifyProtectedPhase('calibration_profile', tx, b, engine); })).rejects.toMatchObject({ code: 'phase_integrity' });
  await expect(inRollback(async tx => { await tx.executeRaw('UPDATE calibration_profiles SET total_resolved=99 WHERE id=$1', [profile.id]);
    return verifyProtectedPhase('calibration_profile', tx, b, engine); })).rejects.toMatchObject({ code: 'phase_integrity' });
  // User publication of the profile is not a contradiction.
  expect(await inRollback(async tx => { await tx.executeRaw('UPDATE calibration_profiles SET published=true WHERE id=$1', [profile.id]);
    return verifyProtectedPhase('calibration_profile', tx, b, engine); })).toBe(true);
  // Unchanged scorecard: cached, no call, still exactly one row.
  chatCalls = 0;
  const again = await f.schedule();
  await runWorker(f.control, again.id);
  expect(await outcomeOf(again.id, 'calibration_profile')).toMatchObject({ disposition: 'cached', profileId: Number(profile.id) });
  expect(chatCalls).toBe(0); expect(await profiles()).toHaveLength(1);
  const bAgain = await bindingOf(again.id);
  expect(await verifyPhase('calibration_profile', bAgain)).toBe(true);
  // The cached record froze the row's content digest: an edited row contradicts it.
  await expect(inRollback(async tx => { await tx.executeRaw("UPDATE calibration_profiles SET active_bias_tags=ARRAY['edited'] WHERE id=$1", [profile.id]);
    return verifyProtectedPhase('calibration_profile', tx, bAgain, engine); })).rejects.toMatchObject({ code: 'phase_integrity' });
  // The recorded row deleted (documented recovery) and the digest re-indexed elsewhere: not proven, not an integrity failure.
  expect(await inRollback(async tx => {
    await tx.executeRaw('DELETE FROM calibration_profiles WHERE id=$1', [profile.id]);
    await tx.executeRaw('UPDATE extract_atoms_transcript_state SET fail_count=fail_count+1000 WHERE file_path=$1', [profileIndexKey('self')]);
    return verifyProtectedPhase('calibration_profile', tx, bAgain, engine);
  })).toBe(false);
  // A changed resolution changes the digest: both proofs lapse, and the next job writes ONE new row.
  await coordinated('default', tx => tx.executeRaw("UPDATE takes SET weight=0.95 WHERE claim='Synthetic resolved call 1'"));
  expect(await verifyPhase('calibration_profile', b)).toBe(false);
  expect(await verifyPhase('calibration_profile', await bindingOf(again.id))).toBe(false);
  const third = await f.schedule();
  await runWorker(f.control, third.id);
  expect(await outcomeOf(third.id, 'calibration_profile')).toMatchObject({ disposition: 'generated' });
  expect(await profiles()).toHaveLength(2);
  expect(await verifyPhase('calibration_profile', await bindingOf(third.id))).toBe(true);
  const [, newer] = await profiles();
  expect((await getLatestProfile(engine, { holder: 'self', sourceId: 'default' }))?.id).toBe(String(newer.id));
  // Back to the first scorecard: `cached` reuses the OLDER row, which becomes the current profile for every reader.
  await coordinated('default', tx => tx.executeRaw("UPDATE takes SET weight=0.6 WHERE claim='Synthetic resolved call 1'"));
  const fourth = await f.schedule();
  await runWorker(f.control, fourth.id);
  expect(await outcomeOf(fourth.id, 'calibration_profile')).toMatchObject({ disposition: 'cached', profileId: Number(profile.id) });
  expect(await profiles()).toHaveLength(2);
  expect((await getLatestProfile(engine, { holder: 'self', sourceId: 'default' }))?.id).toBe(String(profile.id));
  expect(await verifyPhase('calibration_profile', await bindingOf(fourth.id))).toBe(true);
}, 180_000);

test('calibration_profile: a voice-judge failure with unknown billing writes no row, stays charged and blocks the next job', async () => {
  await seedResolved(5);
  const f = await fixture();
  judgeFails = true;
  const first = await f.schedule();
  await runWorker(f.control, first.id);
  expect(chatCalls).toBe(2); // generation, then the failing judgement
  expect(await outcomeOf(first.id, 'calibration_profile')).toMatchObject({ disposition: 'backlog', reason: 'provider_failed' });
  const attempt = await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('calibration_profile', 'attempt'));
  expect((await outcomeOf(first.id, 'calibration_profile'))!.spendUsd).toBe(attempt!.estimateUsd);
  expect(await profiles()).toEqual([]);
  expect(await counterRows('gbrain-protected-calibration-attempt:')).toMatchObject([{ fail_count: 1 }]);
  judgeFails = false; chatCalls = 0;
  const second = await f.schedule();
  await runWorker(f.control, second.id);
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(second.id, 'calibration_profile')).toMatchObject({ disposition: 'backlog', reason: 'attempt_bound' });
  expect(await verifyPhase('calibration_profile', await bindingOf(second.id))).toBe(false);
  // Budget below the settled five-slot estimate: no call.
  await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
  config['cycle.calibration_profile.budget_usd'] = 0.000001;
  const capped = await f.schedule();
  await runWorker(f.control, capped.id);
  expect(await outcomeOf(capped.id, 'calibration_profile')).toMatchObject({ disposition: 'backlog', reason: 'budget_deferred' });
  expect(chatCalls).toBe(0);
}, 180_000);

test('slot guard: admits each frozen slot once at its model and cap, within the settled estimate; refuses anything else', async () => {
  const slots = [{ model: MODEL, maxOutputTokens: 500, maxInputBytes: 1000 }, { model: 'anthropic:claude-haiku-4-5-20251001', maxOutputTokens: 100, maxInputBytes: 1000 }];
  const est = settledEstimate(slots, undefined)!;
  // The settled estimate prices each slot's prompt bytes plus the framing margin.
  expect(est).toBeCloseTo(costForUsage(MODEL, 1000 + FRAMING_MARGIN_TOKENS, 500, 'chat')! + costForUsage(slots[1].model, 1000 + FRAMING_MARGIN_TOKENS, 100, 'chat')!, 12);
  const g = slotAttemptGuard(slots, est, undefined);
  await g({ operation: 'gateway.chat', kind: 'chat', model: MODEL, maxOutputTokens: 500 });
  await expect(g({ operation: 'gateway.chat', kind: 'chat', model: MODEL, maxOutputTokens: 500 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(g({ operation: 'gateway.chat', kind: 'chat', model: slots[1].model, maxOutputTokens: 200 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(g({ operation: 'gateway.chat', kind: 'chat', model: 'anthropic:claude-sonnet-4-6', maxOutputTokens: 100 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await g({ operation: 'gateway.chat', kind: 'chat', model: slots[1].model, maxOutputTokens: 100 });
  const roomy = slotAttemptGuard(slots, est * 10, undefined);
  await roomy({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 500 });
  await expect(roomy({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 500 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(slotAttemptGuard(slots, est / 4, undefined)({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 500 }))
    .rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(slotAttemptGuard(slots, est, undefined)({ operation: 'x', kind: 'embedding', model: MODEL, maxOutputTokens: 500 }))
    .rejects.toMatchObject({ code: 'budget_exhausted' });
});

test('pause: the pump parks before any grade or calibration write unless both phases are allowed', async () => {
  await seedGrading(); await seedResolved(5);
  const f = await fixture();
  const job = await f.claim('lease-a');
  const others = PROTECTED_PHASES.filter(p => p !== 'grade_takes' && p !== 'calibration_profile');
  for (const allow of [[], others, [...others, 'grade_takes'], [...others, 'calibration_profile']]) {
    const paused = f.port(pauseOf(allow));
    expect(await paused.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await paused.runPhases(job.id, 'lease-a')).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(chatCalls).toBe(0); expect(await verdicts()).toEqual([]); expect(await profiles()).toEqual([]);
  expect((await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [job.id]))).toEqual([]);
  const allowed = f.port(pauseOf([...PROTECTED_PHASES]));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect(await allowed.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  expect(await verdicts()).toHaveLength(1); expect(await profiles()).toHaveLength(1);
}, 180_000);

test('fencing: a lock takeover during the judge call parks; the verdict is never written and the marker stays (ambiguous on resume)', async () => {
  await seedGrading();
  const f = await fixture();
  const job = await f.claim('steal-grade');
  onChat = async content => { if (content.includes(GRADE_MARK)) await engine.executeRaw('UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=$1', [cycleLockIdFor('default')]); };
  expect(await f.control.runPhases(job.id, 'steal-grade')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  expect(chatCalls).toBe(1);
  expect(await verdicts()).toEqual([]);
  const files = (await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [job.id])).map(r => r.filename);
  expect(files.some(n => n.includes('grade_takes.attempt-0'))).toBe(true);
  expect(files.some(n => n.includes('grade_takes.item-0'))).toBe(false);
  // Resume on the same claim: ambiguous, never re-called; the cross-job counter stays.
  onChat = null; chatCalls = 0;
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  expect(await f.control.runPhases(job.id, 'steal-grade')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(0);
  expect(await readPhaseArtifact(engine, job.id, artifactFile('grade_takes', 'item-0'))).toMatchObject({ state: 'ambiguous_attempt' });
  expect(await counterRows('gbrain-protected-grade-attempt:')).toMatchObject([{ fail_count: 1 }]);
}, 180_000);

test('fencing: a takeover during calibration generation refuses the record (no profile row); the resumed claim never re-calls', async () => {
  await seedResolved(5);
  const f = await fixture();
  const job = await f.claim('steal-cal');
  onChat = async content => { if (content.includes(BIAS_MARK)) await engine.executeRaw('UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=$1', [cycleLockIdFor('default')]); };
  expect(await f.control.runPhases(job.id, 'steal-cal')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  expect(chatCalls).toBe(3);
  expect(await profiles()).toEqual([]);
  onChat = null; chatCalls = 0;
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  expect(await f.control.runPhases(job.id, 'steal-cal')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(job.id, 'calibration_profile')).toMatchObject({ disposition: 'backlog', reason: 'ambiguous_attempt' });
  expect(await profiles()).toEqual([]);
  expect(await verifyPhase('calibration_profile', await bindingOf(job.id))).toBe(false);
}, 180_000);

/** Steal the default cycle lock inside the nth lock refresh after an attachment matching `after` exists. */
async function stealOnRefresh(after: string, nth: number, fn: () => Promise<void>) {
  await engine.executeRaw('CREATE TABLE IF NOT EXISTS d4b_test_refresh(n int)');
  await engine.executeRaw('DELETE FROM d4b_test_refresh');
  await engine.executeRaw('INSERT INTO d4b_test_refresh VALUES (0)');
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d4b_test_steal() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF pg_trigger_depth() > 1 THEN RETURN NEW; END IF;
    IF EXISTS (SELECT 1 FROM minion_attachments WHERE filename LIKE '${after}') THEN
      UPDATE d4b_test_refresh SET n=n+1;
      IF (SELECT n FROM d4b_test_refresh)=${nth} THEN UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=NEW.id; END IF;
    END IF;
    RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d4b_test_steal AFTER UPDATE ON gbrain_cycle_locks FOR EACH ROW EXECUTE FUNCTION d4b_test_steal()');
  try { await fn(); } finally {
    await engine.executeRaw('DROP TRIGGER IF EXISTS d4b_test_steal ON gbrain_cycle_locks');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d4b_test_steal()');
    await engine.executeRaw('DROP TABLE IF EXISTS d4b_test_refresh');
  }
}
const filesOf = async (jobId: number) => (await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [jobId])).map(r => r.filename);

test('fencing: a takeover before the grade plan or the grade gate refuses it (no plan, no marker, no call, no spend)', async () => {
  await seedGrading();
  const f = await fixture();
  await stealOnRefresh('%propose_takes.outcome%', 1, async () => {
    const job = await f.claim('steal-grade-plan');
    expect(await f.control.runPhases(job.id, 'steal-grade-plan')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect((await filesOf(job.id)).some(n => n.includes('grade_takes.'))).toBe(false);
  });
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  await stealOnRefresh('%grade_takes.plan.json', 1, async () => {
    const job = await f.claim('steal-grade-gate');
    expect(await f.control.runPhases(job.id, 'steal-grade-gate')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    const files = await filesOf(job.id);
    expect(files.some(n => n.includes('grade_takes.plan'))).toBe(true);
    expect(files.some(n => n.includes('grade_takes.attempt-'))).toBe(false);
  });
  expect(chatCalls).toBe(0);
  expect(await spendOf(f.client.clientId, 'grade_takes')).toBe(0);
  expect(await counterRows('gbrain-protected-grade-attempt:')).toEqual([]);
}, 180_000);

test('fencing: a takeover before calibration\'s measurement or its gate refuses it (no outcome, no marker, no call)', async () => {
  await seedResolved(4);
  const f = await fixture();
  await stealOnRefresh('%grade_takes.outcome%', 1, async () => {
    const job = await f.claim('steal-cal-skip');
    expect(await f.control.runPhases(job.id, 'steal-cal-skip')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect((await filesOf(job.id)).some(n => n.includes('calibration_profile.'))).toBe(false);
  });
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  await engine.executeRaw('DELETE FROM minion_jobs'); // the refresh counter must start at THIS job's grade outcome
  await resolveOpenBet();
  await stealOnRefresh('%grade_takes.outcome%', 2, async () => {
    const job = await f.claim('steal-cal-gate');
    expect(await f.control.runPhases(job.id, 'steal-cal-gate')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect((await filesOf(job.id)).some(n => n.includes('calibration_profile.'))).toBe(false);
  });
  expect(chatCalls).toBe(0); expect(await profiles()).toEqual([]);
  expect(await counterRows('gbrain-protected-calibration-attempt:')).toEqual([]);
}, 180_000);

test('grade_takes: the window holds only takes needing a call (signature misses, then never graded); blocked takes never hold a slot', async () => {
  const rows = Array.from({ length: 50 }, (_, i) => `| ${i + 1} | Synthetic gadget outlook ${i + 1} | bet | world | 0.6 | ${OLD} | s |`);
  rows.push(`| 51 | Zeppelin fleet will expand | bet | world | 0.6 | ${OLD} | s |`);
  await publish('notes/many', `# Many\n\n${takesFence(rows.join('\n'))}\n`);
  const f = await fixture();
  const first = await f.schedule();
  await runWorker(f.control, first.id, 60_000);
  expect(await outcomeOf(first.id, 'grade_takes')).toMatchObject({ disposition: 'complete', planned: 50, verdicts: 50 });
  expect(await verifyPhase('grade_takes', await bindingOf(first.id))).toBe(false); // the 51st is still ungraded
  const second = await f.schedule();
  await runWorker(f.control, second.id, 60_000);
  expect(await outcomeOf(second.id, 'grade_takes')).toMatchObject({ disposition: 'complete', planned: 1, verdicts: 1 });
  expect(await verdicts()).toHaveLength(51); expect(chatCalls).toBe(51);
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(true);
  // New evidence for take 51 only, while 50 never-graded takes compete: its current-signature miss is first in the window.
  await publish('notes/zeppelin', '# Zeppelin\n\nZeppelin fleet expanded twice.');
  await publish('notes/fresh', `# Fresh\n\n${takesFence(Array.from({ length: 50 }, (_, i) =>
    `| ${i + 1} | Synthetic sprocket view ${i + 1} | bet | world | 0.6 | ${OLD} | s |`).join('\n'))}\n`);
  expect(await verifyPhase('grade_takes', await bindingOf(second.id))).toBe(false);
  const third = await f.schedule();
  await runWorker(f.control, third.id, 60_000);
  expect(await outcomeOf(third.id, 'grade_takes')).toMatchObject({ disposition: 'complete', planned: 50, verdicts: 50 });
  expect(chatCalls).toBe(101); expect(chatInputs[51]).toContain('Zeppelin fleet expanded twice');
  const fourthFresh = await f.schedule();
  await runWorker(f.control, fourthFresh.id, 60_000); // the last never-graded sprocket take
  expect(chatCalls).toBe(102);
  const settledJob = await bindingOf(fourthFresh.id);
  expect(await verifyPhase('grade_takes', settledJob)).toBe(true);
  // A counter on a SETTLED take does not block it (it needs no call): still proven; doctor lists it.
  const settings0 = (await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('grade_takes', 'plan')))!.settings;
  const [zep] = (await takesOn('notes/many')).filter(t => t.claim.startsWith('Zeppelin'));
  const zepKey = takeContentKey({ takeId: Number(zep.id), pageId: Number(zep.page_id), pageSlug: 'notes/many', rowNum: Number(zep.row_num), claim: zep.claim,
    kind: 'bet', weight: Number(zep.weight), sinceDate: zep.since_date }, settings0 as never);
  const blockZep = (tx: BrainEngine) => tx.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES('default',$1,$2,1,false,now())`, [`gbrain-protected-grade-attempt:${zep.id}`, zepKey]);
  expect(await inRollback(async tx => {
    await blockZep(tx);
    const doctor = await computeAutopilotPauseCheck(tx, { config: { engine: BACKEND } as GBrainConfig });
    expect(doctor.details).toMatchObject({ grade_takes_blocked: { default: 1 } });
    expect(doctor.message).toContain('grade_takes blocked takes');
    return verifyProtectedPhase('grade_takes', tx, settledJob);
  })).toBe(true);
  // A bound appearing after the measurement on a take that NEEDS a call (its evidence changed) voids the proof.
  expect(await inRollback(async tx => withCoordinatedWrite(tx, ['default'], async () => {
    await blockZep(tx);
    await tx.executeRaw("UPDATE pages SET compiled_truth='# Zeppelin\n\nZeppelin fleet shrank later.' WHERE source_id='default' AND slug='notes/zeppelin'");
    await tx.executeRaw("UPDATE content_chunks SET chunk_text='# Zeppelin\n\nZeppelin fleet shrank later.' WHERE page_id=(SELECT id FROM pages WHERE source_id='default' AND slug='notes/zeppelin')");
    return verifyProtectedPhase('grade_takes', tx, settledJob);
  }))).toBe(false);
  // 50 never-graded takes blocked by unresolved attempts plus one fresh take: the fresh one is still graded.
  const blockedRows = Array.from({ length: 50 }, (_, i) => `| ${i + 1} | Blocked widget forecast ${i + 1} | bet | world | 0.6 | ${OLD} | s |`);
  blockedRows.push(`| 51 | Fresh widget forecast | bet | world | 0.6 | ${OLD} | s |`);
  await publish('notes/blocked', `# Blocked\n\n${takesFence(blockedRows.join('\n'))}\n`);
  const settings = (await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('grade_takes', 'plan')))!.settings;
  for (const t of (await takesOn('notes/blocked')).filter(t => t.claim.startsWith('Blocked'))) {
    const key = takeContentKey({ takeId: Number(t.id), pageId: Number(t.page_id), pageSlug: 'notes/blocked', rowNum: Number(t.row_num), claim: t.claim,
      kind: 'bet', weight: Number(t.weight), sinceDate: t.since_date }, settings as never);
    await engine.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES('default',$1,$2,1,false,now())`, [`gbrain-protected-grade-attempt:${t.id}`, key]);
  }
  const fourth = await f.schedule();
  await runWorker(f.control, fourth.id, 60_000);
  expect(await outcomeOf(fourth.id, 'grade_takes')).toMatchObject({ disposition: 'backlog', blocked: 50, planned: 1, verdicts: 1 });
  expect(chatCalls).toBe(103); expect(chatInputs[102]).toContain('Fresh widget forecast');
  expect(await verifyPhase('grade_takes', await bindingOf(fourth.id))).toBe(false);
}, 240_000);

test('calibration_profile: a takeover after the post-call heartbeat refuses the record; an index row claimed meanwhile is reused, never duplicated', async () => {
  await seedResolved(5);
  const f = await fixture();
  // 1. Stolen inside the heartbeat right after generation: the fenced record transaction refuses (no row).
  await stealOnRefresh('%calibration_profile.attempt.json', 1, async () => {
    const job = await f.claim('steal-cal-record');
    expect(await f.control.runPhases(job.id, 'steal-cal-record')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  });
  expect(chatCalls).toBe(3);
  expect(await profiles()).toEqual([]);
  await resetDefault(); await seedResolved(5);
  // 2. Another writer claims this digest's index row while the calls run: the record reuses it (cached), no second row.
  const job = await f.claim('index-race');
  onChat = async content => {
    if (!content.includes(BIAS_MARK)) return;
    const marker = await readPhaseArtifact<Record<string, any>>(engine, job.id, artifactFile('calibration_profile', 'attempt'));
    const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO calibration_profiles (source_id,holder,total_resolved,brier,accuracy,partial_rate,
        domain_scorecards,pattern_statements,voice_gate_passed,voice_gate_attempts,active_bias_tags,model_id)
      VALUES ('default','self',5,NULL,NULL,NULL,'{}'::jsonb,ARRAY['other writer'],true,1,ARRAY[]::text[],'x') RETURNING id`);
    await engine.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES('default',$1,$2,$3,false,now())`, [profileIndexKey('self'), marker!.digest, Number(row.id)]);
  };
  expect(await f.control.runPhases(job.id, 'index-race')).toMatchObject({ state: 'completed' });
  const rows = await profiles();
  expect(rows).toHaveLength(1);
  expect(rows[0].pattern_statements).toEqual(['other writer']);
  expect(await outcomeOf(job.id, 'calibration_profile')).toMatchObject({ disposition: 'cached', profileId: Number(rows[0].id) });
}, 180_000);

test('calibration_profile: a row written while a request had unknown billing keeps the attempt unresolved; deleting the row cannot launder a repeat', async () => {
  await seedResolved(5);
  const f = await fixture();
  biasFails = true; // generation + voice gate measured; the bias-tags request times out without usage (legacy swallows it)
  const first = await f.schedule();
  await runWorker(f.control, first.id);
  expect(chatCalls).toBe(3);
  expect(await outcomeOf(first.id, 'calibration_profile')).toMatchObject({ disposition: 'generated' });
  const record = await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('calibration_profile', 'record'));
  expect(record).toMatchObject({ state: 'generated', unknownUsage: true });
  const [profile] = await profiles();
  expect(profile.active_bias_tags).toEqual([]);
  expect(await counterRows('gbrain-protected-calibration-attempt:')).toMatchObject([{ fail_count: 1 }]);
  // The documented recovery deletes the row: the unresolved counter still blocks a paid repeat on this digest.
  biasFails = false; chatCalls = 0;
  await engine.executeRaw('DELETE FROM calibration_profiles WHERE id=$1', [profile.id]);
  const second = await f.schedule();
  await runWorker(f.control, second.id);
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(second.id, 'calibration_profile')).toMatchObject({ disposition: 'backlog', reason: 'attempt_bound' });
  expect(await profiles()).toEqual([]);
}, 180_000);

test('normalized private filter: the SQL predicate agrees with isPrivatePage on every visibility spelling', async () => {
  const cases: unknown[] = [{}, { visibility: 'private' }, { visibility: ' Private ' }, { visibility: 'PRIVATE' }, { visibility: '\tprivate\n' },
    { visibility: '\u00a0private\u3000' }, { visibility: 'world' }, { visibility: 'privately' }, { visibility: true }, { visibility: ['private'] },
    { visibility: '' }, { visibility: null }];
  for (const fm of cases) {
    const [row] = await engine.executeRaw<{ world: boolean }>(`SELECT ${normalizedPrivateFilter('p')} AS world FROM (SELECT $1::text::jsonb AS frontmatter) p`,
      [JSON.stringify(fm)]);
    expect([fm, row.world]).toEqual([fm, !isPrivatePage(fm)]);
  }
});

test('grade_takes: a content bound that appears after the plan is re-checked at the gate (no call for that take)', async () => {
  await publish('notes/pair', `# Pair\n\n${takesFence([`| 1 | GRADE-FIRST gizmo outlook | bet | world | 0.6 | ${OLD} | s |`,
    `| 2 | GRADE-SECOND gizmo outlook | bet | world | 0.6 | ${OLD} | s |`].join('\n'))}\n`);
  const f = await fixture();
  const job = await f.claim('late-bound');
  onChat = async content => {
    if (!content.includes('GRADE-FIRST')) return;
    const plan = (await readPhaseArtifact<Record<string, any>>(engine, job.id, artifactFile('grade_takes', 'plan')))!;
    const second = plan.items.find((i: Record<string, any>) => i.claim.startsWith('GRADE-SECOND'));
    await engine.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES('default',$1,$2,1,false,now())`, [`gbrain-protected-grade-attempt:${second.takeId}`, takeContentKey(second, plan.settings)]);
  };
  expect(await f.control.runPhases(job.id, 'late-bound')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(1);
  expect(await outcomeOf(job.id, 'grade_takes')).toMatchObject({ disposition: 'backlog', planned: 2, verdicts: 1 });
}, 120_000);

test('calibration_profile: two measured failures on one digest bound it (strike_bound, no call)', async () => {
  await seedResolved(5);
  const f = await fixture();
  judgeFails = true; // establishes the digest (attempt marker) without a row
  const first = await f.schedule();
  await runWorker(f.control, first.id);
  const digest0 = (await readPhaseArtifact<Record<string, any>>(engine, first.id, artifactFile('calibration_profile', 'attempt')))!.digest as string;
  judgeFails = false; chatCalls = 0;
  await engine.executeRaw("DELETE FROM extract_atoms_transcript_state WHERE source_id='default'");
  await engine.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
    VALUES('default','gbrain-protected-calibration-strike:self',$1,2,false,now())`, [digest0.slice(0, 16)]);
  const second = await f.schedule();
  await runWorker(f.control, second.id);
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(second.id, 'calibration_profile')).toMatchObject({ disposition: 'backlog', reason: 'strike_bound' });
}, 180_000);

test('measureScorecard equals legacy getScorecard (no active or deleted-page filter) apart from the normalized private exclusion', async () => {
  await seedResolved(5);
  await coordinated('default', async tx => {
    await tx.executeRaw("UPDATE takes SET active=false WHERE claim='Synthetic resolved call 2'");
    await tx.executeRaw("UPDATE pages SET deleted_at=now() WHERE source_id='default' AND slug='notes/record'");
  });
  const ours = await measureScorecard(engine, 'default');
  const legacy = await engine.getScorecard({ holder: 'self', sourceId: 'default', excludePrivate: true }, undefined);
  // The legacy exact-match filter also counts the ` Private ` page's resolved take; ours does not.
  expect(legacy.resolved).toBe(ours.scorecard.resolved + 1);
  await coordinated('default', tx => tx.executeRaw("DELETE FROM pages WHERE source_id='default' AND slug='notes/case-private-record'"));
  expect((await measureScorecard(engine, 'default')).scorecard).toEqual(await engine.getScorecard({ holder: 'self', sourceId: 'default', excludePrivate: true }, undefined));
  expect(ours.scorecard.resolved).toBe(5);
}, 120_000);

test('gradeScanOverflow counts exactly the default source\'s candidate takes (normalized private pages excluded)', async () => {
  await publish('notes/two', `# Two\n\n${takesFence([`| 1 | Overflow gizmo one | bet | world | 0.6 | ${OLD} | s |`,
    `| 2 | Overflow gizmo two | bet | world | 0.6 | ${OLD} | s |`, `| 3 | Self gizmo | bet | self | 0.6 | ${OLD} | s |`].join('\n'))}\n`);
  await publish('notes/case-private-two', `# P\n\n${takesFence(`| 1 | Private gizmo | bet | world | 0.6 | ${OLD} | s |`)}\n`, { visibility: ' Private ' });
  expect(await gradeScanOverflow(engine, 1)).toEqual({ sourceId: 'default', candidates: 2 });
  expect(await gradeScanOverflow(engine, 2)).toBeNull();
  expect(await gradeScanOverflow(engine)).toBeNull();
});


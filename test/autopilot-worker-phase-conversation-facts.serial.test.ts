/**
 * Track D5: protected conversation_facts_backfill adapter behind the B3 pause
 * switch. Same harness shape as the D1/D4 suites: genuine OAuth clients and
 * permits, the deployment writer guard ENABLED, the REAL jobs.ts handlers and
 * worker-control port, native `extract_facts` / `conversation_facts_v1`
 * publication through the persistence coordinator, the real completion
 * verifier. Only the chat and embedding transports are replaced (no network,
 * no real keys).
 *
 * conversation_facts_backfill is in the `default` source's implicit plan, so
 * every case runs on `default` and resets that source per case.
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
import { cfbAttemptGuard, DEPLOYED_DEFAULT_TYPES, resolveCfbSettings } from '../src/core/autopilot-service/worker-phase-conversation-facts.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { cycleLockIdFor, ALL_PHASES } from '../src/core/cycle.ts';
import { resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer, persistenceConsumerStatus } from '../src/core/persistence/service.ts';
import { withCoordinatedWrite } from '../src/core/persistence/context.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { admitWrite } from '../src/core/persistence/journal.ts';
import { CONVERSATION_ROW_BASE } from '../src/core/persistence/conversation-facts-publication.ts';
import { compileCanonicalFactRows } from '../src/core/persistence/canonical-projections.ts';
import { describeFactsExtractionRequest, extractFactsFromTurnWithOutcome, FrozenFactsRequestError } from '../src/core/facts/extract.ts';
import { admitConversationFacts } from '../src/core/persistence/conversation-facts-publication.ts';
import { rebuildCfbIntent } from '../src/core/autopilot-service/worker-phase-conversation-facts.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { runPhaseConversationFactsBackfill } from '../src/core/cycle/conversation-facts-backfill.ts';
import { findFreshExtractionOutcomes, CHECKPOINT_OP, extractConversationFactsFingerprint, PER_SEGMENT_SOURCE_PREFIX } from '../src/commands/extract-conversation-facts.ts';
import { TERMINAL_AUDIT_SOURCE, NON_EXTRACTABLE_AUDIT_SOURCE } from '../src/core/facts/audit-sources.ts';
import { assertSafeE2eDatabaseUrl } from './helpers/db-guard.ts';
import { installSyntheticPacks } from './helpers/synthetic-schema-pack.ts';
import { bindProtectedPackSource } from '../src/core/autopilot-service/worker-phase-skips.ts';
import { measureCyclePack } from '../src/core/cycle/phase-gates.ts';
import { hasAIInvocationGuard } from '../src/core/ai/invocation-guard.ts';
import { __setChatTransportForTests, __setEmbedTransportForTests, type ChatOpts, type ChatResult } from '../src/core/ai/gateway.ts';

const BACKEND = process.env.GBRAIN_TEST_PHASE_BACKEND === 'postgres' ? 'postgres' : 'pglite';
const MODEL = 'anthropic:claude-haiku-4-5';
const SINCE = '2026-10-28T00:00:00.000Z';
const ENABLED = 'cycle.conversation_facts_backfill.enabled';
const pauseOf = (allow_phases: string[]) => resolveAutopilotPause({ engine: BACKEND,
  autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } } as unknown as GBrainConfig);

let engine: BrainEngine; let provider: GBrainOAuthProvider; let brainId: string; let dims = 0;
const OTHER = `cfb-other-${randomUUID().replaceAll('-', '').slice(0, 12)}`;
const bearers = new Map<string, string>();
const config = { engine: BACKEND } as unknown as GBrainConfig & Record<string, unknown>;
let chatCalls = 0; let embedCalls = 0; let lastDaemonError: unknown;
const guardSeen: boolean[] = []; const chatInputs: string[] = []; const chatSystems: string[] = [];
let onChat: ((content: string) => Promise<void>) | null = null; let failTransport = false;
const NO_PACK_PHASES = 'synthetic-no-cycle-phases';
let restorePacks: () => void = () => {};
const priorEnv = { ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY, OPENAI_API_KEY: process.env.OPENAI_API_KEY, GBRAIN_SCHEMA_PACK: process.env.GBRAIN_SCHEMA_PACK };

function reply(content: string): string {
  if (!content.includes('<turn>')) return 'unexpected prompt';
  if (content.includes('MALFORMED-SEG')) return 'not json at all';
  const facts = [];
  if (content.includes('renewal')) facts.push({ fact: 'The synthetic cohort renews annually', kind: 'fact', entity: null, confidence: 0.9, notability: 'high' });
  if (content.includes('launch')) facts.push({ fact: 'The synthetic launch moved to May', kind: 'event', entity: null, confidence: 0.8, notability: 'medium' });
  return JSON.stringify({ facts });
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
  dims = Number(/\((\d+)\)$/.exec(col.t)![1]);
  process.env.ANTHROPIC_API_KEY = 'synthetic-no-network'; process.env.OPENAI_API_KEY = 'synthetic-no-network';
  __setChatTransportForTests(async (opts: ChatOpts): Promise<ChatResult> => {
    chatCalls++;
    const content = String(opts.messages[0]?.content ?? '');
    chatInputs.push(content); chatSystems.push(String(opts.system ?? ''));
    guardSeen.push(hasAIInvocationGuard());
    if (onChat) await onChat(content);
    if (failTransport) throw new Error('socket hang up (synthetic transport failure, no usage)');
    const text = reply(content);
    return { text, blocks: [{ type: 'text', text }], stopReason: 'end', model: MODEL, providerId: 'anthropic',
      usage: { input_tokens: 100, output_tokens: 50, cache_read_tokens: 0, cache_creation_tokens: 0 } } as ChatResult;
  });
  __setEmbedTransportForTests((async ({ values }: { values: string[] }) => {
    embedCalls += values.length;
    return { embeddings: values.map((_, i) => Array.from({ length: dims }, (_x, k) => (k === i % dims ? 1 : 0))), usage: { tokens: 10 } };
  }) as never);
  await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
  await engine.executeRaw("UPDATE sources SET local_path=NULL WHERE id='default'");
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [OTHER]);
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  await engine.setConfig('models.chat', MODEL);
  await engine.setConfig('facts.extraction_model', MODEL);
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
  const step = (name: string) => console.error(`[d5-afterAll] ${new Date().toISOString()} ${name}`);
  const json = (v: unknown) => JSON.stringify(v, (_k, x) => typeof x === 'bigint' ? String(x) : x);
  step(`consumer ${json(persistenceConsumerStatus(engine))}`);
  try { await disposePersistenceConsumer(engine); } catch (error) { step(`dispose failed: ${String(error)}`); }
  try {
    step('reset default source'); await resetDefault();
    await engine.executeRaw("DELETE FROM config WHERE key LIKE 'cycle.conversation_facts_backfill.%' OR key IN ('cycle.propose_takes.enabled','models.chat','facts.extraction_model','facts.extraction_enabled','facts.extraction_prompt_appendix')");
    step('disable writer guard'); await engine.executeRaw('UPDATE persistence_brain SET enabled=false WHERE singleton=1');
    await engine.executeRaw('DELETE FROM facts WHERE source_id=$1', [OTHER]);
    await engine.executeRaw('DELETE FROM pages WHERE source_id=$1', [OTHER]);
    await engine.executeRaw('DELETE FROM sources WHERE id=$1', [OTHER]);
    const clients = [...bearers.keys()];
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
  await engine.executeRaw('DELETE FROM op_checkpoints WHERE op=$1', [CHECKPOINT_OP]);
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
  chatCalls = 0; embedCalls = 0; onChat = null; failTransport = false; guardSeen.length = 0; chatInputs.length = 0;
  process.env.GBRAIN_SCHEMA_PACK = NO_PACK_PHASES;
  await engine.executeRaw("DELETE FROM config WHERE key LIKE 'cycle.conversation_facts_backfill.%' OR key IN ('facts.extraction_enabled','facts.extraction_prompt_appendix')");
  await coordinated(OTHER, async tx => { await tx.executeRaw('DELETE FROM facts WHERE source_id=$1', [OTHER]); await tx.executeRaw('DELETE FROM pages WHERE source_id=$1', [OTHER]); });
  await engine.setConfig('cycle.propose_takes.enabled', 'false');
  await engine.setConfig(ENABLED, 'true'); // production: enabled=true, types key absent
});

async function fixture(pause?: AutopilotPauseState) {
  const sourceId = 'default';
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const client = await provider.registerClientManual(`synthetic-cfb-${randomUUID().slice(0, 8)}`, ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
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
const PHASE = 'conversation_facts_backfill' as const;
const verify = (b: WorkerExecutionBinding) => engine.transaction(tx => verifyProtectedPhase(PHASE, tx, b, engine));
const outcomeOf = async (jobId: number) => readPhaseArtifact<Record<string, any>>(engine, jobId, outcomeFile(PHASE, (await bindingOf(jobId)).generation));
async function inRollback<T>(fn: (tx: BrainEngine) => Promise<T>): Promise<T> {
  let out!: T;
  await engine.transaction(async tx => { out = await fn(tx); throw new Error('rollback-simulation'); })
    .catch(error => { if ((error as Error).message !== 'rollback-simulation') throw error; });
  return out;
}
const line = (who: string, time: string, text: string) => `**${who}** (2024-03-15 ${time}): ${text}`;
/** Two segments (a 2h gap), each with two speakers. */
const MEETING = [line('Alice Example', '9:00 AM', 'We discussed the renewal plan.'), line('Bob Example', '9:05 AM', 'Agreed on renewal terms.'),
  line('Alice Example', '11:30 AM', 'The launch slipped.'), line('Bob Example', '11:35 AM', 'Yes the launch moved.')].join('\n');
async function seedPage(slug: string, type: string, body: string, frontmatter: Record<string, unknown> = {}) {
  await coordinated('default', tx => tx.putPage(slug, { type: type as never, title: slug, compiled_truth: body, timeline: '', frontmatter }, { sourceId: 'default' }));
}
const factsOf = (slug: string) => engine.executeRaw<{ fact: string; source: string; source_session: string | null; row_num: number; valid_from: Date;
  visibility: string; has_embedding: boolean }>(`SELECT fact,source,source_session,row_num,valid_from,visibility,embedding IS NOT NULL AS has_embedding
  FROM facts WHERE source_id='default' AND source_markdown_slug=$1 ORDER BY row_num`, [slug]);
const receiptsOf = (clientId: string) => engine.executeRaw<{ state: string; operation: string; slug: string }>(
  "SELECT state,operation,slug FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1 ORDER BY slug", [clientId]);
const pageRow = async (slug: string) => (await engine.getPage(slug, { sourceId: 'default' }))!;

test('the native backfill is refused by the writer guard; the protected adapter publishes rebuilt-world segment facts natively with terminal row + checkpoint', async () => {
  const factsFence = `<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
| 1 | SECRET-PRIVATE-ROW | fact | 1.0 | private | high | 2020-01-01 |  | s |  |
<!--- gbrain:facts:end -->`;
  await seedPage('meetings/2024-03-15', 'meeting', `${MEETING}\n\n${factsFence}\n`);
  await seedPage('slack/private-day', 'slack', [line('Alice Example', '9:00 AM', 'SECRET-PRIVATE-PAGE renewal'), line('Bob Example', '9:01 AM', 'ok renewal')].join('\n'), { visibility: 'private' });
  await seedPage('email/2024-03-15', 'email', [line('Alice Example', '9:00 AM', 'SECRET-EMAIL renewal'), line('Bob Example', '9:01 AM', 'ok')].join('\n'));
  // Native, under the writer guard: every page is PAID for (whole raw body sent, private page and private fence
  // row included), then its raw insertFacts is refused (writer_coordinator_required): nothing is written.
  const legacy = await runPhaseConversationFactsBackfill(engine, {});
  expect(legacy.status).toBe('warn');
  expect(legacy.details).toMatchObject({ pages_failed: 3, facts_inserted: 0 });
  expect(chatCalls).toBe(3);
  expect(chatInputs.join('\n')).toContain('SECRET-PRIVATE-PAGE');
  expect(await factsOf('meetings/2024-03-15')).toEqual([]);
  chatCalls = 0; chatInputs.length = 0; guardSeen.length = 0; embedCalls = 0;
  const f = await fixture();
  const job = await f.schedule();
  const row = await runWorker(f.control, job.id);
  expect(lastDaemonError).toBeUndefined();
  expect(row.status).toBe('completed');
  expect(row.result?.phases.phases).toContainEqual({ phase: PHASE, state: 'ran', disposition: 'complete' });
  // Two segments of the meeting; the private slack page is withheld; email is not a default type ([meeting, slack]).
  expect(chatCalls).toBe(2);
  expect(guardSeen).toEqual([true, true]);
  const sent = chatInputs.join('\n');
  for (const secret of ['SECRET-PRIVATE-ROW', 'SECRET-PRIVATE-PAGE', 'SECRET-EMAIL']) expect(sent).not.toContain(secret);
  // The page's indexed fence row (row 1, extract_facts) keeps its number; this command's rows use the disjoint high range.
  const all = await factsOf('meetings/2024-03-15');
  expect(all.map(r => [r.row_num, r.fact])).toContainEqual([1, 'SECRET-PRIVATE-ROW']);
  const facts = all.filter(r => r.source.startsWith(PER_SEGMENT_SOURCE_PREFIX));
  expect(facts.map(r => [r.row_num, r.fact, r.source])).toEqual([
    [CONVERSATION_ROW_BASE, 'The synthetic cohort renews annually', PER_SEGMENT_SOURCE_PREFIX],
    [CONVERSATION_ROW_BASE + 1, 'The synthetic launch moved to May', PER_SEGMENT_SOURCE_PREFIX],
    [CONVERSATION_ROW_BASE + 2, 'EXTRACTION_COMPLETE', TERMINAL_AUDIT_SOURCE],
  ]);
  // Original provenance: segment start as valid_from, the native session, private by default, embeddings frozen.
  expect(new Date(facts[0].valid_from).toISOString()).toBe('2024-03-15T09:00:00.000Z');
  expect(new Date(facts[1].valid_from).toISOString()).toBe('2024-03-15T11:30:00.000Z');
  expect(facts[0].source_session).toBe(`${PER_SEGMENT_SOURCE_PREFIX}:meetings/2024-03-15`);
  expect(facts.slice(0, 2).every(r => r.visibility === 'private' && r.has_embedding)).toBe(true);
  expect(embedCalls).toBe(2);
  // The native reader agrees the page is complete; the slack page has no outcome.
  const fresh = await findFreshExtractionOutcomes(engine, 'default', [await pageRow('meetings/2024-03-15'), await pageRow('slack/private-day')]);
  expect([...fresh.entries()]).toEqual([['meetings/2024-03-15', 'complete']]);
  expect(await receiptsOf(f.client.clientId)).toEqual([{ state: 'committed', operation: 'extract_facts', slug: 'meetings/2024-03-15' }]);
  const [cp] = await engine.executeRaw<{ completed_keys: string[] }>('SELECT completed_keys FROM op_checkpoints WHERE op=$1 AND fingerprint=$2',
    [CHECKPOINT_OP, extractConversationFactsFingerprint({ sourceId: 'default' })]);
  expect(cp.completed_keys).toEqual(['default|meetings/2024-03-15|2024-03-15T11:35:00Z']);
  const [spend] = await engine.executeRaw<{ cents: string | null }>("SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1 AND operation=$2", [f.client.clientId, PHASE]);
  expect(Number(spend.cents)).toBeGreaterThan(0);
  expect(await engine.executeRaw("SELECT 1 FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path LIKE 'gbrain-protected-cfb-attempt:%'")).toEqual([]);
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'complete', planned: 1, published: 1, segments: 2, recordedSegments: 2, facts: 2 });
  const b = await bindingOf(job.id);
  expect(await verify(b)).toBe(true);
  // The window is re-measured under the CURRENT settings: a widened types key (email) is unfinished work.
  expect(await inRollback(async tx => { await tx.executeRaw("INSERT INTO config(key,value) VALUES('cycle.conversation_facts_backfill.types','[\"meeting\",\"slack\",\"email\"]')");
    return verifyProtectedPhase(PHASE, tx, b); })).toBe(false);
  // Mutations the verifier must catch.
  expect(await inRollback(tx => withCoordinatedWrite(tx, ['default'], async () => {
    await tx.executeRaw(`DELETE FROM facts WHERE source_id='default' AND source=$1`, [TERMINAL_AUDIT_SOURCE]); return verifyProtectedPhase(PHASE, tx, b);
  }))).toBe(false);
  expect(await inRollback(async tx => { await tx.executeRaw('DELETE FROM op_checkpoints WHERE op=$1', [CHECKPOINT_OP]); return verifyProtectedPhase(PHASE, tx, b); })).toBe(false);
  await expect(inRollback(async tx => { await tx.executeRaw("UPDATE persistence_requests SET digest=md5(digest) WHERE principal_id=$1", [f.client.clientId]);
    return verifyProtectedPhase(PHASE, tx, b); })).rejects.toMatchObject({ code: 'phase_integrity' });
  const parked = await inRollback(async tx => {
    await tx.executeRaw("UPDATE persistence_requests SET state='queued' WHERE principal_id=$1", [f.client.clientId]);
    return verifyProtectedPhase(PHASE, tx, b).catch(error => error);
  });
  expect(parked).toBeInstanceOf(WorkerTaskParkedError);
  expect(await inRollback(async tx => { await tx.executeRaw(`DELETE FROM config WHERE key=$1`, [ENABLED]); return verifyProtectedPhase(PHASE, tx, b); })).toBe(false);
  // Second cycle: nothing eligible (measured and re-proven); no new call or receipt.
  const second = await f.schedule();
  const again = await runWorker(f.control, second.id);
  expect(again.result?.phases.phases).toContainEqual({ phase: PHASE, state: 'ran', disposition: 'no_eligible' });
  expect(chatCalls).toBe(2);
  expect(await outcomeOf(second.id)).toMatchObject({ measured: { key: ENABLED, value: 'true', window: { work: 0 } } });
  expect(await verify(await bindingOf(second.id))).toBe(true);
  // Widening the types key reopens the window (email now in scope): not proven any more.
  await engine.setConfig('cycle.conversation_facts_backfill.types', JSON.stringify(['meeting', 'slack', 'email']));
  expect(await verify(await bindingOf(second.id))).toBe(false);
  await engine.executeRaw("DELETE FROM config WHERE key='cycle.conversation_facts_backfill.types'");
  // An edited page is unfinished work again.
  await seedPage('meetings/2024-03-15', 'meeting', `${MEETING}\n${line('Alice Example', '11:40 AM', 'one more line')}`);
  expect(await verify(await bindingOf(second.id))).toBe(false);
}, 180_000);

test('genuine skips: disabled key and no eligible pages are measured; the kill switch is never a skip', async () => {
  await engine.executeRaw('DELETE FROM config WHERE key=$1', [ENABLED]); // absent key: native default OFF
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  const off = await f.schedule();
  await runWorker(f.control, off.id);
  expect(await outcomeOf(off.id)).toMatchObject({ disposition: 'disabled', measured: { key: ENABLED, value: null } });
  expect(await verify(await bindingOf(off.id))).toBe(true);
  await engine.setConfig(ENABLED, 'off');
  expect(await verify(await bindingOf(off.id))).toBe(true); // an OFF spelling is still disabled
  await engine.setConfig(ENABLED, 'yes');
  expect(await verify(await bindingOf(off.id))).toBe(false); // re-measured, no longer a skip
  // The facts kill switch: not a genuine skip, never verifies, no provider call.
  await engine.setConfig('facts.extraction_enabled', 'false');
  const killed = await f.schedule();
  await runWorker(f.control, killed.id);
  expect(await outcomeOf(killed.id)).toMatchObject({ disposition: 'extraction_disabled' });
  expect(await verify(await bindingOf(killed.id))).toBe(false);
  await engine.executeRaw("DELETE FROM config WHERE key='facts.extraction_enabled'");
  expect(chatCalls).toBe(0);
  expect((await resolveCfbSettings(engine)).types).toEqual([...DEPLOYED_DEFAULT_TYPES]);
}, 120_000);

test('a matched page with one message publishes its non-extractable row without a provider call; prior partial-run rows are replaced', async () => {
  await seedPage('meetings/one', 'meeting', line('Alice Example', '9:00 AM', 'only one message'));
  await seedPage('meetings/two', 'meeting', MEETING);
  // A prior crashed legacy run left a segment fact and a stale terminal row (old version token) for meetings/two.
  await coordinated('default', tx => tx.insertFacts([
    { fact: 'stale partial fact', kind: 'fact', source: PER_SEGMENT_SOURCE_PREFIX, source_session: 'x', row_num: 0, source_markdown_slug: 'meetings/two' },
    { fact: 'EXTRACTION_COMPLETE', kind: 'fact', source: TERMINAL_AUDIT_SOURCE, source_session: 'old-token', row_num: 1, source_markdown_slug: 'meetings/two' },
    { fact: 'an unrelated user fact', kind: 'fact', source: 'mcp:remember', row_num: 9, source_markdown_slug: 'meetings/two' },
  ], { source_id: 'default' }));
  const f = await fixture();
  const job = await f.claim('lease-a');
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(2); // only meetings/two's two segments
  expect((await factsOf('meetings/one')).map(r => [r.fact, r.source])).toEqual([['EXTRACTION_NOT_APPLICABLE', NON_EXTRACTABLE_AUDIT_SOURCE]]);
  const two = (await factsOf('meetings/two')).map(r => r.fact);
  expect(two).not.toContain('stale partial fact');
  expect(two).toContain('an unrelated user fact'); // never touched: not this command's row
  expect(two.filter(t => t === 'EXTRACTION_COMPLETE')).toHaveLength(1);
  expect(await receiptsOf(f.client.clientId)).toHaveLength(2);
  // Same claim generation: the recorded outcome replays; no new call or receipt.
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed', phases: expect.arrayContaining([{ phase: PHASE, state: 'replayed', disposition: 'complete' }]) });
  expect(chatCalls).toBe(2);
  expect(await receiptsOf(f.client.clientId)).toHaveLength(2);
  expect(await verify(await bindingOf(job.id))).toBe(true);
}, 120_000);

test('budget below one segment estimate, an ambiguous marker and the cross-job unresolved bound make no provider call', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  await engine.setConfig('cycle.conversation_facts_backfill.max_cost_usd', '0.000001');
  const capped = await f.schedule();
  await runWorker(f.control, capped.id);
  expect(await outcomeOf(capped.id)).toMatchObject({ disposition: 'backlog', budgetExhausted: true, published: 0 });
  expect(await verify(await bindingOf(capped.id))).toBe(false);
  await engine.executeRaw("DELETE FROM config WHERE key='cycle.conversation_facts_backfill.max_cost_usd'");
  expect(chatCalls).toBe(0);
  // A marker committed by an earlier claim with no frozen result: ambiguous, never re-called in that job.
  const job = await f.claim('ambiguous');
  const b = await bindingOf(job.id);
  const header = jobHeader(PHASE, b);
  const page = await pageRow('meetings/a');
  const [snap] = await engine.executeRaw<{ rev: string }>("SELECT knowledge_revision::text AS rev FROM pages WHERE source_id='default' AND slug='meetings/a'");
  const settings = await resolveCfbSettings(engine);
  await engine.transaction(async tx => {
    await writePhaseArtifact(tx, job.id, artifactFile(PHASE, 'plan'), { ...header, startedAt: new Date().toISOString(), settings, truncated: false,
      items: [{ ordinal: 0, slug: 'meetings/a', pageId: Number(page.id), revision: snap.rev, versionToken: 'v', work: 'segments', reason: null,
        segments: [{ index: 0, startIso: '2024-03-15T09:00:00Z', endIso: '2024-03-15T09:05:00Z', textDigest: 'x' }] }] });
    await writePhaseArtifact(tx, job.id, artifactFile(PHASE, 'attempt-0-0'), { ...header, ordinal: 0, index: 0, slug: 'meetings/a', promptDigest: 'x', estimateUsd: 0.01 });
  });
  expect(await f.control.runPhases(job.id, 'ambiguous')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(0);
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'backlog', spendUsd: 0.01 });
  expect(await readPhaseArtifact(engine, job.id, artifactFile(PHASE, 'seg-0-0'))).toMatchObject({ state: 'ambiguous_attempt' });
  expect(await verify(b)).toBe(false);
  // Cross-job: an unresolved attempt on identical segment content (another job crashed after its marker) blocks the call.
  failTransport = true;
  const failing = await f.schedule();
  await runWorker(f.control, failing.id);
  expect(chatCalls).toBe(1); // first segment's call fails with unknown billing; the page stops there
  expect(await readPhaseArtifact(engine, failing.id, artifactFile(PHASE, 'seg-0-0'))).toMatchObject({ state: 'provider_failed' });
  const [counter] = await engine.executeRaw<{ n: number }>("SELECT fail_count AS n FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path='gbrain-protected-cfb-attempt:meetings/a'");
  expect(Number(counter.n)).toBe(1); // unknown usage: estimate stays charged, attempt unresolved
  failTransport = false;
  const bounded = await f.schedule();
  await runWorker(f.control, bounded.id);
  expect(chatCalls).toBe(1);
  expect(await readPhaseArtifact(engine, bounded.id, artifactFile(PHASE, 'seg-0-0'))).toMatchObject({ state: 'attempt_bound', spendUsd: 0 });
  expect(await verify(await bindingOf(bounded.id))).toBe(false);
}, 180_000);

test('pause parks before any backfill write unless the phase is allowed; a lock takeover during the provider call records nothing', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  const job = await f.claim('lease-a');
  const others = PROTECTED_PHASES.filter(p => p !== PHASE);
  for (const allow of [[], others]) {
    const paused = f.port(pauseOf(allow));
    expect(await paused.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
    expect(await paused.runPhases(job.id, 'lease-a')).toEqual({ state: 'parked', phases: [], reason: 'autopilot_paused' });
  }
  expect(await receiptsOf(f.client.clientId)).toEqual([]); expect(chatCalls).toBe(0);
  onChat = async () => { await engine.executeRaw('UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=$1', [cycleLockIdFor('default')]); };
  const allowed = f.port(pauseOf([...PROTECTED_PHASES]));
  expect(await allowed.startup({ queue: 'default', registeredNames: ['autopilot-cycle'] })).toMatchObject({ state: 'ready' });
  expect(await allowed.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  expect(chatCalls).toBe(1);
  const files = (await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [job.id])).map(r => r.filename);
  expect(files.some(n => n.includes(`${PHASE}.attempt-0-0`))).toBe(true);
  expect(files.some(n => n.includes(`${PHASE}.seg-`))).toBe(false);
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  expect(await factsOf('meetings/a')).toEqual([]);
  expect(ALL_PHASES.filter(p => (PROTECTED_PHASES as readonly string[]).includes(p))).toEqual([...PROTECTED_PHASES]);
}, 180_000);

test('conversation_facts_v1 is admitted only inside its protected scope; the per-attempt guard bounds attempts to the settled estimate', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  const page = await pageRow('meetings/a');
  const intent = { kind: 'conversation_facts_v1', version: 1, slug: 'meetings/a', client_id: f.client.clientId, source_id: 'default' };
  await expect(admitWrite(engine, { principal: { kind: 'oauth_client', id: f.client.clientId }, operation: 'extract_facts', sourceId: 'default',
    sourceIncarnation: f.incarnation, slug: 'meetings/a', pageId: Number(page.id), requestId: randomUUID(), callerIntent: intent, intent,
    authority: { version: 1, principal: { kind: 'oauth_client', id: f.client.clientId }, remote: true, sourceId: 'default', sourceIncarnation: f.incarnation,
      excludePrivate: true, scopes: ['write'], operations: null, slugPrefixes: null } as never })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  const overrides = {};
  const ledger = { chat: 0, embed: 0, unknownUsage: false };
  const guard = cfbAttemptGuard(1000, 1, overrides, ledger);
  for (let i = 0; i < 3; i++) await guard({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 100 });
  await expect(guard({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 100 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(cfbAttemptGuard(1000, 1e-9, overrides)({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 100 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(cfbAttemptGuard(1000, 1, overrides)({ operation: 'x', kind: 'chat', model: 'anthropic:claude-synthetic-unpriced-9', maxOutputTokens: 100 }))
    .rejects.toMatchObject({ code: 'budget_exhausted' });
  expect(ledger.chat).toBe(3);
  // Bound to the frozen request: its model and one of its two output caps; nothing else, at any price.
  const frozen = cfbAttemptGuard(1000, 10, overrides, undefined, { model: MODEL, caps: [100, 200], embeddingInvocation: 'openai:text-embedding-3-large' });
  await frozen({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 200 });
  await expect(frozen({ operation: 'x', kind: 'chat', model: MODEL, maxOutputTokens: 150 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(frozen({ operation: 'x', kind: 'chat', model: 'anthropic:claude-sonnet-4-6', maxOutputTokens: 100 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await expect(frozen({ operation: 'x', kind: 'embedding', model: 'openai:text-embedding-3-small', maxOutputTokens: 0 })).rejects.toMatchObject({ code: 'budget_exhausted' });
  await frozen({ operation: 'x', kind: 'embedding', model: 'openai:text-embedding-3-large', maxOutputTokens: 0 });
}, 60_000);

/** Steal the default source's cycle lock from inside a native write (fires after the writer's own fence check). */
async function withStealTrigger(table: string, when: string, fn: () => Promise<void>) {
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d5_test_steal() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id='${cycleLockIdFor('default')}'; RETURN NEW; END $fn$`);
  await engine.executeRaw(`CREATE TRIGGER d5_test_steal AFTER INSERT OR UPDATE ON ${table} FOR EACH ROW WHEN (${when}) EXECUTE FUNCTION d5_test_steal()`);
  try { await fn(); } finally {
    await engine.executeRaw(`DROP TRIGGER IF EXISTS d5_test_steal ON ${table}`);
    await engine.executeRaw('DROP FUNCTION IF EXISTS d5_test_steal()');
  }
}

test('publication re-checks privacy and revision: a page made private or edited during extraction is never published', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  await seedPage('meetings/b', 'meeting', MEETING.replace(/renewal/g, 'pricing'));
  const f = await fixture();
  // During meetings/a's last segment call it turns private; during meetings/b's it is edited.
  onChat = async content => {
    if (content.includes('Page: meetings/a') && content.includes('launch')) await seedPage('meetings/a', 'meeting', MEETING, { visibility: 'private' });
    if (content.includes('Page: meetings/b') && content.includes('launch')) await seedPage('meetings/b', 'meeting', `${MEETING}\n${line('Bob Example', '11:50 AM', 'edit')}`);
  };
  const job = await f.claim('lease-a');
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(4);
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  // A visibility change is a canonical edit (new revision): both pages are refused at the fenced pre-publication re-check.
  const records = await Promise.all([0, 1].map(o => readPhaseArtifact<Record<string, any>>(engine, job.id, artifactFile(PHASE, `page-${o}`))));
  expect(records.map(r => [r!.slug, r!.state]).sort()).toEqual([['meetings/a', 'superseded'], ['meetings/b', 'superseded']]);
  // The next job's window sees the private page as withheld (never sent) and the edited page as work.
  const next = await f.schedule();
  chatCalls = 0; chatInputs.length = 0; onChat = null;
  await runWorker(f.control, next.id);
  expect(chatInputs.join('\n')).not.toContain('Page: meetings/a');
  expect(await outcomeOf(next.id)).toMatchObject({ disposition: 'complete', published: 1, measured: { window: { counts: { withheld: 1, segments: 1 } } } });
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'backlog', published: 0 });
  expect(await verify(await bindingOf(job.id))).toBe(false);
  expect(await factsOf('meetings/a')).toEqual([]);
}, 180_000);

test('fencing: a takeover inside the native publication commit refuses the page record; the next claim resumes on the receipt without a new call', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  let jobId = 0;
  await withStealTrigger('persistence_requests', "NEW.state='committed' AND NEW.operation='extract_facts'", async () => {
    const job = await f.claim('steal-commit'); jobId = job.id;
    expect(await f.control.runPhases(job.id, 'steal-commit')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
  });
  expect(await receiptsOf(f.client.clientId)).toMatchObject([{ state: 'committed', operation: 'extract_facts' }]);
  expect(await readPhaseArtifact(engine, jobId, artifactFile(PHASE, 'page-0'))).toBeNull();
  expect(chatCalls).toBe(2);
  await engine.executeRaw('DELETE FROM gbrain_cycle_locks WHERE id=$1', [cycleLockIdFor('default')]);
  // Same job, same claim: the recorded segments and the committed receipt are reused; no provider call, no second request.
  expect(await f.control.runPhases(jobId, 'steal-commit')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(2);
  expect(await receiptsOf(f.client.clientId)).toHaveLength(1);
  expect(await readPhaseArtifact(engine, jobId, artifactFile(PHASE, 'page-0'))).toMatchObject({ state: 'published', facts: 2 });
  expect(await verify(await bindingOf(jobId))).toBe(true);
}, 180_000);

test('the switches are re-read before every segment call: disabling mid-page stops further calls and publishes nothing', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  onChat = async () => { await engine.setConfig(ENABLED, 'false'); };
  const job = await f.claim('lease-a');
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  expect(chatCalls).toBe(1);
  expect(await receiptsOf(f.client.clientId)).toEqual([]);
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'disabled', measured: { key: ENABLED, value: 'false' }, recordedSegments: 1 });
  expect(await verify(await bindingOf(job.id))).toBe(true); // a measured disabled skip, while it still reads disabled
  await engine.setConfig(ENABLED, 'true');
  expect(await verify(await bindingOf(job.id))).toBe(false);
}, 120_000);

test('fencing: a takeover right after the pre-call heartbeat is refused by the fenced segment gate (no marker, no call, no spend)', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  await engine.executeRaw('CREATE TABLE IF NOT EXISTS d5_test_once(fired int)');
  await engine.executeRaw('DELETE FROM d5_test_once');
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d5_test_steal_after_refresh() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
    IF pg_trigger_depth() > 1 THEN RETURN NEW; END IF;
    IF EXISTS (SELECT 1 FROM minion_attachments WHERE filename LIKE '%conversation_facts_backfill.plan.json') AND NOT EXISTS (SELECT 1 FROM d5_test_once) THEN
      INSERT INTO d5_test_once VALUES (1);
      UPDATE gbrain_cycle_locks SET acquisition_token=gen_random_uuid() WHERE id=NEW.id;
    END IF;
    RETURN NEW; END $fn$`);
  await engine.executeRaw('CREATE TRIGGER d5_test_steal_after_refresh AFTER UPDATE ON gbrain_cycle_locks FOR EACH ROW EXECUTE FUNCTION d5_test_steal_after_refresh()');
  try {
    const job = await f.claim('steal-gate');
    expect(await f.control.runPhases(job.id, 'steal-gate')).toMatchObject({ state: 'parked', reason: 'cycle_lock_lost' });
    expect((await engine.executeRaw('SELECT 1 FROM d5_test_once')).length).toBe(1);
    expect(chatCalls).toBe(0);
    const files = (await engine.executeRaw<{ filename: string }>('SELECT filename FROM minion_attachments WHERE job_id=$1', [job.id])).map(r => r.filename);
    expect(files.some(n => n.includes(`${PHASE}.attempt-`))).toBe(false);
    expect(await engine.executeRaw('SELECT 1 FROM mcp_spend_log WHERE client_id=$1', [f.client.clientId])).toEqual([]);
  } finally {
    await engine.executeRaw('DROP TRIGGER IF EXISTS d5_test_steal_after_refresh ON gbrain_cycle_locks');
    await engine.executeRaw('DROP FUNCTION IF EXISTS d5_test_steal_after_refresh()');
    await engine.executeRaw('DROP TABLE IF EXISTS d5_test_once');
  }
}, 120_000);

/** Run `body` (plpgsql) once per matching row of `table` inside the writer's own transaction. */
async function withTrigger(table: string, when: string, body: string, fn: () => Promise<void>) {
  await engine.executeRaw(`CREATE OR REPLACE FUNCTION d5_test_hook() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN ${body} RETURN NEW; END $fn$`);
  await engine.executeRaw(`CREATE TRIGGER d5_test_hook AFTER INSERT ON ${table} FOR EACH ROW WHEN (${when}) EXECUTE FUNCTION d5_test_hook()`);
  try { await fn(); } finally {
    await engine.executeRaw(`DROP TRIGGER IF EXISTS d5_test_hook ON ${table}`);
    await engine.executeRaw('DROP FUNCTION IF EXISTS d5_test_hook()');
  }
}

test('frozen request: an appendix enlarged after the marker commits is refused before dispatch (no call, attempt resolved at zero)', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  const job = await f.claim('lease-a');
  await withTrigger('minion_attachments', "NEW.filename LIKE '%conversation_facts_backfill.attempt-%'",
    "INSERT INTO config(key,value) VALUES('facts.extraction_prompt_appendix', repeat('APPENDIX-GROWN ', 2000)) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value;",
    async () => { expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' }); });
  expect(chatCalls).toBe(0);
  expect(await readPhaseArtifact(engine, job.id, artifactFile(PHASE, 'seg-0-0'))).toMatchObject({ state: 'settings_changed', spendUsd: 0 });
  expect(await engine.executeRaw("SELECT 1 FROM extract_atoms_transcript_state WHERE source_id='default' AND file_path LIKE 'gbrain-protected-cfb-attempt:%'")).toEqual([]);
  const [spend] = await engine.executeRaw<{ cents: string | null }>('SELECT sum(spend_cents)::text AS cents FROM mcp_spend_log WHERE client_id=$1', [f.client.clientId]);
  expect(Number(spend.cents ?? 0)).toBe(0);
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'backlog', published: 0 });
  // The extractor executes only the frozen policy and refuses a request that no longer has the disclosed digest.
  await expect(extractFactsFromTurnWithOutcome({ turnText: 'Alice: renewal', source: PER_SEGMENT_SOURCE_PREFIX, engine,
    frozenRequest: { policy: { model: MODEL, maxTokens: 4000, promptAppendix: null, junkFilter: true }, digest: 'not-the-digest', embedding: null } }))
    .rejects.toBeInstanceOf(FrozenFactsRequestError);
  expect(chatCalls).toBe(0);
}, 120_000);

test('a canonical fence row carrying the command provenance is preserved; only derived rows are replaced; other sources are never planned', async () => {
  const fence = `<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
| 1 | Promoted synthetic claim | fact | 1.0 | world | high | 2024-03-15 |  | cli:extract-conversation-facts |  |
<!--- gbrain:facts:end -->`;
  await seedPage('meetings/a', 'meeting', `${MEETING}\n\n${fence}\n`);
  // Its index row, as fence publication writes it (authored source kept verbatim), plus a derived row from an older run.
  await coordinated('default', tx => tx.insertFacts([
    { fact: 'Promoted synthetic claim', kind: 'fact', visibility: 'world', source: PER_SEGMENT_SOURCE_PREFIX, row_num: 1, source_markdown_slug: 'meetings/a' },
    { fact: 'old derived fact', kind: 'fact', source: PER_SEGMENT_SOURCE_PREFIX, source_session: 'x', row_num: 7, source_markdown_slug: 'meetings/a' },
  ], { source_id: 'default' }));
  await coordinated(OTHER, tx => tx.putPage('meetings/other-source', { type: 'meeting', title: 'x', compiled_truth: MEETING, timeline: '', frontmatter: {} }, { sourceId: OTHER }));
  const f = await fixture();
  const job = await f.claim('lease-a');
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  const plan = await readPhaseArtifact<Record<string, any>>(engine, job.id, artifactFile(PHASE, 'plan'));
  expect(plan!.items.map((i: { slug: string }) => i.slug)).toEqual(['meetings/a']);
  expect(plan!.truncated).toBe(false);
  const rows = (await factsOf('meetings/a')).map(r => [r.row_num, r.fact]);
  expect(rows).toContainEqual([1, 'Promoted synthetic claim']);
  expect(rows.map(r => r[1])).not.toContain('old derived fact');
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'complete', published: 1 });
  expect(await verify(await bindingOf(job.id))).toBe(true);
}, 120_000);

test('coordinator path: a page made private (same revision) or edited after admission is refused at publication; nothing is written', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  const flip = `PERFORM set_config('gbrain.write_sources','["default"]',true);
    UPDATE pages SET frontmatter=frontmatter || '{"visibility":"private"}'::jsonb WHERE source_id='default' AND slug='meetings/a';`;
  const job = await f.claim('lease-a');
  await withTrigger('persistence_requests', "NEW.operation='extract_facts'", flip,
    async () => { expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' }); });
  const [req] = await engine.executeRaw<{ state: string; error_code: string | null }>('SELECT state,error_code FROM persistence_requests WHERE principal_id=$1', [f.client.clientId]);
  expect(req.state === 'failed' || req.state === 'conflict').toBe(true);
  expect(await factsOf('meetings/a')).toEqual([]);
  expect(await readPhaseArtifact(engine, job.id, artifactFile(PHASE, 'page-0'))).toMatchObject({ state: 'publication_failed' });
  // A revision-changing edit between admission and apply: the coordinator's page CAS refuses it.
  await resetDefault(); await seedPage('meetings/b', 'meeting', MEETING);
  const edit = `PERFORM set_config('gbrain.write_sources','["default"]',true);
    UPDATE pages SET knowledge_revision=gen_random_uuid() WHERE source_id='default' AND slug='meetings/b';`;
  const second = await f.claim('lease-b');
  await withTrigger('persistence_requests', "NEW.operation='extract_facts'", edit,
    async () => { expect(await f.control.runPhases(second.id, 'lease-b')).toMatchObject({ state: 'completed' }); });
  const [req2] = await engine.executeRaw<{ state: string }>("SELECT state FROM persistence_requests WHERE principal_id=$1 AND slug='meetings/b'", [f.client.clientId]);
  expect(req2.state === 'failed' || req2.state === 'conflict').toBe(true);
  expect(await factsOf('meetings/b')).toEqual([]);
}, 180_000);

test('the extractor executes the frozen policy: a live appendix and token cap are not read when a frozen request is given', async () => {
  await engine.setConfig('facts.extraction_prompt_appendix', 'LIVE-APPENDIX-NEVER-SENT');
  await engine.setConfig('facts.extraction_max_tokens', '9999');
  const policy = { model: MODEL, maxTokens: 4000, promptAppendix: null, junkFilter: true };
  const input = { turnText: 'Alice: the renewal plan', source: PER_SEGMENT_SOURCE_PREFIX };
  const d = describeFactsExtractionRequest(input, policy);
  chatSystems.length = 0;
  const out = await extractFactsFromTurnWithOutcome({ ...input, engine, frozenRequest: { policy, digest: digest(d), embedding: null } });
  expect(out.ok).toBe(true);
  expect(chatSystems).toHaveLength(1);
  expect(chatSystems[0]).not.toContain('LIVE-APPENDIX-NEVER-SENT');
  await engine.executeRaw("DELETE FROM config WHERE key IN ('facts.extraction_prompt_appendix','facts.extraction_max_tokens')");
}, 60_000);

test('the preparer binds each request to the intent rebuilt from its job: a tampered intent in scope is refused, nothing replaced', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  const f = await fixture();
  const job = await f.claim('lease-a');
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  const before = (await factsOf('meetings/a')).map(r => r.fact);
  const b = await bindingOf(job.id);
  const intent = (await rebuildCfbIntent(engine, b, 0))!;
  const tampered = { ...intent, facts: intent.facts.map((x, i) => (i === 0 ? { ...x, fact: 'TAMPERED-FACT' } : x)) };
  const auth = await provider.verifyAccessToken(f.bearer) as never;
  const row = await admitConversationFacts(engine, auth, randomUUID(), tampered, config, 10_000).catch(error => error);
  void row;
  const reqs = await engine.executeRaw<{ state: string; error_code: string | null }>("SELECT state,error_code FROM persistence_requests WHERE principal_id=$1 ORDER BY created_at", [f.client.clientId]);
  expect(reqs).toHaveLength(2);
  expect(reqs[1].state).toBe('failed');
  expect((await factsOf('meetings/a')).map(r => r.fact)).toEqual(before);
  expect(before).not.toContain('TAMPERED-FACT');
}, 120_000);

test('ownership uses the canonical projection of BOTH sections: a timeline fence row and an escaped claim survive; another writer at the base row is skipped', async () => {
  const fenceOf = (claim: string, row = 1) => `<!--- gbrain:facts:begin -->
| # | claim | kind | confidence | visibility | notability | valid_from | valid_until | source | context |
|---|-------|------|------------|------------|------------|------------|-------------|--------|---------|
| ${row} | ${claim} | fact | 1.0 | world | high | 2024-03-15 |  | cli:extract-conversation-facts |  |
<!--- gbrain:facts:end -->`;
  const timeline = fenceOf('Timeline promoted claim', 2);
  const body = `${MEETING}\n\n${fenceOf('Pipe a \\| b claim')}\n`;
  await coordinated('default', tx => tx.putPage('meetings/a', { type: 'meeting', title: 'meetings/a', compiled_truth: body, timeline, frontmatter: {} }, { sourceId: 'default' }));
  const projected = compileCanonicalFactRows({ compiled_truth: body, timeline }, 'meetings/a', 'default');
  expect(projected.map(r => r.row_num).sort()).toEqual([1, 2]);
  await coordinated('default', tx => tx.insertFacts([...projected.map(r => ({ ...r, source: PER_SEGMENT_SOURCE_PREFIX })),
    { fact: 'another writer at the base row', kind: 'fact', source: 'mcp:remember', row_num: CONVERSATION_ROW_BASE, source_markdown_slug: 'meetings/a' }],
  { source_id: 'default' }));
  const f = await fixture();
  const job = await f.claim('lease-a');
  expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' });
  expect(await outcomeOf(job.id)).toMatchObject({ disposition: 'complete', published: 1 });
  const rows = await factsOf('meetings/a');
  for (const p of projected) expect(rows.map(r => [r.row_num, r.fact])).toContainEqual([p.row_num, p.fact]);
  expect(rows.map(r => [r.row_num, r.fact])).toContainEqual([CONVERSATION_ROW_BASE, 'another writer at the base row']);
  const own = rows.filter(r => r.row_num > CONVERSATION_ROW_BASE).map(r => r.fact);
  expect(own).toEqual(['The synthetic cohort renews annually', 'The synthetic launch moved to May', 'EXTRACTION_COMPLETE']);
}, 120_000);

test('a facts fence that becomes unparseable between admission and apply refuses the publication; nothing is replaced', async () => {
  await seedPage('meetings/a', 'meeting', MEETING);
  await coordinated('default', tx => tx.insertFacts([{ fact: 'old derived fact', kind: 'fact', source: PER_SEGMENT_SOURCE_PREFIX, row_num: 3,
    source_markdown_slug: 'meetings/a' }], { source_id: 'default' }));
  const f = await fixture();
  const job = await f.claim('lease-a');
  const corrupt = `PERFORM set_config('gbrain.write_sources','["default"]',true);
    UPDATE pages SET compiled_truth=compiled_truth || E'\\n<!--- gbrain:facts:begin -->\\n| not | a | table\\n<!--- gbrain:facts:end -->\\n'
      WHERE source_id='default' AND slug='meetings/a';`;
  await withTrigger('persistence_requests', "NEW.operation='extract_facts'", corrupt,
    async () => { expect(await f.control.runPhases(job.id, 'lease-a')).toMatchObject({ state: 'completed' }); });
  const [req] = await engine.executeRaw<{ state: string; error_code: string | null }>('SELECT state,error_code FROM persistence_requests WHERE principal_id=$1', [f.client.clientId]);
  // A body edit moves the page revision, so the coordinator's CAS refuses first (conflict); the preparer's
  // lossless-parse refusal is the same-revision backstop (an unreadable fence is never disclosed by the adapter).
  expect(['failed', 'conflict']).toContain(req.state);
  expect((await factsOf('meetings/a')).map(r => r.fact)).toEqual(['old derived fact']);
}, 120_000);

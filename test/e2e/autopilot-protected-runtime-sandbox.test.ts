/**
 * Fresh-process protected runtime, end to end, on PostgreSQL.
 *
 * Runs ONLY inside the root-owner sandbox (GBRAIN_TEST_PROTECTED_OWNER_SANDBOX=1):
 * a disposable container where this test is uid 0 so it can provision the
 * production-path root-owned owner files under a private /etc/gbrain tmpfs, plus
 * one disposable synthetic PostgreSQL on an internal network. Outside it the
 * suite is not runnable and is reported as skipped (never as a pass).
 *
 * The test process only provisions native state (OAuth client, owner domain,
 * frozen extraction plan via the native extractor with a stubbed chat transport,
 * admitted retrieval maintenance) and schedules protected jobs. A REAL
 * `gbrain jobs work --job-isolation process` child then runs: its createEngine
 * factory loads the owner files, binds the pumps + completion verifier, and each
 * job executes in a REAL `jobs run-child` grandchild. Embeddings go over HTTP to
 * a local OpenAI-compatible fixture server (native gateway route, synthetic
 * vectors; no vendor execution is claimed).
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { chmodSync, existsSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { BrainEngine } from '../../src/core/engine.ts';
import { saveConfig } from '../../src/core/config.ts';
import { GBrainOAuthProvider } from '../../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../../src/core/sql-query.ts';
import { createAutopilotControlService } from '../../src/core/autopilot-service/queue-control.ts';
import { createExtractionProducer } from '../../src/core/autopilot-service/extraction-producer.ts';
import { createExtractionOwnerInitializer, EXTRACTION_OWNER_PROTOCOL, type OwnerDomainConfig } from '../../src/core/autopilot-service/extraction-origin-owner.ts';
import type { ExtractionApproval, ExtractionStatus } from '../../src/core/autopilot-service/extraction-contract.ts';
import type { ServiceApproval } from '../../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval } from '../../src/core/autopilot-service/worker-control-contract.ts';
import { installPageProjection, readProjectionSnapshot, rebuildPendingPageProjections } from '../../src/core/page-state/projections.ts';
import { runPersistenceAdministration } from '../../src/core/persistence/administration.ts';
import { registerLocalWriter, withVerifiedLocalRegistration, localHostId } from '../../src/core/persistence/identity.ts';
import { claimNextWrite } from '../../src/core/persistence/journal.ts';
import { prepareRetrievalMaintenance } from '../../src/core/persistence/retrieval-maintenance-prepare.ts';
import { publishMutation } from '../../src/core/persistence/coordinator.ts';
import { disposePersistenceConsumer } from '../../src/core/persistence/service.ts';
import type { PersistenceEffect } from '../../src/core/persistence/effect-model.ts';
import { getEmbeddingDimensions, getEmbeddingModel, __setChatTransportForTests } from '../../src/core/ai/gateway.ts';
import { quoteIdentifier, resolveActiveEmbeddingColumnFromEngine } from '../../src/core/search/embedding-column.ts';

const SANDBOX = process.env.GBRAIN_TEST_PROTECTED_OWNER_SANDBOX === '1' && process.getuid?.() === 0
  && !!process.env.GBRAIN_TEST_PROTECTED_PG_URL && existsSync('/etc/gbrain');
const describeSandbox = SANDBOX ? describe : describe.skip;
const url = process.env.GBRAIN_TEST_PROTECTED_PG_URL ?? '';

let engine: BrainEngine; let model: string; let dimensions: number;
let sourceId: string; let clientId: string; let bearer: string;
let parent: ExtractionStatus; let cycleId: number; let embedId: number;
const effects: PersistenceEffect[] = [];
let server: ReturnType<typeof Bun.serve> | undefined; let embeddingRequests = 0;
let child: ReturnType<typeof Bun.spawn> | undefined; let childLog = '';

async function waitFor<T>(read: () => Promise<T>, done: (value: T) => boolean, ms: number): Promise<T> {
  const until = Date.now() + ms; let value = await read();
  while (!done(value) && Date.now() < until) { await Bun.sleep(250); value = await read(); }
  return value;
}
const job = async (id: number) => (await engine.executeRaw<{ status: string; attempts_made: number; result: Record<string, unknown> | null; error_text: string | null }>(
  'SELECT status,attempts_made,result,error_text FROM minion_jobs WHERE id=$1', [id]))[0];

describeSandbox('protected runtime in a fresh `jobs work` + `jobs run-child` process tree', () => {
  beforeAll(async () => {
    engine = await createOperatorEngine({ engine: 'postgres', database_url: url });
    await engine.connect({ engine: 'postgres', database_url: url }); await engine.initSchema();
    await engine.setConfig('sync.write_through', 'false');
    await engine.setConfig('facts.extraction_enabled', 'true');
    model = getEmbeddingModel(); dimensions = getEmbeddingDimensions();
    // The child reads the same GBRAIN_HOME: same database, embedding shape and writer host.
    saveConfig({ engine: 'postgres', database_url: url, embedding_model: model, embedding_dimensions: dimensions } as never);
    const [{ brain_id: brainId }] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');

    sourceId = `protected-${randomUUID().replaceAll('-', '').slice(0, 16)}`;
    await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
    const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
    const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
    const client = await oauth.registerClientManual('synthetic-protected-runtime', ['client_credentials'], 'read write', [], sourceId, [sourceId], 'client_secret_post');
    clientId = client.clientId;
    await oauth.rescopeClient(clientId, { allowedOperations: ['get_page', 'extract_facts', 'get_write_request'] });
    bearer = (await oauth.exchangeClientCredentials(clientId, client.clientSecret!, 'read write')).access_token;
    const domain: OwnerDomainConfig = { protocol: EXTRACTION_OWNER_PROTOCOL, sourceId, sourceIncarnation: incarnation, deploymentEpoch: randomUUID() };
    await createExtractionOwnerInitializer(engine, { enabled: true, approval: { version: 1, ...domain, clientId,
      mode: 'require-empty', quiescence: 'old-and-new-producers-stopped' } }).initialize(bearer);

    const tasks = ['autopilot-cycle', 'embed-backfill'].map(name => ({ name, requiresPublication: false, publicationOperations: [] as string[] }));
    const service: ServiceApproval = { clientId, sourceId, roles: ['scheduler', 'worker'], tasks };
    const worker: WorkerControlApproval = { version: 1, protocol: 'worker-control-v1', clientId, sourceId, sourceIncarnation: incarnation, queues: ['default'], tasks };
    const extraction: ExtractionApproval = { clientId, sourceId, roles: ['scheduler', 'worker'], task: 'discover-facts', inputPrefixes: ['input/'],
      recipe: { version: 1, model: 'test:fixed-model', maxFacts: 5, maxTokens: 2000, promptAppendix: null, junkFilter: true,
        notability: ['high', 'medium'], visibility: 'private', provenance: 'autopilot:protected-runtime' } };
    // Production loader path: root-owned, non-writable files; secrets 0600.
    writeFileSync('/etc/gbrain/autopilot-owner.json', JSON.stringify({ version: 1, brainId, workerApprovals: [worker], serviceApprovals: [service],
      extractionApprovals: [extraction], ownerDomains: [domain], privateExtractionSources: [{ clientId, sourceId, sourceIncarnation: incarnation }] }));
    chmodSync('/etc/gbrain/autopilot-owner.json', 0o644);
    writeFileSync('/etc/gbrain/autopilot-credentials.json', JSON.stringify({ version: 1, clients: [{ clientId, clientSecret: client.clientSecret }] }));
    chmodSync('/etc/gbrain/autopilot-credentials.json', 0o600);

    // A frozen native-extractor plan with one reservation awaiting publication.
    await engine.putPage('input/decision', { type: 'note', title: 'Synthetic decision', compiled_truth:
      'A sufficiently long original synthetic decision with supporting evidence for protected publication.' }, { sourceId });
    __setChatTransportForTests(async () => ({ text: JSON.stringify({ facts: [{ fact: 'A native parsed synthetic protected claim', kind: 'fact',
      confidence: 0.42, notability: 'high', entity: null }] }), blocks: [], stopReason: 'end',
      usage: { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0 }, model: 'test:answered', providerId: 'test' }));
    const producer = createExtractionProducer(engine, { enabled: true, approvals: [extraction] });
    await producer.start(bearer, { requestId: randomUUID(), task: extraction.task, slug: 'input/decision' });
    parent = await producer.discover(bearer, (await producer.claim(bearer))!.lease!);
    __setChatTransportForTests(null);

    // Admitted local-operator retrieval maintenance with armed finite budgets.
    const registration = await registerLocalWriter(engine, 'cli');
    const admin = (params: Record<string, unknown>) => withVerifiedLocalRegistration(engine, registration, () => runPersistenceAdministration(engine, 'retrieval_rebuild', params));
    for (const slug of ['m-aaa', 'm-bbb']) {
      const body = `Original synthetic retrieval content for ${slug}`;
      await engine.putPage(slug, { type: 'note', title: 'Synthetic retrieval', compiled_truth: body, timeline: 'Original timeline', frontmatter: {} }, { sourceId });
      const unsealed = (await readProjectionSnapshot(engine, slug, sourceId, { allowUnsealed: true }))!;
      await installPageProjection(engine, unsealed, [{ chunk_index: 0, chunk_text: body, chunk_source: 'compiled_truth' }], { seal: true });
      await engine.executeRaw('UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id=$1 AND slug=$2', [sourceId, slug]);
      await engine.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason) SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation'
        FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1 AND p.slug=$2 ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation'`, [sourceId, slug]);
      const preview = await admin({ action: 'preview', source_id: sourceId, slug });
      const input: Record<string, unknown> = { ...preview, action: 'admit', request_id: randomUUID(), plan_sha256: 'b'.repeat(64),
        attempt_budget: { version: 1, max_page_attempts: 2, max_input_bytes: 1024 * 1024 } };
      delete input.provider_calls;
      await admin(input);
      const claimed = (await claimNextWrite(engine, localHostId()))!;
      expect((await publishMutation(engine, claimed, await prepareRetrievalMaintenance(engine, claimed), localHostId())).state).toBe('committed');
      const [effect] = await engine.executeRaw<PersistenceEffect>("SELECT * FROM persistence_effects WHERE request_id=$1::uuid AND kind='embedding'", [claimed.id]);
      effects.push(effect);
    }
    await rebuildPendingPageProjections(engine, 100);

    const control = createAutopilotControlService(engine, { enabled: true, approvals: [service], queue: 'default' });
    cycleId = (await control.schedule(bearer, { requestId: randomUUID(), task: 'autopilot-cycle', input: { source_id: sourceId }, publications: [] })).id;
    embedId = (await control.schedule(bearer, { requestId: randomUUID(), task: 'embed-backfill', input: { sourceId }, publications: [] })).id;

    server = Bun.serve({ hostname: '127.0.0.1', port: 0, async fetch(request) {
      const path = new URL(request.url).pathname;
      if (request.method !== 'POST' || !path.endsWith('/embeddings')) return new Response('not found', { status: 404 });
      embeddingRequests++;
      const body = await request.json() as { input: string[] | string };
      const inputs = Array.isArray(body.input) ? body.input : [body.input];
      return Response.json({ object: 'list', model: model.split(':')[1],
        data: inputs.map((_, index) => ({ object: 'embedding', index, embedding: Array.from({ length: dimensions }, (_, i) => i === 0 ? 1 : 0) })),
        usage: { prompt_tokens: inputs.length, total_tokens: inputs.length } });
    } });

    child = Bun.spawn(['bun', join(process.cwd(), 'src/cli.ts'), 'jobs', 'work', '--queue', 'default', '--job-isolation', 'process',
      '--health-interval', '0', '--max-rss', '0'], {
      cwd: process.cwd(), stdout: 'pipe', stderr: 'pipe',
      env: { PATH: process.env.PATH!, HOME: process.env.HOME!, GBRAIN_HOME: process.env.GBRAIN_HOME!, TMPDIR: process.env.TMPDIR ?? '/tmp',
        LANG: 'C.UTF-8', GBRAIN_SELF_UPGRADE_MODE: 'off', OPENAI_API_KEY: 'synthetic-no-vendor',
        OPENAI_BASE_URL: `http://127.0.0.1:${server.port}/v1` } });
    for (const stream of [child.stdout, child.stderr] as ReadableStream<Uint8Array>[]) {
      void (async () => { for await (const chunk of stream) childLog += new TextDecoder().decode(chunk); })();
    }
    await waitFor(async () => [await job(cycleId), await job(embedId)], ([a, b]) => a.status === 'completed' && b.status === 'completed', 120_000);
  }, 240_000);

  afterAll(async () => {
    child?.kill('SIGTERM'); await child?.exited;
    console.log('--- jobs work child log ---\n' + childLog.slice(-20_000));
    if (engine) console.log('--- job stacktraces ---\n' + JSON.stringify(await engine.executeRaw('SELECT id,name,status,attempts_made,stacktrace FROM minion_jobs WHERE id = ANY($1::int[])', [[cycleId, embedId]]), null, 1));
    server?.stop(true);
    if (engine) { await disposePersistenceConsumer(engine); await engine.disconnect(); }
  }, 60_000);

  test('the fixture produced exactly one frozen native-extractor plan awaiting publication', () => {
    expect(parent).toMatchObject({ state: 'waiting-children', disposition: 'facts-prepared', factCount: 1 });
    expect(parent.reservations).toHaveLength(1);
  });

  test('protected cycle publishes the original plan through the drain with native receipts and stamps no freshness', async () => {
    const row = await job(cycleId);
    expect(row.status).toBe('completed'); expect(row.attempts_made).toBe(0);
    expect(row.result).toMatchObject({ status: 'native_phase_completed', publication: { state: 'completed', parentCount: 1, committedCount: 1 } });
    const [p] = await engine.executeRaw<{ status: string; result: Record<string, unknown> }>('SELECT status,result FROM minion_jobs WHERE id=$1', [parent.id]);
    expect(p.status).toBe('completed'); expect(p.result).toMatchObject({ publicationComplete: true, recoveryAcknowledged: false, planDigest: parent.planDigest });
    const reservation = parent.reservations![0];
    const [native] = await engine.executeRaw<{ state: string; operation: string; outcome: Record<string, unknown> }>(
      "SELECT state,operation,outcome FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1 AND request_id=$2::uuid",
      [clientId, reservation.requestId]);
    expect(native.state).toBe('committed');
    expect(native.outcome).toMatchObject({ fact_digest: reservation.factDigest, parent_job_id: parent.id, ordinal: 0 });
    expect(['inserted', 'duplicate']).toContain(String(native.outcome.status));
    const [fact] = await engine.executeRaw<{ fact: string; source: string; visibility: string }>('SELECT fact,source,visibility FROM facts WHERE id=$1', [native.outcome.fact_id]);
    expect(fact).toEqual({ fact: 'A native parsed synthetic protected claim', source: 'autopilot:protected-runtime', visibility: 'private' });
    const [children] = await engine.executeRaw<{ status: string; result: Record<string, unknown> }>('SELECT status,result FROM minion_jobs WHERE parent_job_id=$1', [parent.id]);
    expect(children.status).toBe('completed'); expect(children.result).toMatchObject({ requestId: reservation.requestId, factDigest: reservation.factDigest });
    const [source] = await engine.executeRaw<{ config: Record<string, unknown> }>('SELECT config FROM sources WHERE id=$1', [sourceId]);
    expect(source.config.last_source_cycle_at).toBeUndefined(); expect(source.config.last_full_cycle_at).toBeUndefined();
  });

  test('protected embed-backfill installs every admitted maintenance effect over the native route with freshness none', async () => {
    const row = await job(embedId);
    expect(row.status).toBe('completed'); expect(row.attempts_made).toBe(0);
    // One run: the default consumers in these processes never bounce armed maintenance.
    const [{ stacktrace }] = await engine.executeRaw<{ stacktrace: unknown[] }>('SELECT stacktrace FROM minion_jobs WHERE id=$1', [embedId]);
    expect(stacktrace).toEqual([]);
    expect(row.result).toMatchObject({ status: 'success', sourceId, embedded: 2, chunksProcessed: 2 });
    expect(embeddingRequests).toBe(2);
    const column = await resolveActiveEmbeddingColumnFromEngine(engine); const name = quoteIdentifier(column.name);
    for (const effect of effects) {
      const [done] = await engine.executeRaw<PersistenceEffect>('SELECT * FROM persistence_effects WHERE id=$1', [effect.id]);
      expect(done.state).toBe('committed'); expect(done.outcome).toMatchObject({ embedding: 'installed', model, signature: `${model}:${dimensions}` });
      const maintenance = done.data.maintenance;
      expect(maintenance?.version === 2 ? maintenance.attempts.length : -1).toBe(1);
      const vectors = await engine.executeRaw<{ has: boolean; dims: number; model: string; hashed: boolean }>(`SELECT c.${name} IS NOT NULL AS has,
        vector_dims(c.${name}) AS dims,c.model,COALESCE(c.embedded_text_hash=md5(c.chunk_text),false) AS hashed FROM content_chunks c WHERE c.page_id=$1`, [done.data.page_id]);
      expect(vectors.length).toBe(Number(done.outcome?.chunk_count)); expect(vectors.length).toBeGreaterThan(0);
      for (const vector of vectors) expect(vector).toEqual({ has: true, dims: dimensions, model, hashed: true });
    }
    const [spend] = await engine.executeRaw<{ rows: number }>("SELECT count(*)::int AS rows FROM mcp_spend_log WHERE client_id=$1 AND operation='embed-backfill'", [clientId]);
    expect(spend.rows).toBe(1);
    expect(await engine.getConfig('autopilot.last_global_at')).toBeNull();
  });

  test('both jobs ran in process-isolated run-child grandchildren of the protected worker', () => {
    expect(childLog).toContain('isolation: process');
    for (const [id, name] of [[cycleId, 'autopilot-cycle'], [embedId, 'embed-backfill']] as const) {
      expect(childLog).toMatch(new RegExp(`\\[isolation\\] job ${id} \\(${name}\\) child pid \\d+ spawned`));
      expect(childLog).toMatch(new RegExp(`\\[isolation\\] job ${id} \\(${name}\\) child pid \\d+ exited code=0 signal=null`));
    }
    expect(childLog).not.toContain('unknown flag');
  });
});

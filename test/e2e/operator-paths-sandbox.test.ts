/**
 * Operator paths on a deployment-runtime brain, end to end, on PostgreSQL behind
 * PgBouncer in transaction mode.
 *
 * Runs ONLY inside the root-owner sandbox (GBRAIN_TEST_OPERATOR_PATHS_SANDBOX=1,
 * uid 0, a private /etc/gbrain, one disposable synthetic PostgreSQL reached
 * through a transaction-mode pooler). Outside it the suite is skipped, never a
 * pass. Runner: test/e2e/operator-paths-sandbox.run.sh.
 *
 * Every command under test is the REAL CLI (`bun src/cli.ts ...`) in a fresh
 * process whose createEngine factory installs the deployment writer guard:
 *  (iii) `config set` then `config get` round-trips on the DB plane;
 *  (i)   `retrieval-rebuild plan` / `run` / `status`: the per-source db locks are
 *        taken (a held lock refuses the run), pages are sealed + installed under
 *        the installed `deployment_writer_guard` trigger, status and the doctor
 *        retrieval_readiness check move;
 *  (ii)  with protected owner files provisioned, the `autopilot` scheduler daemon
 *        dispatches an `embed-backfill` job through the owner's control service;
 *        the protected `jobs work` worker's startup inventory accepts it and the
 *        worker claims it.
 * Embeddings go to a local OpenAI-compatible fixture server (synthetic vectors).
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createEngine, createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { BrainEngine } from '../../src/core/engine.ts';
import { configureGateway } from '../../src/core/ai/gateway.ts';
import { GBrainOAuthProvider } from '../../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../../src/core/sql-query.ts';
import { createExtractionOwnerInitializer, EXTRACTION_OWNER_PROTOCOL, type OwnerDomainConfig } from '../../src/core/autopilot-service/extraction-origin-owner.ts';
import type { ServiceApproval } from '../../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval } from '../../src/core/autopilot-service/worker-control-contract.ts';
import { validateWorkerPrivateInventory } from '../../src/core/autopilot-service/worker-private-inventory.ts';
import { installPageProjection, projectionChunkInputs, readProjectionSnapshot } from '../../src/core/page-state/projections.ts';
import { tryAcquireDbLock } from '../../src/core/db-lock.ts';
import { embedBackfillLockId } from '../../src/core/embed-backfill-lock.ts';
import { MinionQueue } from '../../src/core/minions/queue.ts';
import { computeRetrievalReadinessCheck } from '../../src/commands/doctor/checks/retrieval-readiness.ts';

const url = process.env.GBRAIN_TEST_PROTECTED_PG_URL ?? '';
const SANDBOX = process.env.GBRAIN_TEST_OPERATOR_PATHS_SANDBOX === '1' && process.getuid?.() === 0
  && /^postgres(ql)?:\/\/[^@]+@(127\.0\.0\.1|localhost)[:/]/.test(url) && existsSync('/etc/gbrain') && !!process.env.GBRAIN_HOME;
const describeSandbox = SANDBOX ? describe : describe.skip;
const MODEL = 'openai:text-embedding-3-small';
const DIMS = 1536;
const root = join(import.meta.dir, '..', '..');
const transcripts = process.env.GBRAIN_TEST_TRANSCRIPT_DIR ?? mkdtempSync('/tmp/operator-paths-');
const home = process.env.GBRAIN_HOME ?? '';

let op: BrainEngine; let server: ReturnType<typeof Bun.serve> | undefined; let embeddingRequests = 0;
const children: ReturnType<typeof Bun.spawn>[] = [];

function writeConfig(allowPhases: string[]): void {
  mkdirSync(join(home, '.gbrain'), { recursive: true });
  writeFileSync(join(home, '.gbrain', 'config.json'), JSON.stringify({ engine: 'postgres', database_url: url,
    embedding_model: MODEL, embedding_dimensions: DIMS,
    autopilot: { pause: { paused: true, reason: 'operator-paths-e2e', since: '2026-11-04T10:00:00Z', allow_phases: allowPhases } } }));
}
const env = () => ({ PATH: process.env.PATH!, HOME: home, GBRAIN_HOME: home, TMPDIR: '/tmp', LANG: 'C.UTF-8',
  GBRAIN_SELF_UPGRADE_MODE: 'off', OPENAI_API_KEY: 'synthetic-no-vendor', OPENAI_BASE_URL: `http://127.0.0.1:${server!.port}/v1` });

async function cli(name: string, args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
  const child = Bun.spawn(['bun', join(root, 'src/cli.ts'), ...args], { cwd: root, stdout: 'pipe', stderr: 'pipe', env: env() });
  const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  writeFileSync(join(transcripts, `${name}.txt`), `$ gbrain ${args.join(' ')}\nexit=${code}\n--- stdout ---\n${stdout}\n--- stderr ---\n${stderr}\n`);
  return { code, stdout, stderr };
}
function daemon(name: string, args: string[]): { log: () => string } {
  const child = Bun.spawn(['bun', join(root, 'src/cli.ts'), ...args], { cwd: root, stdout: 'pipe', stderr: 'pipe', env: env() });
  children.push(child); let log = '';
  for (const s of [child.stdout, child.stderr] as ReadableStream<Uint8Array>[]) void (async () => {
    for await (const chunk of s) { log += new TextDecoder().decode(chunk); writeFileSync(join(transcripts, `${name}.txt`), `$ gbrain ${args.join(' ')}\n${log}`); }
  })();
  return { log: () => log };
}
async function waitFor<T>(read: () => Promise<T>, done: (v: T) => boolean, ms: number): Promise<T> {
  const until = Date.now() + ms; let v = await read();
  while (!done(v) && Date.now() < until) { await Bun.sleep(500); v = await read(); }
  return v;
}
const json = (text: string) => JSON.parse(text.slice(text.indexOf('{')));

/** One page sealed with vector-less chunks; `activation` re-opens it exactly like the protocol migration. */
async function seedPage(sourceId: string, slug: string, activation: boolean): Promise<void> {
  const body = `Synthetic operator-path content for ${slug}: enzyme kinetics, assay design and controls.`;
  await op.putPage(slug, { type: 'note', title: 'Operator path fixture', compiled_truth: body, timeline: 'Fixture timeline', frontmatter: {} }, { sourceId });
  const snapshot = (await readProjectionSnapshot(op, slug, sourceId, { allowUnsealed: true }))!;
  await installPageProjection(op, snapshot, projectionChunkInputs(snapshot.snapshot.page, snapshot.maxChunkTokens), { seal: true });
  if (!activation) return;
  await op.executeRaw('UPDATE pages SET text_projection_revision=NULL,embedding_signature=NULL WHERE source_id=$1 AND slug=$2', [sourceId, slug]);
  await op.executeRaw(`INSERT INTO page_projection_jobs(source_incarnation,slug,revision,reason) SELECT s.incarnation,p.slug,p.knowledge_revision,'protocol_activation'
    FROM pages p JOIN sources s ON s.id=p.source_id WHERE s.id=$1 AND p.slug=$2
    ON CONFLICT(source_incarnation,slug) DO UPDATE SET reason='protocol_activation',revision=EXCLUDED.revision`, [sourceId, slug]);
}

const rebuildSource = `rr-${randomUUID().replaceAll('-', '').slice(0, 12)}`;
const ownerSource = 'default';
let clientId = '';

describeSandbox('operator paths on a deployment-runtime PostgreSQL brain behind a transaction pooler', () => {
  beforeAll(async () => {
    configureGateway({ embedding_model: MODEL, embedding_dimensions: DIMS, env: { OPENAI_API_KEY: 'synthetic-no-vendor' } });
    writeConfig([]);
    op = await createOperatorEngine({ engine: 'postgres', database_url: url });
    await op.connect({ engine: 'postgres', database_url: url }); await op.initSchema();
    await op.setConfig('sync.write_through', 'false');
    // Fixtures are written BEFORE any runtime factory installs the deployment writer guard.
    await op.executeRaw("INSERT INTO sources(id,name) VALUES($1,$1),('default','default') ON CONFLICT (id) DO NOTHING", [rebuildSource]);
    for (const slug of ['rr-one', 'rr-two']) await seedPage(rebuildSource, slug, true);
    await seedPage(ownerSource, 'owner-page', false);
    server = Bun.serve({ hostname: '127.0.0.1', port: 0, async fetch(request) {
      if (request.method !== 'POST' || !new URL(request.url).pathname.endsWith('/embeddings')) return new Response('not found', { status: 404 });
      embeddingRequests++;
      const body = await request.json() as { input: string[] | string };
      const inputs = Array.isArray(body.input) ? body.input : [body.input];
      return Response.json({ object: 'list', model: MODEL.split(':')[1],
        data: inputs.map((_, index) => ({ object: 'embedding', index, embedding: Array.from({ length: DIMS }, (_, i) => i === index % DIMS ? 1 : 0) })),
        usage: { prompt_tokens: inputs.length, total_tokens: inputs.length } });
    } });
    // First runtime connect: installs deployment_writer_guard on the canonical tables.
    const facade = await createEngine({ engine: 'postgres', database_url: url });
    await facade.connect({ engine: 'postgres', database_url: url });
    // Negative controls: the facade alone cannot take a db lock, enqueue or set config.
    await expect(tryAcquireDbLock(facade, 'operator-paths-control', 1)).rejects.toThrow(/Unknown engine kind for db-lock/);
    await expect(new MinionQueue(facade).add('embed-backfill', { sourceId: ownerSource })).rejects.toThrow(/no reviewed durable persistence contract/);
    await expect(facade.setConfig('operator_paths.control', '1')).rejects.toThrow(/no reviewed durable persistence contract/);
    await facade.disconnect();
    const [guard] = await op.executeRaw<{ n: number }>("SELECT count(*)::int AS n FROM pg_trigger WHERE tgname='deployment_writer_guard' AND NOT tgisinternal");
    expect(guard.n).toBeGreaterThanOrEqual(8);
  }, 240_000);

  afterAll(async () => {
    for (const c of children) { c.kill('SIGTERM'); await c.exited; }
    server?.stop(true);
    await op?.disconnect();
  }, 60_000);

  test('(iii) config set then config get round-trips on the DB plane', async () => {
    const set = await cli('iii-config-set', ['config', 'set', 'operator_paths.e2e_value', 'operator-value', '--force']);
    expect(set.code).toBe(0);
    expect(await op.getConfig('operator_paths.e2e_value')).toBe('operator-value');
    const get = await cli('iii-config-get', ['config', 'get', 'operator_paths.e2e_value']);
    expect(get.code).toBe(0);
    expect(get.stdout).toContain('operator-value');
  }, 120_000);

  test('(i) retrieval-rebuild plan/run/status take the db locks, seal + install under the writer guard, and move readiness', async () => {
    const readinessBefore = await computeRetrievalReadinessCheck(op);
    expect(readinessBefore.status).toBe('fail');
    const dir = mkdtempSync('/tmp/rebuild-'); const state = join(dir, 'state'); mkdirSync(state);
    const plan = await cli('i-1-plan', ['retrieval-rebuild', 'plan', '--state-dir', state, '--sources', rebuildSource, '--allow-dirty']);
    expect(plan.code).toBe(0);
    const planned = json(plan.stdout);
    expect(planned.status).toBe('planned');
    const runArgs = ['retrieval-rebuild', 'run', '--state-dir', state, '--plan-sha256', planned.plan_sha256, '--max-usd', '0.01', '--max-minutes', '1', '--allow-dirty'];
    // Lock proof: an embed-backfill source lock held elsewhere refuses the window.
    const held = (await tryAcquireDbLock(op, embedBackfillLockId(rebuildSource), 5))!;
    expect(held).not.toBeNull();
    const refused = await cli('i-2-run-while-lock-held', runArgs);
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain('writer_lock_held');
    await held.release();
    const run = await cli('i-3-run', runArgs);
    expect(run.code).toBe(0);
    const result = json(run.stdout);
    expect(result.status).toBe('complete');
    expect(result.receipt.counts.installed).toBe(2);
    expect(result.receipt.counts.provider_dispatches).toBeGreaterThan(0);
    expect(embeddingRequests).toBeGreaterThan(0);
    const [sealed] = await op.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages WHERE source_id=$1
      AND text_projection_revision=knowledge_revision AND embedding_signature IS NOT NULL`, [rebuildSource]);
    expect(sealed.n).toBe(2);
    const [jobs] = await op.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM page_projection_jobs j JOIN sources s ON s.incarnation=j.source_incarnation WHERE s.id=$1`, [rebuildSource]);
    expect(jobs.n).toBe(0);
    const [locks] = await op.executeRaw<{ n: number }>('SELECT count(*)::int AS n FROM gbrain_cycle_locks WHERE id=$1', [embedBackfillLockId(rebuildSource)]);
    expect(locks.n).toBe(0); // released after the window
    const status = await cli('i-4-status', ['retrieval-rebuild', 'status', '--state-dir', state]);
    expect(status.code).toBe(0);
    const s = json(status.stdout);
    expect(s).toMatchObject({ completion: true, pages_installed: 2, unsettled_reservations: 0 });
    expect(s.readiness.ready).toBe(true);
    const readinessAfter = await computeRetrievalReadinessCheck(op);
    writeFileSync(join(transcripts, 'i-5-doctor-retrieval-readiness.txt'), JSON.stringify({ before: readinessBefore, after: readinessAfter }, null, 2));
    // Moved: no activation-held page remains, and the only unverified chunks are the
    // deliberately vector-less `default` page that (ii) needs (doctor's check is brain-wide).
    const b = readinessBefore.details as Record<string, number>, a = readinessAfter.details as Record<string, number>;
    expect(b.pending_activation).toBe(2); expect(a.pending_activation).toBe(0);
    expect(a.verified_chunks).toBeGreaterThan(b.verified_chunks);
    const [ownerUnverified] = await op.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM content_chunks c JOIN pages p ON p.id=c.page_id
      WHERE p.source_id=$1 AND c.embedded_at IS NULL`, [ownerSource]);
    expect(a.unverified_chunks).toBe(ownerUnverified.n);
    expect(readinessAfter.message).not.toContain('await the post-migration rebuild');
  }, 240_000);

  test('(ii) with owner files the autopilot scheduler dispatches embed-backfill; the worker inventory accepts it and claims it', async () => {
    const [{ brain_id: brainId }] = await op.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
    const [{ incarnation }] = await op.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [ownerSource]);
    const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(op), transaction: fn => op.transaction(tx => fn(sqlQueryForEngine(tx))) });
    const client = await oauth.registerClientManual('gbrain-autopilot-owner-e2e', ['client_credentials'], 'read write', [], ownerSource, [ownerSource], 'client_secret_post');
    clientId = client.clientId;
    await oauth.rescopeClient(clientId, { allowedOperations: ['get_page', 'extract_facts', 'get_write_request'] });
    const bearer = (await oauth.exchangeClientCredentials(clientId, client.clientSecret!, 'read write')).access_token;
    const domain: OwnerDomainConfig = { protocol: EXTRACTION_OWNER_PROTOCOL, sourceId: ownerSource, sourceIncarnation: incarnation, deploymentEpoch: randomUUID() };
    await createExtractionOwnerInitializer(op, { enabled: true, approval: { version: 1, ...domain, clientId,
      mode: 'require-empty', quiescence: 'old-and-new-producers-stopped' } }).initialize(bearer);
    // The production shape provisioned by E0: one client, scheduler+worker, queue default.
    const tasks = ['autopilot-cycle', 'embed-backfill'].map(name => ({ name, requiresPublication: false, publicationOperations: [] as string[] }));
    const service: ServiceApproval = { clientId, sourceId: ownerSource, roles: ['scheduler', 'worker'], tasks };
    const worker: WorkerControlApproval = { version: 1, protocol: 'worker-control-v1', clientId, sourceId: ownerSource, sourceIncarnation: incarnation, queues: ['default'], tasks };
    writeFileSync('/etc/gbrain/autopilot-owner.json', JSON.stringify({ version: 1, brainId, workerApprovals: [worker], serviceApprovals: [service],
      extractionApprovals: [], ownerDomains: [domain], privateExtractionSources: [] }));
    chmodSync('/etc/gbrain/autopilot-owner.json', 0o644);
    writeFileSync('/etc/gbrain/autopilot-credentials.json', JSON.stringify({ version: 1, clients: [{ clientId, clientSecret: client.clientSecret }] }));
    chmodSync('/etc/gbrain/autopilot-credentials.json', 0o640);
    writeConfig(['embed']); // production's pause: only the embed phase admitted

    const repo = mkdtempSync('/tmp/autopilot-repo-');
    const scheduler = daemon('ii-1-autopilot-scheduler', ['autopilot', '--repo', repo, '--interval', '60', '--no-worker']);
    const row = async () => (await op.executeRaw<{ id: number; name: string; queue: string; status: string; attempts_started: number;
      idempotency_key: string; submission_authority: Record<string, unknown>; data: Record<string, unknown> }>(
      "SELECT id,name,queue,status,attempts_started,idempotency_key,submission_authority,data FROM minion_jobs WHERE name='embed-backfill' ORDER BY id LIMIT 1"))[0];
    const submitted = await waitFor(row, r => !!r, 90_000);
    expect(submitted).toBeDefined();
    expect(scheduler.log()).not.toContain('no reviewed durable persistence contract');
    expect(submitted.queue).toBe('default');
    expect(submitted.data).toEqual({ sourceId: ownerSource, reason: 'autopilot_embed' });
    expect(submitted.submission_authority).toMatchObject({ version: 1, kind: 'autopilot_service', clientId, sourceId: ownerSource,
      sourceIncarnation: incarnation, queue: 'default', policy: tasks[1], publications: [] });
    expect(submitted.idempotency_key).toBe(`autopilot-service-v1:${clientId}:${submitted.submission_authority.requestId}`);
    // The worker's own startup inventory accepts the retained row (read-only snapshot).
    await op.transaction(async tx => {
      await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
      await validateWorkerPrivateInventory(tx, worker, { serviceApprovals: [service], extractionApprovals: [], ownerDomains: [domain] });
    });
    const workerProc = daemon('ii-2-jobs-work', ['jobs', 'work', '--queue', 'default', '--health-interval', '0', '--max-rss', '0']);
    const claimed = await waitFor(row, r => r.attempts_started >= 1 && r.status !== 'waiting', 120_000);
    const finished = await waitFor(row, r => ['completed', 'failed', 'dead'].includes(r.status), 60_000);
    writeFileSync(join(transcripts, 'ii-3-job-row.json'), JSON.stringify({ claimed, finished,
      job: (await op.executeRaw('SELECT id,name,queue,status,attempts_started,attempts_made,result,error_text FROM minion_jobs WHERE id=$1', [submitted.id]))[0] }, null, 2));
    expect(workerProc.log()).not.toContain('worker_startup_blocked');
    expect(claimed.attempts_started).toBeGreaterThanOrEqual(1);
    expect(claimed.status).not.toBe('waiting');
  }, 300_000);
});

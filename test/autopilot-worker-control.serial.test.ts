/** Genuine isolated OAuth/Minion state. No providers, production endpoints or activation. */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { ServiceApproval, RequiredPublication } from '../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { createWorkerQueueScope, prepareWorkerQueueCall, assertWorkerQueueRow, type WorkerControlRow } from '../src/core/autopilot-service/worker-control-authority.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { intentDigest } from '../src/core/persistence/journal.ts';
import type { AuthInfo, OperationContext } from '../src/core/ops/contract.ts';
import { OperationError } from '../src/core/ops/contract.ts';
import { runChildJobEntry } from '../src/core/minions/run-child.ts';
import { decodeChildOutcomeFile } from '../src/core/minions/job-isolation.ts';
import { hashToken } from '../src/core/utils.ts';
import { bindWorkerExtractionPump, bindWorkerEmbeddingMaintenancePump, runWorkerExtractionPump,
  runWorkerEmbeddingMaintenancePump, readWorkerExecutionBinding, prepareWorkerExecutionPhase,
  type WorkerExecutionPermit } from '../src/core/autopilot-service/worker-extraction-permit.ts';
import { bindWorkerTaskCompletion, type WorkerTaskCompletionVerifier } from '../src/core/autopilot-service/worker-completion.ts';
import { digest } from '../src/core/persistence/digest.ts';
import { buildControlledJobContext } from '../src/core/minions/job-context.ts';
import { WorkerTaskParkedError } from '../src/core/autopilot-service/worker-task-parked.ts';

let engine: BrainEngine; let provider: GBrainOAuthProvider;
let approval: ServiceApproval; let worker: WorkerControlApproval; let bearer: string; let incarnation: string;
const snapshot = () => engine.executeRaw('SELECT * FROM minion_jobs ORDER BY id');
const credential = () => ({ async prepare() {}, current: () => bearer });
// The owner binding is immutable per engine; tests swap policy behind one hook.
let completionVerifier: WorkerTaskCompletionVerifier | undefined;
const dispatchCompletion: WorkerTaskCompletionVerifier = (tx, permit) =>
  completionVerifier ? completionVerifier(tx, permit) : Promise.reject(new WorkerTaskParkedError('full_phase_proof_pending'));
const service = (queue = 'default') => createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue });
const input = (task = 'probe', publications: RequiredPublication[] = []) => ({ requestId: randomUUID(), task, input: { original: 'synthetic' }, publications });
const port = (serviceApprovals: ServiceApproval[] = [approval]) => createWorkerControlPort(engine, { enabled: true, approval: worker, credential: credential(),
  privateDomains: { serviceApprovals, extractionApprovals: [], ownerDomains: [] } });
async function started(serviceApprovals?: ServiceApproval[]) {
  const control = port(serviceApprovals);
  expect(await control.startup({ queue: 'default', registeredNames: ['probe', 'publish', 'unapproved-handler'] }))
    .toMatchObject({ state: 'ready', supportedNames: ['probe', 'publish'] });
  return control;
}
beforeAll(async () => {
  engine = await createOperatorEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite' }); await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
}, 60000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw("UPDATE sources SET archived=false WHERE id='default'");
  const client = await provider.registerClientManual('synthetic-worker', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  await provider.rescopeClient(client.clientId, { allowedOperations: ['get_page', 'put_page', 'get_write_request'], boundSlugPrefixes: ['worker/'] });
  bearer = (await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>("SELECT incarnation FROM sources WHERE id='default'");
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'], tasks: [
    { name: 'probe', requiresPublication: false, publicationOperations: [] },
    { name: 'publish', requiresPublication: true, publicationOperations: ['put_page'] },
  ] };
  worker = { version: 1, protocol: 'worker-control-v1', clientId: client.clientId, sourceId: 'default', sourceIncarnation: incarnation,
    queues: ['default'], tasks: approval.tasks };
}, 60000);
afterAll(async () => { await disposePersistenceConsumer(engine); await engine.disconnect(); }, 60000);

test('disabled/unready/copy scopes cannot mutate, ordinary facade stays read-only', async () => {
  const row = await service().schedule(bearer, input()); const before = await snapshot();
  const off = createWorkerControlPort(engine, { approval: worker, credential: credential(), privateDomains: { serviceApprovals: [approval], extractionApprovals: [], ownerDomains: [] } });
  expect(await off.startup({ queue: 'default', registeredNames: ['probe'] })).toEqual({ state: 'disabled', code: 'worker_control_disabled' });
  await expect(off.claim('lease', 30000, 'default', ['probe'])).rejects.toMatchObject({ code: 'worker_control_not_ready' });
  await expect(port().claim('lease', 30000, 'default', ['probe'])).rejects.toMatchObject({ code: 'worker_control_not_ready' });
  expect(() => new MinionQueue(engine, {}, JSON.parse('{}'))).toThrow(OperationError);
  const scope = createWorkerQueueScope(engine, worker, credential());
  let queries = 0;
  const other = new MinionQueue({ executeRaw() { queries++; throw new Error('must not query'); } } as unknown as BrainEngine, {}, scope);
  await expect(other.claim('lease', 30000, 'default', ['probe'])).rejects.toMatchObject({ code: 'permission_denied' }); expect(queries).toBe(0);
  await expect(deploymentRuntime(engine).executeRaw("UPDATE minion_jobs SET status='completed' WHERE id=$1", [row.id])).rejects.toBeDefined();
  expect(await snapshot()).toEqual(before);
});

test('protected default queue binds original UUID and historical service queue stays unchanged', async () => {
  const wire = input(); const legacy = createAutopilotControlService(engine, { enabled: true, approvals: [approval] });
  const accepted = await legacy.schedule(bearer, wire);
  const [original] = await engine.executeRaw<{ queue: string; submission_authority: Record<string, unknown> }>('SELECT queue,submission_authority FROM minion_jobs WHERE id=$1', [accepted.id]);
  expect(original.queue).toBe('autopilot-service-v1'); expect(Object.hasOwn(original.submission_authority, 'queue')).toBe(false);
  expect(await legacy.schedule(bearer, wire)).toEqual(accepted);
  await expect(service().schedule(bearer, wire)).rejects.toMatchObject({ code: 'idempotency_conflict' });
  const fresh = input(); const configured = await service().schedule(bearer, fresh);
  expect((await engine.executeRaw<{ submission_authority: { queue: string } }>('SELECT submission_authority FROM minion_jobs WHERE id=$1', [configured.id]))[0].submission_authority.queue).toBe('default');
  expect(await service().schedule(bearer, fresh)).toEqual(configured);
  await expect(legacy.schedule(bearer, fresh)).rejects.toMatchObject({ code: 'idempotency_conflict' });
  expect(() => createAutopilotControlService(engine, { approvals: [approval], queue: JSON.parse('null') })).toThrow(OperationError);
});

test('scoped claim skips configured foreign principal rows; unsupported live legacy rows block startup', async () => {
  const foreign = await provider.registerClientManual('synthetic-foreign-worker', ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  const token = (await provider.exchangeClientCredentials(foreign.clientId, foreign.clientSecret!, 'read write')).access_token;
  const foreignApproval = { ...approval, clientId: foreign.clientId };
  const first = await createAutopilotControlService(engine, { enabled: true, approvals: [foreignApproval], queue: 'default' }).schedule(token, input());
  const own = await service().schedule(bearer, input());
  const control = await started([approval, foreignApproval]);
  const claimed = await control.claim('own-lease', 30000, 'default', ['probe']); expect(claimed?.id).toBe(own.id);
  expect(claimed?.submission_authority).toBeNull(); // No private->generic/application cast.
  expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [first.id]))[0].status).toBe('waiting');
  // A genuine pre-protocol producer row (application authority) on the protected
  // queue. NULL authority is refused by the native queue protocol trigger itself.
  const legacy = await new MinionQueue(engine).add('probe', { original: 'legacy' }, { queue: 'default' });
  expect((await engine.executeRaw<{ submission_authority: { kind: string } }>('SELECT submission_authority FROM minion_jobs WHERE id=$1', [legacy.id]))[0].submission_authority.kind).toBe('application');
  const before = await snapshot();
  await expect(port([approval, foreignApproval]).startup({ queue: 'default', registeredNames: ['probe'] })).rejects.toMatchObject({ code: 'worker_startup_blocked' });
  expect(await snapshot()).toEqual(before);
});

test('actual MinionWorker uses native finite callbacks and completes authenticated control work', async () => {
  const task = await service().schedule(bearer, input()); const control = port();
  const daemon = new MinionWorker(deploymentRuntime(engine), { workerControl: control, queue: 'default', concurrency: 1,
    pollInterval: 10, healthCheckInterval: 0, stalledInterval: 100000 });
  let ran = 0;
  daemon.register('probe', async context => {
    ran++; expect(context.id).toBe(task.id); expect(context.submission_authority).toBeNull();
    await context.updateProgress({ stage: 'native' }); await context.updateTokens({ input: 3, output: 2 });
    await context.log('synthetic control log'); expect(await context.isActive()).toBe(true); expect(await context.readInbox()).toEqual([]);
    daemon.stop(); return { control: 'done' };
  });
  let running: Promise<void> | undefined;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    running = daemon.start();
    const deadline = new Promise<never>((_, reject) => { timeout = setTimeout(() => { daemon.stop(); reject(new Error('Protected worker did not consume its native task.')); }, 10000); });
    await Promise.race([running, deadline]);
  } finally { if (timeout) clearTimeout(timeout); daemon.stop(); await running; }
  const [done] = await engine.executeRaw<{ status: string; progress: unknown; tokens_input: number; stacktrace: string[] }>('SELECT status,progress,tokens_input,stacktrace FROM minion_jobs WHERE id=$1', [task.id]);
  expect(ran).toBe(1); expect(done.status).toBe('completed'); expect(done.progress).toEqual({ stage: 'native' }); expect(done.tokens_input).toBe(3); expect(done.stacktrace).toContain('synthetic control log');
  expect(Object.isFrozen(control)).toBe(true); expect('engine' in control).toBe(false); expect('executeRaw' in control).toBe(false);
});

test('native controlled child entry reads actual claim, callbacks and outcome without generic authority', async () => {
  const task = await service().schedule(bearer, input()); const control = await started();
  await control.claim('child-lease', 30000, 'default', ['probe']);
  const directory = await mkdtemp(join(tmpdir(), 'worker-control-child-')); const path = join(directory, 'outcome.json');
  try {
    let calls = 0;
    const code = await runChildJobEntry(deploymentRuntime(engine), { jobId: task.id, lockToken: 'child-lease', resultPath: path, parentPid: 0 },
      { workerControl: control, resolveHandler: name => name === 'probe' ? async context => {
        calls++; expect(context.submission_authority).toBeNull(); await context.updateProgress({ child: true }); await context.log('synthetic child'); return { original: 'child' };
      } : undefined });
    expect(code).toBe(0); expect(calls).toBe(1); expect(await decodeChildOutcomeFile(path)).toMatchObject({ outcome: 'success', result: { original: 'child' } });
    expect((await engine.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [task.id]))[0].status).toBe('active'); // Parent alone completes.
    expect(await control.readClaimedJob(task.id, 'wrong-lease')).toBeNull();
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('actual worker parks original work with no completion and no attempt consumed', async () => {
  const task = await service().schedule(bearer, input()); const control = port();
  const daemon = new MinionWorker(deploymentRuntime(engine), { workerControl: control, queue: 'default', concurrency: 1,
    pollInterval: 10, healthCheckInterval: 0, stalledInterval: 100000 });
  let invoked = 0;
  daemon.register('probe', async () => { invoked++; daemon.stop(); throw new WorkerTaskParkedError('original_install_pending'); });
  let timeout: ReturnType<typeof setTimeout> | undefined; let running: Promise<void> | undefined;
  try {
    running = daemon.start();
    await Promise.race([running, new Promise<never>((_, reject) => {
      timeout = setTimeout(() => { daemon.stop(); reject(new Error('Native parked worker did not exit')); }, 10000);
    })]);
  } finally { if (timeout) clearTimeout(timeout); daemon.stop(); await running; }
  const [row] = await engine.executeRaw<{ status: string; attempts_made: number; result: unknown; lock_token: string | null }>(
    'SELECT status,attempts_made,result,lock_token FROM minion_jobs WHERE id=$1', [task.id]);
  expect(invoked).toBe(1); expect(row).toEqual({ status: 'delayed', attempts_made: 0, result: null, lock_token: null });
});

test('read-only observed old claim cannot borrow a replacement claim future lease', async () => {
  const task = await service().schedule(bearer, input()); const control = await started();
  await control.claim('observed-old-token', 30000, 'default', ['probe']);
  const [observed] = await engine.executeRaw<WorkerControlRow>('SELECT * FROM minion_jobs WHERE id=$1', [task.id]);
  await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()-interval '1 second',max_stalled=2 WHERE id=$1", [task.id]);
  await control.handleStalled(100);
  const replacement = await control.claim('replacement-token', 30000, 'default', ['probe']);
  expect(replacement?.id).toBe(task.id);
  const scope = createWorkerQueueScope(engine, worker, credential());
  const call = await prepareWorkerQueueCall(scope, engine); const before = await snapshot();
  await expect(engine.transaction(async tx => {
    await tx.executeRaw('SET TRANSACTION READ ONLY');
    await assertWorkerQueueRow(tx, scope, call, observed, { lockToken: 'observed-old-token', readOnly: true });
  })).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(before);
});

test.each(['revoked', 'expired'] as const)('individual token %s after verification cannot claim', async change => {
  await service().schedule(bearer, input()); const control = await started(); const before = await snapshot();
  const client = await provider.clientsStore.getClient(approval.clientId); if (!client) throw new Error('Missing native test client');
  const original = engine.transactionDirect; let crossed = false;
  engine.transactionDirect = async function<T>(this: BrainEngine, fn: (tx: BrainEngine) => Promise<T>): Promise<T> {
    if (this === engine && !crossed) {
      crossed = true;
      if (change === 'revoked') await provider.revokeToken(client, { token: bearer });
      else await engine.executeRaw('UPDATE oauth_tokens SET expires_at=$2 WHERE token_hash=$1', [hashToken(bearer), Math.floor(Date.now() / 1000) - 1]);
    }
    return Reflect.apply(original, this, [fn]);
  };
  try { await expect(control.claim('race-lease', 30000, 'default', ['probe'])).rejects.toMatchObject({ code: 'permission_denied' }); }
  finally { engine.transactionDirect = original; }
  expect(crossed).toBe(true); expect(await snapshot()).toEqual(before);
});

test.each(['archived', 'replaced'] as const)('read-only scoped claimed status refuses %s source without mutation', async change => {
  const task = await service().schedule(bearer, input()); const control = await started();
  await control.claim('status-lease', 30000, 'default', ['probe']);
  if (change === 'archived') await engine.executeRaw("UPDATE sources SET archived=true WHERE id='default'");
  else await engine.executeRaw("UPDATE sources SET incarnation=$1::uuid WHERE id='default'", [randomUUID()]);
  const before = await snapshot();
  await expect(control.isActive(task.id, 'status-lease')).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(control.readClaimedJob(task.id, 'status-lease')).rejects.toMatchObject({ code: 'permission_denied' });
  expect(await snapshot()).toEqual(before);
});

test('pause, quiet skip and retry bookkeeping retain native graph controls', async () => {
  const scheduler = service(); const first = await scheduler.schedule(bearer, input()); const control = await started();
  await control.claim('pause-lease', 30000, 'default', ['probe']);
  expect(await control.releaseForPause(first.id, 'pause-lease')).toMatchObject({ status: 'delayed', lock_token: null });
  await engine.executeRaw("UPDATE minion_jobs SET delay_until=clock_timestamp()-interval '1 second' WHERE id=$1", [first.id]);
  expect((await control.promoteDelayed()).map(row => row.id)).toEqual([first.id]);
  await control.claim('quiet-lease', 30000, 'default', ['probe']);
  expect(await control.deferQuietHours(first.id, 'quiet-lease', 'skip')).toMatchObject({ status: 'cancelled' });
  const next = await scheduler.schedule(bearer, input()); await control.claim('retry-lease', 30000, 'default', ['probe']);
  expect(await control.failJob(next.id, 'retry-lease', 'synthetic failure', 'delayed', 1000)).toMatchObject({ status: 'delayed', attempts_made: 1, lock_token: null });
});

test.each([false, true])('completion requires exact genuine native receipt; altered native body=%s', async altered => {
  const slug = `worker/page-${randomUUID()}`;
  await engine.putPage(slug, { type: 'note', title: 'Synthetic worker target', compiled_truth: 'Original synthetic worker target' }, { sourceId: 'default' });
  const before = await engine.readPageSnapshot(slug, { sourceId: 'default' }); if (!before) throw new Error('Missing native target');
  const id = randomUUID(); const caller = { slug, source_id: 'default', expected_revision: before.revision, content: 'Required synthetic original body' };
  const publication: RequiredPublication = { requestId: id, operation: 'put_page', slug, sourceIncarnation: incarnation,
    intentDigest: intentDigest({ operation: 'put_page', sourceId: 'default', slug, callerIntent: caller }) };
  const task = await service().schedule(bearer, input('publish', [publication])); const control = await started();
  await control.claim('publication-lease', 30000, 'default', ['publish']);
  await expect(control.completeJob(task.id, 'publication-lease', { unsupported: 'handler result is not receipt' })).rejects.toMatchObject({ code: 'permission_denied' });
  const auth = await provider.verifyAccessToken(bearer) as unknown as AuthInfo;
  const ctx: OperationContext = { engine, config: { engine: 'pglite', embedding_disabled: true }, auth, sourceId: 'default', remote: true,
    dryRun: false, transport: 'http', logger: { info() {}, warn() {}, error() {} } };
  const params = { ...caller, content: altered ? 'A different actual native original body' : caller.content, request_id: id };
  try { await submitPageMutation(ctx, { operation: 'put_page', params, waitMs: 5000 }); }
  catch (error) { if (!(error instanceof OperationError && error.code === 'write_pending')) throw error; }
  let state = '';
  for (let poll = 0; poll < 50; poll++) {
    const [native] = await engine.executeRaw<{ state: string; operation: string; digest: string }>('SELECT state,operation,digest FROM persistence_requests WHERE principal_kind=$1 AND principal_id=$2 AND request_id=$3::uuid', ['oauth_client', approval.clientId, id]);
    if (native?.state === 'committed') { state = native.state; expect(native.operation).toBe('put_page'); break; }
    await Bun.sleep(100);
  }
  expect(state).toBe('committed');
  if (altered) await expect(control.completeJob(task.id, 'publication-lease')).rejects.toMatchObject({ code: 'permission_denied' });
  else expect(await control.completeJob(task.id, 'publication-lease')).toMatchObject({ status: 'completed' });
});

test('native permits isolate all three tasks, forged/cross-task/stale claims cannot invoke pumps', async () => {
  const names = ['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill'];
  approval.tasks = names.map(name => ({ name, requiresPublication: false, publicationOperations: [] }));
  worker.tasks = approval.tasks;
  const control = port(); await control.startup({ queue: 'default', registeredNames: names });
  let extractionCalls = 0; let embeddingCalls = 0;
  let extractionPermit: WorkerExecutionPermit | undefined; let embeddingPermit: WorkerExecutionPermit | undefined;
  bindWorkerExtractionPump(engine, async permit => {
    extractionCalls++; extractionPermit = permit;
    const b = readWorkerExecutionBinding(engine, permit);
    expect(['autopilot-cycle', 'autopilot-global-maintenance']).toContain(b.task);
    expect(b.clientId).toBe(approval.clientId); expect(b.sourceIncarnation).toBe(incarnation);
    return { state: 'parked', parentCount: 1, committedCount: 0, reason: 'original_receipt_pending' };
  });
  bindWorkerEmbeddingMaintenancePump(engine, async permit => {
    embeddingCalls++; embeddingPermit = permit;
    expect(readWorkerExecutionBinding(engine, permit).task).toBe('embed-backfill');
    return { state: 'parked', requestCount: 1, committedCount: 0, reason: 'original_install_pending' };
  });
  await expect(runWorkerExtractionPump(engine, Object.freeze({}) as WorkerExecutionPermit)).rejects.toMatchObject({ code: 'permission_denied' });
  for (const taskName of names) {
    const task = await service().schedule(bearer, input(taskName)); const token = `lease-${taskName}`;
    const job = await control.claim(token, 30000, 'default', [taskName]); if (!job) throw new Error('Missing genuine native claim');
    expect(job.id).toBe(task.id);
    const context = buildControlledJobContext(control, job, token, new AbortController().signal, new AbortController().signal);
    if (taskName === 'embed-backfill') {
      await expect(context.runProtectedExtraction!()).rejects.toMatchObject({ code: 'permission_denied' });
      await expect(context.runProtectedEmbeddingMaintenance!()).rejects.toBeInstanceOf(WorkerTaskParkedError);
    } else {
      await expect(context.runProtectedEmbeddingMaintenance!()).rejects.toMatchObject({ code: 'permission_denied' });
      await expect(context.runProtectedExtraction!()).rejects.toBeInstanceOf(WorkerTaskParkedError);
    }
    await control.releaseLeaseFullJob(task.id, token, 'synthetic parked observation', 60000);
    const [retained] = await engine.executeRaw<{ attempts_made: number; status: string }>('SELECT attempts_made,status FROM minion_jobs WHERE id=$1', [task.id]);
    expect(retained).toEqual({ attempts_made: 0, status: 'delayed' });
  }
  expect(extractionCalls).toBe(2); expect(embeddingCalls).toBe(1);
  if (!extractionPermit || !embeddingPermit) throw new Error('Actual callback permits were not captured');
  await expect(runWorkerEmbeddingMaintenancePump(engine, extractionPermit)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(runWorkerExtractionPump(engine, embeddingPermit)).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(prepareWorkerExecutionPhase(engine, embeddingPermit)).rejects.toMatchObject({ code: 'permission_denied' });
  expect(extractionCalls).toBe(2); expect(embeddingCalls).toBe(1);
});

test('production completion cannot use handler booleans or phase counts in place of an owner verifier', async () => {
  const names = ['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill'];
  approval.tasks = names.map(name => ({ name, requiresPublication: false, publicationOperations: [] })); worker.tasks = approval.tasks;
  const control = port(); await control.startup({ queue: 'default', registeredNames: names });
  const rows: { id: number; name: string; token: string }[] = [];
  const configBefore = await engine.getConfig('autopilot.last_global_at');
  const [sourceBefore] = await engine.executeRaw('SELECT config FROM sources WHERE id=$1', ['default']);
  for (const name of names) {
    const task = await service().schedule(bearer, input(name)); const token = `complete-${name}`;
    await control.claim(token, 30000, 'default', [name]); rows.push({ id: task.id, name, token });
    const before = await snapshot();
    await expect(control.completeJob(task.id, token, { success: true, committedCount: 100 })).rejects.toMatchObject({ code: 'worker_completion_unavailable' });
    expect(await snapshot()).toEqual(before);
  }
  expect(await engine.getConfig('autopilot.last_global_at')).toBe(configBefore);
  expect((await engine.executeRaw('SELECT config FROM sources WHERE id=$1', ['default']))[0]).toEqual(sourceBefore);
  // This synthetic verifier proves the hook/transaction contract only. It does
  // not qualify actual deployed full-phase or embedding-install completion.
  let authorizedId = -1; let sawNativeTx = false;
  completionVerifier = async (tx, permit) => {
    sawNativeTx = tx !== engine;
    const binding = readWorkerExecutionBinding(engine, permit);
    if (binding.jobId !== authorizedId) throw new WorkerTaskParkedError('full_phase_proof_pending');
    const [row] = await tx.executeRaw<{ status: string }>('SELECT status FROM minion_jobs WHERE id=$1', [binding.jobId]);
    expect(row.status).toBe('active');
    return { freshness: 'none' };
  };
  bindWorkerTaskCompletion(engine, dispatchCompletion);
  for (const task of rows) {
    await expect(control.completeJob(task.id, task.token)).rejects.toBeInstanceOf(WorkerTaskParkedError);
    authorizedId = task.id;
    expect(await control.completeJob(task.id, task.token)).toMatchObject({ status: 'completed' });
  }
  expect(sawNativeTx).toBe(true);
  expect(await engine.getConfig('autopilot.last_global_at')).toBe(configBefore);
});

test('owner completion hook is immutable, sees only original native binding, and stamps strict per-task freshness after proof', async () => {
  const names = ['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill'] as const;
  approval.tasks = names.map(name => ({ name, requiresPublication: false, publicationOperations: [] })); worker.tasks = approval.tasks;
  const control = port(); await control.startup({ queue: 'default', registeredNames: [...names] });
  const code = (run: () => void) => { try { run(); return 'none'; } catch (error) { return (error as OperationError).code; } };
  expect(code(() => bindWorkerTaskCompletion(deploymentRuntime(engine), dispatchCompletion))).toBe('permission_denied');
  expect(code(() => bindWorkerTaskCompletion(engine, async () => ({ freshness: 'none' })))).toBe('worker_binding_changed');
  bindWorkerTaskCompletion(engine, dispatchCompletion); // same hook: idempotent, never replaced
  const sourceConfig = async () => (await engine.executeRaw<{ config: Record<string, unknown> }>("SELECT config FROM sources WHERE id='default'"))[0].config;
  const state = async () => ({ jobs: await snapshot(), source: await sourceConfig(), global: await engine.getConfig('autopilot.last_global_at') });
  const claimed: Record<string, { id: number; token: string }> = {};
  for (const name of names) {
    const task = await service().schedule(bearer, input(name)); const token = `verify-${name}`;
    expect((await control.claim(token, 30000, 'default', [name]))?.id).toBe(task.id); claimed[name] = { id: task.id, token };
  }
  // A handler-supplied "result" is never verifier input; the hook takes only (tx, permit).
  const handlerClaim = { freshness: 'source-cycle', success: true, committedCount: 100, publications: [] };
  const invalid: Record<(typeof names)[number], unknown[]> = {
    'autopilot-cycle': [{ freshness: 'global-maintenance' }],
    'autopilot-global-maintenance': [{ freshness: 'source-cycle' }],
    'embed-backfill': [{ freshness: 'source-cycle' }, { freshness: 'global-maintenance' }],
  };
  for (const name of names) for (const bad of [...invalid[name], true, {}, { freshness: 'none', extra: true }, { freshness: 'NONE' }]) {
    completionVerifier = async () => bad as never; const before = await state();
    await expect(control.completeJob(claimed[name].id, claimed[name].token, handlerClaim)).rejects.toMatchObject({ code: 'worker_result_invalid' });
    expect(await state()).toEqual(before);
  }
  // The verifier is read-only by construction: the database refuses any
  // verifier write or row lock, and nothing is stamped or completed.
  for (const attempt of ["UPDATE minion_jobs SET lock_until=clock_timestamp()+interval '1 hour' WHERE id=$1",
    'SELECT id FROM minion_jobs WHERE id=$1 FOR SHARE']) {
    let refused = '';
    completionVerifier = async (tx, permit) => {
      try { await tx.executeRaw(attempt, [readWorkerExecutionBinding(engine, permit).jobId]); }
      catch (error) { refused = (error as Error).message; throw error; }
      return { freshness: 'source-cycle' };
    };
    const before = await state();
    await expect(control.completeJob(claimed['autopilot-cycle'].id, claimed['autopilot-cycle'].token)).rejects.toBeDefined();
    expect(refused).toContain('read-only transaction');
    expect(await state()).toEqual(before);
  }
  // Lease revalidation happens AFTER the verifier: a lease that expires while
  // the verifier waits refuses completion and every fixed freshness write.
  completionVerifier = async (_tx, permit) => {
    await Bun.sleep(1500);
    return { freshness: readWorkerExecutionBinding(engine, permit).task === 'autopilot-cycle' ? 'source-cycle' : 'none' };
  };
  { await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()+interval '700 milliseconds' WHERE id=$1", [claimed['autopilot-cycle'].id]);
    const before = await state();
    await expect(control.completeJob(claimed['autopilot-cycle'].id, claimed['autopilot-cycle'].token)).rejects.toMatchObject({ code: 'permission_denied' });
    expect(await state()).toEqual(before);
    await engine.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()+interval '30 seconds' WHERE id=$1", [claimed['autopilot-cycle'].id]); }
  const seen: string[] = [];
  completionVerifier = async (tx, permit) => {
    const b = readWorkerExecutionBinding(engine, permit); seen.push(b.task);
    const [row] = await tx.executeRaw<{ status: string; lock_token: string; result: unknown; claim_generation: string | number;
      submission_authority: { requestId: string; inputDigest: string; policy: unknown; publications: unknown[] } }>(
      'SELECT status,lock_token,result,claim_generation,submission_authority FROM minion_jobs WHERE id=$1', [b.jobId]);
    // Original immutable admission identity, still-active original lease, no handler result yet.
    expect(row).toMatchObject({ status: 'active', lock_token: claimed[b.task].token, result: null });
    expect(b).toMatchObject({ requestId: row.submission_authority.requestId, inputDigest: row.submission_authority.inputDigest,
      policyDigest: digest(row.submission_authority.policy), generation: String(row.claim_generation), sourceId: 'default', sourceIncarnation: incarnation });
    expect(row.submission_authority.publications).toEqual([]); // An empty roster alone never satisfied completion above.
    return { freshness: b.task === 'autopilot-cycle' ? 'source-cycle' : b.task === 'autopilot-global-maintenance' ? 'global-maintenance' : 'none' };
  };
  const t0 = Date.now() - 1;
  const sourceBefore = await sourceConfig(); const globalBefore = await engine.getConfig('autopilot.last_global_at');
  expect(await control.completeJob(claimed['embed-backfill'].id, claimed['embed-backfill'].token, handlerClaim)).toMatchObject({ status: 'completed' });
  expect(await sourceConfig()).toEqual(sourceBefore); expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalBefore);
  expect(await control.completeJob(claimed['autopilot-global-maintenance'].id, claimed['autopilot-global-maintenance'].token)).toMatchObject({ status: 'completed' });
  const globalAt = await engine.getConfig('autopilot.last_global_at');
  expect(Date.parse(globalAt ?? '')).toBeGreaterThan(t0); expect(await sourceConfig()).toEqual(sourceBefore);
  expect(await control.completeJob(claimed['autopilot-cycle'].id, claimed['autopilot-cycle'].token)).toMatchObject({ status: 'completed' });
  const stamped = await sourceConfig();
  expect(Date.parse(String(stamped.last_source_cycle_at))).toBeGreaterThan(t0); expect(stamped.last_full_cycle_at).toBe(stamped.last_source_cycle_at);
  expect(await engine.getConfig('autopilot.last_global_at')).toBe(globalAt);
  expect(seen).toEqual(['embed-backfill', 'autopilot-global-maintenance', 'autopilot-cycle']);
  completionVerifier = undefined;
});

/**
 * B3 typed autopilot pause switch. Native PGLite, genuine OAuth + protected
 * worker port, real MinionQueue/MinionWorker/fanout code. No providers.
 */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { loadConfigWithEngine } from '../src/core/config.ts';
import { GBrainOAuthProvider } from '../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../src/core/sql-query.ts';
import { createAutopilotControlService } from '../src/core/autopilot-service/queue-control.ts';
import type { ServiceApproval } from '../src/core/autopilot-service/contracts.ts';
import type { WorkerControlApproval } from '../src/core/autopilot-service/worker-control-contract.ts';
import { createWorkerControlPort } from '../src/core/autopilot-service/worker-control.ts';
import { AUTOPILOT_PAUSE_PARK_REASON, AUTOPILOT_PAUSE_PHASES, AutopilotPausedError, autopilotPauseAdmitsSchedule,
  autopilotPauseInlinePhases, autopilotPauseParksJob, countParkedAutopilotJobs, gateAutopilotSchedulerQueue,
  resolveAutopilotPause, type AutopilotPauseState } from '../src/core/autopilot-service/autopilot-pause.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { MinionWorker } from '../src/core/minions/worker.ts';
import { TTL_NOTICE_SHOWN_KEY } from '../src/core/minions/admission.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { dispatchGlobalMaintenance } from '../src/commands/autopilot-fanout.ts';
import { computeAutopilotPauseCheck } from '../src/commands/doctor/checks/autopilot-pause.ts';
import { buildChecks, computeDoctorReport, computeWedgedQueueCheck } from '../src/commands/doctor.ts';
import { MinionSupervisor } from '../src/core/minions/supervisor.ts';

const SINCE = '2026-10-28T00:00:00.000Z';
const paused = (allow_phases: string[] = []) => ({ engine: 'pglite', autopilot: { pause: { paused: true, reason: 'engine-cutover', since: SINCE, allow_phases } } }) as unknown as GBrainConfig;
const state = (allow: string[] = []) => resolveAutopilotPause(paused(allow));

let engine: BrainEngine; let provider: GBrainOAuthProvider;
let approval: ServiceApproval; let worker: WorkerControlApproval; let bearer: string;
const credential = () => ({ async prepare() {}, current: () => bearer });
const TASKS = ['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill', 'probe'];
const service = () => createAutopilotControlService(engine, { enabled: true, approvals: [approval], queue: 'default' });
const schedule = (task: string) => service().schedule(bearer, { requestId: randomUUID(), task, input: { original: 'synthetic' }, publications: [] });
const port = (pause?: AutopilotPauseState) => createWorkerControlPort(engine, { enabled: true, approval: worker, credential: credential(),
  privateDomains: { serviceApprovals: [approval], extractionApprovals: [], ownerDomains: [] }, ...(pause ? { pause } : {}) });
async function ready(pause?: AutopilotPauseState) {
  const control = port(pause);
  expect(await control.startup({ queue: 'default', registeredNames: TASKS })).toMatchObject({ state: 'ready', supportedNames: [...TASKS].sort() });
  return control;
}
const rows = () => engine.executeRaw<Record<string, unknown>>('SELECT * FROM minion_jobs ORDER BY id');
const row = async (id: number) => (await engine.executeRaw<{ status: string; attempts_started: number; attempts_made: number; lock_token: string | null }>(
  'SELECT status,attempts_started,attempts_made,lock_token FROM minion_jobs WHERE id=$1', [id]))[0];

beforeAll(async () => {
  engine = await createOperatorEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite' }); await engine.initSchema();
  await engine.setConfig('sync.write_through', 'false');
  provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine), transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
}, 60_000);
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM minion_jobs');
  await engine.executeRaw("DELETE FROM config WHERE key LIKE 'autopilot.%' OR key LIKE 'minions.ttl%'");
  const client = await provider.registerClientManual(`synthetic-pause-${randomUUID()}`, ['client_credentials'], 'read write', [], 'default', ['default'], 'client_secret_post');
  bearer = (await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write')).access_token;
  const [{ incarnation }] = await engine.executeRaw<{ incarnation: string }>("SELECT incarnation FROM sources WHERE id='default'");
  approval = { clientId: client.clientId, sourceId: 'default', roles: ['scheduler', 'worker'],
    tasks: TASKS.map(name => ({ name, requiresPublication: false, publicationOperations: [] })) };
  worker = { version: 1, protocol: 'worker-control-v1', clientId: client.clientId, sourceId: 'default', sourceIncarnation: incarnation,
    queues: ['default'], tasks: approval.tasks };
}, 60_000);
afterAll(async () => { await disposePersistenceConsumer(engine); await engine.disconnect(); }, 60_000);

test('decoder: absence and explicit false are running; malformed control fails safe as invalid', () => {
  expect(resolveAutopilotPause(null)).toEqual({ state: 'running' });
  expect(resolveAutopilotPause({ engine: 'pglite' } as GBrainConfig)).toEqual({ state: 'running' });
  expect(resolveAutopilotPause({ engine: 'pglite', autopilot: { auto_drain: { enabled: false } } } as GBrainConfig)).toEqual({ state: 'running' });
  expect(resolveAutopilotPause({ autopilot: { pause: { paused: false } } } as unknown as GBrainConfig)).toEqual({ state: 'running' });
  expect(state(['sync', 'embed'])).toEqual({ state: 'paused', reason: 'engine-cutover', since: SINCE, allowPhases: ['embed', 'sync'] });
  for (const bad of [
    { paused: 'true' }, { paused: true }, { paused: true, reason: '', since: SINCE, allow_phases: [] },
    { paused: true, reason: 'x\nforged', since: SINCE, allow_phases: [] }, { paused: true, reason: 'x', since: 'yesterday', allow_phases: [] },
    { paused: true, reason: 'x', since: SINCE, allow_phases: ['not_a_phase'] }, { paused: true, reason: 'x', since: SINCE, allow_phases: ['embed', 'embed'] },
    { paused: true, reason: 'x', since: SINCE, allow_phases: [], extra: 1 }, [], 'paused',
  ]) {
    const s = resolveAutopilotPause({ autopilot: { pause: bad } } as unknown as GBrainConfig);
    expect(s.state).toBe('invalid');
    expect(autopilotPauseParksJob(s, 'autopilot-cycle')).toBe(true);
    expect(autopilotPauseAdmitsSchedule(s, 'sync')).toBe(false);
  }
  // The documented cutover fixture decodes to a full pause.
  expect(resolveAutopilotPause(JSON.parse(readFileSync(join(import.meta.dir, '..', 'examples', 'config', 'autopilot-paused.json'), 'utf8'))))
    .toEqual({ state: 'paused', reason: 'engine-cutover-B8', since: SINCE, allowPhases: [] });
  expect(AUTOPILOT_PAUSE_PHASES).toContain('realtime_absorb_recovery');
  expect(AUTOPILOT_PAUSE_PHASES).toContain('extract_atoms');
});

test('admission: a job runs while paused only when every phase it can execute is allowed', () => {
  const running = resolveAutopilotPause(null);
  for (const name of ['autopilot-cycle', 'embed-backfill', 'sync', 'anything']) {
    expect(autopilotPauseParksJob(running, name)).toBe(false); expect(autopilotPauseAdmitsSchedule(running, name)).toBe(true);
  }
  expect(autopilotPauseInlinePhases(running)).toBeUndefined();
  const embed = state(['embed']);
  expect(autopilotPauseParksJob(embed, 'embed-backfill')).toBe(false);
  expect(autopilotPauseParksJob(embed, 'autopilot-cycle')).toBe(true);
  expect(autopilotPauseParksJob(embed, 'autopilot-global-maintenance')).toBe(true);
  expect(autopilotPauseParksJob(embed, 'extract-atoms-drain')).toBe(true);
  // Ingestion/capture/sync-push names are never parked at claim time.
  for (const name of ['ingest_capture', 'sync', 'import', 'facts-absorb', 'probe']) expect(autopilotPauseParksJob(embed, name)).toBe(false);
  expect(autopilotPauseAdmitsSchedule(embed, 'embed')).toBe(true);
  expect(autopilotPauseAdmitsSchedule(embed, 'sync')).toBe(false);
  expect(autopilotPauseAdmitsSchedule(embed, 'connector-sync')).toBe(false);
  expect(autopilotPauseAdmitsSchedule(embed, 'unknown-scheduler-job')).toBe(false);
  expect(autopilotPauseInlinePhases(embed)).toEqual(['embed']);
  expect(autopilotPauseInlinePhases(state())).toEqual([]);
  const all = state([...AUTOPILOT_PAUSE_PHASES]);
  expect(autopilotPauseParksJob(all, 'autopilot-cycle')).toBe(false);
  expect(autopilotPauseAdmitsSchedule(all, 'autopilot-global-maintenance')).toBe(true);
});

test('scheduler: paused gate refuses autopilot enqueues before any SQL; allowed phase and running pass', async () => {
  const gated = gateAutopilotSchedulerQueue(new MinionQueue(engine), state(['sync']));
  for (const name of ['autopilot-cycle', 'autopilot-global-maintenance', 'embed-backfill', 'extract-atoms-drain', 'embed']) {
    const err = await gated.add(name, {}, { queue: 'default' }, { allowProtectedSubmit: true }).catch(e => e);
    expect(err).toBeInstanceOf(AutopilotPausedError); expect(err.code).toBe(AUTOPILOT_PAUSE_PARK_REASON);
  }
  expect(await rows()).toEqual([]);
  // Real fanout code: the brain-wide maintenance dispatcher enqueues nothing.
  await expect(dispatchGlobalMaintenance(engine, gated, { repoPath: '', slot: SINCE, timeoutMs: 60_000, jsonMode: true, emit: () => {}, log: () => {} }))
    .rejects.toBeInstanceOf(AutopilotPausedError);
  expect(await rows()).toEqual([]);
  const synced = await gated.add('sync', { sourceId: 'default' }, { queue: 'default' });
  expect((await rows()).map(r => r.id)).toEqual([synced.id]);
  const open = gateAutopilotSchedulerQueue(new MinionQueue(engine), resolveAutopilotPause(null));
  const global = await dispatchGlobalMaintenance(engine, open, { repoPath: '', slot: SINCE, timeoutMs: 60_000, jsonMode: true, emit: () => {}, log: () => {} });
  expect(global.dispatched).toBe(true);
});

test('worker port: paused autopilot jobs are parked untouched; allow_phases admits only its phase; unpause resumes without loss', async () => {
  const cycle = await schedule('autopilot-cycle'); const embed = await schedule('embed-backfill'); const probe = await schedule('probe');
  const before = await rows();
  const control = await ready(state());
  expect(control.autopilotPause()).toMatchObject({ state: 'paused', reason: 'engine-cutover' });
  expect(await control.claim('paused-1', 30000, 'default', ['autopilot-cycle', 'embed-backfill'])).toBeNull();
  expect(await rows()).toEqual(before); // no status change, attempt, lease or generation
  // Non-autopilot work on the same queue is unaffected.
  expect((await control.claim('probe-lease', 30000, 'default', TASKS))?.id).toBe(probe.id);
  expect(await control.claim('paused-2', 30000, 'default', TASKS)).toBeNull();
  for (const id of [cycle.id, embed.id]) expect(await row(id)).toEqual({ status: 'waiting', attempts_started: 0, attempts_made: 0, lock_token: null });
  expect(await countParkedAutopilotJobs(engine, state())).toEqual({ total: 2, byName: { 'autopilot-cycle': 1, 'embed-backfill': 1 } });

  const embedOnly = await ready(state(['embed']));
  expect((await embedOnly.claim('embed-lease', 30000, 'default', TASKS))?.id).toBe(embed.id);
  expect(await embedOnly.claim('embed-2', 30000, 'default', TASKS)).toBeNull();
  expect((await row(cycle.id)).status).toBe('waiting');
  expect(await countParkedAutopilotJobs(engine, state(['embed']))).toEqual({ total: 1, byName: { 'autopilot-cycle': 1 } });

  const unpaused = await ready();
  expect(unpaused.autopilotPause()).toEqual({ state: 'running' });
  const resumed = await unpaused.claim('resume-lease', 30000, 'default', TASKS);
  expect(resumed?.id).toBe(cycle.id);
  expect(await row(cycle.id)).toEqual({ status: 'active', attempts_started: 1, attempts_made: 0, lock_token: 'resume-lease' });
});

test('worker port: waiting-TTL sweep never cancels parked autopilot jobs (it would without the pause)', async () => {
  const cycle = await schedule('autopilot-cycle');
  await engine.setConfig('minions.ttl_waiting_hours.autopilot-cycle', '1');
  await engine.setConfig(TTL_NOTICE_SHOWN_KEY, 'true');
  await engine.executeRaw("UPDATE minion_jobs SET updated_at=now()-interval '3 hours' WHERE id=$1", [cycle.id]);
  const before = await rows();
  const tick = await (await ready(state())).waitingTtlTick();
  expect(tick).toMatchObject({ phase: 'swept', cancelled: 0 });
  expect(await rows()).toEqual(before);
  expect(await (await ready()).waitingTtlTick()).toMatchObject({ phase: 'swept', cancelled: 1 });
  expect((await row(cycle.id)).status).toBe('cancelled');
});

test('actual MinionWorker: parked names are not claimable or stall work, and the health line reports PAUSED', async () => {
  const cycle = await schedule('autopilot-cycle'); const probe = await schedule('probe');
  const lines: string[] = []; const warn = console.warn;
  console.warn = (...args: unknown[]) => { lines.push(args.map(String).join(' ')); };
  const daemon = new MinionWorker(deploymentRuntime(engine), { workerControl: port(state()), queue: 'default', concurrency: 1,
    pollInterval: 10, healthCheckInterval: 50, stalledInterval: 100000 });
  let ran = 0;
  daemon.register('autopilot-cycle', async () => { throw new Error('parked job must never run'); });
  daemon.register('probe', async () => {
    ran++;
    for (let i = 0; i < 200 && !lines.some(l => l.includes('parked=1')); i++) await Bun.sleep(25);
    daemon.stop(); return { ok: true };
  });
  let running: Promise<void> | undefined; let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    running = daemon.start();
    await Promise.race([running, new Promise<never>((_, reject) => { timeout = setTimeout(() => { daemon.stop(); reject(new Error('worker did not stop')); }, 15_000); })]);
  } finally { if (timeout) clearTimeout(timeout); daemon.stop(); await running; console.warn = warn; }
  expect(ran).toBe(1);
  expect(daemon.registeredNames).toEqual(['probe']);
  expect((await row(probe.id)).status).toBe('completed');
  expect(await row(cycle.id)).toEqual({ status: 'waiting', attempts_started: 0, attempts_made: 0, lock_token: null });
  expect(lines.some(l => l.includes(`autopilot: PAUSED since ${SINCE} reason=engine-cutover allow_phases=[]`) && l.includes('parked_names=[autopilot-cycle'))).toBe(true);
  expect(lines.some(l => l.startsWith('[health] autopilot: PAUSED since') && l.includes('parked=1'))).toBe(true);
});

test('doctor: PAUSED is warn (never ok) with parked count; invalid is fail; running ok; DB-plane key is flagged', async () => {
  await schedule('autopilot-cycle'); await schedule('embed-backfill');
  const pausedCheck = await computeAutopilotPauseCheck(engine, { config: paused(['embed']) });
  expect(pausedCheck.status).toBe('warn');
  expect(pausedCheck.message).toContain(`autopilot: PAUSED since ${SINCE} reason=engine-cutover allow_phases=[embed] parked=1`);
  expect(pausedCheck.message).toContain(`autopilot-cycle=1`);
  expect(pausedCheck.details).toMatchObject({ state: 'paused', parked_total: 1, park_reason: 'autopilot_paused', allow_phases: ['embed'] });
  expect(computeDoctorReport([pausedCheck]).status).not.toBe('healthy');
  const invalid = await computeAutopilotPauseCheck(engine, { config: { autopilot: { pause: { paused: true } } } as unknown as GBrainConfig });
  expect(invalid.status).toBe('fail'); expect(invalid.message).toContain('INVALID pause control');
  expect(computeDoctorReport([invalid]).status).toBe('unhealthy');
  const running = await computeAutopilotPauseCheck(engine, { config: { engine: 'pglite' } as GBrainConfig });
  expect(running).toMatchObject({ status: 'ok', message: 'autopilot: running (no pause control)' });
  await engine.setConfig('autopilot.pause', '{"paused":true}');
  const ignored = await computeAutopilotPauseCheck(engine, { config: { engine: 'pglite' } as GBrainConfig });
  expect(ignored.status).toBe('warn'); expect(ignored.message).toContain('IGNORED');
  const noDb = await computeAutopilotPauseCheck(null, { config: paused() });
  expect(noDb.status).toBe('warn'); expect(noDb.message).toContain('Parked job count unavailable (no database connection)');
});

test('file-plane wiring: config.json control reaches doctor buildChecks and the runtime config loader', async () => {
  const home = mkdtempSync(join(tmpdir(), 'b3-pause-home-')); const prior = process.env.GBRAIN_HOME;
  try {
    mkdirSync(join(home, '.gbrain'), { recursive: true });
    writeFileSync(join(home, '.gbrain', 'config.json'), JSON.stringify(paused(['sync'])));
    process.env.GBRAIN_HOME = home;
    // runtime.ts reads loadConfigWithEngine(raw) once; the typed control survives the merge.
    expect(resolveAutopilotPause(await loadConfigWithEngine(engine))).toMatchObject({ state: 'paused', allowPhases: ['sync'] });
    const checks = await buildChecks(null, ['--fast', '--json']);
    const check = checks.find(c => c.name === 'autopilot_pause');
    expect(check?.status).toBe('warn'); expect(check?.message).toContain('autopilot: PAUSED since');
  } finally {
    if (prior === undefined) delete process.env.GBRAIN_HOME; else process.env.GBRAIN_HOME = prior;
    rmSync(home, { recursive: true, force: true });
  }
}, 60_000);

test('wedge signals: parked autopilot jobs are not wedge evidence for doctor or the supervisor watchdog', async () => {
  const insert = (name: string, status: string, updated: string) => engine.executeRaw(
    `INSERT INTO minion_jobs (submission_authority, name, queue, status, updated_at) VALUES ('{"version":1,"kind":"application"}'::jsonb, $1, 'default', $2, ${updated})`,
    [name, status]);
  await insert('autopilot-cycle', 'waiting', 'now()'); await insert('sync', 'completed', "now()-interval '2 hours'");
  const pgLike = { kind: 'postgres', executeRaw: engine.executeRaw.bind(engine) } as unknown as BrainEngine;
  const workers = () => [{ queue: 'default' }];
  expect((await computeWedgedQueueCheck(pgLike, { readWorkers: workers, parkedNames: [] })).status).toBe('fail');
  expect((await computeWedgedQueueCheck(pgLike, { readWorkers: workers, parkedNames: ['autopilot-cycle'] })).status).toBe('ok');
  const home = mkdtempSync(join(tmpdir(), 'b3-pause-sup-')); const prior = process.env.GBRAIN_HOME;
  try {
    mkdirSync(join(home, '.gbrain'), { recursive: true });
    process.env.GBRAIN_HOME = home;
    const names = async () => {
      const sup = new MinionSupervisor(engine, { cliPath: '/nonexistent/gbrain', queue: 'default' });
      await (sup as unknown as { deriveHandlerNames(): Promise<void> }).deriveHandlerNames();
      return (sup as unknown as { handlerNames: string[] }).handlerNames;
    };
    expect(await names()).toContain('autopilot-cycle');
    writeFileSync(join(home, '.gbrain', 'config.json'), JSON.stringify(paused(['embed'])));
    const pausedNames = await names();
    expect(pausedNames).not.toContain('autopilot-cycle'); expect(pausedNames).not.toContain('autopilot-global-maintenance');
    expect(pausedNames).toContain('embed-backfill'); expect(pausedNames).toContain('sync');
  } finally {
    if (prior === undefined) delete process.env.GBRAIN_HOME; else process.env.GBRAIN_HOME = prior;
    rmSync(home, { recursive: true, force: true });
  }
}, 60_000);

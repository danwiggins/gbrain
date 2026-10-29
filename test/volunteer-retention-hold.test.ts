/**
 * E1: context_volunteer_events is the governed 'volunteer-telemetry' retention
 * class. Under the default operator hold nothing is deleted by any path, and
 * the volunteer_retention doctor check makes the growth visible.
 * Approved-window deletion is qualified separately (qualification/volunteer).
 */
import { afterAll, beforeAll, beforeEach, expect, spyOn, test } from 'bun:test';
import type { BrainEngine } from '../src/core/engine.ts';
import { runCycle } from '../src/core/cycle.ts';
import { runRetentionPurge } from '../src/core/retention-maintenance.ts';
import { RETENTION_CLASSES, currentRetentionDecision, parseRetentionPolicy, retentionDecision,
  withAutomaticRetention } from '../src/core/retention-policy.ts';
import { VOLUNTEER_EVENTS_TTL_DAYS, VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS, insertVolunteerEvents, purgeStaleVolunteerEvents,
  purgeVolunteerEventsOlderThanHours } from '../src/core/context/volunteer-events.ts';
import { readFileSync } from 'node:fs';
import * as policyModule from '../src/core/retention-policy.ts';
import * as eventsModule from '../src/core/context/volunteer-events.ts';
import { checkVolunteerRetention } from '../src/commands/doctor.ts';
import { deploymentRuntime, isDeploymentRuntime, requiresDeploymentWriter } from '../src/core/persistence/deployment-runtime.ts';
import { openVolunteerRetentionBackend, seedVolunteerEvents, volunteerSlugs } from './helpers/volunteer-retention-backend.ts';

let engine: BrainEngine;
let close: () => Promise<void>;
beforeAll(async () => { ({ engine, close } = await openVolunteerRetentionBackend()); }, 120_000);
afterAll(async () => { await close?.(); });
beforeEach(async () => {
  await engine.executeRaw('DELETE FROM context_volunteer_events');
  // 200 days, 91 days (both past the legacy 90-day window), and 1 day.
  await seedVolunteerEvents(engine, { 'e1-ancient': 200 * 24, 'e1-past-legacy': 91 * 24, 'e1-fresh': 24 });
});
const ALL = ['e1-ancient', 'e1-fresh', 'e1-past-legacy'];
const approval = { record: 'synthetic-e1-only', approvedBy: 'isolated-fixture', approvedAt: '2026-10-28T00:00:00Z' };

test('volunteer-telemetry is a policy class, held by default, and no other class approval implies it', () => {
  expect(RETENTION_CLASSES).toContain('volunteer-telemetry');
  expect(currentRetentionDecision('volunteer-telemetry')).toMatchObject({ status: 'retention-held', reason: 'operator hold' });
  const own = parseRetentionPolicy({ version: 1, state: 'approved-window', approval,
    classes: { 'volunteer-telemetry': { hours: 2160, backupRecoveryDependency: 'synthetic' } } });
  expect(retentionDecision(own, 'volunteer-telemetry')).toMatchObject({ status: 'approved-window', hours: 2160 });
  const others = parseRetentionPolicy({ version: 1, state: 'approved-window', approval, classes: {
    'audit-history': { hours: 96, backupRecoveryDependency: 'synthetic' }, pages: { hours: 96, backupRecoveryDependency: 'synthetic' } } });
  expect(retentionDecision(others, 'volunteer-telemetry')).toMatchObject({ status: 'retention-held', reason: 'class has no approved window' });
});

test('hold: shared maintenance, dry-run and the cycle purge phase delete nothing and report the class held', async () => {
  const sweep = await runRetentionPurge(engine);
  expect(sweep).toMatchObject({ status: 'retention-held', purged_volunteer_events_count: 0 });
  expect(sweep.held_classes).toContain('volunteer-telemetry');
  const dry = await runRetentionPurge(engine, true);
  expect(dry).toMatchObject({ dry_run: true, purged_volunteer_events_count: 0 });
  expect(dry.held_classes).toContain('volunteer-telemetry');
  const report = await runCycle(engine, { brainDir: null, phases: ['purge'] });
  expect(report.phases[0]).toMatchObject({ phase: 'purge', status: 'skipped',
    details: { status: 'retention-held', purged_volunteer_events_count: 0 } });
  expect(await volunteerSlugs(engine)).toEqual(ALL);
});

test('shared maintenance invokes the governed volunteer purge exactly once with the admitted window (CI seam, no policy file)', async () => {
  // Admit only this class (the real loader cannot be pointed at a fixture in CI)
  // and stub the purge, so a removed or commented-out call fails here.
  const realAdmission = policyModule.withAutomaticRetention;
  const admitted: string[] = [];
  const admission = spyOn(policyModule, 'withAutomaticRetention').mockImplementation((async (
    dataClass: policyModule.RetentionClass, action: (hours: number) => Promise<unknown>) => {
    admitted.push(dataClass);
    return dataClass === 'volunteer-telemetry' ? action(96) : realAdmission(dataClass, action);
  }) as typeof policyModule.withAutomaticRetention);
  const purge = spyOn(eventsModule, 'purgeVolunteerEventsOlderThanHours').mockImplementation(async () => 7);
  try {
    expect(await runRetentionPurge(engine, true)).toMatchObject({ purged_volunteer_events_count: 0 });
    expect(purge).toHaveBeenCalledTimes(0);
    const result = await runRetentionPurge(engine);
    expect(purge).toHaveBeenCalledTimes(1);
    expect(purge).toHaveBeenCalledWith(engine, 96);
    expect(admitted.filter(c => c === 'volunteer-telemetry')).toHaveLength(1);
    expect(admitted[admitted.length - 1]).toBe('volunteer-telemetry');
    expect(result).toMatchObject({ purged_volunteer_events_count: 7 });
    const report = await runCycle(engine, { brainDir: null, phases: ['purge'] });
    expect(purge).toHaveBeenCalledTimes(2);
    expect(report.phases[0]).toMatchObject({ status: 'warn', details: { purged_volunteer_events_count: 7 } });
  } finally { admission.mockRestore(); purge.mockRestore(); }
  expect(await volunteerSlugs(engine)).toEqual(ALL);
});

test('hold: every direct expiry entry point refuses before SQL, including zero TTL and a held admission', async () => {
  await expect(purgeStaleVolunteerEvents(engine)).rejects.toMatchObject({ code: 'retention_held' });
  await expect(purgeVolunteerEventsOlderThanHours(engine, 1)).rejects.toMatchObject({ code: 'retention_held' });
  for (const bad of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
    await expect(purgeVolunteerEventsOlderThanHours(engine, bad)).rejects.toBeInstanceOf(RangeError);
  }
  await expect(purgeStaleVolunteerEvents(engine, 0)).rejects.toBeInstanceOf(RangeError);
  let ran = false;
  const admitted = await withAutomaticRetention('volunteer-telemetry', async hours => { ran = true; return purgeVolunteerEventsOlderThanHours(engine, hours); });
  expect(ran).toBe(false);
  expect(admitted).toMatchObject({ status: 'retention-held' });
  expect(await volunteerSlugs(engine)).toEqual(ALL);
});

test('doctor volunteer_retention warns when held rows outlive the legacy 90-day window, and is read-only', async () => {
  const check = await checkVolunteerRetention(engine);
  expect(check).toMatchObject({ name: 'volunteer_retention', status: 'warn', details: {
    retention_class: 'volunteer-telemetry', retention_status: 'retention-held', window_hours: null,
    legacy_window_days: 90, rows: 3, rows_older_than_legacy_window: 2, rows_older_than_window: null } });
  expect(Number(check.details?.oldest_age_days)).toBeGreaterThanOrEqual(199);
  expect(check.message).toContain('2 row(s) are older than the legacy 90-day window');
  expect(check.details?.owner_approved_window_hours).toBe(2160);
  expect(check.message).toContain('owner-approved window 2160h (the legacy 90 days) is not yet in the operator policy /etc/gbrain/retention-policy.json');
  expect(await volunteerSlugs(engine)).toEqual(ALL);
});

test('doctor volunteer_retention is ok when held rows are younger than 90 days or the table is empty', async () => {
  await engine.executeRaw("DELETE FROM context_volunteer_events WHERE slug <> 'e1-fresh'");
  const young = await checkVolunteerRetention(engine);
  expect(young).toMatchObject({ status: 'ok', details: { rows: 1, rows_older_than_legacy_window: 0 } });
  expect(young.message).toContain('none older than the legacy 90-day window');
  expect(young.message).toContain('owner-approved window 2160h');
  await engine.executeRaw('DELETE FROM context_volunteer_events');
  expect(await checkVolunteerRetention(engine)).toMatchObject({ status: 'ok', details: { rows: 0, oldest: null } });
  const absent = { executeRaw: async () => { throw new Error('relation "context_volunteer_events" does not exist'); } } as unknown as BrainEngine;
  expect(await checkVolunteerRetention(absent)).toMatchObject({ status: 'ok' });
  const flaky = { executeRaw: async () => { throw new Error('private connection detail'); } } as unknown as BrainEngine;
  const failed = await checkVolunteerRetention(flaky);
  expect(failed.status).toBe('ok');
  expect(failed.message).not.toContain('private connection detail');
});

test('doctor volunteer_retention reports a malformed or untrusted operator policy as warn, not a query failure', async () => {
  await engine.executeRaw("DELETE FROM context_volunteer_events WHERE slug <> 'e1-fresh'");
  for (const problem of ['untrusted', 'malformed', 'unreadable'] as const) {
    const inspect = spyOn(policyModule, 'inspectRetentionPolicy').mockReturnValue({ policy: { version: 1, state: 'hold' }, problem });
    try {
      const check = await checkVolunteerRetention(engine);
      expect(check).toMatchObject({ status: 'warn', details: { policy_problem: problem, rows: 1 } });
      expect(check.message).toContain(`operator retention policy ${problem}`);
    } finally { inspect.mockRestore(); }
  }
  const missing = spyOn(policyModule, 'inspectRetentionPolicy').mockReturnValue({ policy: { version: 1, state: 'hold' }, problem: 'missing' });
  try { expect(await checkVolunteerRetention(engine)).toMatchObject({ status: 'ok', details: { policy_problem: null } }); }
  finally { missing.mockRestore(); }
  const thrown = spyOn(policyModule, 'inspectRetentionPolicy').mockImplementation(() => { throw new Error('private'); });
  try {
    const check = await checkVolunteerRetention(engine);
    expect(check).toMatchObject({ status: 'warn', details: { policy_problem: 'unevaluable', retention_status: 'retention-held' } });
    expect(check.message).not.toContain('private');
  } finally { thrown.mockRestore(); }
});

test('doctor volunteer_retention runs through the ordinary read-only runtime facade', async () => {
  // Wrap a disposable delegating view, never the shared engine: the facade's
  // target registry is module-private with no unregister (by design), so the
  // only registered object is this view, unreachable after the test.
  const view = { kind: engine.kind, executeRaw: engine.executeRaw.bind(engine),
    transaction: engine.transaction.bind(engine) } as unknown as BrainEngine;
  const check = await checkVolunteerRetention(deploymentRuntime(view));
  expect(check).toMatchObject({ status: 'warn', details: { rows: 3, rows_older_than_legacy_window: 2 } });
  expect(isDeploymentRuntime(engine)).toBe(false);
  expect(requiresDeploymentWriter(engine)).toBe(false);
});

test('E2: the owner-approved window (2160 h = legacy 90 d) is documentation only; the qualification fixture carries exactly it', () => {
  expect(VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS).toBe(2160);
  expect(VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS).toBe(VOLUNTEER_EVENTS_TTL_DAYS * 24);
  // Naming the window confers no authority: the engine default is still hold.
  expect(currentRetentionDecision('volunteer-telemetry')).toMatchObject({ status: 'retention-held', reason: 'operator hold' });
  const fixture = parseRetentionPolicy(JSON.parse(readFileSync(new URL('./fixtures/volunteer-retention-approved.json', import.meta.url), 'utf8')));
  expect(fixture.state).toBe('approved-window');
  if (fixture.state !== 'approved-window') return;
  expect(Object.keys(fixture.classes)).toEqual(['volunteer-telemetry']);
  expect(retentionDecision(fixture, 'volunteer-telemetry')).toMatchObject({ status: 'approved-window', hours: VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS });
  expect(fixture.approval.record).toBe('synthetic-qualification-only-no-production-authorization');
});

test('E2: inserts land through the ordinary read-only runtime facade on this backend; raw facade writes stay denied', async () => {
  // Disposable delegating view (see the doctor facade test above): never
  // register the shared engine with the facade.
  const view = { kind: engine.kind, executeRaw: engine.executeRaw.bind(engine),
    transaction: engine.transaction.bind(engine) } as unknown as BrainEngine;
  const facade = deploymentRuntime(view);
  await expect(facade.executeRaw("DELETE FROM context_volunteer_events WHERE slug='e1-fresh'"))
    .rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await insertVolunteerEvents(facade, [{ source_id: 'default', slug: 'e2-facade', confidence: 0.7,
    match_arm: 'entity', rationale: 'synthetic e2 facade', channel: 'op' }]);
  expect(await volunteerSlugs(engine)).toEqual([...ALL, 'e2-facade'].sort());
  // A facade transaction handle is refused; a plain engine's own transaction is used as is.
  await expect(facade.transaction(tx => insertVolunteerEvents(tx, [{ source_id: 'default', slug: 'e2-facade-tx',
    confidence: 0.7, match_arm: 'entity', rationale: 'synthetic', channel: 'op' }]))).rejects.toMatchObject({ code: 'writer_coordinator_required' });
  await engine.transaction(tx => insertVolunteerEvents(tx, [{ source_id: 'default', slug: 'e2-plain-tx',
    confidence: 0.7, match_arm: 'entity', rationale: 'synthetic', channel: 'op' }]));
  expect(await volunteerSlugs(engine)).toEqual([...ALL, 'e2-facade', 'e2-plain-tx'].sort());
  expect(isDeploymentRuntime(engine)).toBe(false);
  expect(requiresDeploymentWriter(engine)).toBe(false);
});

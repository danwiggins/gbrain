/**
 * E1: context_volunteer_events is the governed 'volunteer-telemetry' retention
 * class. Under the default operator hold nothing is deleted by any path, and
 * the volunteer_retention doctor check makes the growth visible.
 * Approved-window deletion is qualified separately (qualification/volunteer).
 */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import type { BrainEngine } from '../src/core/engine.ts';
import { runCycle } from '../src/core/cycle.ts';
import { runRetentionPurge } from '../src/core/retention-maintenance.ts';
import { RETENTION_CLASSES, currentRetentionDecision, parseRetentionPolicy, retentionDecision,
  withAutomaticRetention } from '../src/core/retention-policy.ts';
import { purgeStaleVolunteerEvents, purgeVolunteerEventsOlderThanHours } from '../src/core/context/volunteer-events.ts';
import { checkVolunteerRetention } from '../src/commands/doctor.ts';
import { deploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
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

test('hold: every direct expiry entry point refuses before SQL, including zero TTL and a held admission', async () => {
  await expect(purgeStaleVolunteerEvents(engine)).rejects.toMatchObject({ code: 'retention_held' });
  await expect(purgeStaleVolunteerEvents(engine, 0)).rejects.toMatchObject({ code: 'retention_held' });
  await expect(purgeVolunteerEventsOlderThanHours(engine, 1)).rejects.toMatchObject({ code: 'retention_held' });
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
  expect(await volunteerSlugs(engine)).toEqual(ALL);
});

test('doctor volunteer_retention is ok when held rows are younger than 90 days or the table is empty', async () => {
  await engine.executeRaw("DELETE FROM context_volunteer_events WHERE slug <> 'e1-fresh'");
  const young = await checkVolunteerRetention(engine);
  expect(young).toMatchObject({ status: 'ok', details: { rows: 1, rows_older_than_legacy_window: 0 } });
  expect(young.message).toContain('none older than the legacy 90-day window');
  await engine.executeRaw('DELETE FROM context_volunteer_events');
  expect(await checkVolunteerRetention(engine)).toMatchObject({ status: 'ok', details: { rows: 0, oldest: null } });
  const absent = { executeRaw: async () => { throw new Error('relation "context_volunteer_events" does not exist'); } } as unknown as BrainEngine;
  expect(await checkVolunteerRetention(absent)).toMatchObject({ status: 'ok' });
  const flaky = { executeRaw: async () => { throw new Error('private connection detail'); } } as unknown as BrainEngine;
  const failed = await checkVolunteerRetention(flaky);
  expect(failed.status).toBe('ok');
  expect(failed.message).not.toContain('private connection detail');
});

// Last: wrapping registers the raw engine as a deployment target.
test('doctor volunteer_retention runs through the ordinary read-only runtime facade', async () => {
  const check = await checkVolunteerRetention(deploymentRuntime(engine));
  expect(check).toMatchObject({ status: 'warn', details: { rows: 3, rows_older_than_legacy_window: 2 } });
});

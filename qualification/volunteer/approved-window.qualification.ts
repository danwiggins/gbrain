/**
 * E1 approved-window lane: with a mounted operator policy that approves only
 * 'volunteer-telemetry' at the owner-approved window (E2: 2160 h, the legacy
 * 90 days; VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS), the shared maintenance boundary and the cycle
 * purge phase delete strictly older rows; every other class stays held; manual
 * and shorter-window calls stay denied; failures surface instead of a zero.
 */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import type { BrainEngine } from '../../src/core/engine.ts';
import { runCycle } from '../../src/core/cycle.ts';
import { runRetentionPurge, type RetentionFailureProgress } from '../../src/core/retention-maintenance.ts';
import { currentRetentionDecision, loadRetentionPolicy, withAutomaticRetention } from '../../src/core/retention-policy.ts';
import { VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS, purgeStaleVolunteerEvents, purgeVolunteerEventsOlderThanHours } from '../../src/core/context/volunteer-events.ts';
import { checkVolunteerRetention } from '../../src/commands/doctor.ts';
import { openVolunteerRetentionBackend, seedVolunteerEvents, volunteerSlugs } from '../../test/helpers/volunteer-retention-backend.ts';

let engine: BrainEngine;
let close: () => Promise<void>;
beforeAll(async () => {
  const policy = loadRetentionPolicy();
  expect(policy).toMatchObject({ state: 'approved-window', approval: { record: 'synthetic-qualification-only-no-production-authorization' } });
  ({ engine, close } = await openVolunteerRetentionBackend());
}, 120_000);
afterAll(async () => { await close?.(); });
beforeEach(async () => { await engine.executeRaw('DELETE FROM context_volunteer_events'); });

test('only the volunteer class is approved; others stay held', () => {
  expect(VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS).toBe(2160);
  expect(currentRetentionDecision('volunteer-telemetry')).toMatchObject({ status: 'approved-window', hours: 2160 });
  for (const other of ['pages', 'sources', 'checkpoints', 'receipt-history', 'audit-history'] as const) {
    expect(currentRetentionDecision(other).status).toBe('retention-held');
  }
});

test('strict 2160 h boundary through the admitted path; manual and shorter windows denied', async () => {
  await seedVolunteerEvents(engine, { 'e1-fresh': 1, 'e1-old': 200 * 24 });
  await expect(purgeStaleVolunteerEvents(engine, 0)).rejects.toBeInstanceOf(RangeError);
  await expect(purgeStaleVolunteerEvents(engine, 1)).rejects.toMatchObject({ code: 'retention_held' });
  await expect(purgeVolunteerEventsOlderThanHours(engine, 2160)).rejects.toMatchObject({ code: 'retention_held' });
  await expect(withAutomaticRetention('volunteer-telemetry', () => purgeStaleVolunteerEvents(engine, 89)))
    .rejects.toMatchObject({ code: 'retention_held' });
  await expect(withAutomaticRetention('volunteer-telemetry', () => purgeVolunteerEventsOlderThanHours(engine, 1)))
    .rejects.toMatchObject({ code: 'retention_held' });
  await engine.transaction(async tx => {
    // One transaction pins now(), so exactly-2160h is deterministic.
    await seedVolunteerEvents(tx, { 'e1-boundary': 2160, 'e1-past': 2161 });
    const purged = await withAutomaticRetention('volunteer-telemetry', hours => purgeVolunteerEventsOlderThanHours(tx, hours));
    expect(purged).toBe(2);
  });
  expect(await volunteerSlugs(engine)).toEqual(['e1-boundary', 'e1-fresh']);
  // The legacy days entry point at its 90-day default is the same window, with an
  // explicit boundary: 2160 h + 1 s is past it, 2159 h is inside.
  await engine.executeRaw('DELETE FROM context_volunteer_events');
  await seedVolunteerEvents(engine, { 'e1-just-past': 2160 + 1 / 3600, 'e1-just-inside': 2159 });
  expect(await withAutomaticRetention('volunteer-telemetry', () => purgeStaleVolunteerEvents(engine))).toBe(1);
  expect(await volunteerSlugs(engine)).toEqual(['e1-just-inside']);
});

test('dry-run is inert; shared maintenance and the cycle purge phase delete and report', async () => {
  await seedVolunteerEvents(engine, { 'e1-a': 2161, 'e1-b': 200 * 24, 'e1-fresh': 1 });
  const before = await checkVolunteerRetention(engine);
  expect(before).toMatchObject({ status: 'ok', details: { retention_status: 'approved-window', window_hours: 2160, rows: 3,
    rows_older_than_window: 2, rows_older_than_legacy_window: 2 } });
  expect(before.message).not.toContain('not yet in the operator policy');
  expect(before.message).toContain('2 row(s) past the window await the next purge phase');
  expect(await runRetentionPurge(engine, true)).toMatchObject({ dry_run: true, purged_volunteer_events_count: 0 });
  expect(await volunteerSlugs(engine)).toEqual(['e1-a', 'e1-b', 'e1-fresh']);
  const sweep = await runRetentionPurge(engine);
  expect(sweep).toMatchObject({ status: 'retention-held', purged_volunteer_events_count: 2 });
  expect(sweep.held_classes).not.toContain('volunteer-telemetry');
  expect(sweep.held_classes).toContain('pages');
  expect(await volunteerSlugs(engine)).toEqual(['e1-fresh']);
  await seedVolunteerEvents(engine, { 'e1-c': 2200 });
  const report = await runCycle(engine, { brainDir: null, phases: ['purge'] });
  expect(report.phases[0]).toMatchObject({ phase: 'purge', status: 'warn',
    details: { status: 'retention-held', purged_volunteer_events_count: 1 } });
  expect(await volunteerSlugs(engine)).toEqual(['e1-fresh']);
});

test('a database failure in the volunteer class fails the phase with its progress, never a healthy zero', async () => {
  await seedVolunteerEvents(engine, { 'e1-old': 200 * 24 });
  // Table present, statement fails (undefined column): a real fault, not "pre-v117".
  await engine.executeRaw('ALTER TABLE context_volunteer_events RENAME COLUMN volunteered_at TO e1_volunteered_at_unavailable');
  try {
    let caught: unknown;
    try { await runRetentionPurge(engine); } catch (error) { caught = error; }
    expect((caught as { retention_progress?: RetentionFailureProgress }).retention_progress)
      .toMatchObject({ failed_class: 'volunteer-telemetry' });
    const report = await runCycle(engine, { brainDir: null, phases: ['purge'] });
    expect(report.phases[0]).toMatchObject({ phase: 'purge', status: 'fail',
      details: { retention_progress: { failed_class: 'volunteer-telemetry' } } });
  } finally {
    await engine.executeRaw('ALTER TABLE context_volunteer_events RENAME COLUMN e1_volunteered_at_unavailable TO volunteered_at');
  }
});

test('approved window on a brain without the table (pre-v117) expires nothing and does not fail the cycle', async () => {
  await engine.executeRaw('ALTER TABLE context_volunteer_events RENAME TO e1_volunteer_events_unavailable');
  try {
    expect(await withAutomaticRetention('volunteer-telemetry', hours => purgeVolunteerEventsOlderThanHours(engine, hours))).toBe(0);
    expect(await runRetentionPurge(engine)).toMatchObject({ status: 'retention-held', purged_volunteer_events_count: 0 });
    const report = await runCycle(engine, { brainDir: null, phases: ['purge'] });
    expect(report.phases[0]).toMatchObject({ phase: 'purge', status: 'skipped', details: { purged_volunteer_events_count: 0 } });
  } finally {
    await engine.executeRaw('ALTER TABLE e1_volunteer_events_unavailable RENAME TO context_volunteer_events');
  }
});

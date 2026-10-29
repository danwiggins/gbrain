/**
 * The hook lane's delivery logging — the SHIPPED wiring behind serve's
 * onTurnContextDelivered callback (logTurnContextDeliveryFireAndForget) plus
 * the isVolunteerChannel runtime guard. Hermetic: stub engine captures the
 * multi-row INSERT; the fire-and-forget sink is drained per test.
 */
import { describe, test, expect, beforeEach, afterAll, beforeAll, spyOn } from 'bun:test';
import {
  isVolunteerChannel,
  insertVolunteerEvents,
  logVolunteerEventsFireAndForget,
  logTurnContextDeliveryFireAndForget,
  awaitPendingVolunteerEventWrites,
  _resetPendingVolunteerEventWritesForTests,
  _peekPendingVolunteerEventWritesForTests,
  type VolunteerEventRow,
} from '../src/core/context/volunteer-events.ts';
import { createEngine } from '../src/core/engine-factory.ts';
import { isDeploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { maintenanceFailureReason } from '../src/core/maintenance-diagnostics.ts';
import { OperationError } from '../src/core/ops/contract.ts';
import { checkVolunteerChannels } from '../src/commands/doctor.ts';
import { logDeliveredReflexPointers, type ReflexPointer } from '../src/core/context/retrieval-reflex.ts';
import type { VolunteeredPage } from '../src/core/context/volunteer.ts';
import type { BrainEngine } from '../src/core/engine.ts';

interface CapturedInsert { sql: string; params: unknown[] }

function stubEngine(captured: CapturedInsert[], fail = false): BrainEngine {
  return {
    executeRaw: async (sql: string, params: unknown[]) => {
      if (fail) throw new Error('insert exploded');
      captured.push({ sql, params });
      return [];
    },
  } as unknown as BrainEngine;
}

const PAGE: VolunteeredPage = {
  slug: 'companies/acme', source_id: 'default', display: 'Acme', confidence: 0.85,
  arm: 'title', rationale: 'exact title match "Acme"', synopsis: 'a company',
};
const POINTER: ReflexPointer = {
  display: 'Alice', slug: 'people/alice', source_id: 'default', synopsis: 'x', arm: 'alias', confidence: 0.9,
};

beforeEach(() => {
  _resetPendingVolunteerEventWritesForTests();
});

describe('isVolunteerChannel', () => {
  test('accepts exactly the six known channels; rejects everything else', () => {
    for (const ok of ['op', 'reflex', 'watch', 'claude-code', 'codex', 'opencode']) {
      expect(isVolunteerChannel(ok)).toBe(true);
    }
    for (const bad of ['vim', '', null, undefined, 42, {}, 'CLAUDE-CODE', 'hook']) {
      expect(isVolunteerChannel(bad)).toBe(false);
    }
  });
});

describe('logTurnContextDeliveryFireAndForget — the shipped serve wiring', () => {
  test('volunteered pages land under the request channel with the clamped sessionId', async () => {
    const captured: CapturedInsert[] = [];
    const engine = stubEngine(captured);
    logTurnContextDeliveryFireAndForget(
      engine,
      { volunteered: [PAGE], pointers: [] },
      { channel: 'codex', sessionId: 's'.repeat(400) },
    );
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured).toHaveLength(1);
    const { params } = captured[0];
    expect(params).toContain('codex');
    expect(params).toContain('companies/acme');
    // Trust-boundary clamp: 400-char sessionId stored at 256.
    const session = (params as string[]).find((p) => typeof p === 'string' && p.startsWith('sss'));
    expect(session!.length).toBe(256);
  });

  test('absent/unknown channel falls back to claude-code (the only registered harness today)', async () => {
    const captured: CapturedInsert[] = [];
    logTurnContextDeliveryFireAndForget(stubEngine(captured), { volunteered: [PAGE] }, {});
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured[0].params).toContain('claude-code');

    captured.length = 0;
    _resetPendingVolunteerEventWritesForTests();
    logTurnContextDeliveryFireAndForget(stubEngine(captured), { volunteered: [PAGE] }, { channel: 'not-a-channel' });
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured[0].params).toContain('claude-code');
  });

  test('pointers log through the reflex-pointer path under the SAME channel', async () => {
    const captured: CapturedInsert[] = [];
    logTurnContextDeliveryFireAndForget(stubEngine(captured), { volunteered: [], pointers: [POINTER] }, { channel: 'claude-code' });
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured).toHaveLength(1);
    expect(captured[0].params).toContain('claude-code');
    expect(captured[0].params).toContain('people/alice');
  });

  test('empty delivery logs nothing; a failing insert never throws into the caller', async () => {
    const captured: CapturedInsert[] = [];
    logTurnContextDeliveryFireAndForget(stubEngine(captured), { volunteered: [], pointers: [] }, { channel: 'claude-code' });
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured).toHaveLength(0);

    // Fire-and-forget: the insert failure never reaches the caller (E2: it
    // warns with a sanitized label instead of vanishing; pinned below).
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    try {
      expect(() =>
        logTurnContextDeliveryFireAndForget(stubEngine([], true), { volunteered: [PAGE] }, { channel: 'op' }),
      ).not.toThrow();
      await awaitPendingVolunteerEventWrites(2000);
      expect(warning).toHaveBeenCalledTimes(1);
      expect(warning.mock.calls[0][0]).toContain('[volunteer-events] recording_failed: reason=unexpected_error rows=1');
    } finally { warning.mockRestore(); }
  });
});

describe('logDeliveredReflexPointers — ambient reflex channel', () => {
  test('registers its write before returning so an immediate CLI drain cannot miss it', async () => {
    const engine = {
      executeRaw: async () => {
        await Promise.resolve();
        return [];
      },
    } as unknown as BrainEngine;

    logDeliveredReflexPointers(engine, [POINTER]);

    expect(_peekPendingVolunteerEventWritesForTests()).toBe(1);
    expect(await awaitPendingVolunteerEventWrites(2_000)).toEqual({ unfinished: 0 });
  });

  test('logs under the reflex channel with the shared rationale template', async () => {
    const captured: CapturedInsert[] = [];
    logDeliveredReflexPointers(stubEngine(captured), [POINTER]);
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured).toHaveLength(1);
    expect(captured[0].params).toContain('reflex');
    expect(captured[0].params).toContain('alias match "Alice"'); // reflexPointerRationale parity
  });
});

describe('channel guards', () => {
  test('isHarnessChannel accepts only harness channels — internal channels are refused from the wire', async () => {
    const { isHarnessChannel } = await import('../src/core/context/volunteer-events.ts');
    expect(isHarnessChannel('claude-code')).toBe(true);
    expect(isHarnessChannel('codex')).toBe(true);
    // opencode widening (v0.45.x): without this membership a hook delivery
    // attributed `--harness opencode` silently rebadges as claude-code.
    expect(isHarnessChannel('opencode')).toBe(true);
    for (const internal of ['op', 'reflex', 'watch']) expect(isHarnessChannel(internal)).toBe(false);
  });

  test('wire delivery claiming an INTERNAL channel falls back to the harness default (stat-pollution guard)', async () => {
    const captured: CapturedInsert[] = [];
    logTurnContextDeliveryFireAndForget(stubEngine(captured), { volunteered: [PAGE] }, { channel: 'reflex' });
    await awaitPendingVolunteerEventWrites(2000);
    expect(captured[0].params).toContain('claude-code');
    expect(captured[0].params).not.toContain('reflex');
  });
});

// ── E2: inserts through the ordinary deployment facade ───────────────────
// createEngine returns the deployment facade on every path; the facade denies
// every write (writer_coordinator_required). Before E2 the fixed telemetry
// INSERT went through that facade, was denied, and the sink swallowed it, so
// volunteer_channels and --stats always showed nothing.
describe('E2: volunteer events through the ordinary createEngine facade', () => {
  let facade: Awaited<ReturnType<typeof createEngine>>;
  const ROW: VolunteerEventRow = { source_id: 'default', slug: 'e2/synthetic-delivery', confidence: 0.8,
    match_arm: 'entity', rationale: 'synthetic e2 rationale', channel: 'op' };
  beforeAll(async () => {
    facade = await createEngine({ engine: 'pglite' });
    await facade.connect({ engine: 'pglite' }); await facade.initSchema();
  }, 120_000);
  afterAll(async () => { await disposePersistenceConsumer(facade); await facade.disconnect(); });

  test('direct insert, the drained sink and the serve wiring all land; raw writes stay denied', async () => {
    expect(isDeploymentRuntime(facade)).toBe(true);
    await expect(facade.executeRaw(
      "INSERT INTO context_volunteer_events (source_id, slug, confidence, match_arm, rationale, channel) VALUES ('default','e2/raw',0.5,'entity','r','op')",
    )).rejects.toMatchObject({ code: 'writer_coordinator_required' });
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    try {
      await insertVolunteerEvents(facade, [ROW, { ...ROW, slug: 'e2/second', channel: 'watch' }]);
      logVolunteerEventsFireAndForget(facade, [{ ...ROW, slug: 'e2/drained', channel: 'reflex' }]);
      logTurnContextDeliveryFireAndForget(facade, { volunteered: [{ ...PAGE, slug: 'e2/hook' }] }, { channel: 'codex', sessionId: 's-e2' });
      expect(await awaitPendingVolunteerEventWrites(5_000)).toEqual({ unfinished: 0 });
      expect(warning).not.toHaveBeenCalled();
    } finally { warning.mockRestore(); }
    const stored = await facade.executeRaw<{ slug: string; channel: string; session_id: string | null }>(
      'SELECT slug, channel, session_id FROM context_volunteer_events ORDER BY id');
    expect(stored).toEqual([
      { slug: 'e2/synthetic-delivery', channel: 'op', session_id: null },
      { slug: 'e2/second', channel: 'watch', session_id: null },
      { slug: 'e2/drained', channel: 'reflex', session_id: null },
      { slug: 'e2/hook', channel: 'codex', session_id: 's-e2' },
    ]);
    // The doctor channel view now sees the traffic through the same facade.
    const channels = await checkVolunteerChannels(facade);
    expect(Object.keys((channels.details as { channels: Record<string, unknown> }).channels).sort())
      .toEqual(['codex', 'op', 'reflex', 'watch']);
    await expect(facade.executeRaw("UPDATE context_volunteer_events SET slug='overwritten'"))
      .rejects.toMatchObject({ code: 'writer_coordinator_required' });
    await expect(facade.executeRaw('DELETE FROM context_volunteer_events'))
      .rejects.toMatchObject({ code: 'writer_coordinator_required' });
  });

  test('a denied insert warns with a fixed label and throttles, never a silent swallow or a private leak', async () => {
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    let now = 1_000;
    const clock = spyOn(Date, 'now').mockImplementation(() => now);
    const denied = { executeRaw: async () => {
      throw new OperationError('writer_coordinator_required', 'synthetic-secret-db-error-body /private/path');
    } } as unknown as BrainEngine;
    try {
      logVolunteerEventsFireAndForget(denied, [ROW, { ...ROW, slug: 'e2/other' }]);
      expect(await awaitPendingVolunteerEventWrites(2_000)).toEqual({ unfinished: 0 });
      expect(warning).toHaveBeenCalledTimes(1);
      expect(warning).toHaveBeenCalledWith('[volunteer-events] recording_failed: reason=writer_coordinator_required rows=2 suppressed_batches=0; delivery telemetry was not persisted');
      logVolunteerEventsFireAndForget(denied, [ROW]);
      await awaitPendingVolunteerEventWrites(2_000);
      expect(warning).toHaveBeenCalledTimes(1); // inside the 60 s window: counted, not logged
      now += 60_000;
      logVolunteerEventsFireAndForget(denied, [ROW]);
      await awaitPendingVolunteerEventWrites(2_000);
      expect(warning).toHaveBeenCalledTimes(2);
      expect(warning.mock.calls[1][0]).toContain('suppressed_batches=1');
      now += 60_000; // the count restarts after each logged warning
      logVolunteerEventsFireAndForget(denied, [ROW]);
      await awaitPendingVolunteerEventWrites(2_000);
      expect(warning).toHaveBeenCalledTimes(3);
      expect(warning.mock.calls[2][0]).toContain('suppressed_batches=0');
      const logged = JSON.stringify(warning.mock.calls);
      for (const secret of ['synthetic-secret-db-error-body', '/private/path', ROW.slug, ROW.rationale, 'e2/other']) {
        expect(logged).not.toContain(secret);
      }
    } finally { warning.mockRestore(); clock.mockRestore(); }
  });

  test('maintenance diagnostics admit only fixed reason labels', () => {
    expect(maintenanceFailureReason(new OperationError('writer_coordinator_required', 'x'))).toBe('writer_coordinator_required');
    expect(maintenanceFailureReason({ code: '25006', message: 'private' })).toBe('read_only_transaction');
    expect(maintenanceFailureReason({ code: '42P01', message: 'private table' })).toBe('missing_relation');
    expect(maintenanceFailureReason({ code: 'synthetic-secret', message: 'private body' })).toBe('unexpected_error');
    expect(maintenanceFailureReason(new Error('no code'))).toBe('unexpected_error');
    expect(maintenanceFailureReason(undefined)).toBe('unexpected_error');
  });
});

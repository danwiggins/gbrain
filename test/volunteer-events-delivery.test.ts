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
  VOLUNTEER_EVENT_CAPS,
  type VolunteerEventRow,
} from '../src/core/context/volunteer-events.ts';
import { drainBackgroundWorkBeforeDisconnect } from '../src/core/background-work.ts';
import { persistenceConsumerStatus } from '../src/core/persistence/service.ts';
import { bumpLastRetrievedAt, awaitPendingLastRetrievedWrites, _resetTrackRetrievalCacheForTests } from '../src/core/last-retrieved.ts';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { createEngine } from '../src/core/engine-factory.ts';
import { isDeploymentRuntime } from '../src/core/persistence/deployment-runtime.ts';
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
  // No persistence-consumer disposal: the insert path never starts one (pinned below).
  afterAll(async () => { await facade?.disconnect(); });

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
    // Recording never starts a persistence consumer on the engine behind the facade.
    expect(persistenceConsumerStatus(facade).state).toBe('not_running');
  });

  test('a facade transaction handle is refused (no raw transaction escapes); the facade itself still records', async () => {
    await expect(facade.transaction(tx => insertVolunteerEvents(tx, [{ ...ROW, slug: 'e2/tx' }])))
      .rejects.toMatchObject({ code: 'writer_coordinator_required' });
    const rows = await facade.executeRaw<{ n: number }>("SELECT count(*)::int AS n FROM context_volunteer_events WHERE slug='e2/tx'");
    expect(rows[0].n).toBe(0);
  });

  test('a denied insert warns with a fixed label and throttles, never a silent swallow or a private leak', async () => {
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    let now = 1_000;
    const clock = spyOn(performance, 'now').mockImplementation(() => now);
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
      // Wall-clock steps in either direction change nothing (monotonic throttle).
      let wall = Date.now();
      const wallClock = spyOn(Date, 'now').mockImplementation(() => wall);
      try {
        for (const step of [-3_600_000, 7_200_000, -86_400_000]) {
          wall += step;
          logVolunteerEventsFireAndForget(denied, [ROW]);
          await awaitPendingVolunteerEventWrites(2_000);
        }
      } finally { wallClock.mockRestore(); }
      expect(warning).toHaveBeenCalledTimes(1);
      now += 60_000;
      logVolunteerEventsFireAndForget(denied, [ROW]);
      await awaitPendingVolunteerEventWrites(2_000);
      expect(warning).toHaveBeenCalledTimes(2);
      expect(warning.mock.calls[1][0]).toContain('suppressed_batches=4');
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
    expect(maintenanceFailureReason({ code: '42501', message: 'private role' })).toBe('permission_denied');
    expect(maintenanceFailureReason({ code: '42P01', message: 'private table' })).toBe('missing_relation');
    expect(maintenanceFailureReason({ code: 'synthetic-secret', message: 'private body' })).toBe('unexpected_error');
    expect(maintenanceFailureReason(new Error('no code'))).toBe('unexpected_error');
    expect(maintenanceFailureReason(undefined)).toBe('unexpected_error');
  });
});

describe('E2 round 1: sink caps, latch, shutdown flush, disconnect', () => {
  const ROW: VolunteerEventRow = { source_id: 'src-a', slug: 'e2/cap', confidence: 0.8,
    match_arm: 'entity', rationale: 'synthetic', channel: 'op', session_id: 's-1' };
  const rows = (n: number, over: Partial<VolunteerEventRow> = {}) => Array.from({ length: n }, (_, i) => ({ ...ROW, slug: `e2/cap-${i}`, ...over }));

  test('per-session cap: rows past it are dropped with a recording_capped warning; the window reopens on the monotonic clock', async () => {
    const captured: CapturedInsert[] = [];
    const engine = stubEngine(captured);
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    let now = 5_000;
    const clock = spyOn(performance, 'now').mockImplementation(() => now);
    try {
      const cap = VOLUNTEER_EVENT_CAPS.perSessionRows;
      for (let i = 0; i < cap / 5; i++) logVolunteerEventsFireAndForget(engine, rows(5));
      logVolunteerEventsFireAndForget(engine, rows(5));
      logVolunteerEventsFireAndForget(engine, rows(3, { session_id: 's-2' })); // another session still records
      await awaitPendingVolunteerEventWrites(5_000);
      const stored = () => captured.reduce((n, c) => n + c.params.length / 8, 0);
      expect(stored()).toBe(cap + 3);
      expect(warning).toHaveBeenCalledTimes(1);
      expect(warning.mock.calls[0][0]).toContain('[volunteer-events] recording_capped: rows=5');
      expect(JSON.stringify(warning.mock.calls)).not.toContain('s-1');
      now += VOLUNTEER_EVENT_CAPS.windowMs;
      logVolunteerEventsFireAndForget(engine, rows(5));
      await awaitPendingVolunteerEventWrites(5_000);
      expect(stored()).toBe(cap + 8);
    } finally { warning.mockRestore(); clock.mockRestore(); }
  });

  test('per-source cap bounds a caller that rotates session ids; rows without a session count against the source', async () => {
    const captured: CapturedInsert[] = [];
    const engine = stubEngine(captured);
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    const clock = spyOn(performance, 'now').mockImplementation(() => 9_000);
    try {
      const cap = VOLUNTEER_EVENT_CAPS.perSourceRows;
      for (let i = 0; i < cap / 5; i++) logVolunteerEventsFireAndForget(engine, rows(5, { session_id: `rot-${i}` }));
      logVolunteerEventsFireAndForget(engine, rows(5, { session_id: 'rot-new' }));
      logVolunteerEventsFireAndForget(engine, rows(2, { session_id: null }));
      logVolunteerEventsFireAndForget(engine, rows(2, { source_id: 'src-b', session_id: null }));
      await awaitPendingVolunteerEventWrites(10_000);
      const bySource = (src: string) => captured.reduce((n, c) => n + c.params.filter((v, i) => i % 8 === 0 && v === src).length, 0);
      expect(bySource('src-a')).toBe(cap);
      expect(bySource('src-b')).toBe(2);
      expect(warning).toHaveBeenCalledTimes(1);
      expect(warning.mock.calls[0][0]).toContain('recording_capped: rows=5');
    } finally { warning.mockRestore(); clock.mockRestore(); }
  });

  test('a missing table (pre-v117) warns once, pauses recording for that engine only, and retries after the interval', async () => {
    let calls = 0; let migrated = false;
    const captured: CapturedInsert[] = [];
    const missing = { executeRaw: async (sql: string, params: unknown[]) => {
      calls++;
      if (!migrated) throw Object.assign(new Error('relation "context_volunteer_events" does not exist'), { code: '42P01' });
      captured.push({ sql, params }); return [];
    } } as unknown as BrainEngine;
    const other: CapturedInsert[] = [];
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    let now = 2_000;
    const clock = spyOn(performance, 'now').mockImplementation(() => now);
    try {
      logVolunteerEventsFireAndForget(missing, rows(2));
      await awaitPendingVolunteerEventWrites(2_000);
      expect(warning).toHaveBeenCalledWith('[volunteer-events] recording_failed: reason=missing_relation rows=2 suppressed_batches=0; delivery telemetry was not persisted');
      logVolunteerEventsFireAndForget(missing, rows(2));
      expect(_peekPendingVolunteerEventWritesForTests()).toBe(0);
      expect(calls).toBe(1);
      logVolunteerEventsFireAndForget(stubEngine(other), rows(1, { session_id: 'other' }));
      await awaitPendingVolunteerEventWrites(2_000);
      expect(other).toHaveLength(1);
      expect(warning).toHaveBeenCalledTimes(1);
      now += 59_999;
      logVolunteerEventsFireAndForget(missing, rows(1));
      expect(calls).toBe(1); // still paused
      migrated = true; now += 1;
      logVolunteerEventsFireAndForget(missing, rows(1));
      await awaitPendingVolunteerEventWrites(2_000);
      expect(calls).toBe(2);
      expect(captured).toHaveLength(1); // a serve started before v117 resumes after the migration
    } finally { warning.mockRestore(); clock.mockRestore(); }
  });

  test('session churn across two sources never resets a live budget; a full session table fails closed until windows expire', async () => {
    const captured: CapturedInsert[] = [];
    const engine = stubEngine(captured);
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    let now = 50_000;
    const clock = spyOn(performance, 'now').mockImplementation(() => now);
    const one = (source_id: string, session_id: string) => logVolunteerEventsFireAndForget(engine, [{ ...ROW, source_id, session_id }]);
    const stored = (src: string, session?: string) => captured.reduce((n, c) => {
      let k = 0; for (let i = 0; i < c.params.length; i += 8) if (c.params[i] === src && (!session || c.params[i + 6] === session)) k++;
      return n + k; }, 0);
    try {
      const { perSessionRows, perSourceRows, maxTrackedSessions, windowMs } = VOLUNTEER_EVENT_CAPS;
      for (let i = 0; i < perSessionRows; i++) one('A', 'hot');
      for (let i = 0; i < perSourceRows - perSessionRows; i++) one('A', `a-${i}`); // A full: 6,000 rows, 5,401 sessions
      for (let i = 0; i < perSourceRows; i++) one('B', `b-${i}`); // fills the session table past 10,000
      for (let i = 0; i < 50; i++) { one('A', 'hot'); one('A', `late-${i}`); }
      await awaitPendingVolunteerEventWrites(30_000);
      expect(stored('A')).toBe(perSourceRows);
      expect(stored('A', 'hot')).toBe(perSessionRows);
      expect(stored('B')).toBe(maxTrackedSessions - (perSourceRows - perSessionRows + 1)); // the rest failed closed
      expect(warning.mock.calls.some(c => String(c[0]).includes('recording_capped'))).toBe(true);
      // Expired windows are reclaimed: after the window, new sessions record again.
      now += windowMs;
      one('B', 'b-after'); one('A', 'hot');
      await awaitPendingVolunteerEventWrites(5_000);
      expect(stored('B', 'b-after')).toBe(1);
      expect(stored('A', 'hot')).toBe(perSessionRows + 1);
    } finally { warning.mockRestore(); clock.mockRestore(); }
  }, 60_000);

  test('a throw in the synchronous prelude is reported, never thrown into the caller', async () => {
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    const bad = { ...ROW } as VolunteerEventRow;
    Object.defineProperty(bad, 'source_id', { get() { throw new Error('synthetic-secret-getter'); } });
    try {
      expect(() => logVolunteerEventsFireAndForget(stubEngine([]), [bad])).not.toThrow();
      expect(warning).toHaveBeenCalledWith('[volunteer-events] recording_failed: reason=unexpected_error rows=1 suppressed_batches=0; delivery telemetry was not persisted');
      expect(JSON.stringify(warning.mock.calls)).not.toContain('synthetic-secret');
    } finally { warning.mockRestore(); }
  });

  test('the background-work drainer flushes suppressed failures and capped rows at shutdown', async () => {
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    let now = 1_000;
    const clock = spyOn(performance, 'now').mockImplementation(() => now);
    const failing = stubEngine([], true);
    try {
      logVolunteerEventsFireAndForget(failing, rows(1, { session_id: 'f-1' }));
      logVolunteerEventsFireAndForget(failing, rows(1, { session_id: 'f-2' }));
      logVolunteerEventsFireAndForget(failing, rows(1, { session_id: 'f-3' }));
      await awaitPendingVolunteerEventWrites(2_000);
      expect(warning).toHaveBeenCalledTimes(1);
      await drainBackgroundWorkBeforeDisconnect();
      expect(warning).toHaveBeenCalledTimes(2);
      expect(warning.mock.calls[1][0]).toContain('recording_failed: suppressed_batches=2 at shutdown');
      await drainBackgroundWorkBeforeDisconnect();
      expect(warning).toHaveBeenCalledTimes(2); // nothing left to flush
    } finally { warning.mockRestore(); clock.mockRestore(); }
  });

  test('disconnect settles a pending fire-and-forget insert before closing, without disposing any consumer', async () => {
    const own = await createEngine({ engine: 'pglite' });
    await own.connect({ engine: 'pglite' }); await own.initSchema();
    const warning = spyOn(console, 'error').mockImplementation(() => {});
    try {
      logVolunteerEventsFireAndForget(own, rows(3, { source_id: 'default', session_id: 'disc' }));
      expect(_peekPendingVolunteerEventWritesForTests()).toBe(1);
      await own.disconnect();
      expect(_peekPendingVolunteerEventWritesForTests()).toBe(0);
      expect(warning).not.toHaveBeenCalled();
    } finally { warning.mockRestore(); }
  });

  test('sibling retrieval telemetry warning withholds private database error text', async () => {
    _resetTrackRetrievalCacheForTests();
    const warn = spyOn(console, 'warn').mockImplementation(() => {});
    const failed = { getConfig: async () => 'true', executeRaw: async () => {
      throw Object.assign(new Error('synthetic-secret-db-error-body /private/path'), { code: '25006' });
    } } as unknown as BrainEngine;
    try {
      bumpLastRetrievedAt(failed, [123]);
      await awaitPendingLastRetrievedWrites();
      expect(warn).toHaveBeenCalledWith('[last-retrieved] write-back failed (best-effort): read_only_transaction');
      expect(JSON.stringify(warn.mock.calls)).not.toContain('synthetic-secret');
    } finally { warn.mockRestore(); _resetTrackRetrievalCacheForTests(); }
  });
});

describe('E2: persistenceEngine call-site scope (structural)', () => {
  test('persistenceEngine( is called only at the reviewed call sites', () => {
    // A new caller unwraps the deployment facade: review it, then add it here.
    const expected: Record<string, number> = {
      'src/commands/agent-register.ts': 1, 'src/commands/serve-http.ts': 11,
      'src/core/context/session-state.ts': 2, 'src/core/context/volunteer-events.ts': 2,
      'src/core/last-retrieved.ts': 1, 'src/core/ops/persistence.ts': 1,
      'src/core/persistence/administration.ts': 1, 'src/core/persistence/deployment-runtime.ts': 1,
      'src/core/persistence/conversation-facts-publication.ts': 1, // D5: reviewed native publication contract
      'src/core/persistence/identity.ts': 2, 'src/core/persistence/memory-mutations.ts': 2,
      'src/core/persistence/page-mutations.ts': 1, 'src/core/persistence/provider.ts': 1,
      'src/core/persistence/retrieval-maintenance.ts': 1, 'src/core/persistence/service.ts': 7,
      'src/core/persistence/source-lifecycle.ts': 1, 'src/core/persistence/sync-run.ts': 1,
      'src/mcp/http-transport.ts': 1,
    };
    const root = join(import.meta.dir, '..');
    const found: Record<string, number> = {};
    const walk = (dir: string) => {
      for (const name of readdirSync(join(root, dir))) {
        const rel = `${dir}/${name}`;
        if (statSync(join(root, rel)).isDirectory()) walk(rel);
        else if (/\.(ts|tsx|mjs|js)$/.test(name)) {
          const n = (readFileSync(join(root, rel), 'utf8').match(/persistenceEngine\(/g) ?? []).length;
          if (n) found[rel] = n;
        }
      }
    };
    walk('src');
    expect(found).toEqual(expected);
  });
});

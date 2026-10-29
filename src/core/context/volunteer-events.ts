/**
 * v0.43 (#2095) — context_volunteer_events: the feedback-loop log behind
 * push-based context. One row per page the brain VOLUNTEERED, written
 * fire-and-forget by the volunteer_context op, the retrieval-reflex pointer
 * path (channel 'reflex'), and `gbrain watch` (channel 'watch').
 *
 * "Used" is DERIVED, never written: a volunteered page counts as used when
 * pages.last_retrieved_at > volunteered_at (the existing bumpLastRetrievedAt
 * write-back on get_page/search/query is the open/cite signal). The join is
 * approximate by design — last-retrieved is 5-min throttled (false negatives)
 * and unrelated reads match too (false positives); stats output carries the
 * caveat.
 *
 * Retention: the 'volunteer-telemetry' class of the root-owned operator
 * retention policy governs expiry. The shared maintenance boundary
 * (runRetentionPurge) deletes rows older than the approved window; under hold
 * (the default) nothing is deleted and the volunteer_retention doctor check
 * reports the growth. VOLUNTEER_EVENTS_TTL_DAYS is the legacy 90-day window
 * and confers no authority. rationale is a deterministic template that may embed the matched
 * entity's surface form (which by construction resolved to an existing
 * alias/title/slug) — never free conversation text.
 */

import type { BrainEngine } from './../engine.ts';
import { registerBackgroundWorkDrainer } from '../background-work.ts';
import { reflexPointerRationale } from './reflex-rationale.ts';
import { assertAutomaticRetention } from '../retention-policy.ts';
import { isDeploymentRuntime, persistenceEngine } from '../persistence/deployment-runtime.ts';
import { maintenanceFailureReason } from '../maintenance-diagnostics.ts';
import { OperationError } from '../ops/contract.ts';

export const VOLUNTEER_EVENTS_TTL_DAYS = 90;

/**
 * The owner-approved 'volunteer-telemetry' window (2026-10-29: the legacy 90
 * days, 2160 h). Documentation and doctor messaging ONLY: it confers no
 * authority. The engine default stays hold until the operator writes this
 * window into the root-owned retention policy (see qualification/volunteer).
 */
export const VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS = 2160;

/**
 * Per-process admission caps for the fire-and-forget sink (E2). Retention is
 * held, so every admitted row is kept until the operator approves a window;
 * the caps bound how fast any one caller can grow the table. Fixed windows on
 * the monotonic clock: at most `perSessionRows` rows per (source, session) and
 * `perSourceRows` rows per source per `windowMs`; rows over a cap are dropped
 * and reported in a throttled `recording_capped` warning. Rows without a
 * session id count only against their source. Source windows are never
 * evicted (one per source). At most `maxTrackedSessions` session windows are
 * kept: a new session first reclaims EXPIRED windows; if none has expired its
 * rows are dropped as capped (fail closed), so session churn can never reset a
 * live budget. Direct insertVolunteerEvents calls are not capped.
 */
export const VOLUNTEER_EVENT_CAPS = Object.freeze({
  windowMs: 3_600_000,
  perSessionRows: 600,
  perSourceRows: 6_000,
  maxTrackedSessions: 10_000,
});

/** Single source of truth for channel values — type + guards derive from it.
 * 'openclaw' (2026-08 wave) is the IN-PROCESS OpenClaw reflex lane's volunteer
 * channel — deliberately NOT in HARNESS_CHANNELS below: it is never
 * wire-claimable (a hook client claiming it would spoof production
 * attribution; outside-voice codex-2 #7). */
export const VOLUNTEER_CHANNELS = ['op', 'reflex', 'watch', 'openclaw', 'claude-code', 'codex', 'opencode'] as const;
export type VolunteerChannel = (typeof VOLUNTEER_CHANNELS)[number];

/** The harness subset — the ONLY channels a wire caller may claim. */
export const HARNESS_CHANNELS = ['claude-code', 'codex', 'opencode'] as const;
export type HarnessChannel = (typeof HARNESS_CHANNELS)[number];

/** Wire fallback: the only harness bootstrap registers hooks for today. */
export const DEFAULT_HOOK_CHANNEL: HarnessChannel = 'claude-code';

/** session_id trust-boundary clamp — shared with the volunteer_context op. */
export const SESSION_ID_MAX_LEN = 256;

export function isVolunteerChannel(v: unknown): v is VolunteerChannel {
  return (VOLUNTEER_CHANNELS as readonly string[]).includes(v as string);
}

/**
 * Wire-facing guard: a secret-holding IPC client may attribute deliveries to
 * a HARNESS channel only — accepting internal channels ('op'/'reflex'/'watch')
 * from the wire would let a hook client pollute the internal channels'
 * precision stats (the same corruption class the delivery-point rule guards).
 */
export function isHarnessChannel(v: unknown): v is HarnessChannel {
  return (HARNESS_CHANNELS as readonly string[]).includes(v as string);
}

/**
 * The hook lane's feedback loop (#2095 closed over turn_context): log a
 * DELIVERED turn-context block's post-trim volunteered pages + reflex
 * pointers to context_volunteer_events under the request's channel, so
 * `volunteer-context --stats` and the volunteer_channels doctor check see
 * per-harness firing. Serve wires this as resolve-ipc's onTurnContextDelivered
 * callback — which fires ONLY after the response write succeeded (an
 * abandoned block was never injected and must not be counted). Channel is
 * validated; absent/unknown → 'claude-code' (the only harness bootstrap
 * registers hooks for today). sessionId is clamped like the op path's
 * trust-boundary clamp. Fire-and-forget: never throws into the server.
 */
export function logTurnContextDeliveryFireAndForget(
  engine: BrainEngine,
  result: {
    volunteered?: Array<Parameters<typeof volunteerEventRowsFrom>[0][number]>;
    pointers?: import('./retrieval-reflex.ts').ReflexPointer[];
  },
  req: { channel?: string; sessionId?: string },
): void {
  try {
    // Harness channels ONLY from the wire — see isHarnessChannel. A present-
    // but-unknown value ALSO maps to the default: ACCEPTED misattribution
    // (a typo'd local registration is the operator's own config; a dedicated
    // 'unknown' bucket was considered and declined to keep the channel value
    // set closed while bootstrap registers exactly one harness).
    const channel: VolunteerChannel = isHarnessChannel(req.channel) ? req.channel : DEFAULT_HOOK_CHANNEL;
    const sessionId = typeof req.sessionId === 'string' ? req.sessionId.slice(0, SESSION_ID_MAX_LEN) : null;
    // Pointer rows use the shared reflex rationale template; mapped inline
    // (not via logDeliveredReflexPointers) so the pending write registers
    // synchronously (a late registration can be dropped at process exit).
    const rows = [
      ...(result.volunteered?.length
        ? volunteerEventRowsFrom(result.volunteered, { channel, session_id: sessionId })
        : []),
      ...(result.pointers?.length
        ? volunteerEventRowsFrom(
            result.pointers.map((p) => ({ ...p, rationale: reflexPointerRationale(p) })),
            { channel, session_id: sessionId },
          )
        : []),
    ];
    if (rows.length) logVolunteerEventsFireAndForget(engine, rows);
  } catch {
    /* telemetry only — a logging bug must never surface into the IPC server */
  }
}

/**
 * Map volunteered pages to event rows for one channel — the ONE place the
 * VolunteerEventRow shape is assembled (op / reflex / watch all call this,
 * so adding a column is a one-site change).
 */
export function volunteerEventRowsFrom(
  pages: Array<{ source_id: string; slug: string; confidence: number; arm: string; rationale: string }>,
  opts: { channel: VolunteerChannel; session_id?: string | null; turn?: number | null },
): VolunteerEventRow[] {
  return pages.map((p) => ({
    source_id: p.source_id,
    slug: p.slug,
    confidence: p.confidence,
    match_arm: p.arm,
    rationale: p.rationale,
    channel: opts.channel,
    session_id: opts.session_id ?? null,
    turn: opts.turn ?? null,
  }));
}

export interface VolunteerEventRow {
  source_id: string;
  slug: string;
  confidence: number;
  match_arm: string;
  rationale: string;
  channel: VolunteerChannel;
  session_id?: string | null;
  turn?: number | null;
}

/**
 * ONE multi-row parameterized INSERT for a batch of volunteered pages (max 5
 * per call by the volunteer cap) — never per-row awaited INSERTs (up to 5
 * RTTs ≈ 355ms on a cross-region deployment; eng-review D4). Throws on
 * failure; callers run it through the volunteer-events background-work sink
 * with try/catch so logging can never fail the op.
 *
 * E2: the INSERT runs on the persistence engine behind the ordinary
 * deployment facade (createEngine returns that facade on every path, and the
 * facade denies every write with writer_coordinator_required). This one fixed,
 * parameterized statement writes only derived telemetry; the caller keeps the
 * read-only facade for everything else. A transaction handle taken from the
 * facade (its READ ONLY transaction) is refused: unwrapping it would hand out
 * the raw transaction. A plain engine (or its own transaction) is used as is.
 */
export async function insertVolunteerEvents(
  engine: BrainEngine,
  rows: VolunteerEventRow[],
): Promise<void> {
  if (!rows.length) return;
  const target = persistenceEngine(engine);
  if (isDeploymentRuntime(engine) && (target as { _pageTransaction?: unknown })._pageTransaction === true) {
    throw new OperationError('writer_coordinator_required',
      'Volunteer telemetry is recorded through the runtime engine, not a runtime transaction handle.');
  }
  const params: unknown[] = [];
  const tuples = rows.map((r) => {
    const base = params.length;
    params.push(
      r.source_id,
      r.slug,
      r.confidence,
      r.match_arm,
      r.rationale,
      r.channel,
      r.session_id ?? null,
      r.turn ?? null,
    );
    const ph = Array.from({ length: 8 }, (_, i) => `$${base + i + 1}`);
    return `(${ph.join(', ')})`;
  });
  await target.executeRaw(
    `INSERT INTO context_volunteer_events
       (source_id, slug, confidence, match_arm, rationale, channel, session_id, turn)
     VALUES ${tuples.join(', ')}`,
    params,
  );
}

// ── Fire-and-forget sink (eng-review D4) ─────────────────────────────────
// Mirrors src/core/last-retrieved.ts: track every dangling INSERT promise in
// a module Set, register a drainer so finishCliTeardown settles them
// against a live engine before teardown on EVERY CLI exit path (the commit-1
// drain hoist). Logging failure never fails the caller.

const pendingVolunteerEventWrites = new Set<Promise<unknown>>();
/** At most one warning of each kind per window; later ones are counted. */
const FAILURE_WARNING_INTERVAL_MS = 60_000;
// Monotonic clock: a wall-clock step (NTP, manual set) can neither unthrottle
// nor freeze the warnings and caps.
const monotonicNow = () => performance.now();
interface Throttle { lastAt?: number; suppressed: number }
const failureThrottle: Throttle = { suppressed: 0 };
const capThrottle: Throttle = { suppressed: 0 };
let cappedRowsSinceWarning = 0;
/** Engines whose table was missing (pre-v117), with the monotonic time it was seen:
 * recording pauses for that engine and is retried after the warning interval
 * (a serve started before v117 resumes once the migration ran). */
let missingTableEngines = new WeakMap<object, number>();
interface CapWindow { start: number; rows: number }
const sourceWindows = new Map<string, CapWindow>();
// Insertion order == window start order (a reset window is re-inserted at the
// end, on a non-decreasing clock), so expired windows are always at the front.
const sessionWindows = new Map<string, CapWindow>();

function throttled(t: Throttle, now: number): boolean {
  if (t.lastAt !== undefined && now - t.lastAt < FAILURE_WARNING_INTERVAL_MS) { t.suppressed++; return true; }
  t.lastAt = now;
  return false;
}

const expired = (w: CapWindow, now: number) => now - w.start >= VOLUNTEER_EVENT_CAPS.windowMs;

/** The live window for a key; a missing or expired one is (re)opened, or undefined when no slot is free. */
function windowFor(map: Map<string, CapWindow>, key: string, now: number, maxKeys: number): CapWindow | undefined {
  const w = map.get(key);
  if (w && !expired(w, now)) return w;
  if (w) map.delete(key);
  else {
    for (const [k, old] of map) { if (map.size < maxKeys || !expired(old, now)) break; map.delete(k); }
    if (map.size >= maxKeys) return undefined; // every tracked session is live: fail closed
  }
  const opened = { start: now, rows: 0 };
  map.set(key, opened);
  return opened;
}

/** Apply the per-session and per-source caps; returns the admitted rows. */
function admitRows(rows: VolunteerEventRow[], now: number): VolunteerEventRow[] {
  const admitted: VolunteerEventRow[] = [];
  for (const r of rows) {
    const source = windowFor(sourceWindows, r.source_id, now, Infinity)!;
    if (source.rows >= VOLUNTEER_EVENT_CAPS.perSourceRows) continue;
    let session: CapWindow | undefined;
    if (r.session_id) {
      session = windowFor(sessionWindows, `${r.source_id}\u0000${r.session_id}`, now, VOLUNTEER_EVENT_CAPS.maxTrackedSessions);
      if (!session || session.rows >= VOLUNTEER_EVENT_CAPS.perSessionRows) continue;
    }
    source.rows++;
    if (session) session.rows++;
    admitted.push(r);
  }
  return admitted;
}

function warnFailure(error: unknown, rows: number, now: number): void {
  if (throttled(failureThrottle, now)) return;
  console.error(`[volunteer-events] recording_failed: reason=${maintenanceFailureReason(error)} rows=${rows} suppressed_batches=${failureThrottle.suppressed}; delivery telemetry was not persisted`);
  failureThrottle.suppressed = 0;
}

/** Shutdown flush: report suppressed failures and capped rows not yet reported. */
function flushSuppressedWarnings(): void {
  if (failureThrottle.suppressed > 0) {
    console.error(`[volunteer-events] recording_failed: suppressed_batches=${failureThrottle.suppressed} at shutdown; delivery telemetry was not persisted`);
    failureThrottle.suppressed = 0;
  }
  if (cappedRowsSinceWarning > 0) {
    console.error(`[volunteer-events] recording_capped: rows=${cappedRowsSinceWarning} at shutdown; over the per-session/per-source cap`);
    cappedRowsSinceWarning = 0; capThrottle.suppressed = 0;
  }
}

/**
 * Log volunteered pages without blocking the hot path. The batched INSERT
 * runs as a tracked dangling promise. A failure never reaches the caller (the
 * delivered volunteer result is unaffected) but is not silent either: it emits
 * a sanitized `recording_failed` warning with a fixed reason label and the row
 * count only — never the error text, SQL, slugs, rationale or session ids.
 * Rows over VOLUNTEER_EVENT_CAPS are dropped (`recording_capped`). After a
 * missing table (pre-v117) recording pauses for that engine for the warning
 * interval, then retries. Never throws into the caller, including its
 * synchronous admission steps.
 */
export function logVolunteerEventsFireAndForget(
  engine: BrainEngine,
  rows: VolunteerEventRow[],
): void {
  if (!rows.length) return;
  let target: object;
  let admitted: VolunteerEventRow[];
  let now: number;
  try {
    target = persistenceEngine(engine);
    now = monotonicNow();
    const latchedAt = missingTableEngines.get(target);
    if (latchedAt !== undefined) {
      if (now - latchedAt < FAILURE_WARNING_INTERVAL_MS) return;
      missingTableEngines.delete(target); // retry: the table may exist now
    }
    admitted = admitRows(rows, now);
  } catch (error) {
    warnFailure(error, rows.length, monotonicNow());
    return;
  }
  if (admitted.length < rows.length) {
    cappedRowsSinceWarning += rows.length - admitted.length;
    if (!throttled(capThrottle, now)) {
      console.error(`[volunteer-events] recording_capped: rows=${cappedRowsSinceWarning} suppressed_warnings=${capThrottle.suppressed}; over the per-session/per-source cap`);
      cappedRowsSinceWarning = 0; capThrottle.suppressed = 0;
    }
  }
  if (!admitted.length) return;
  const p = insertVolunteerEvents(engine, admitted).catch((error: unknown) => {
    if (maintenanceFailureReason(error) === 'missing_relation') missingTableEngines.set(target, monotonicNow());
    warnFailure(error, admitted.length, monotonicNow());
  });
  pendingVolunteerEventWrites.add(p);
  void p.finally(() => pendingVolunteerEventWrites.delete(p));
}

/** Drain pending event writes (bounded). Same snapshot semantics as last-retrieved. */
export async function awaitPendingVolunteerEventWrites(
  timeoutMs = 5_000,
): Promise<{ unfinished: number }> {
  if (pendingVolunteerEventWrites.size === 0) return { unfinished: 0 };
  const snapshot = Array.from(pendingVolunteerEventWrites);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<'timeout'>((resolve) => {
    timer = setTimeout(() => resolve('timeout'), timeoutMs);
  });
  const drain = Promise.allSettled(snapshot).then(() => 'drained' as const);
  const outcome = await Promise.race([drain, timeout]);
  if (timer) clearTimeout(timer);
  if (outcome === 'timeout') {
    const unfinished = pendingVolunteerEventWrites.size;
    // Drop the snapshot so a long-lived process (`gbrain watch`) doesn't
    // accumulate references to forever-pending work (last-retrieved C1).
    for (const p of snapshot) pendingVolunteerEventWrites.delete(p);
    return { unfinished };
  }
  return { unfinished: 0 };
}

// Registered in the enqueue-owning module (background-work contract): module
// not imported ⇒ nothing enqueued ⇒ nothing to drain. Order 4 — after facts /
// last-retrieved / search-cache / eval-capture; bare INSERTs, no abort.
registerBackgroundWorkDrainer({
  name: 'volunteer-events',
  order: 4,
  drain: async (ms) => {
    const result = await awaitPendingVolunteerEventWrites(ms);
    flushSuppressedWarnings();
    return result;
  },
});

/** Test seam — clears the pending set so each test starts clean. */
export function _resetPendingVolunteerEventWritesForTests(): void {
  pendingVolunteerEventWrites.clear();
  failureThrottle.lastAt = undefined; failureThrottle.suppressed = 0;
  capThrottle.lastAt = undefined; capThrottle.suppressed = 0;
  cappedRowsSinceWarning = 0;
  missingTableEngines = new WeakMap<object, number>();
  sourceWindows.clear(); sessionWindows.clear();
}

/** Test seam — peek the current pending count. */
export function _peekPendingVolunteerEventWritesForTests(): number {
  return pendingVolunteerEventWrites.size;
}

/**
 * Legacy entry point (days). Same authority as the hours form below: it
 * deletes nothing unless the shared maintenance boundary admitted an
 * approved 'volunteer-telemetry' window at least this long.
 */
export async function purgeStaleVolunteerEvents(
  engine: BrainEngine,
  ttlDays = VOLUNTEER_EVENTS_TTL_DAYS,
): Promise<number> {
  return purgeVolunteerEventsOlderThanHours(engine, ttlDays * 24);
}

/**
 * Governed expiry, called only through runRetentionPurge. Hold, a missing
 * window, or a call outside withAutomaticRetention throws retention_held
 * before any SQL runs; a non-positive or non-finite window is a RangeError.
 * A missing table (pre-v117) is 0; any other database failure propagates (no
 * false zero count). The caller's engine is the write boundary, as for
 * op_checkpoints: on the ordinary read-only facade the DELETE is rejected by
 * the READ ONLY transaction (25006), like the sibling classes.
 */
export async function purgeVolunteerEventsOlderThanHours(engine: BrainEngine, hours: number): Promise<number> {
  if (!Number.isFinite(hours) || hours <= 0) throw new RangeError('volunteer retention window must be a positive finite number of hours');
  assertAutomaticRetention('volunteer-telemetry', hours);
  // Pre-v117 brain (no table): nothing to expire, as before the retention patch.
  // Checked only after authority, so a held class never touches the database.
  const [table] = await engine.executeRaw<{ present: boolean }>(
    "SELECT to_regclass('context_volunteer_events') IS NOT NULL AS present");
  if (table?.present !== true) return 0;
  const rows = await engine.executeRaw<{ count: string | number }>(
    `WITH deleted AS (
       DELETE FROM context_volunteer_events
       WHERE volunteered_at < now() - ($1 || ' hours')::interval
       RETURNING 1
     )
     SELECT count(*)::text AS count FROM deleted`,
    [String(hours)],
  );
  return Number(rows[0]?.count ?? 0);
}

/**
 * Protected `purge` cycle phase (Track D6): the governed retention path for the
 * job's BOUND SOURCE only, under the root-owned operator policy.
 *
 * Native route measured before building (cycle.ts runPhasePurge ->
 * retention-maintenance.ts runRetentionPurge, E1): every class decision comes
 * from the root-owned policy file (retention-policy.ts; a missing, unreadable,
 * malformed or untrusted file reads as hold), each delete runs only inside
 * withAutomaticRetention(<class>) and re-asserts the window at the delete
 * (assertAutomaticRetention), recovery artifacts are always held, and the
 * classes are brain-wide: pages (soft-deleted, every source), sources (expired
 * archives, cascading), checkpoints, receipt history and volunteer telemetry.
 *
 * The adapter, inside one fenced transaction:
 *  - refuses (parks, nothing recorded) when the owner-bound policy source is
 *    unbound or reports a problem (missing / unreadable / malformed / untrusted
 *    / unverifiable platform). The pump runs the same check before ANY adapter.
 *  - records every RETENTION_CLASSES decision (status, hours) and its scope.
 *    In scope (bound source): `pages` (the source's tombstones) and
 *    `volunteer-telemetry` (the source's context_volunteer_events). Every other
 *    class is brain-wide or another source's data: `out_of_scope`, never
 *    deleted here (OWNER DECISION: bound-source scope).
 *  - hold: deletes nothing; records the source's tombstone page ids (bounded by
 *    PURGE_PROOF_LIMIT) and the volunteer row count at a high-water id.
 *  - approved window: deletes through withAutomaticRetention + the delete-site
 *    assertion, under the coordinated write capability for the bound source,
 *    at most PURGE_PAGE_LIMIT / PURGE_VOLUNTEER_LIMIT rows per claim, with a
 *    database-clock cutoff; the record and the deletes commit together. If the
 *    root policy enforced at the delete disagrees with the recorded decision
 *    the transaction rolls back and the job parks (`purge_policy_changed`).
 * The verifier re-reads the policy and requires every recorded decision to be
 * the one still in force, proves nothing was deleted under hold (every recorded
 * tombstone page still exists; the volunteer count at the high-water is
 * unchanged), and for a window proves the purged rows are gone and nothing older
 * than the recorded cutoff remains.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { withCoordinatedWrite } from '../persistence/context.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { assertAutomaticRetention, parseRetentionPolicy, RETENTION_CLASSES, retentionDecision, withAutomaticRetention,
  type RetentionClass, type RetentionPolicy, type RetentionPolicyProblem } from '../retention-policy.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, readPhaseArtifact, writePhaseArtifact,
  type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export const PURGE_PAGE_LIMIT = 500;
export const PURGE_VOLUNTEER_LIMIT = 5000;
/** Tombstone ids a hold proof records; a source with more never proves purge (no freshness stamp). */
export const PURGE_PROOF_LIMIT = 20_000;
export const PURGE_SCOPED_CLASSES: readonly RetentionClass[] = ['pages', 'volunteer-telemetry'];

export type RetentionPolicySource = () => { policy: RetentionPolicy; problem?: RetentionPolicyProblem };
const policySources = new WeakMap<BrainEngine, RetentionPolicySource>();
/** Owner-only, once per raw engine: the operator policy reader (production: inspectRetentionPolicy). */
export function bindProtectedRetentionPolicySource(raw: BrainEngine, source: RetentionPolicySource): void {
  if (isDeploymentRuntime(raw)) throw new OperationError('permission_denied', 'A current owner-bound native worker execution permit is required.');
  if (policySources.has(raw)) throw new OperationError('worker_binding_changed', 'The protected worker runtime is immutable until engine restart.');
  policySources.set(raw, source);
}

/** The trusted policy, or the bounded park reason. A missing or untrusted file is never treated as a hold proof. */
export function readProtectedRetentionPolicy(owner: BrainEngine | undefined): { policy: RetentionPolicy } | { refusal: string } {
  const source = owner && policySources.get(owner);
  if (!source) return { refusal: 'purge_policy_unbound' };
  let read: ReturnType<RetentionPolicySource>;
  try { read = source(); } catch { return { refusal: 'purge_policy_unreadable' }; }
  if (read.problem) return { refusal: `purge_policy_${read.problem.replaceAll('-', '_')}` };
  try { return { policy: parseRetentionPolicy(read.policy) }; } catch { return { refusal: 'purge_policy_malformed' }; }
}
/** Pump preflight: a planned purge with no trusted policy parks the job before any adapter runs. */
export function plannedPurgeRefusal(raw: BrainEngine, phases: readonly string[]): string | null {
  if (!phases.includes('purge')) return null;
  const read = readProtectedRetentionPolicy(raw);
  return 'refusal' in read ? read.refusal : null;
}

export interface ClassRecord {
  dataClass: RetentionClass; status: 'retention-held' | 'approved-window'; hours: number | null;
  scope: 'bound-source' | 'out_of_scope'; purged: number;
}
export interface PurgeOutcome extends PhaseHeader {
  disposition: 'held' | 'purged' | 'backlog' | 'held_unproven';
  classes: ClassRecord[];
  pages: { tombstones: number[] | null; window: { cutoff: string; purged: number[]; remaining: number } | null };
  volunteer: { present: boolean; held: { count: number; maxId: string } | null;
    window: { cutoff: string; purged: number; remaining: number } | null };
}

/** The decision in force per class (recovery artifacts are always held, as in runRetentionPurge). */
export function purgeDecisions(policy: RetentionPolicy): Omit<ClassRecord, 'purged'>[] {
  return RETENTION_CLASSES.map(dataClass => {
    const d = dataClass === 'recovery-artifacts' ? { status: 'retention-held' as const, hours: undefined } : retentionDecision(policy, dataClass);
    return { dataClass, status: d.status, hours: d.status === 'approved-window' ? d.hours ?? null : null,
      scope: PURGE_SCOPED_CLASSES.includes(dataClass) ? 'bound-source' as const : 'out_of_scope' as const };
  });
}

class PolicyChangedError extends Error {}
const cutoffSql = `to_char((now() - ($1::int * interval '1 hour')) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cutoff`;
async function volunteerTable(db: BrainEngine): Promise<boolean> {
  const [t] = await db.executeRaw<{ present: boolean }>("SELECT to_regclass('context_volunteer_events') IS NOT NULL AS present");
  return t?.present === true;
}
async function volunteerAtHighWater(db: BrainEngine, sourceId: string, maxId?: string): Promise<{ count: number; maxId: string }> {
  const [r] = await db.executeRaw<{ n: number; max: string | null }>(`SELECT count(*)::int AS n,COALESCE(max(id),0)::text AS max
    FROM context_volunteer_events WHERE source_id=$1 AND ($2::bigint IS NULL OR id<=$2::bigint)`, [sourceId, maxId ?? null]);
  return { count: Number(r?.n ?? 0), maxId: maxId ?? String(r?.max ?? '0') };
}

async function purgeWindowPages(tx: BrainEngine, sourceId: string, hours: number) {
  const done = await withAutomaticRetention('pages', admitted => withCoordinatedWrite(tx, [sourceId], async () => {
    assertAutomaticRetention('pages', admitted); // the same delete-site assertion engine.purgeDeletedPages makes
    const [{ cutoff }] = await tx.executeRaw<{ cutoff: string }>(`SELECT ${cutoffSql}`, [admitted]);
    const rows = await tx.executeRaw<{ id: number }>(`DELETE FROM pages WHERE id IN (SELECT id FROM pages WHERE source_id=$1
      AND deleted_at IS NOT NULL AND deleted_at<$2::timestamptz ORDER BY deleted_at,id LIMIT $3) RETURNING id`, [sourceId, cutoff, PURGE_PAGE_LIMIT]);
    const [left] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages WHERE source_id=$1
      AND deleted_at IS NOT NULL AND deleted_at<$2::timestamptz`, [sourceId, cutoff]);
    return { admitted, cutoff, purged: rows.map(r => Number(r.id)).sort((a, b) => a - b), remaining: Number(left?.n ?? 0) };
  }));
  if ('status' in done || done.admitted !== hours) throw new PolicyChangedError();
  const { admitted: _admitted, ...window } = done;
  return window;
}
async function purgeWindowVolunteers(tx: BrainEngine, sourceId: string, hours: number) {
  const done = await withAutomaticRetention('volunteer-telemetry', async admitted => {
    assertAutomaticRetention('volunteer-telemetry', admitted);
    const [{ cutoff }] = await tx.executeRaw<{ cutoff: string }>(`SELECT ${cutoffSql}`, [admitted]);
    const [deleted] = await tx.executeRaw<{ n: number }>(`WITH gone AS (DELETE FROM context_volunteer_events WHERE id IN (
        SELECT id FROM context_volunteer_events WHERE source_id=$1 AND volunteered_at<$2::timestamptz ORDER BY id LIMIT $3) RETURNING 1)
      SELECT count(*)::int AS n FROM gone`, [sourceId, cutoff, PURGE_VOLUNTEER_LIMIT]);
    const [left] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM context_volunteer_events
      WHERE source_id=$1 AND volunteered_at<$2::timestamptz`, [sourceId, cutoff]);
    return { admitted, cutoff, purged: Number(deleted?.n ?? 0), remaining: Number(left?.n ?? 0) };
  });
  if ('status' in done || done.admitted !== hours) throw new PolicyChangedError();
  const { admitted: _admitted, ...window } = done;
  return window;
}

export async function runProtectedPurge(raw: BrainEngine, permit: WorkerExecutionPermit, guard: PhaseFence): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const live = await prepareWorkerExecutionPhase(raw, permit);
  try {
    return await raw.transaction(async (tx): Promise<PhaseRunResult> => {
      await guard.fence(tx, live); // live permit + this claim's cycle lock + claimed job row, FOR SHARE
      const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>(
        'SELECT incarnation,archived FROM sources WHERE id=$1 FOR SHARE', [b.sourceId]);
      if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
        throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
      }
      const read = readProtectedRetentionPolicy(raw);
      if ('refusal' in read) return { state: 'parked', reason: read.refusal };
      const decisions = purgeDecisions(read.policy);
      const of = (c: RetentionClass) => decisions.find(d => d.dataClass === c)!;
      const purged = new Map<RetentionClass, number>();
      const pagesDecision = of('pages');
      let tombstones: number[] | null = null; let pagesWindow: PurgeOutcome['pages']['window'] = null;
      if (pagesDecision.status === 'approved-window') {
        pagesWindow = await purgeWindowPages(tx, b.sourceId, pagesDecision.hours!);
        purged.set('pages', pagesWindow.purged.length);
      } else {
        const rows = await tx.executeRaw<{ id: number }>(`SELECT id FROM pages WHERE source_id=$1 AND deleted_at IS NOT NULL
          ORDER BY id LIMIT $2`, [b.sourceId, PURGE_PROOF_LIMIT + 1]);
        tombstones = rows.length > PURGE_PROOF_LIMIT ? null : rows.map(r => Number(r.id));
      }
      const present = await volunteerTable(tx);
      const volunteerDecision = of('volunteer-telemetry');
      const volunteer: PurgeOutcome['volunteer'] = { present, held: null, window: null };
      if (present && volunteerDecision.status === 'approved-window') {
        volunteer.window = await purgeWindowVolunteers(tx, b.sourceId, volunteerDecision.hours!);
        purged.set('volunteer-telemetry', volunteer.window.purged);
      } else if (present) volunteer.held = await volunteerAtHighWater(tx, b.sourceId);
      const backlog = (pagesWindow?.remaining ?? 0) > 0 || (volunteer.window?.remaining ?? 0) > 0;
      const disposition: PurgeOutcome['disposition'] = backlog ? 'backlog'
        : pagesDecision.status === 'retention-held' && tombstones === null ? 'held_unproven'
          : pagesWindow || volunteer.window ? 'purged' : 'held';
      const outcome: PurgeOutcome = { ...phaseHeader('purge', b), disposition,
        classes: decisions.map(d => ({ ...d, purged: purged.get(d.dataClass) ?? 0 })),
        pages: { tombstones, window: pagesWindow }, volunteer };
      await writePhaseArtifact(tx, b.jobId, outcomeFile('purge', b.generation), outcome);
      return { state: 'ran', disposition };
    });
  } catch (error) {
    if (error instanceof PolicyChangedError) return { state: 'parked', reason: 'purge_policy_changed' };
    throw error;
  }
}

const ids = (v: unknown): v is number[] => Array.isArray(v) && v.every(Number.isSafeInteger);
/**
 * Read-only completion proof: the policy still in force yields exactly the
 * recorded decisions, nothing in scope was deleted under hold, and a window's
 * purge left nothing older than its recorded cutoff.
 */
export async function verifyProtectedPurge(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, owner?: BrainEngine): Promise<boolean> {
  const outcome = await readPhaseArtifact<PurgeOutcome>(tx, b.jobId, outcomeFile('purge', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('purge', b));
  if (outcome.disposition !== 'held' && outcome.disposition !== 'purged') return false;
  const read = readProtectedRetentionPolicy(owner);
  if ('refusal' in read) return false;
  const expected = purgeDecisions(read.policy);
  if (!Array.isArray(outcome.classes) || outcome.classes.length !== expected.length) return false;
  for (let i = 0; i < expected.length; i++) {
    const rec = outcome.classes[i]; const want = expected[i];
    if (!rec || rec.dataClass !== want.dataClass || rec.status !== want.status || rec.hours !== want.hours || rec.scope !== want.scope) return false;
    // Held or out-of-scope classes delete nothing here, by construction and by record.
    if ((rec.status === 'retention-held' || rec.scope === 'out_of_scope') && rec.purged !== 0) return false;
  }
  const pages = expected.find(d => d.dataClass === 'pages')!;
  if (pages.status === 'retention-held') {
    const kept = outcome.pages?.tombstones;
    if (!ids(kept) || outcome.pages.window !== null) return false;
    const [n] = await tx.executeRaw<{ n: number }>('SELECT count(*)::int AS n FROM pages WHERE source_id=$1 AND id=ANY($2::int[])', [b.sourceId, kept]);
    if (Number(n?.n ?? -1) !== kept.length) return false; // a recorded tombstone vanished under hold
  } else {
    const w = outcome.pages?.window;
    if (!w || !ids(w.purged) || w.remaining !== 0 || typeof w.cutoff !== 'string') return false;
    const [gone] = await tx.executeRaw<{ n: number }>('SELECT count(*)::int AS n FROM pages WHERE id=ANY($1::int[])', [w.purged]);
    const [older] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages WHERE source_id=$1
      AND deleted_at IS NOT NULL AND deleted_at<$2::timestamptz`, [b.sourceId, w.cutoff]);
    if (Number(gone?.n) !== 0 || Number(older?.n) !== 0) return false;
  }
  const v = outcome.volunteer;
  if (!v || v.present !== await volunteerTable(tx)) return false;
  if (!v.present) return v.held === null && v.window === null;
  const volunteer = expected.find(d => d.dataClass === 'volunteer-telemetry')!;
  if (volunteer.status === 'retention-held') {
    if (!v.held || v.window !== null || !/^\d+$/.test(v.held.maxId)) return false;
    return (await volunteerAtHighWater(tx, b.sourceId, v.held.maxId)).count === v.held.count;
  }
  if (!v.window || v.held !== null || v.window.remaining !== 0) return false;
  const [older] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM context_volunteer_events
    WHERE source_id=$1 AND volunteered_at<$2::timestamptz`, [b.sourceId, v.window.cutoff]);
  return Number(older?.n) === 0;
}

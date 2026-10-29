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
import { constants, closeSync, fstatSync, lstatSync, openSync, readFileSync } from 'node:fs';
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { sha256, stableJson } from '../persistence/digest.ts';
import { withCoordinatedWrite } from '../persistence/context.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { assertAutomaticRetention, inspectRetentionPolicy, OPERATOR_RETENTION_POLICY_PATH, parseRetentionPolicy, RETENTION_CLASSES,
  retentionDecision, withAutomaticRetention, type RetentionClass, type RetentionPolicy, type RetentionPolicyProblem } from '../retention-policy.ts';
import { MAX_ARTIFACT_BYTES } from './extraction-plan.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, readPhaseArtifact, writePhaseArtifact,
  type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export const PURGE_PAGE_LIMIT = 500;
export const PURGE_VOLUNTEER_LIMIT = 5000;
/** Bytes reserved in the outcome for the header, class records, volunteer proof and JSON keys. */
export const PURGE_ENVELOPE_BYTES = 64 * 1024;
/** Worst-case encoded bytes per recorded page id: a 10-digit int4 id plus its comma. */
const ID_BYTES = 11;
/**
 * Tombstone ids a hold proof records, derived from the artifact budget so the outcome always fits
 * (MAX_ARTIFACT_BYTES - envelope); a source with more is recorded `held_unproven` and never proves purge.
 */
export const PURGE_PROOF_LIMIT = Math.floor((MAX_ARTIFACT_BYTES - PURGE_ENVELOPE_BYTES) / ID_BYTES);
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
  let policy: RetentionPolicy;
  try { policy = parseRetentionPolicy(read.policy); } catch { return { refusal: 'purge_policy_malformed' }; }
  // A window without a finite positive hour count is malformed, never an eternal policy change.
  if (purgeDecisions(policy).some(d => d.status === 'approved-window' && !(Number.isSafeInteger(d.hours) && d.hours! > 0))) {
    return { refusal: 'purge_policy_malformed' };
  }
  return { policy };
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

export interface PolicyFileFingerprint { dev: number; ino: number; mtimeMs: number; ctimeMs: number; size: number; sha256: string }
export interface PolicyFileRead { fingerprint: PolicyFileFingerprint; policy: RetentionPolicy | null }
/**
 * ONE open fd: the file's identity (fstat), its bytes (sha256) and the policy parsed from THOSE bytes
 * (no symlink, bounded). null when absent or unreadable; `policy` null when the bytes do not parse.
 */
export function readPolicyFile(path: string = d6PolicyFilePath()): PolicyFileRead | null {
  let fd: number | undefined;
  try {
    const leaf = lstatSync(path);
    if (!leaf.isFile() || leaf.isSymbolicLink()) return null;
    fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
    const opened = fstatSync(fd);
    if (opened.dev !== leaf.dev || opened.ino !== leaf.ino || opened.size > 64 * 1024) return null;
    const bytes = readFileSync(fd);
    let policy: RetentionPolicy | null = null;
    try { policy = parseRetentionPolicy(JSON.parse(bytes.toString('utf8'))); } catch { policy = null; }
    return { fingerprint: { dev: opened.dev, ino: opened.ino, mtimeMs: opened.mtimeMs, ctimeMs: opened.ctimeMs, size: opened.size,
      sha256: sha256(bytes) }, policy };
  } catch { return null; } finally { if (fd !== undefined) closeSync(fd); }
}
/** Identity + content of a policy file; null when absent or unreadable. */
export function policyFileFingerprint(path: string = d6PolicyFilePath()): PolicyFileFingerprint | null {
  return readPolicyFile(path)?.fingerprint ?? null;
}
let testPolicyFile: string | null = null;
/**
 * TEST SEAM (suites only; production never calls it): redirect D6's same-fd policy read to a copy so a test can
 * replace the file mid-transaction. It can only make purge stricter: the copy must parse to exactly the policy
 * of the trusted root file (inspectRetentionPolicy), and every delete is still admitted by the real root file
 * (withAutomaticRetention / assertAutomaticRetention).
 */
export function __setD6PolicyFileForTests(path: string | null): void { testPolicyFile = path; }
const d6PolicyFilePath = () => testPolicyFile ?? OPERATOR_RETENTION_POLICY_PATH;
/**
 * The window the LIVE root file and the owner source both grant for this class right now. The decision is taken
 * from the policy parsed on the same fd as the fingerprint; the trusted loader's ownership/mode checks must pass
 * and yield the same policy. null = not granted / changed / untrusted.
 */
function liveWindow(raw: BrainEngine, dataClass: RetentionClass): { fingerprint: PolicyFileFingerprint; hours: number } | null {
  const file = readPolicyFile();
  if (!file?.policy) return null;
  const trusted = inspectRetentionPolicy();
  if (trusted.problem || stableJson(trusted.policy) !== stableJson(file.policy)) return null;
  const rootDecision = retentionDecision(file.policy, dataClass);
  const owner = readProtectedRetentionPolicy(raw);
  if ('refusal' in owner) return null;
  const ownerDecision = purgeDecisions(owner.policy).find(d => d.dataClass === dataClass)!;
  if (rootDecision.status !== 'approved-window' || ownerDecision.status !== 'approved-window' || rootDecision.hours !== ownerDecision.hours) return null;
  return { fingerprint: file.fingerprint, hours: rootDecision.hours! };
}
const sameWindow = (a: { fingerprint: PolicyFileFingerprint; hours: number } | null, b: { fingerprint: PolicyFileFingerprint; hours: number }) =>
  !!a && a.hours === b.hours && stableJson(a.fingerprint) === stableJson(b.fingerprint);
type Granted = { dataClass: RetentionClass; fingerprint: PolicyFileFingerprint; hours: number };
/** Authorization, then (after the cutoff read) the re-check immediately before the DELETE: same file, same window. */
async function deleteUnderWindow<T>(raw: BrainEngine, tx: BrainEngine, dataClass: RetentionClass, admitted: number, granted: Granted[],
  remove: (cutoff: string) => Promise<T>): Promise<T & { cutoff: string }> {
  assertAutomaticRetention(dataClass, admitted);
  const authorized = liveWindow(raw, dataClass);
  if (!authorized || authorized.hours !== admitted) throw new PolicyChangedError();
  const [{ cutoff }] = await tx.executeRaw<{ cutoff: string }>(`SELECT ${cutoffSql}`, [admitted]);
  if (!sameWindow(liveWindow(raw, dataClass), authorized)) throw new PolicyChangedError();
  assertAutomaticRetention(dataClass, admitted); // the same delete-site assertion engine.purgeDeletedPages makes
  granted.push({ dataClass, ...authorized });
  return { ...(await remove(cutoff)), cutoff };
}
/**
 * The last statement before commit: a DELETE that waited on another transaction's row lock can outlive a HOLD
 * install, so every window this transaction used is re-proven against the live root file (trusted loader +
 * same-fd parse, same fingerprint) and the owner source AFTER all deletes and the record; any change rolls
 * everything back.
 */
function assertWindowsStillGranted(raw: BrainEngine, granted: readonly Granted[]): void {
  for (const g of granted) {
    if (!sameWindow(liveWindow(raw, g.dataClass), g)) throw new PolicyChangedError();
  }
}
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

/**
 * The engine's own purge statement (engine.purgeDeletedPages: one `DELETE FROM pages WHERE deleted_at IS NOT
 * NULL AND deleted_at < cutoff`, FK cascades do the rest, no other cleanup) narrowed to the bound source and a
 * bounded batch. Victims are locked FOR UPDATE and the full predicate is repeated on the outer DELETE, so a
 * restore that commits while the batch waits on its row lock is not deleted. Like the legacy path, FK cascades
 * also remove OTHER sources' rows that reference a purged page (inbound link rows). The returned ids are only
 * counted and recorded: neither runRetentionPurge (retention-maintenance.ts reads `pages.count`) nor
 * runPhasePurge (cycle.ts reads the returned counts) does post-delete work with the deleted slugs.
 */
async function purgeWindowPages(raw: BrainEngine, tx: BrainEngine, sourceId: string, hours: number, granted: Granted[]) {
  const done = await withAutomaticRetention('pages', admitted => withCoordinatedWrite(tx, [sourceId], async () => {
    const { rows, cutoff } = await deleteUnderWindow(raw, tx, 'pages', admitted, granted, async cutoff => ({ rows: await tx.executeRaw<{ id: number }>(
      `DELETE FROM pages WHERE id IN (SELECT id FROM pages WHERE source_id=$1 AND deleted_at IS NOT NULL AND deleted_at<$2::timestamptz
        ORDER BY deleted_at,id LIMIT $3 FOR UPDATE)
      AND source_id=$1 AND deleted_at IS NOT NULL AND deleted_at<$2::timestamptz RETURNING id`, [sourceId, cutoff, PURGE_PAGE_LIMIT]) }));
    const [left] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages WHERE source_id=$1
      AND deleted_at IS NOT NULL AND deleted_at<$2::timestamptz`, [sourceId, cutoff]);
    return { admitted, cutoff, purged: rows.map(r => Number(r.id)).sort((a, b) => a - b), remaining: Number(left?.n ?? 0) };
  }));
  if ('status' in done || done.admitted !== hours) throw new PolicyChangedError();
  const { admitted: _admitted, ...window } = done;
  return window;
}
async function purgeWindowVolunteers(raw: BrainEngine, tx: BrainEngine, sourceId: string, hours: number, granted: Granted[]) {
  const done = await withAutomaticRetention('volunteer-telemetry', async admitted => {
    const { deleted, cutoff } = await deleteUnderWindow(raw, tx, 'volunteer-telemetry', admitted, granted, async cutoff => ({ deleted: (await tx.executeRaw<{ n: number }>(
      `WITH gone AS (DELETE FROM context_volunteer_events WHERE id IN (SELECT id FROM context_volunteer_events WHERE source_id=$1
          AND volunteered_at<$2::timestamptz ORDER BY id LIMIT $3 FOR UPDATE)
        AND source_id=$1 AND volunteered_at<$2::timestamptz RETURNING 1)
      SELECT count(*)::int AS n FROM gone`, [sourceId, cutoff, PURGE_VOLUNTEER_LIMIT]))[0] }));
    const [left] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM context_volunteer_events
      WHERE source_id=$1 AND volunteered_at<$2::timestamptz`, [sourceId, cutoff]);
    return { admitted, cutoff, purged: Number(deleted?.n ?? 0), remaining: Number(left?.n ?? 0) };
  });
  if ('status' in done || done.admitted !== hours) throw new PolicyChangedError();
  const { admitted: _admitted, ...window } = done;
  return window;
}

/** An outcome that would not fit the artifact budget is recorded without its hold proof (`held_unproven`), never thrown. */
export function fitPurgeOutcome(outcome: PurgeOutcome): PurgeOutcome {
  if (Buffer.byteLength(stableJson(outcome)) <= MAX_ARTIFACT_BYTES || outcome.pages.tombstones === null) return outcome;
  return { ...outcome, disposition: outcome.disposition === 'backlog' ? 'backlog' : 'held_unproven', pages: { ...outcome.pages, tombstones: null } };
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
      const granted: Granted[] = [];
      const pagesDecision = of('pages');
      let tombstones: number[] | null = null; let pagesWindow: PurgeOutcome['pages']['window'] = null;
      if (pagesDecision.status === 'approved-window') {
        pagesWindow = await purgeWindowPages(raw, tx, b.sourceId, pagesDecision.hours!, granted);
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
        volunteer.window = await purgeWindowVolunteers(raw, tx, b.sourceId, volunteerDecision.hours!, granted);
        purged.set('volunteer-telemetry', volunteer.window.purged);
      } else if (present) volunteer.held = await volunteerAtHighWater(tx, b.sourceId);
      const backlog = (pagesWindow?.remaining ?? 0) > 0 || (volunteer.window?.remaining ?? 0) > 0;
      const disposition: PurgeOutcome['disposition'] = backlog ? 'backlog'
        : pagesDecision.status === 'retention-held' && tombstones === null ? 'held_unproven'
          : pagesWindow || volunteer.window ? 'purged' : 'held';
      const outcome = fitPurgeOutcome({ ...phaseHeader('purge', b), disposition,
        classes: decisions.map(d => ({ ...d, purged: purged.get(d.dataClass) ?? 0 })),
        pages: { tombstones, window: pagesWindow }, volunteer });
      await writePhaseArtifact(tx, b.jobId, outcomeFile('purge', b.generation), outcome);
      assertWindowsStillGranted(raw, granted); // last statement before commit
      return { state: 'ran', disposition: outcome.disposition };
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
    if (!w || !ids(w.purged) || w.remaining !== 0 || typeof w.cutoff !== 'string' || outcome.pages.tombstones !== null) return false;
    if (outcome.classes.find(c => c.dataClass === 'pages')?.purged !== w.purged.length) return false;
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
  if (outcome.classes.find(c => c.dataClass === 'volunteer-telemetry')?.purged !== v.window.purged) return false;
  const [older] = await tx.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM context_volunteer_events
    WHERE source_id=$1 AND volunteered_at<$2::timestamptz`, [b.sourceId, v.window.cutoff]);
  return Number(older?.n) === 0;
}

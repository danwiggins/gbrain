/**
 * Protected `consolidate` phase adapter (Track D4): facts -> takes promotion for
 * one bound source, finite and guarded, with the take PUBLISHED through the
 * native `takes_add` operation instead of the legacy direct takes INSERT (which
 * the writer guard refuses and the next publication of the page would delete).
 *
 * Eligibility is the legacy rule set (cycle/phases/consolidate.ts), scoped to
 * the bound source and to `world`-visibility, non-audit facts: buckets of >= 3
 * active unconsolidated facts per entity, oldest valid_from >= 24h, greedy
 * cosine clusters >= 0.85 of size >= 2, entity page present. The measurement
 * and its clusters are frozen insert-once (with reserved request IDs) before
 * any write. Per cluster:
 *  1. fenced re-check of every member fact; an existing same-claim
 *     `kind='fact'` take held by `world` (or legacy `self`) is reused;
 *  2. otherwise a native `takes_add` under the worker's OAuth principal
 *     (`holder='world'`: an OAuth principal may hold no other) whose committed
 *     receipt is matched to the frozen intent digest;
 *  3. one fenced coordinated-write transaction marks the still-eligible members
 *     (`consolidated_at`, `consolidated_into`) and FILLS chronological
 *     `valid_until` only where NULL (the D1 bound rule: an existing bound is
 *     never cleared or moved), recording filled and kept bounds.
 * No take is edited after publication (the legacy `source` refresh of a reused
 * take is not performed). No provider is called: the legacy phase has none.
 */
import type { BrainEngine, FactRow } from '../engine.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { withCoordinatedWrite } from '../persistence/context.ts';
import { AUDIT_ROW_SOURCES } from '../facts/audit-sources.ts';
import { isSafeFenceCellText } from '../takes-write.ts';
import { parseTakesFence } from '../takes-fence.ts';
import { clamp01, clusterFacts } from '../cycle/phases/consolidate.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit, type WorkerExecutionPhasePermit } from './worker-extraction-permit.ts';
import { WorkerTaskParkedError } from './worker-task-parked.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import { nativeReceipt, nativeReceiptState, nativeWorkerAuth, publishNative, reservedRequestId, type NativeIntent } from './worker-phase-native.ts';
import type { AtomsDeps } from './worker-phase-atoms.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

/** Legacy defaults (runPhaseConsolidate). */
export const CONSOLIDATE_RULES = Object.freeze({ clusterThreshold: 0.85, minFactsPerBucket: 3, minOldestAgeMs: 24 * 60 * 60 * 1000,
  bucketFactLimit: 100 });
/** Finite per job: buckets measured and clusters planned. Beyond either, the phase is backlog. */
export const CONSOLIDATE_BUCKET_LIMIT = 500;
export const CONSOLIDATE_CLUSTER_LIMIT = 200;
/** The only take holder an OAuth principal may write (authorizeTakeHolder). OWNER DECISION: legacy used 'self'. */
export const CONSOLIDATE_HOLDER = 'world';
const REUSABLE_HOLDERS = ['world', 'self'];
const DEADLINE_MARGIN_MS = 60_000;

interface PlannedFact { id: number; fact: string; validFrom: string; }
export interface ClusterPlan {
  ordinal: number; entity: string; pageId: number; facts: PlannedFact[];
  claim: string; weight: number; since: string; source: string | null; requestId: string;
}
type BucketState = 'too_few' | 'too_young' | 'no_page' | 'no_cluster' | 'eligible';
export interface ConsolidateMeasurement {
  measuredAt: string; buckets: Array<{ entity: string; count: number; state: BucketState; clusters: number }>;
  clusters: Omit<ClusterPlan, 'ordinal' | 'requestId'>[]; truncated: boolean;
}
interface ConsolidatePlan extends Omit<PhaseHeader, 'generation'> {
  rules: typeof CONSOLIDATE_RULES; measuredAt: string; buckets: ConsolidateMeasurement['buckets'];
  clusters: ClusterPlan[]; truncated: boolean;
}
type ClusterState = 'consolidated' | 'reused' | 'superseded' | 'unpublishable' | 'publication_failed';
interface ClusterRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; requestId: string; state: ClusterState; published: boolean; takeId: number | null; rowNum: number | null;
  marked: number[]; filled: Array<{ id: number; validUntil: string }>; kept: number[];
}
export interface ConsolidateOutcome extends PhaseHeader {
  disposition: 'complete' | 'no_eligible' | 'backlog';
  planned: number; recorded: number; consolidated: number; reused: number; published: number; exceptions: number;
  factsMarked: number; boundsFilled: number; boundsKept: number;
}

const PLAN = 'plan';
const recordFile = (ordinal: number) => artifactFile('consolidate', `cluster-${ordinal}`);
const iso = (value: Date | string) => new Date(value).toISOString();

async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>): Promise<void> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
}

/** Fence-safe free-text source cell, or null (an unsafe source is dropped, never the take). */
function sourceCell(cluster: FactRow[]): string | null {
  const joined = Array.from(new Set(cluster.map(c => c.source_session ?? c.source).filter(Boolean))).join(',')
    .replace(/[\u0000-\u001f\u007f|]/g, ' ').slice(0, 200).trim();
  return joined && isSafeFenceCellText(joined) ? joined : null;
}

/**
 * The legacy eligibility rules over this source's world facts, at the
 * transaction's own clock (`now()`, the instant listFactsByEntity's active
 * filter also uses). Read-only; the same function measures for the plan and
 * re-measures in the completion transaction.
 */
export async function measureConsolidate(db: BrainEngine, sourceId: string): Promise<ConsolidateMeasurement> {
  const [{ now }] = await db.executeRaw<{ now: Date | string }>('SELECT now() AS now');
  const nowMs = new Date(now).getTime();
  const rows = await db.executeRaw<{ entity_slug: string; n: number | string }>(`SELECT entity_slug,count(*)::int AS n FROM facts
    WHERE source_id=$1 AND consolidated_at IS NULL AND expired_at IS NULL AND (valid_until IS NULL OR valid_until>now())
      AND entity_slug IS NOT NULL AND visibility='world' AND NOT (source=ANY($2::text[]))
    GROUP BY entity_slug HAVING count(*)>=$3 ORDER BY entity_slug LIMIT $4`,
  [sourceId, [...AUDIT_ROW_SOURCES], CONSOLIDATE_RULES.minFactsPerBucket, CONSOLIDATE_BUCKET_LIMIT + 1]);
  const truncatedBuckets = rows.length > CONSOLIDATE_BUCKET_LIMIT;
  const out: ConsolidateMeasurement = { measuredAt: iso(now), buckets: [], clusters: [], truncated: truncatedBuckets };
  for (const row of rows.slice(0, CONSOLIDATE_BUCKET_LIMIT)) {
    const entity = row.entity_slug;
    const facts = await db.listFactsByEntity(sourceId, entity, { activeOnly: true, unconsolidatedOnly: true,
      limit: CONSOLIDATE_RULES.bucketFactLimit, visibility: ['world'], excludeAuditRows: true });
    const bucket = { entity, count: facts.length, state: 'eligible' as BucketState, clusters: 0 };
    out.buckets.push(bucket);
    if (facts.length < CONSOLIDATE_RULES.minFactsPerBucket) { bucket.state = 'too_few'; continue; }
    const oldest = facts.reduce((min, f) => f.valid_from.getTime() < min.valid_from.getTime() ? f : min);
    if (nowMs - oldest.valid_from.getTime() < CONSOLIDATE_RULES.minOldestAgeMs) { bucket.state = 'too_young'; continue; }
    const [page] = await db.executeRaw<{ id: number }>('SELECT id FROM pages WHERE source_id=$1 AND slug=$2 AND deleted_at IS NULL LIMIT 1',
      [sourceId, entity]);
    if (!page) { bucket.state = 'no_page'; continue; }
    const clusters = clusterFacts(facts, CONSOLIDATE_RULES.clusterThreshold).filter(c => c.length >= 2);
    if (!clusters.length) { bucket.state = 'no_cluster'; continue; }
    bucket.clusters = clusters.length;
    for (const cluster of clusters) {
      const best = cluster.reduce((a, c) => (c.confidence > a.confidence ? c : a));
      const weight = Math.round(clamp01(cluster.reduce((s, f) => s + f.confidence, 0) / cluster.length) * 100) / 100;
      const since = iso(cluster.map(c => c.valid_from).reduce((min, d) => (d < min ? d : min))).slice(0, 10);
      out.clusters.push({ entity, pageId: Number(page.id), claim: best.fact, weight, since, source: sourceCell(cluster),
        facts: cluster.map(f => ({ id: Number(f.id), fact: f.fact, validFrom: iso(f.valid_from) })).sort((x, y) => x.id - y.id) });
    }
  }
  if (out.clusters.length > CONSOLIDATE_CLUSTER_LIMIT) { out.clusters.length = CONSOLIDATE_CLUSTER_LIMIT; out.truncated = true; }
  return out;
}

/** The exact native intent a cluster publishes (rebuilt identically by the verifier). */
export function takeIntent(sourceId: string, c: ClusterPlan): NativeIntent {
  return { operation: 'takes_add', slug: c.entity, params: { slug: c.entity, claim: c.claim, kind: 'fact', holder: CONSOLIDATE_HOLDER,
    weight: c.weight, since: c.since, ...(c.source ? { source: c.source } : {}), source_id: sourceId, request_id: c.requestId } };
}

interface LiveFact { id: number | string; fact: string; valid_from: Date | string; consolidated_into: number | string | null;
  consolidated_at: Date | string | null; active: boolean; valid_until: Date | string | null; visibility: string; entity_slug: string | null; }
/** Member facts with the active predicate evaluated at the transaction clock (listFactsByEntity's own). */
const liveFacts = (db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, ids: number[]) => db.executeRaw<LiveFact>(
  `SELECT id,fact,valid_from,consolidated_into,consolidated_at,valid_until,visibility,entity_slug,
      (expired_at IS NULL AND (valid_until IS NULL OR valid_until>now())) AS active
    FROM facts WHERE source_id=$1 AND id=ANY($2::bigint[])`, [sourceId, ids]);
/** Still the planned, active, unconsolidated world fact of this entity. */
function stillEligible(live: LiveFact | undefined, planned: PlannedFact, entity: string): boolean {
  return !!live && live.fact === planned.fact && iso(live.valid_from) === planned.validFrom && live.consolidated_at === null
    && live.active === true && live.visibility === 'world' && live.entity_slug === entity;
}
/** The page's canonical takes fence rows (both body sections), or null when the page is gone or a fence is unreadable. */
async function fenceRows(db: Pick<BrainEngine, 'executeRaw'>, pageId: number) {
  const [page] = await db.executeRaw<{ compiled_truth: string | null; timeline: string | null }>(
    'SELECT compiled_truth,timeline FROM pages WHERE id=$1 AND deleted_at IS NULL', [pageId]);
  if (!page) return null;
  const sets = [page.compiled_truth ?? '', page.timeline ?? ''].map(parseTakesFence);
  return sets.some(set => set.warnings.length) ? null : sets.flatMap(set => set.takes);
}
/**
 * A take that is CANONICAL on the cluster's page: its index row and a row of
 * the page's Markdown takes fence agree on (row_num, claim, kind, holder). An
 * index-only row (legacy direct INSERT) is not one: the next publication of the
 * page deletes it. Takes ids are stable while the fence row keeps its row_num
 * (publication upserts on (page_id, row_num)).
 */
async function canonicalTake(db: Pick<BrainEngine, 'executeRaw'>, c: ClusterPlan, opts: { rowNum?: number; holders?: string[] } = {}):
  Promise<{ id: number; rowNum: number } | null> {
  const fence = await fenceRows(db, c.pageId);
  if (!fence) return null;
  const rows = await db.executeRaw<{ id: number | string; row_num: number; claim: string; kind: string; holder: string }>(
    `SELECT id,row_num,claim,kind,holder FROM takes WHERE page_id=$1 AND claim=$2 AND kind='fact' AND holder=ANY($3::text[])
      ${opts.rowNum !== undefined ? 'AND row_num=$4' : ''} ORDER BY id`,
    opts.rowNum !== undefined ? [c.pageId, c.claim, opts.holders ?? REUSABLE_HOLDERS, opts.rowNum] : [c.pageId, c.claim, opts.holders ?? REUSABLE_HOLDERS]);
  for (const r of rows) {
    if (fence.some(t => t.rowNum === Number(r.row_num) && t.claim === r.claim && t.kind === r.kind && t.holder === r.holder)) {
      return { id: Number(r.id), rowNum: Number(r.row_num) };
    }
  }
  return null;
}

export async function runProtectedConsolidate(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  guard: PhaseFence, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const header = jobHeader('consolidate', b);
  let plan = await readPhaseArtifact<ConsolidatePlan>(raw, b.jobId, artifactFile('consolidate', PLAN));
  if (plan) assertHeader(plan, header);
  else {
    plan = await raw.transaction(async tx => {
      await guard.fence(tx, phase);
      const m = await measureConsolidate(tx, b.sourceId);
      const frozen: ConsolidatePlan = { ...header, rules: CONSOLIDATE_RULES, measuredAt: m.measuredAt, buckets: m.buckets, truncated: m.truncated,
        clusters: m.clusters.map((c, ordinal) => ({ ...c, ordinal,
          requestId: reservedRequestId(digest({ v: 1, job: b.requestId, phase: 'consolidate', entity: c.entity, facts: c.facts.map(f => f.id), claim: c.claim, ordinal })) })) };
      await writePhaseArtifact(tx, b.jobId, artifactFile('consolidate', PLAN), frozen);
      return frozen;
    });
  }
  const counts = { planned: plan.clusters.length, recorded: 0, consolidated: 0, reused: 0, published: 0, exceptions: 0,
    factsMarked: 0, boundsFilled: 0, boundsKept: 0 };
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  let auth: AuthInfo | undefined; let stopped = false;
  const record = (value: ClusterRecord) => raw.transaction(async tx => {
    await guard.fence(tx, phase);
    await writePhaseArtifact(tx, b.jobId, recordFile(value.ordinal), value);
    return value;
  });
  for (const c of plan.clusters) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const base: ClusterRecord = { ...header, ordinal: c.ordinal, requestId: c.requestId, state: 'superseded', published: false, takeId: null,
      rowNum: null, marked: [], filled: [], kept: [] };
    let done = await readPhaseArtifact<ClusterRecord>(raw, b.jobId, recordFile(c.ordinal));
    if (done) assertHeader(done, { ...header, ordinal: c.ordinal, requestId: c.requestId });
    else {
      if (Date.now() >= stopAt) { stopped = true; break; }
      const intent = takeIntent(b.sourceId, c);
      // An earlier claim may already have published this cluster's take.
      const prior = nativeReceiptState(await nativeReceipt(raw, b, c.requestId), b, intent);
      let take: { id: number; rowNum: number } | null = null; let published = prior !== 'absent';
      if (prior === 'absent') {
        phase = await prepareWorkerExecutionPhase(raw, permit);
        const gate = await raw.transaction(async tx => {
          await guard.fence(tx, phase);
          const live = new Map((await liveFacts(tx, b.sourceId, c.facts.map(f => f.id))).map(f => [Number(f.id), f]));
          if (c.facts.filter(f => stillEligible(live.get(f.id), f, c.entity)).length < 2) return { kind: 'superseded' as const };
          // An unreadable takes fence proves nothing about existing takes: never publish (a new take every cycle).
          if (await fenceRows(tx, c.pageId) === null) return { kind: 'unpublishable' as const };
          const reuse = await canonicalTake(tx, c);
          return reuse === null ? { kind: 'publish' as const } : { kind: 'reuse' as const, take: reuse };
        });
        if (gate.kind === 'superseded') { done = await record(base); }
        else if (gate.kind === 'unpublishable') done = await record({ ...base, state: 'unpublishable' });
        else if (gate.kind === 'reuse') take = gate.take;
        else if (!isSafeFenceCellText(c.claim) || c.claim.length > 500) done = await record({ ...base, state: 'unpublishable' });
      }
      if (!done && take === null) {
        // Publish (or resolve an earlier claim's receipt) under the worker's own principal.
        await guard.heartbeat();
        auth ??= await nativeWorkerAuth(raw, deps, b);
        const result = await publishNative(raw, auth, b, intent);
        published = true;
        if (result.state === 'pending') return { state: 'parked', reason: 'native_receipts_pending' };
        if (result.state === 'failed') done = await record({ ...base, state: 'publication_failed', published });
        else {
          // The committed take at its receipt row, or (a benign fence edit since) the page's canonical world take
          // with this claim; neither means the take is no longer canonical: an exception, never a guess.
          const rowNum = Number(result.receipt?.outcome?.row_num);
          take = (Number.isSafeInteger(rowNum) && rowNum > 0 ? await canonicalTake(raw, c, { rowNum, holders: [CONSOLIDATE_HOLDER] }) : null)
            ?? await canonicalTake(raw, c, { holders: [CONSOLIDATE_HOLDER] });
          if (!take) done = await record({ ...base, state: 'publication_failed', published });
        }
      }
      if (!done) {
        phase = await prepareWorkerExecutionPhase(raw, permit);
        const target = take!;
        done = await raw.transaction(async tx => {
          await guard.fence(tx, phase);
          // Publication locks the same page key: the target take cannot be removed while its facts are marked.
          await tx.lockPageKeys([{ sourceId: b.sourceId, slug: c.entity }]);
          const still = await canonicalTake(tx, c, { rowNum: target.rowNum });
          if (!still || still.id !== target.id) return writeRecord(tx, { ...base, published, takeId: target.id, rowNum: target.rowNum });
          const id = target.id;
          return withCoordinatedWrite(tx, [b.sourceId], async () => {
            const live = new Map((await liveFacts(tx, b.sourceId, c.facts.map(f => f.id))).map(f => [Number(f.id), f]));
            const marked = c.facts.filter(f => stillEligible(live.get(f.id), f, c.entity));
            if (marked.length < 2) return writeRecord(tx, { ...base, published, takeId: id, rowNum: target.rowNum });
            await tx.executeRaw(`UPDATE facts SET consolidated_at=now(),consolidated_into=$1
              WHERE source_id=$2 AND id=ANY($3::bigint[]) AND consolidated_at IS NULL`, [id, b.sourceId, marked.map(f => f.id)]);
            const chronological = [...marked].sort((x, y) => x.validFrom.localeCompare(y.validFrom) || x.id - y.id);
            const filled: ClusterRecord['filled'] = []; const kept: number[] = [];
            for (let i = 0; i < chronological.length - 1; i++) {
              const older = chronological[i]; const until = chronological[i + 1].validFrom;
              const hit = await tx.executeRaw(`UPDATE facts SET valid_until=$1::timestamptz WHERE source_id=$2 AND id=$3 AND valid_until IS NULL
                RETURNING id`, [until, b.sourceId, older.id]);
              if (hit.length) filled.push({ id: older.id, validUntil: until }); else kept.push(older.id);
            }
            return writeRecord(tx, { ...base, state: published ? 'consolidated' : 'reused', published, takeId: id, rowNum: target.rowNum,
              marked: marked.map(f => f.id), filled, kept });
          });
        });
      }
    }
    counts.recorded++;
    if (done.state === 'consolidated') counts.consolidated++;
    else if (done.state === 'reused') counts.reused++;
    else counts.exceptions++;
    if (done.published) counts.published++;
    counts.factsMarked += done.marked.length; counts.boundsFilled += done.filled.length; counts.boundsKept += done.kept.length;
    await guard.heartbeat();
  }
  const disposition: ConsolidateOutcome['disposition'] = !plan.clusters.length && !plan.truncated ? 'no_eligible'
    : !stopped && !plan.truncated && counts.exceptions === 0 && counts.recorded === counts.planned ? 'complete' : 'backlog';
  const outcome: ConsolidateOutcome = { ...phaseHeader('consolidate', b), disposition, ...counts };
  await raw.transaction(async tx => {
    await guard.fence(tx, phase);
    await writePhaseArtifact(tx, b.jobId, outcomeFile('consolidate', b.generation), outcome);
  });
  return { state: 'ran', disposition };

  async function writeRecord(tx: BrainEngine, value: ClusterRecord): Promise<ClusterRecord> {
    await writePhaseArtifact(tx, b.jobId, recordFile(value.ordinal), value);
    return value;
  }
}

/**
 * Read-only completion proof. True only for `complete` / `no_eligible` whose
 * claims still hold natively: every planned cluster recorded consolidated or
 * reused; a published take holds its exact committed `takes_add` receipt and
 * its take row carries the planned claim; every marked fact still points at
 * that take; every filled bound still holds; and a fresh eligibility
 * measurement in this transaction finds no eligible cluster (and no
 * truncation). A pending receipt parks; a contradicted record is
 * `phase_integrity`.
 */
export async function verifyProtectedConsolidate(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<ConsolidateOutcome>(tx, b.jobId, outcomeFile('consolidate', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('consolidate', b));
  const header = jobHeader('consolidate', b);
  const plan = await readPhaseArtifact<ConsolidatePlan>(tx, b.jobId, artifactFile('consolidate', PLAN));
  if (!plan) throw new PhaseIntegrityError();
  assertHeader(plan, header);
  if (!['complete', 'no_eligible'].includes(outcome.disposition) || plan.truncated) return false;
  if (outcome.disposition === 'no_eligible' && plan.clusters.length) throw new PhaseIntegrityError();
  for (const c of plan.clusters) {
    const rec = await readPhaseArtifact<ClusterRecord>(tx, b.jobId, recordFile(c.ordinal));
    if (!rec) return false;
    assertHeader(rec, { ...header, ordinal: c.ordinal, requestId: c.requestId });
    if (rec.state !== 'consolidated' && rec.state !== 'reused') return false;
    if (rec.published) {
      const state = nativeReceiptState(await nativeReceipt(tx, b, c.requestId), b, takeIntent(b.sourceId, c));
      if (state === 'pending') throw new WorkerTaskParkedError('native_receipts_pending');
      if (state !== 'committed') throw new PhaseIntegrityError();
    }
    // Re-proven against the page's canonical fence, never by row id alone: a take the fence no longer carries
    // at its recorded row (republished, edited, index-only) is not proven.
    if (rec.rowNum === null || rec.takeId === null) throw new PhaseIntegrityError();
    const take = await canonicalTake(tx, c, { rowNum: rec.rowNum });
    if (!take || take.id !== rec.takeId) return false;
    if (!rec.marked.every(id => c.facts.some(f => f.id === id))) throw new PhaseIntegrityError();
    const live = new Map((await liveFacts(tx, b.sourceId, rec.marked)).map(f => [Number(f.id), f]));
    for (const id of rec.marked) {
      const f = live.get(id);
      if (!f) return false;
      if (f.consolidated_into === null || Number(f.consolidated_into) !== rec.takeId) throw new PhaseIntegrityError();
    }
    for (const bound of rec.filled) {
      const f = live.get(bound.id);
      if (!f || f.valid_until === null || iso(f.valid_until) !== iso(bound.validUntil)) return false;
    }
  }
  const now = await measureConsolidate(tx, b.sourceId);
  return !now.truncated && now.clusters.length === 0;
}

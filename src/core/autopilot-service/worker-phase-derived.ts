/**
 * Protected derived-metadata phase adapters (Track D3): `resolve_symbol_edges`
 * and `recompute_emotional_weight`, finite and guarded, for the job's bound
 * source only.
 *
 * Both legacy phases are deterministic DB-to-DB derivations with no provider
 * call and no filesystem read, so a null checkout never suppresses them and a
 * checkout-backed source needs no filesystem work. They reuse the native
 * derivation and writer (symbol-resolver planChunkBatch/applyChunkBatchPlan;
 * computeEmotionalWeight with the phase's own settings parser, then
 * setEmotionalWeightBatch), one bounded batch per transaction. Every batch
 * transaction first runs the pump's PhaseFence (live permit + this claim's
 * cycle-lock acquisition + claimed job row, FOR SHARE). Writes are idempotent:
 * a re-run computes the same values and the writers skip unchanged rows.
 *
 * Scope (OWNER DECISION recorded in README): the legacy phases sweep every
 * source of the brain; a protected job is authorized for exactly one source,
 * so the adapters touch only that source's rows.
 *
 *  - resolve_symbol_edges: chunks of the source whose watermark is NULL or
 *    older than EDGE_EXTRACTOR_VERSION_TS, with id <= the high-water chunk id
 *    measured at walk start, keyset by id in BATCH_SIZE windows, at most
 *    SYMBOL_CHUNK_LIMIT per claim (the legacy per-invocation bound). The
 *    watermark itself is the cross-claim resume point.
 *  - recompute_emotional_weight: every page of the source (soft-deleted ones
 *    included, as the legacy batch query reads them), keyset by slug
 *    in EMOTION_BATCH windows, at most EMOTION_PAGE_LIMIT per claim; a walk that
 *    stops early is `backlog` and the next job resumes after its cursor.
 *
 * Verifiers re-measure the CURRENT state in the completion transaction instead
 * of trusting the walk: symbol edges verify only when no stale chunk at or
 * below the recorded high-water remains and every edge of the chunks THIS job
 * walked carries exactly what the shared derivation computes now (chunks
 * walked by earlier jobs are covered only by their watermark, not re-derived);
 * emotional weight verifies only when the recorded settings snapshot is still
 * the settings and no page of the source has a stored weight that differs from
 * the derivation. Every writer transaction also re-checks the bound source
 * (incarnation, not archived) FOR SHARE.
 * Not proven is `false`; contradictions of the header throw phase_integrity.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { stableJson } from '../persistence/digest.ts';
import { applyChunkBatchPlan, BATCH_SIZE, EDGE_EXTRACTOR_VERSION_TS, planChunkBatch, RESOLUTION_KEYS } from '../chunkers/symbol-resolver.ts';
import { computeEmotionalWeight } from '../cycle/emotional-weight.ts';
import { parseEmotionalWeightSettings, readEmotionalWeightSettingsSnapshot, type EmotionalWeightSettings } from '../cycle/recompute-emotional-weight.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, PhaseIntegrityError, PHASE_ARTIFACT_PREFIX, readPhaseArtifact,
  writePhaseArtifact, type PhaseFence, type PhaseHeader, type ProtectedPhase } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

export const SYMBOL_CHUNK_LIMIT = BATCH_SIZE * 10;
export const EMOTION_PAGE_LIMIT = 2000;
const EMOTION_BATCH = 250;
/** Largest source whose emotional weights the completion verifier re-proves in one transaction. */
export const EMOTION_VERIFY_LIMIT = 20_000;
const VERIFY_WINDOW = 1000;
const DEADLINE_MARGIN_MS = 60_000;

/**
 * The bound source is still the claimed incarnation and not archived. `lock`
 * (writer transactions only; a READ ONLY verifier cannot take row locks) holds
 * the source row FOR SHARE, so a topology change cannot commit under the batch.
 */
async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>, lock = false): Promise<void> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>(
    `SELECT incarnation,archived FROM sources WHERE id=$1${lock ? ' FOR SHARE' : ''}`, [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
}
const stopAt = (b: Readonly<WorkerExecutionBinding>) => b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
const count = (n: unknown) => Number(n ?? 0);

/** Records this generation's outcome in a fenced transaction. */
async function finish(raw: BrainEngine, guard: PhaseFence, permit: WorkerExecutionPermit, phase: ProtectedPhase,
  b: Readonly<WorkerExecutionBinding>, outcome: PhaseHeader & { disposition: string }): Promise<PhaseRunResult> {
  const live = await prepareWorkerExecutionPhase(raw, permit);
  await raw.transaction(async tx => {
    await guard.fence(tx, live);
    await liveSource(tx, b, true);
    await writePhaseArtifact(tx, b.jobId, outcomeFile(phase, b.generation), outcome);
  });
  return { state: 'ran', disposition: outcome.disposition };
}

// ── resolve_symbol_edges ────────────────────────────────────────────────

export interface SymbolEdgesOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog';
  extractorVersion: string;
  /** Highest chunk id of the source when the walk started; later chunks are the next walk's. */
  highWater: number;
  walked: number[];
  examined: number; resolved: number; ambiguous: number; unmatched: number;
}
const STALE = `(cc.edges_backfilled_at IS NULL OR cc.edges_backfilled_at < $2::timestamptz)`;

export async function runProtectedResolveSymbolEdges(raw: BrainEngine, permit: WorkerExecutionPermit, guard: PhaseFence,
  signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  const [{ hw }] = await raw.executeRaw<{ hw: number | string | null }>(`SELECT COALESCE(max(cc.id),0) AS hw
    FROM content_chunks cc JOIN pages p ON p.id=cc.page_id WHERE p.source_id=$1`, [b.sourceId]);
  const highWater = count(hw);
  const outcome: SymbolEdgesOutcome = { ...phaseHeader('resolve_symbol_edges', b), disposition: 'backlog',
    extractorVersion: EDGE_EXTRACTOR_VERSION_TS, highWater, walked: [], examined: 0, resolved: 0, ambiguous: 0, unmatched: 0 };
  let after = 0; let reachedEnd = false;
  while (outcome.walked.length < SYMBOL_CHUNK_LIMIT && Date.now() < stopAt(b)) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const want = Math.min(BATCH_SIZE, SYMBOL_CHUNK_LIMIT - outcome.walked.length);
    // Fresh outside-transaction credential/permit preparation per bounded window.
    const live = await prepareWorkerExecutionPhase(raw, permit);
    const batch = await raw.transaction(async tx => {
      await guard.fence(tx, live);
      await liveSource(tx, b, true);
      // Locked: a concurrent re-chunk cannot delete or rewrite a chunk mid-batch.
      const chunks = (await tx.executeRaw<{ id: number | string; page_id: number | string }>(`SELECT cc.id,cc.page_id
          FROM content_chunks cc JOIN pages p ON p.id=cc.page_id
         WHERE p.source_id=$1 AND ${STALE} AND cc.id>$3 AND cc.id<=$4
         ORDER BY cc.id LIMIT $5 FOR UPDATE OF cc`, [b.sourceId, EDGE_EXTRACTOR_VERSION_TS, after, highWater, want]))
        .map(c => ({ id: Number(c.id), page_id: Number(c.page_id) }));
      if (!chunks.length) return null;
      const plan = await planChunkBatch(tx, b.sourceId, chunks);
      // Exclusive: every edge ends with exactly its current outcome's keys.
      await applyChunkBatchPlan(tx, plan, { exclusive: true });
      return { chunks, plan };
    });
    if (!batch) { reachedEnd = true; break; }
    outcome.walked.push(...batch.chunks.map(c => c.id));
    outcome.examined += batch.plan.edgesExamined; outcome.unmatched += batch.plan.edgesUnmatched;
    outcome.resolved += batch.plan.toResolve.length; outcome.ambiguous += batch.plan.toAmbiguous.length;
    after = batch.chunks[batch.chunks.length - 1].id;
    await guard.heartbeat();
    if (batch.chunks.length < want) { reachedEnd = true; break; }
  }
  if (!reachedEnd) {
    reachedEnd = !(await raw.executeRaw(`SELECT 1 FROM content_chunks cc JOIN pages p ON p.id=cc.page_id
      WHERE p.source_id=$1 AND ${STALE} AND cc.id>$3 AND cc.id<=$4 LIMIT 1`, [b.sourceId, EDGE_EXTRACTOR_VERSION_TS, after, highWater])).length;
  }
  outcome.disposition = reachedEnd ? 'complete' : 'backlog';
  return finish(raw, guard, permit, 'resolve_symbol_edges', b, outcome);
}

const sameIds = (a: unknown, want: number[]) => Array.isArray(a) && a.length === want.length
  && [...a].map(Number).sort((x, y) => x - y).join() === [...want].sort((x, y) => x - y).join();
type Want = { kind: 'resolved'; chunkId: number } | { kind: 'ambiguous'; candidateIds: number[] } | { kind: 'unresolved' };
/** The metadata carries EXACTLY this outcome: no other resolution key beside it, none at all when unresolved. */
export function resolutionIsExactly(meta: Record<string, unknown>, want: Want): boolean {
  const present = RESOLUTION_KEYS.filter(k => k in meta);
  if (want.kind === 'resolved') return present.join() === 'resolved_chunk_id' && meta.resolved_chunk_id === want.chunkId;
  if (want.kind === 'ambiguous') return present.join() === 'ambiguous,candidates' && meta.ambiguous === true && sameIds(meta.candidates, want.candidateIds);
  return present.length === 0;
}

/**
 * Read-only completion proof: a complete walk under the current extractor
 * version, no stale chunk of the source at or below the recorded high-water,
 * and every walked chunk that still exists carries exactly the resolution the
 * shared derivation computes now (a re-chunk or re-sync since is "not proven").
 */
export async function verifyProtectedResolveSymbolEdges(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<SymbolEdgesOutcome>(tx, b.jobId, outcomeFile('resolve_symbol_edges', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('resolve_symbol_edges', b));
  if (outcome.disposition !== 'complete' || outcome.extractorVersion !== EDGE_EXTRACTOR_VERSION_TS) return false;
  if (!Number.isSafeInteger(outcome.highWater) || !Array.isArray(outcome.walked) || outcome.walked.length > SYMBOL_CHUNK_LIMIT
    || !outcome.walked.every(id => Number.isSafeInteger(id) && id > 0 && id <= outcome.highWater)
    || new Set(outcome.walked).size !== outcome.walked.length) throw new PhaseIntegrityError();
  await liveSource(tx, b);
  const stale = await tx.executeRaw(`SELECT 1 FROM content_chunks cc JOIN pages p ON p.id=cc.page_id
    WHERE p.source_id=$1 AND ${STALE} AND cc.id<=$3 LIMIT 1`, [b.sourceId, EDGE_EXTRACTOR_VERSION_TS, outcome.highWater]);
  if (stale.length) return false;
  for (let i = 0; i < outcome.walked.length; i += BATCH_SIZE) {
    const chunks = (await tx.executeRaw<{ id: number | string; page_id: number | string }>(`SELECT cc.id,cc.page_id
        FROM content_chunks cc JOIN pages p ON p.id=cc.page_id WHERE p.source_id=$1 AND cc.id=ANY($2::int[]) ORDER BY cc.id`,
    [b.sourceId, outcome.walked.slice(i, i + BATCH_SIZE)])).map(c => ({ id: Number(c.id), page_id: Number(c.page_id) }));
    if (!chunks.length) continue;
    const plan = await planChunkBatch(tx, b.sourceId, chunks);
    const wants = new Map<number, Want>([
      ...plan.toResolve.map(r => [r.edgeId, { kind: 'resolved', chunkId: r.chunkId }] as [number, Want]),
      ...plan.toAmbiguous.map(a => [a.edgeId, { kind: 'ambiguous', candidateIds: a.candidateIds }] as [number, Want]),
      ...plan.unmatchedEdgeIds.map(id => [id, { kind: 'unresolved' }] as [number, Want])]);
    if (wants.size !== plan.edgesExamined) throw new PhaseIntegrityError();
    if (!wants.size) continue;
    const rows = await tx.executeRaw<{ id: number | string; edge_metadata: Record<string, unknown> | null }>(
      'SELECT id,edge_metadata FROM code_edges_symbol WHERE id=ANY($1::int[])', [[...wants.keys()]]);
    if (rows.length !== wants.size) return false;
    // EVERY edge of every walked chunk, unmatched ones included.
    for (const r of rows) if (!resolutionIsExactly(r.edge_metadata ?? {}, wants.get(Number(r.id))!)) return false;
  }
  return true;
}

// ── recompute_emotional_weight ──────────────────────────────────────────

export interface EmotionalWeightOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog';
  settings: EmotionalWeightSettings;
  cursorStart: string; nextAfter: string | null;
  evaluated: number; updated: number;
}
interface WeightRow { slug: string; source_id: string; weight: number }

/**
 * One keyset window of the source's pages with the phase's inputs, weighed: the legacy
 * batchLoadEmotionalInputs shape (all pages incl. soft-deleted, DISTINCT tags, active takes only), scoped to one source.
 */
export async function weighWindow(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, after: string, limit: number,
  settings: EmotionalWeightSettings): Promise<WeightRow[]> {
  const rows = await db.executeRaw<{ slug: string; tags: string[] | null; takes: unknown }>(`WITH batch AS (
      SELECT id,slug FROM pages WHERE source_id=$1 AND slug>$2 ORDER BY slug LIMIT $3
    ), page_tags AS (
      SELECT t.page_id,array_agg(DISTINCT t.tag) AS tags FROM tags t JOIN batch ON batch.id=t.page_id GROUP BY t.page_id
    ), page_takes AS (
      SELECT k.page_id,json_agg(json_build_object('holder',k.holder,'weight',k.weight,'kind',k.kind,'active',k.active)) AS takes
        FROM takes k JOIN batch ON batch.id=k.page_id WHERE k.active=TRUE GROUP BY k.page_id
    )
    SELECT batch.slug,COALESCE(pt.tags,ARRAY[]::text[]) AS tags,COALESCE(pk.takes,'[]'::json) AS takes
      FROM batch LEFT JOIN page_tags pt ON pt.page_id=batch.id LEFT JOIN page_takes pk ON pk.page_id=batch.id
     ORDER BY batch.slug`, [sourceId, after, limit]);
  const parsed = parseEmotionalWeightSettings(settings);
  return rows.map(r => ({ slug: r.slug, source_id: sourceId, weight: computeEmotionalWeight(
    { tags: r.tags ?? [], takes: (typeof r.takes === 'string' ? JSON.parse(r.takes) : r.takes ?? []) as never },
    parsed) }));
}
/** Rows whose stored weight differs, by the writer's own predicate (REAL, IS DISTINCT FROM). */
async function weightDrift(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, rows: WeightRow[]): Promise<number> {
  if (!rows.length) return 0;
  const [r] = await db.executeRaw<{ n: number | string }>(`SELECT count(*) AS n
    FROM unnest($1::text[],$2::real[]) AS u(slug,weight) JOIN pages p ON p.source_id=$3 AND p.slug=u.slug
    WHERE p.emotional_weight IS DISTINCT FROM u.weight`, [rows.map(w => w.slug), rows.map(w => w.weight), sourceId]);
  return count(r?.n);
}

/**
 * Resume point: the latest earlier `backlog` outcome of this client/source/
 * incarnation. A corrupt or foreign prior artifact is that job's problem: the
 * walk restarts at the beginning rather than blocking every later job.
 */
async function priorCursor(db: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<string> {
  const pattern = `${PHASE_ARTIFACT_PREFIX}recompute_emotional_weight.outcome.g`.replace(/[\\%_]/g, '\\$&') + '%';
  const rows = await db.executeRaw<{ job_id: number; filename: string }>(`SELECT a.job_id,a.filename FROM minion_attachments a
      JOIN minion_jobs j ON j.id=a.job_id
     WHERE j.id<$1 AND j.queue=$2 AND j.name='autopilot-cycle' AND j.submission_authority->>'clientId'=$3
       AND j.submission_authority->>'sourceId'=$4 AND j.submission_authority->>'sourceIncarnation'=$5
       AND a.filename LIKE $6 ESCAPE '\\'
     ORDER BY j.id DESC,a.id DESC LIMIT 1`,
  [b.jobId, b.queue, b.clientId, b.sourceId, b.sourceIncarnation, pattern]);
  if (!rows.length) return '';
  const jobId = Number(rows[0].job_id);
  try {
    const prior = await readPhaseArtifact<EmotionalWeightOutcome>(db, jobId, rows[0].filename);
    assertHeader(prior, { version: 1, phase: 'recompute_emotional_weight', jobId, sourceId: b.sourceId, sourceIncarnation: b.sourceIncarnation });
    return prior?.disposition === 'backlog' && typeof prior.nextAfter === 'string' ? prior.nextAfter : '';
  } catch (error) {
    if (error instanceof PhaseIntegrityError) return '';
    throw error;
  }
}

export async function runProtectedRecomputeEmotionalWeight(raw: BrainEngine, permit: WorkerExecutionPermit, guard: PhaseFence,
  signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  await liveSource(raw, b);
  const settings = await readEmotionalWeightSettingsSnapshot(raw); // one statement: one consistent snapshot
  const cursorStart = await priorCursor(raw, b);
  let after = cursorStart; let evaluated = 0; let updated = 0; let reachedEnd = false;
  while (evaluated < EMOTION_PAGE_LIMIT && Date.now() < stopAt(b)) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const want = Math.min(EMOTION_BATCH, EMOTION_PAGE_LIMIT - evaluated);
    const live = await prepareWorkerExecutionPhase(raw, permit);
    const window = await raw.transaction(async tx => {
      await guard.fence(tx, live);
      await liveSource(tx, b, true);
      const rows = await weighWindow(tx, b.sourceId, after, want, settings);
      // Composite-keyed (slug, bound source) and skips unchanged rows: idempotent.
      return { rows, changed: rows.length ? await tx.setEmotionalWeightBatch(rows) : 0 };
    });
    evaluated += window.rows.length; updated += window.changed;
    if (window.rows.length) after = window.rows[window.rows.length - 1].slug;
    await guard.heartbeat();
    if (window.rows.length < want) { reachedEnd = true; break; }
  }
  if (!reachedEnd && evaluated >= EMOTION_PAGE_LIMIT) {
    reachedEnd = !(await raw.executeRaw('SELECT 1 FROM pages WHERE source_id=$1 AND slug>$2 LIMIT 1', [b.sourceId, after])).length;
  }
  const outcome: EmotionalWeightOutcome = { ...phaseHeader('recompute_emotional_weight', b), disposition: reachedEnd ? 'complete' : 'backlog',
    settings, cursorStart, nextAfter: reachedEnd ? null : after, evaluated, updated };
  return finish(raw, guard, permit, 'recompute_emotional_weight', b, outcome);
}

/**
 * Read-only completion proof: a walk that reached the end of the source, the
 * settings it weighed with are still the settings, and every page of the
 * source (re-weighed now, from current tags and takes) stores exactly that
 * weight. Earlier windows of a resumed walk are covered by the same re-measure.
 * Sources above EMOTION_VERIFY_LIMIT pages never verify (OWNER DECISION, README).
 */
export async function verifyProtectedRecomputeEmotionalWeight(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<EmotionalWeightOutcome>(tx, b.jobId, outcomeFile('recompute_emotional_weight', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('recompute_emotional_weight', b));
  if (outcome.disposition !== 'complete') return false;
  await liveSource(tx, b);
  // Bounded statements in a long read-only proof (only when no timeout is set),
  // restored afterwards: later verifiers and the completion writes in the same
  // transaction must not inherit it.
  const [{ prior }] = await tx.executeRaw<{ prior: string }>("SELECT current_setting('statement_timeout') AS prior");
  const bounded = prior === '0';
  if (bounded) await tx.executeRaw("SELECT set_config('statement_timeout','5000ms',true)");
  let failed = false;
  try {
    // One statement: the pair compared is a pair that existed (never a torn read).
    if (stableJson(await readEmotionalWeightSettingsSnapshot(tx)) !== stableJson(outcome.settings)) return false;
    let after = ''; let seen = 0;
    for (;;) {
      const rows = await weighWindow(tx, b.sourceId, after, VERIFY_WINDOW, outcome.settings);
      seen += rows.length;
      if (seen > EMOTION_VERIFY_LIMIT) return false;
      if (await weightDrift(tx, b.sourceId, rows) > 0) return false;
      if (rows.length < VERIFY_WINDOW) return true;
      after = rows[rows.length - 1].slug;
    }
  } catch (error) { failed = true; throw error; }
  finally {
    // An aborted transaction cannot accept the restore; its rollback discards the setting anyway.
    if (bounded) {
      try { await tx.executeRaw("SELECT set_config('statement_timeout',$1,true)", [prior]); }
      catch (error) { if (!failed) throw error; }
    }
  }
}

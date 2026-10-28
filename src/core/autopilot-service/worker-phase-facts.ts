/**
 * Protected `extract_facts` phase adapter: fence → facts-index reconciliation for
 * one bound source, finite and guarded, never the legacy destructive wipe.
 *
 * Under the deployment writer guard the facts index is a canonical projection
 * of each page's Markdown fence, written atomically by publication. Drift can
 * still exist (pre-cutover rows, legacy writers). This adapter walks the
 * source's live pages in bounded keyset windows, compares each page's stored
 * index with the exact rows publication would project, and repairs a drifted
 * page with the SAME projection (`applyCanonicalFactRows`: expire-and-detach,
 * never delete) inside one transaction that re-proves the live worker permit,
 * locks the page key, compare-and-sets the observed revision and holds the
 * coordinated write capability. `cli:`-origin rows are preserved as the legacy
 * phase preserved them (#1928).
 *
 * Genuine skips and gaps are explicit dispositions, never success:
 *  - a checkout-backed source (local_path) is `unmigrated_checkout`: the
 *    phantom-redirect pre-pass and canonical-file checks need filesystem
 *    publication that is not migrated here; checkoutless sources (production)
 *    have no phantom pass by construction, so it is a genuine skip there.
 *  - the legacy empty-fence guard (pending v0.32.2 backfill rows) only ever
 *    counts checkout-backed sources (#2763), so it cannot fire here.
 *  - a walk that does not cover the whole source in this claim is `backlog`;
 *    the next job resumes after the recorded cursor.
 * Embeddings are not computed here: publication's projection inserts with no
 * vector, and embedding maintenance owns vectors.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { withCoordinatedWrite } from '../persistence/context.ts';
import { applyCanonicalFactRows, compileCanonicalFactRows, type CanonicalFactRow } from '../persistence/canonical-projections.ts';
import { upsertExtractRollup } from '../extract/rollup-writer.ts';
import { assertWorkerExecutionPhase, prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit, type WorkerExecutionPhasePermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, PhaseIntegrityError, PHASE_ARTIFACT_PREFIX, readPhaseArtifact,
  writePhaseArtifact, type PhaseHeader } from './worker-phase-contract.ts';

export const FACTS_PAGE_LIMIT = 2000;
const FACTS_BATCH = 100;
const DEADLINE_MARGIN_MS = 60_000;
/** Non-fence origins the legacy reconcile never touched (#1928). */
const PRESERVED_SOURCE_PREFIXES = ['cli:'] as const;

type PageDisposition = 'in_sync' | 'repaired' | 'non_authoritative' | 'superseded' | 'repair_refused';
interface PageEntry { slug: string; revision: string | null; d: PageDisposition; }
export interface FactsOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog' | 'unmigrated_checkout';
  walkStartedAt: string; cursorStart: string; nextAfter: string | null; repaired: number; pages: PageEntry[];
}

interface IndexedRow {
  row_num: number | string; fact: string; visibility: string; kind: string; notability: string; context: string | null;
  source: string | null; confidence: number | string | null; claim_metric: string | null; claim_value: number | string | null;
  claim_unit: string | null; claim_period: string | null; valid_from: Date | string | null; valid_until: Date | string | null;
  expired_at: Date | string | null;
}
const indexedRows = (db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, slug: string) => db.executeRaw<IndexedRow>(
  `SELECT row_num,fact,visibility,kind,notability,context,source,confidence,claim_metric,claim_value,claim_unit,claim_period,
      valid_from,valid_until,expired_at
    FROM facts WHERE source_id=$1 AND source_markdown_slug=$2 AND row_num IS NOT NULL ORDER BY row_num,id`, [sourceId, slug]);

const preserved = (row: IndexedRow) => PRESERVED_SOURCE_PREFIXES.some(p => (row.source ?? '').startsWith(p));
const time = (value: Date | string | null | undefined) => value == null ? null : new Date(value).getTime();
/** Same fields publication's projection writes; struck-row dates compare by NULL-ness (they are stamped "today"). */
function sameAttributes(d: CanonicalFactRow, e: IndexedRow): boolean {
  const num = (v: number | string | null | undefined) => v == null ? null : Number(v);
  return d.kind === e.kind && d.notability === e.notability && (d.context ?? null) === (e.context ?? null)
    && (d.source ?? null) === (e.source ?? null)
    && (typeof d.confidence !== 'number' || e.confidence != null && Math.abs(d.confidence - Number(e.confidence)) <= 1e-6)
    && (d.claim_metric ?? null) === (e.claim_metric ?? null) && num(d.claim_value) === num(e.claim_value)
    && (d.claim_unit ?? null) === (e.claim_unit ?? null) && (d.claim_period ?? null) === (e.claim_period ?? null)
    && (d.valid_until == null) === (e.valid_until == null) && (d.expired_at == null) === (e.expired_at == null)
    && (d.valid_from == null || time(d.valid_from) === time(e.valid_from));
}
/** in_sync: the projection would change nothing. blocked: a preserved row holds a fence row position. */
export function factIndexDrift(desired: readonly CanonicalFactRow[], existing: readonly IndexedRow[]): 'in_sync' | 'drift' | 'blocked' {
  const byRow = new Map<number, IndexedRow>();
  for (const row of existing) byRow.set(Number(row.row_num), row);
  if (desired.some(d => { const e = byRow.get(d.row_num); return e !== undefined && preserved(e); })) return 'blocked';
  for (const e of existing) {
    if (preserved(e)) continue;
    if (!desired.some(d => d.row_num === Number(e.row_num) && d.fact === e.fact && d.visibility === e.visibility)) return 'drift';
  }
  for (const d of desired) {
    const e = byRow.get(d.row_num);
    if (!e || e.fact !== d.fact || e.visibility !== d.visibility || !sameAttributes(d, e)) return 'drift';
  }
  return 'in_sync';
}
/** Exact publication rows, or null when the canonical bodies cannot be projected losslessly. */
function compile(page: { compiled_truth: string; timeline?: string | null }, slug: string, sourceId: string): CanonicalFactRow[] | null {
  try { return compileCanonicalFactRows({ compiled_truth: page.compiled_truth, timeline: page.timeline ?? '' }, slug, sourceId); }
  catch (error) { if (error instanceof OperationError && error.code === 'invalid_params') return null; throw error; }
}

async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>) {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean; local_path: string | null }>(
    'SELECT incarnation,archived,local_path FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  return source;
}

/** Resume point: the latest earlier outcome of this client/source/incarnation that stopped on backlog. */
async function priorCursor(db: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<string> {
  const rows = await db.executeRaw<{ job_id: number; filename: string }>(`SELECT a.job_id,a.filename FROM minion_attachments a
      JOIN minion_jobs j ON j.id=a.job_id
     WHERE j.id<$1 AND j.queue=$2 AND j.name='autopilot-cycle' AND j.submission_authority->>'clientId'=$3
       AND j.submission_authority->>'sourceId'=$4 AND j.submission_authority->>'sourceIncarnation'=$5
       AND a.filename LIKE $6
     ORDER BY j.id DESC,a.id DESC LIMIT 1`,
  [b.jobId, b.queue, b.clientId, b.sourceId, b.sourceIncarnation, `${PHASE_ARTIFACT_PREFIX}extract_facts.outcome.g%`]);
  if (!rows.length) return '';
  const prior = await readPhaseArtifact<FactsOutcome>(db, Number(rows[0].job_id), rows[0].filename);
  return prior?.disposition === 'backlog' && typeof prior.nextAfter === 'string' ? prior.nextAfter : '';
}

async function reconcilePage(raw: BrainEngine, phase: WorkerExecutionPhasePermit, sourceId: string, slug: string): Promise<PageEntry> {
  const snapshot = await raw.readPageSnapshot(slug, { sourceId });
  if (!snapshot) return { slug, revision: null, d: 'superseded' };
  const desired = compile(snapshot.page, slug, sourceId);
  if (!desired) return { slug, revision: snapshot.revision, d: 'non_authoritative' };
  const drift = factIndexDrift(desired, await indexedRows(raw, sourceId, slug));
  if (drift !== 'drift') return { slug, revision: snapshot.revision, d: drift === 'in_sync' ? 'in_sync' : 'non_authoritative' };
  try {
    const d = await raw.transaction(async (tx): Promise<PageDisposition> => {
      await assertWorkerExecutionPhase(tx, phase);
      await tx.lockPageKeys([{ sourceId, slug }]);
      const current = await tx.readPageSnapshot(slug, { sourceId });
      if (!current || current.revision !== snapshot.revision || current.sourceIncarnation !== snapshot.sourceIncarnation) return 'superseded';
      const rows = compile(current.page, slug, sourceId);
      if (!rows) return 'non_authoritative';
      const now = factIndexDrift(rows, await indexedRows(tx, sourceId, slug));
      if (now !== 'drift') return now === 'in_sync' ? 'in_sync' : 'non_authoritative';
      await withCoordinatedWrite(tx, [sourceId], () => applyCanonicalFactRows(tx, rows, slug, sourceId,
        { preserveSourcePrefixes: PRESERVED_SOURCE_PREFIXES }));
      // The projection must leave nothing a re-run would change.
      if (factIndexDrift(rows, await indexedRows(tx, sourceId, slug)) !== 'in_sync') throw new PhaseIntegrityError();
      return 'repaired';
    });
    return { slug, revision: snapshot.revision, d };
  } catch (error) {
    // Permit, deadline, integrity and abort failures stop the phase; a guarded
    // database refusal of one page (e.g. a recorded withdrawal) is recorded.
    if (error instanceof PhaseIntegrityError || error instanceof OperationError
      || (error as { name?: string })?.name === 'AbortError') throw error;
    return { slug, revision: snapshot.revision, d: 'repair_refused' };
  }
}

export interface PhaseRunResult { state: 'ran' | 'parked'; disposition?: string; reason?: string; }

export async function runProtectedExtractFacts(raw: BrainEngine, permit: WorkerExecutionPermit, heartbeat: () => Promise<void>,
  signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const source = await liveSource(raw, b);
  const [{ now }] = await raw.executeRaw<{ now: Date | string }>('SELECT clock_timestamp() AS now');
  const base = { ...phaseHeader('extract_facts', b), walkStartedAt: new Date(now).toISOString(),
    repaired: 0, cursorStart: '', nextAfter: null, pages: [] as PageEntry[] };
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const finish = async (outcome: FactsOutcome): Promise<PhaseRunResult> => {
    await raw.transaction(async tx => {
      await assertWorkerExecutionPhase(tx, phase);
      await writePhaseArtifact(tx, b.jobId, outcomeFile('extract_facts', b.generation), outcome);
    });
    return { state: 'ran', disposition: outcome.disposition };
  };
  if (source.local_path) return finish({ ...base, disposition: 'unmigrated_checkout' });
  const cursorStart = await priorCursor(raw, b);
  const pages: PageEntry[] = [];
  let after = cursorStart; let reachedEnd = false;
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  while (pages.length < FACTS_PAGE_LIMIT && Date.now() < stopAt) {
    signal?.throwIfAborted();
    if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
    const want = Math.min(FACTS_BATCH, FACTS_PAGE_LIMIT - pages.length);
    const batch = await raw.executeRaw<{ slug: string }>(
      'SELECT slug FROM pages WHERE source_id=$1 AND deleted_at IS NULL AND slug>$2 ORDER BY slug LIMIT $3', [b.sourceId, after, want]);
    if (!batch.length) { reachedEnd = true; break; }
    // Fresh outside-transaction credential/permit preparation per bounded window.
    phase = await prepareWorkerExecutionPhase(raw, permit);
    for (const { slug } of batch) {
      signal?.throwIfAborted();
      pages.push(await reconcilePage(raw, phase, b.sourceId, slug));
      after = slug;
    }
    await heartbeat();
    if (batch.length < want) { reachedEnd = true; break; }
  }
  const complete = reachedEnd && cursorStart === '';
  const outcome: FactsOutcome = { ...base, cursorStart, pages, repaired: pages.filter(p => p.d === 'repaired').length,
    disposition: complete ? 'complete' : 'backlog', nextAfter: reachedEnd ? null : after };
  await upsertExtractRollup(raw, { kind: 'facts.fence', source_id: b.sourceId, cost_delta: 0, round_completed_delta: 1, halt_delta: 0 });
  return finish(outcome);
}

/**
 * Read-only completion proof (inside the completion READ ONLY savepoint). True
 * only for a complete whole-source walk whose claims still hold natively:
 * the source is still checkoutless; every live page
 * not in the walk was published after it started; every in-sync/repaired page
 * either still projects with no drift at its recorded revision or has since
 * been republished (publication projects atomically). Drift at an unchanged
 * revision is an integrity failure, never a quiet false.
 */
export async function verifyProtectedExtractFacts(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<FactsOutcome>(tx, b.jobId, outcomeFile('extract_facts', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('extract_facts', b));
  if (outcome.disposition !== 'complete' || !Array.isArray(outcome.pages) || outcome.pages.length > FACTS_PAGE_LIMIT) return false;
  const source = await liveSource(tx, b);
  if (source.local_path) return false;
  if (outcome.pages.some(p => p.d === 'repair_refused')) return false;
  const walked = outcome.pages.map(p => p.slug);
  if (new Set(walked).size !== walked.length) throw new PhaseIntegrityError();
  const [uncovered] = await tx.executeRaw<{ n: string | number }>(`SELECT count(*) AS n FROM pages
    WHERE source_id=$1 AND deleted_at IS NULL AND NOT (slug=ANY($2::text[])) AND updated_at<$3::timestamptz`,
  [b.sourceId, walked, outcome.walkStartedAt]);
  if (Number(uncovered.n) > 0) return false;
  for (const entry of outcome.pages) {
    if (entry.d !== 'in_sync' && entry.d !== 'repaired') continue;
    const snapshot = await tx.readPageSnapshot(entry.slug, { sourceId: b.sourceId });
    if (!snapshot || snapshot.revision !== entry.revision) continue; // republished: projected atomically
    const desired = compile(snapshot.page, entry.slug, b.sourceId);
    if (!desired || factIndexDrift(desired, await indexedRows(tx, b.sourceId, entry.slug)) !== 'in_sync') throw new PhaseIntegrityError();
  }
  return true;
}

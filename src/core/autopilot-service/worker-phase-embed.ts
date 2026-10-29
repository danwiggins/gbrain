/**
 * Protected `embed` cycle phase (Track D6): a VERIFIER over the existing native
 * embedding maintenance, not a second embedding writer.
 *
 * Native routes measured before building: the legacy cycle phase
 * (cycle.ts runPhaseEmbed -> runEmbedCore stale) embeds every stale chunk of the
 * brain through the gateway outside the persistence journal. In the protected
 * deployment that work is already owned elsewhere: every native publication
 * queues an `embedding` persistence effect (effect-journal.ts), operator
 * retrieval maintenance enrolls `protocol_activation` pages (B6), and the
 * protected `embed-backfill` job drains those effects under its source-job
 * BudgetTracker (worker-runtime-binding.ts createWorkerEmbeddingPump; its
 * completion is freshness 'none'). This adapter therefore makes NO provider
 * call and writes no vector. It measures, inside the fenced transaction:
 *
 *  - the bound source's open embedding effects (queued/running) and the pages
 *    whose embedding effects the native pump committed since this job started
 *    (the pages enrolled and installed during this claim);
 *  - pending page projection jobs of the source's live pages;
 *  - B6's strict installed-vector proof (`readReadiness`) for the bound source
 *    under the live configured profile: every sealed chunk has a non-null
 *    vector in the active column with the profile's dimensions, the exact
 *    model, embedded_text_hash = md5(chunk_text) and embedded_at set, and every
 *    sealed page with chunks carries the profile signature.
 *
 * B6's proof covers markdown pages; unverified chunks of live NON-markdown
 * pages are counted with the same strict predicate (`verifiedSql`).
 *
 * Dispositions: `no_stale_work` (nothing pending, proof holds, nothing
 * committed during the claim: the genuine skip) and `installed` (the same,
 * with committed pages re-proven chunk by chunk) verify. `native_pending`
 * (open effects or projection jobs: the native pump's work), `stale_unenrolled`
 * (unverified chunks with no enrolled effect: B6 rebuild territory),
 * `unsupported_kind_unverified` (a non-markdown page with an unverified chunk)
 * and `embedding_unconfigured` are recorded and never verify, so the cycle does not
 * stamp freshness. None of them parks: the cycle's other phases are not held
 * hostage by an embedding backlog.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { stableJson } from '../persistence/digest.ts';
import { configuredProfile, type RebuildProfile } from '../retrieval-rebuild/profile.ts';
import { readReadiness, unverifiedChunkIndexes, verifiedSql } from '../retrieval-rebuild/inventory.ts';
import { quoteIdentifier } from '../search/embedding-column.ts';
import { prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { assertHeader, outcomeFile, phaseHeader, readPhaseArtifact, writePhaseArtifact,
  type PhaseFence, type PhaseHeader } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

/** Pages committed during the claim that are re-proven chunk by chunk; more is recorded as a count and never verifies. */
export const EMBED_PROOF_PAGE_LIMIT = 1000;
export const EMBED_DISPOSITIONS = ['no_stale_work', 'installed', 'native_pending', 'stale_unenrolled', 'unsupported_kind_unverified',
  'embedding_unconfigured'] as const;
export type EmbedDisposition = typeof EMBED_DISPOSITIONS[number];

export interface EmbedMeasurement {
  sourceId: string;
  /** The live profile's signature/column, or null when no embedding profile is configured. */
  profile: { signature: string; column: string; dimensions: number } | null;
  openEffects: number; pendingProjections: number;
  sealedChunks: number | null; verifiedChunks: number | null; unsealedPages: number; signatureMismatch: number | null;
  /**
   * Unproven live NON-markdown pages' evidence (readReadiness covers markdown pages only): unverified chunks plus
   * chunk-bearing pages that are unsealed or whose signature is not the profile's; null without a profile.
   */
  otherKindUnverified: number | null;
  /** Page ids whose embedding effect the native pump committed since this job started (sorted, bounded). */
  committedPages: number[]; committedTruncated: boolean;
}
export interface EmbedOutcome extends PhaseHeader { disposition: EmbedDisposition; measured: EmbedMeasurement; }

async function profileOrNull(db: BrainEngine): Promise<RebuildProfile | null> {
  try { return await configuredProfile(db); }
  catch (error) {
    if (error instanceof OperationError && ['embedding_unconfigured', 'embedding_configuration_changed'].includes(error.code)) return null;
    throw error;
  }
}

/** `lock`: the writer transaction holds the source row FOR SHARE (a READ ONLY verifier cannot). */
async function measureEmbed(db: BrainEngine, b: Readonly<WorkerExecutionBinding>, lock = false): Promise<{ m: EmbedMeasurement; profile: RebuildProfile | null }> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>(
    `SELECT incarnation,archived FROM sources WHERE id=$1${lock ? ' FOR SHARE' : ''}`, [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  const [effects] = await db.executeRaw<{ open: number }>(`SELECT count(*)::int AS open FROM persistence_effects e
    WHERE e.kind='embedding' AND e.source_id=$1 AND e.source_incarnation=$2::uuid AND (e.state='queued' OR e.state='running')`,
  [b.sourceId, b.sourceIncarnation]);
  const committed = await db.executeRaw<{ page_id: number }>(`SELECT DISTINCT (e.data->>'page_id')::int AS page_id
    FROM persistence_effects e JOIN minion_jobs j ON j.id=$3
    WHERE e.kind='embedding' AND e.source_id=$1 AND e.source_incarnation=$2::uuid AND e.state='committed'
      AND j.started_at IS NOT NULL AND e.updated_at>=j.started_at AND e.data ? 'page_id'
    ORDER BY 1 LIMIT $4`, [b.sourceId, b.sourceIncarnation, b.jobId, EMBED_PROOF_PAGE_LIMIT + 1]);
  const profile = await profileOrNull(db);
  const readiness = await readReadiness(db, profile, { sources: [b.sourceId] });
  const pendingProjections = Object.values(readiness.pending_jobs_by_reason).reduce((n, v) => n + Number(v), 0);
  const pages = committed.map(r => Number(r.page_id)).filter(Number.isSafeInteger);
  let otherKindUnverified: number | null = null;
  if (profile) {
    // page_kind is NOT NULL (CHECK markdown|code|image); IS DISTINCT FROM still counts a NULL as non-markdown (fail-closed).
    const [other] = await db.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM content_chunks c JOIN pages p ON p.id=c.page_id
      JOIN sources s ON s.id=p.source_id WHERE p.source_id=$1 AND p.deleted_at IS NULL AND NOT s.archived
        AND p.page_kind IS DISTINCT FROM 'markdown' AND NOT ${verifiedSql(quoteIdentifier(profile.column.name))}`,
    [b.sourceId, profile.dimensions, profile.model]);
    // Not covered by pending_jobs_by_reason: an unsealed page need not hold a projection job, and a stale
    // signature with hash-matching chunks holds none.
    const [stale] = await db.executeRaw<{ n: number }>(`SELECT count(*)::int AS n FROM pages p JOIN sources s ON s.id=p.source_id
      WHERE p.source_id=$1 AND p.deleted_at IS NULL AND NOT s.archived AND p.page_kind IS DISTINCT FROM 'markdown'
        AND EXISTS (SELECT 1 FROM content_chunks c WHERE c.page_id=p.id)
        AND (p.text_projection_revision IS DISTINCT FROM p.knowledge_revision OR p.embedding_signature IS DISTINCT FROM $2)`,
    [b.sourceId, profile.signature]);
    otherKindUnverified = Number(other?.n ?? 0) + Number(stale?.n ?? 0);
  }
  return { profile, m: {
    sourceId: b.sourceId,
    profile: profile && { signature: profile.signature, column: profile.column.name, dimensions: profile.dimensions },
    openEffects: Number(effects?.open ?? 0), pendingProjections,
    sealedChunks: readiness.sealed_chunks, verifiedChunks: readiness.verified_chunks,
    unsealedPages: readiness.unsealed_markdown_pages, signatureMismatch: readiness.pages_signature_mismatch, otherKindUnverified,
    committedPages: pages.slice(0, EMBED_PROOF_PAGE_LIMIT), committedTruncated: pages.length > EMBED_PROOF_PAGE_LIMIT,
  } };
}

/** The disposition a measurement proves; only no_stale_work / installed are completion proofs. */
export function embedDisposition(m: EmbedMeasurement): EmbedDisposition {
  if (!m.profile) return 'embedding_unconfigured';
  if (m.openEffects > 0 || m.pendingProjections > 0 || m.unsealedPages > 0) return 'native_pending';
  // Chunk-bearing non-markdown pages are outside B6's readiness proof: any unverified chunk refuses the proof.
  if (m.otherKindUnverified !== 0) return 'unsupported_kind_unverified';
  if (m.sealedChunks === null || m.verifiedChunks !== m.sealedChunks || m.signatureMismatch !== 0 || m.committedTruncated) return 'stale_unenrolled';
  return m.committedPages.length ? 'installed' : 'no_stale_work';
}
const proves = (d: EmbedDisposition) => d === 'no_stale_work' || d === 'installed';

/** Every committed page that is still live and sealed has every chunk verified under the profile. */
async function committedPagesInstalled(db: BrainEngine, sourceId: string, pages: readonly number[], profile: RebuildProfile): Promise<boolean> {
  if (!pages.length) return true;
  const live = await db.executeRaw<{ id: number; sealed: boolean; signature: string | null; chunks: number }>(`SELECT p.id,
      (p.text_projection_revision IS NOT DISTINCT FROM p.knowledge_revision) AS sealed,p.embedding_signature AS signature,
      (SELECT count(*)::int FROM content_chunks c WHERE c.page_id=p.id) AS chunks
    FROM pages p WHERE p.source_id=$1 AND p.id=ANY($2::int[]) AND p.deleted_at IS NULL`, [sourceId, [...pages]]);
  for (const page of live) {
    if (!page.sealed) return false;
    if (Number(page.chunks) > 0 && page.signature !== profile.signature) return false;
    if ((await unverifiedChunkIndexes(db, Number(page.id), profile)).length) return false;
  }
  return true;
}

export async function runProtectedEmbed(raw: BrainEngine, permit: WorkerExecutionPermit, guard: PhaseFence): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const live = await prepareWorkerExecutionPhase(raw, permit);
  return raw.transaction(async (tx): Promise<PhaseRunResult> => {
    await guard.fence(tx, live); // live permit + this claim's cycle lock + claimed job row, FOR SHARE
    // Measured HERE, at the permit-checked point; the record is exactly what was measured.
    const { m } = await measureEmbed(tx, b, true);
    const outcome: EmbedOutcome = { ...phaseHeader('embed', b), disposition: embedDisposition(m), measured: m };
    await writePhaseArtifact(tx, b.jobId, outcomeFile('embed', b.generation), outcome);
    return { state: 'ran', disposition: outcome.disposition };
  });
}

/**
 * Read-only completion proof: the recorded measurement proves installation,
 * the pages committed during the claim still carry verified vectors, and a
 * fresh measurement in the completion transaction (same live profile) still
 * proves installation with nothing pending.
 */
export async function verifyProtectedEmbed(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const outcome = await readPhaseArtifact<EmbedOutcome>(tx, b.jobId, outcomeFile('embed', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('embed', b));
  if (!EMBED_DISPOSITIONS.includes(outcome.disposition) || !outcome.measured || typeof outcome.measured !== 'object') return false;
  if (!proves(outcome.disposition) || embedDisposition(outcome.measured) !== outcome.disposition) return false;
  const { m, profile } = await measureEmbed(tx, b);
  if (!profile || !proves(embedDisposition(m))) return false;
  if (stableJson(m.profile) !== stableJson(outcome.measured.profile)) return false;
  const recorded = outcome.measured.committedPages;
  if (!Array.isArray(recorded) || !recorded.every(Number.isSafeInteger)) return false;
  // Both the recorded pages and those the pump committed since (fresh measurement) are re-proven.
  return committedPagesInstalled(tx, b.sourceId, [...new Set([...recorded, ...m.committedPages])], profile);
}

/**
 * Protected cycle phase adapters (Track D): the shared, code-owned contract.
 *
 * A protected `autopilot-cycle` job's admitted input is its original immutable
 * job data, bound by the native permit's input digest. The whole-phase plan is
 * recomputed from that input exactly as the legacy handler normalizes it; it is
 * never a handler argument. Each adapter phase records one owner-written,
 * insert-once outcome artifact per claim generation on the job itself, under a
 * reserved prefix that no generic attachment writer may use. The completion
 * verifier reads that artifact AND re-proves its claims against native rows; the
 * artifact alone is never completion authority.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest, sha256, stableJson } from '../persistence/digest.ts';
import { MAX_ARTIFACT_BYTES } from './extraction-plan.ts';
import type { WorkerExecutionBinding, WorkerExecutionPhasePermit } from './worker-extraction-permit.ts';

export const PHASE_ARTIFACT_PREFIX = '.gbrain-autopilot-phase-v1.';
/** Census phases with a protected adapter, in original cycle order (skip adapters: worker-phase-skips.ts; derived: worker-phase-derived.ts, worker-phase-orphans.ts; takes: worker-phase-consolidate.ts, worker-phase-propose.ts, worker-phase-grade.ts, worker-phase-calibration.ts; conversation backfill: worker-phase-conversation-facts.ts; maintenance: worker-phase-embed.ts, worker-phase-schema-suggest.ts, worker-phase-purge.ts). */
export const PROTECTED_PHASES = ['lint', 'backlinks', 'sync', 'synthesize', 'extract', 'extract_facts', 'extract_atoms', 'resolve_symbol_edges',
  'patterns', 'synthesize_concepts', 'recompute_emotional_weight', 'consolidate', 'propose_takes', 'grade_takes', 'calibration_profile', 'drift',
  'conversation_facts_backfill', 'enrich_thin', 'skillopt', 'embed', 'orphans', 'schema-suggest', 'purge'] as const;
export type ProtectedPhase = typeof PROTECTED_PHASES[number];

export class PhaseIntegrityError extends OperationError {
  constructor() { super('phase_integrity', 'A protected phase artifact no longer matches its original job, claim or native rows.'); }
}
const corrupt = (): never => { throw new PhaseIntegrityError(); };
/** The per-source cycle lock this claim acquired is no longer its own. */
export class CycleLockLostError extends OperationError {
  constructor() { super('cycle_lock_lost', 'The per-source cycle lock was taken over; no further phase write is admitted.'); }
}
/**
 * Fencing handed to every adapter by the pump. `fence(tx)` runs inside each
 * mutation transaction (after the live-permit assertion): it holds the original
 * cycle-lock acquisition and the claimed job row FOR SHARE, so a lock takeover
 * or a re-claim cannot interleave with the write. `heartbeat()` refreshes the
 * lock outside transactions (before provider calls and publications).
 */
export interface PhaseFence {
  /** Live-permit assertion + cycle-lock acquisition + claimed job row, all FOR SHARE in this transaction. */
  fence(tx: BrainEngine, phase: WorkerExecutionPhasePermit): Promise<void>;
  heartbeat(): Promise<void>;
}

/** Binds an artifact to the exact original job, claim generation and source incarnation. */
export interface PhaseHeader {
  version: 1; phase: ProtectedPhase; jobId: number; requestId: string; inputDigest: string;
  generation: string; sourceId: string; sourceIncarnation: string;
}
export function phaseHeader(phase: ProtectedPhase, b: Readonly<WorkerExecutionBinding>): PhaseHeader {
  return { version: 1, phase, jobId: b.jobId, requestId: b.requestId, inputDigest: b.inputDigest,
    generation: b.generation, sourceId: b.sourceId, sourceIncarnation: b.sourceIncarnation };
}
/** Generation-independent header (plans that must survive a re-claim). */
export function jobHeader(phase: ProtectedPhase, b: Readonly<WorkerExecutionBinding>): Omit<PhaseHeader, 'generation'> {
  const { generation: _generation, ...rest } = phaseHeader(phase, b);
  return rest;
}
export function assertHeader(value: unknown, expected: object): void {
  if (!value || typeof value !== 'object') return corrupt();
  for (const [key, want] of Object.entries(expected)) if ((value as Record<string, unknown>)[key] !== want) return corrupt();
}
export const outcomeFile = (phase: ProtectedPhase, generation: string) => `${PHASE_ARTIFACT_PREFIX}${phase}.outcome.g${generation}.json`;
export const artifactFile = (phase: ProtectedPhase, name: string) => {
  if (!/^[a-z0-9][a-z0-9-]{0,63}$/.test(name)) throw new TypeError('Invalid protected phase artifact name.');
  return `${PHASE_ARTIFACT_PREFIX}${phase}.${name}.json`;
};

/**
 * Insert-once canonical JSON. The caller's transaction asserted the live permit
 * and holds the claimed job row FOR SHARE (PhaseFence), so a re-claim cannot
 * commit concurrently. minion_attachments' UNIQUE(job_id, filename) makes a
 * duplicate impossible; an identical concurrent write is idempotent and a
 * different one is an integrity failure.
 */
export async function writePhaseArtifact(tx: BrainEngine, jobId: number, filename: string, value: unknown): Promise<string> {
  const encoded = Buffer.from(stableJson(value));
  if (encoded.byteLength > MAX_ARTIFACT_BYTES) throw new OperationError('request_too_large', 'A protected phase artifact exceeds its 4194304-byte budget.');
  const hash = sha256(encoded);
  const inserted = await tx.executeRaw<{ id: number }>(`INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
    VALUES($1,$2,'application/json',$3,$4,$5) ON CONFLICT (job_id,filename) DO NOTHING RETURNING id`, [jobId, filename, encoded, encoded.length, hash]);
  if (inserted.length) return hash;
  const [prior] = await tx.executeRaw<{ sha256: string }>('SELECT sha256 FROM minion_attachments WHERE job_id=$1 AND filename=$2', [jobId, filename]);
  return prior?.sha256 === hash ? hash : corrupt();
}
/** null when absent; any malformed, oversized or non-canonical row is an integrity failure. */
export async function readPhaseArtifact<T>(db: Pick<BrainEngine, 'executeRaw'>, jobId: number, filename: string): Promise<T | null> {
  const rows = await db.executeRaw<{ content: Uint8Array | null; sha256: string; size_bytes: number; storage_uri: string | null; content_type: string }>(
    `SELECT CASE WHEN octet_length(content)<=$3 THEN content ELSE NULL END AS content,sha256,size_bytes,storage_uri,content_type
      FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2`, [jobId, filename, MAX_ARTIFACT_BYTES]);
  if (!rows.length) return null;
  const row = rows[0];
  if (rows.length !== 1 || row.storage_uri !== null || row.content_type !== 'application/json' || !(row.content instanceof Uint8Array)) return corrupt();
  const bytes = Buffer.from(row.content);
  if (bytes.length !== Number(row.size_bytes) || row.sha256 !== sha256(bytes)) return corrupt();
  try {
    const text = bytes.toString('utf8');
    const value = JSON.parse(text) as T;
    if (stableJson(value) !== text) return corrupt();
    return value;
  } catch (error) { if (error instanceof PhaseIntegrityError) throw error; return corrupt(); }
}

interface OriginalJob { name: string; queue: string; data: Record<string, unknown>; submission_authority: Record<string, unknown> }
/** The original immutable admitted input, re-bound to the native permit's digests. */
export async function readOriginalCycleInput(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>): Promise<Record<string, unknown>> {
  const [row] = await db.executeRaw<OriginalJob>('SELECT name,queue,data,submission_authority FROM minion_jobs WHERE id=$1', [b.jobId]);
  const a = row?.submission_authority;
  if (!row || row.name !== b.task || row.queue !== b.queue || !a || a.requestId !== b.requestId
    || digest(a.policy) !== b.policyDigest || !Array.isArray(a.publications)
    || digest({ task: row.name, input: row.data, publications: a.publications }) !== b.inputDigest) return corrupt();
  const data = row.data && typeof row.data === 'object' && !Array.isArray(row.data) ? row.data : corrupt();
  // A protected job is bound to its approval's source; its data may not redirect it.
  if (data.source_id !== undefined && data.source_id !== b.sourceId) return corrupt();
  return data;
}

/**
 * The job's whole-phase plan, normalized exactly like the legacy autopilot-cycle
 * handler (`validPhases` filter, then normalizeQueuedSourcePhases, then
 * resolveCyclePhases for an implicit plan), scoped to the bound source.
 */
export async function planProtectedCyclePhases(data: Record<string, unknown>, sourceId: string): Promise<readonly string[]> {
  const { ALL_PHASES, normalizeQueuedSourcePhases, resolveCyclePhases } = await import('../cycle.ts');
  const valid = new Set<string>(ALL_PHASES);
  const requested = Array.isArray(data.phases) ? (data.phases as unknown[]).filter((p): p is string => typeof p === 'string' && valid.has(p)) : undefined;
  const { phases } = normalizeQueuedSourcePhases(requested as never, sourceId);
  const effective = phases !== undefined ? phases : resolveCyclePhases(undefined, sourceId);
  return Object.freeze(ALL_PHASES.filter(p => (effective as readonly string[]).includes(p)));
}

export interface PhaseReport { phase: string; state: 'ran' | 'replayed' | 'excluded'; disposition?: string; }
export interface WorkerPhaseResult {
  state: 'completed' | 'parked';
  phases: PhaseReport[];
  /** Bounded server-owned reason code. */
  reason?: string;
}

import type { BrainEngine } from '../engine.ts';
import type { ProjectionSnapshot } from '../page-state/projections.ts';
import { readProjectionSnapshot } from '../page-state/projections.ts';
import { OperationError } from '../ops/contract.ts';
import { digest, requireUuid } from './digest.ts';
import { getWriteRequestById } from './journal.ts';
import { authorizeStoredRequest } from './authority.ts';
import { guardEffectSource } from './effect-recovery.ts';
import type { PersistenceEffect } from './effect-model.ts';
import { completeEffect } from './effect-journal.ts';
import { quoteIdentifier } from '../search/embedding-column.ts';

export interface MaintenanceAttemptBudget {
  version: 1;
  max_page_attempts: number;
  /** Cumulative wrapped UTF-8 text bytes across all reserved page invocations. */
  max_input_bytes: number;
}
export interface MaintenanceAttempt {
  execution_token: string; page_id: number; revision: string; source_incarnation: string;
  indexing_context: string; chunk_set_sha256: string; input_sha256: string; input_bytes: number;
  provider_signature: string; model: string; reserved_at: string;
}
export interface ArmedMaintenance {
  version: 2; plan_sha256: string; indexing_context: string; budget_state: 'armed';
  limits: MaintenanceAttemptBudget; attempts: MaintenanceAttempt[];
}
const invalid = (): never => { throw new OperationError('invalid_params', 'Maintenance requires explicit finite original attempt and wrapped-input byte limits.'); };
const corrupt = (): never => { throw new OperationError('storage_error', 'The original maintenance effect budget is incomplete or inconsistent.'); };
const hash = (value: unknown): value is string => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);

export function maintenanceAttemptBudget(value: unknown): MaintenanceAttemptBudget {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return invalid();
  const fields = Object.getOwnPropertyDescriptors(value);
  const keys = ['version', 'max_page_attempts', 'max_input_bytes'];
  if (Reflect.ownKeys(value).length !== keys.length || keys.some(k => !fields[k] || !('value' in fields[k]))) return invalid();
  const version = fields.version.value, attempts = fields.max_page_attempts.value, bytes = fields.max_input_bytes.value;
  if (version !== 1 || !Number.isSafeInteger(attempts) || attempts < 1 || attempts > 8
    || !Number.isSafeInteger(bytes) || bytes < 1 || bytes > 16 * 1024 * 1024) return invalid();
  return Object.freeze({ version: 1, max_page_attempts: attempts, max_input_bytes: bytes });
}

function armed(effect: PersistenceEffect): ArmedMaintenance {
  const value = effect.data.maintenance;
  if (!value || value.version !== 2 || value.budget_state !== 'armed' || !hash(value.plan_sha256)
    || !hash(value.indexing_context) || !Array.isArray(value.attempts)) return corrupt();
  let limits: MaintenanceAttemptBudget;
  try { limits = maintenanceAttemptBudget(value.limits); } catch { return corrupt(); }
  if (value.attempts.length > limits.max_page_attempts) return corrupt();
  let bytes = 0;
  const tokens = new Set<string>();
  for (const attempt of value.attempts) {
    if (!attempt || typeof attempt.execution_token !== 'string' || tokens.has(attempt.execution_token)
      || !Number.isSafeInteger(attempt.page_id) || attempt.page_id < 1 || !Number.isSafeInteger(attempt.input_bytes)
      || attempt.input_bytes < 0 || !hash(attempt.input_sha256) || !hash(attempt.chunk_set_sha256)
      || attempt.indexing_context !== value.indexing_context || typeof attempt.model !== 'string' || !attempt.model
      || typeof attempt.provider_signature !== 'string' || !attempt.provider_signature
      || typeof attempt.reserved_at !== 'string' || attempt.reserved_at.length > 64) return corrupt();
    requireUuid(attempt.execution_token); requireUuid(attempt.revision); requireUuid(attempt.source_incarnation);
    tokens.add(attempt.execution_token); bytes += attempt.input_bytes;
  }
  if (!Number.isSafeInteger(bytes) || bytes > limits.max_input_bytes) return corrupt();
  return value;
}
const chunkSet = (prepared: ProjectionSnapshot) => digest(prepared.chunks.map(c => [c.id, c.chunk_index, c.chunk_text, c.chunk_source]));

async function guardedEffect(tx: BrainEngine, effect: PersistenceEffect, hostId: string) {
  await guardEffectSource(tx, effect, hostId);
  const request = await getWriteRequestById(tx, effect.request_id);
  const authority = request?.authority.retrievalMaintenance;
  if (!request || request.operation !== 'retrieval_rebuild_page' || request.state !== 'committed'
    || request.authority.principal.kind !== 'local_cli' || request.authority.remote !== false
    || request.source_id !== effect.source_id || request.source_incarnation !== effect.source_incarnation
    || request.page_id !== effect.data.page_id || request.slug !== effect.data.slug
    || !authority?.attemptBudgetDigest || !authority.indexingContext) return corrupt();
  await authorizeStoredRequest(tx, request, true);
  const [current] = await tx.executeRaw<PersistenceEffect & { lease_live: boolean }>(
    'SELECT *,claim_expires_at>clock_timestamp() AS lease_live FROM persistence_effects WHERE id=$1 FOR UPDATE', [effect.id]);
  if (!current || current.state !== 'running' || current.execution_token !== effect.execution_token
    || !current.execution_token || current.lease_live !== true
    || current.request_id !== effect.request_id || current.source_id !== effect.source_id || current.source_incarnation !== effect.source_incarnation) {
    throw new OperationError('write_claim_lost', 'The maintenance effect claim changed.');
  }
  if (current.kind !== 'embedding' || effect.kind !== 'embedding' || current.data.source_scan || effect.data.source_scan
    || current.data.slug !== request.slug || current.data.page_id !== request.page_id
    || current.revision !== request.outcome?.revision || current.revision !== effect.revision) return corrupt();
  const maintenance = armed(current);
  if (maintenance.plan_sha256 !== authority.planSha256 || maintenance.indexing_context !== authority.indexingContext
    || digest(maintenance.limits) !== authority.attemptBudgetDigest) return corrupt();
  return { current, maintenance };
}

interface OriginalProjection {
  page_id: number; revision: string; source_incarnation: string; indexing_context: string; chunk_set_sha256?: string;
}
/** Original identities come from the locked effect row (already bound to its
 * committed request by guardedEffect) and its retained maintenance record,
 * never from a caller-supplied snapshot. */
function originalProjection(current: PersistenceEffect, maintenance: ArmedMaintenance): OriginalProjection {
  if (!Number.isSafeInteger(current.data.page_id) || !current.revision) return corrupt();
  return { page_id: current.data.page_id!, revision: current.revision, source_incarnation: current.source_incarnation,
    indexing_context: maintenance.indexing_context };
}

/** Called after the native effect guard, under P. A sealed old projection
 * remains readable while a forced rebuild is queued, so sealing alone does
 * not establish that this maintenance request's rebuild has completed: any
 * pending projection job for the page parks the effect. A canonical change
 * past the original revision is reported, not thrown, so installation can
 * finish as superseded exactly like the ordinary embedding path. */
async function readyProjection(tx: BrainEngine, effect: PersistenceEffect, expected: OriginalProjection): Promise<ProjectionSnapshot | 'superseded'> {
  // readProjectionSnapshot takes the page key lock for the enclosing transaction.
  const fresh = await readProjectionSnapshot(tx, effect.data.slug!, effect.source_id);
  const canonical = fresh?.snapshot ?? await tx.readPageSnapshot(effect.data.slug!, { sourceId: effect.source_id });
  if (!canonical || canonical.page.deleted_at || canonical.page.id !== expected.page_id || canonical.revision !== expected.revision
    || canonical.sourceIncarnation !== expected.source_incarnation) return 'superseded';
  const pending = await tx.executeRaw('SELECT 1 FROM page_projection_jobs WHERE source_incarnation=$1::uuid AND slug=$2 LIMIT 1',
    [expected.source_incarnation, canonical.page.slug]);
  if (pending.length || !fresh) throw new OperationError('projection_pending', 'The admitted maintenance rebuild must complete before embedding.');
  if (fresh.indexingContext !== expected.indexing_context
    || expected.chunk_set_sha256 !== undefined && chunkSet(fresh) !== expected.chunk_set_sha256) {
    throw new OperationError('revision_conflict', 'The original maintenance projection changed.');
  }
  return fresh;
}
async function requireReady(tx: BrainEngine, effect: PersistenceEffect, expected: OriginalProjection): Promise<ProjectionSnapshot> {
  const fresh = await readyProjection(tx, effect, expected);
  // The next claim observes the newer canonical revision and supersedes the effect.
  if (fresh === 'superseded') throw new OperationError('revision_conflict', 'The original maintenance projection changed.');
  return fresh;
}
const sameProjection = (a: ProjectionSnapshot, b: ProjectionSnapshot) => a.snapshot.page.id === b.snapshot.page.id
  && a.snapshot.revision === b.snapshot.revision && a.snapshot.sourceIncarnation === b.snapshot.sourceIncarnation
  && a.indexingContext === b.indexingContext && chunkSet(a) === chunkSet(b);

/** No vector-only inference or old signature grandfathering. This is an actual
 * current native column/hash/model proof, with no pending rebuild, before a
 * claimed maintenance effect can finish without another provider invocation.
 * Adoption additionally requires a retained paid reservation of this effect
 * for the exact original projection and provider profile, and every vector
 * row must have been installed no earlier than that reservation. */
export async function completeInstalledMaintenance(engine: BrainEngine, effect: PersistenceEffect, prepared: ProjectionSnapshot,
  profile: { signature: string; model: string }, hostId: string): Promise<boolean> {
  return engine.transaction(async tx => {
    await tx.executeRaw("SELECT set_config('synchronous_commit','on',true),set_config('lock_timeout','1s',true),set_config('statement_timeout','5s',true)");
    const { current, maintenance } = await guardedEffect(tx, effect, hostId);
    const original = originalProjection(current, maintenance);
    const fresh = await requireReady(tx, effect, original);
    if (!sameProjection(fresh, prepared)) throw new OperationError('revision_conflict', 'The original maintenance projection changed.');
    if (fresh.chunks.length === 0) {
      await completeEffect(tx, effect, { embedding: 'already_current', page_id: fresh.snapshot.page.id,
        revision: fresh.snapshot.revision, model: profile.model, signature: profile.signature, chunk_count: 0 });
      return true;
    }
    const chunkSetSha256 = chunkSet(fresh);
    const paid = maintenance.attempts.filter(a => a.page_id === original.page_id && a.revision === original.revision
      && a.source_incarnation === original.source_incarnation && a.indexing_context === original.indexing_context
      && a.chunk_set_sha256 === chunkSetSha256 && a.provider_signature === profile.signature && a.model === profile.model);
    if (!paid.length) return false;
    const since = paid.map(a => a.reserved_at).sort()[0];
    const column = fresh.embeddingColumn;
    if (!column || column.dimensions !== fresh.embeddingDimensions) return corrupt();
    const name = quoteIdentifier(column.name);
    // Every per-row predicate is COALESCEd: a NULL model/hash/timestamp row is
    // a failed proof, never a row that bool_and silently ignores.
    const [proof] = await tx.executeRaw<{ count: number; matched: number; complete: boolean }>(`SELECT count(*)::int AS count,
      (count(*) FILTER (WHERE c.id::text IN (SELECT jsonb_array_elements_text($5::text::jsonb))))::int AS matched,
      COALESCE(bool_and(COALESCE(c.${name} IS NOT NULL AND vector_dims(c.${name})=$3 AND c.model=$2
        AND c.embedded_text_hash=md5(c.chunk_text) AND c.embedded_at IS NOT NULL AND c.embedded_at>=$4::timestamptz, false)), false) AS complete
      FROM content_chunks c WHERE c.page_id=$1`,
    [fresh.snapshot.page.id, profile.model, column.dimensions, since, JSON.stringify(fresh.chunks.map(c => String(c.id)))]);
    const [page] = await tx.executeRaw<{ matches: boolean }>('SELECT COALESCE(embedding_signature=$2,false) AS matches FROM pages WHERE id=$1',
      [fresh.snapshot.page.id, profile.signature]);
    if (!proof || proof.count !== fresh.chunks.length || proof.matched !== fresh.chunks.length || proof.complete !== true
      || page?.matches !== true) return false;
    await completeEffect(tx, effect, { embedding: 'already_current', page_id: fresh.snapshot.page.id,
      revision: fresh.snapshot.revision, model: profile.model, signature: profile.signature, chunk_count: fresh.chunks.length });
    return true;
  });
}

/** Durable reservation precedes the callback. An ambiguous reservation is never
 * refunded/reused, including when the process died before dispatching anything.
 * One reservation is a page invocation, not a claimed count of HTTP requests. */
export async function reserveMaintenanceAttempt(engine: BrainEngine, effect: PersistenceEffect, prepared: ProjectionSnapshot,
  texts: readonly string[], profile: { signature: string; model: string }, hostId: string,
  admit?: (tx: BrainEngine, effect: PersistenceEffect) => Promise<void>): Promise<MaintenanceAttempt> {
  if (!profile.signature || profile.signature.length > 1024 || !profile.model || profile.model.length > 255
    || texts.length !== prepared.chunks.length || texts.some(t => typeof t !== 'string')) return invalid();
  const bytes = texts.reduce((total, text) => total + Buffer.byteLength(text, 'utf8'), 0);
  if (!Number.isSafeInteger(bytes)) return invalid();
  return engine.transaction(async tx => {
    await tx.executeRaw("SELECT set_config('synchronous_commit','on',true),set_config('lock_timeout','1s',true),set_config('statement_timeout','5s',true)");
    const { current, maintenance } = await guardedEffect(tx, effect, hostId);
    // New paid enrollment requires the caller's live permit in THIS transaction.
    if (admit) await admit(tx, current);
    if (maintenance.attempts.some(a => a.execution_token === current.execution_token)) {
      throw new OperationError('maintenance_attempt_reserved', 'This execution already consumed its attempt; its provider outcome is unknown.');
    }
    if (maintenance.attempts.length >= maintenance.limits.max_page_attempts
      || maintenance.attempts.reduce((sum, a) => sum + a.input_bytes, 0) + bytes > maintenance.limits.max_input_bytes) {
      throw new OperationError('maintenance_budget_exhausted', 'The original finite maintenance attempt budget is exhausted.');
    }
    const fresh = await requireReady(tx, effect, { ...originalProjection(current, maintenance), chunk_set_sha256: chunkSet(prepared) });
    if (!sameProjection(fresh, prepared)) throw new OperationError('revision_conflict', 'The original maintenance projection changed.');
    const [clock] = await tx.executeRaw<{ now: string }>("SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS now");
    if (!clock || typeof clock.now !== 'string') return corrupt();
    const attempt: MaintenanceAttempt = { execution_token: requireUuid(current.execution_token!), page_id: fresh.snapshot.page.id,
      revision: fresh.snapshot.revision, source_incarnation: fresh.snapshot.sourceIncarnation, indexing_context: maintenance.indexing_context,
      chunk_set_sha256: chunkSet(fresh), input_sha256: digest(texts), input_bytes: bytes,
      provider_signature: profile.signature, model: profile.model, reserved_at: clock.now };
    await tx.executeRaw('UPDATE persistence_effects SET data=$2::text::jsonb,updated_at=now() WHERE id=$1',
      [current.id, JSON.stringify({ ...current.data, maintenance: { ...maintenance, attempts: [...maintenance.attempts, attempt] } })]);
    return attempt;
  });
}

/** Caller owns the native installation transaction; no provider work occurs here.
 * Returns false when the canonical page moved past the original revision: the
 * caller must not install and finishes the effect as superseded. */
export async function guardMaintenanceInstallation(tx: BrainEngine, effect: PersistenceEffect, attempt: MaintenanceAttempt, hostId: string): Promise<boolean> {
  const { current, maintenance } = await guardedEffect(tx, effect, hostId);
  if (attempt.execution_token !== effect.execution_token || !maintenance.attempts.some(a => digest(a) === digest(attempt))) {
    throw new OperationError('write_claim_lost', 'The original paid maintenance reservation no longer owns installation.');
  }
  const original = originalProjection(current, maintenance);
  if (attempt.page_id !== original.page_id || attempt.revision !== original.revision
    || attempt.source_incarnation !== original.source_incarnation || attempt.indexing_context !== original.indexing_context) return corrupt();
  const fresh = await readyProjection(tx, effect, { ...original, chunk_set_sha256: attempt.chunk_set_sha256 });
  return fresh !== 'superseded';
}

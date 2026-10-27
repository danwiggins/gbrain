import type { BrainEngine } from '../engine.ts';
import type { ExtractionPlan, ExtractionSnapshot } from '../autopilot-service/extraction-contract.ts';
import { EXTRACTION_CHILD_QUEUE } from '../autopilot-service/extraction-contract.ts';
import { buildExtractionPlan, ExtractionIntegrityError, PLAN_FILE, SNAPSHOT_FILE, readExtractionArtifact } from '../autopilot-service/extraction-plan.ts';
import { digest, requireUuid, sha256 } from './digest.ts';
import { PREPARED_FACT_FILE, type PreparedFactRefs, type PreparedFactIntent } from './extracted-fact-contract.ts';

interface Job {
  id: number; queue: string; parent_job_id: number | null; status: string;
  data: Record<string, unknown>; submission_authority: Record<string, unknown>;
  result: { planDigest?: string; integrityFailure?: boolean } | null;
}
const fail = (): never => { throw new ExtractionIntegrityError(); };
const sha = (value: unknown): value is string => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);

export function immutablePreparedFactRefs(input: PreparedFactRefs): PreparedFactRefs {
  const keys = ['parentJobId', 'childJobId', 'requestId', 'ordinal', 'planDigest', 'snapshotDigest', 'factDigest'];
  if (!input || typeof input !== 'object') return fail();
  const fields = Object.getOwnPropertyDescriptors(input);
  if (Reflect.ownKeys(input).length !== keys.length || keys.some(key => !fields[key] || !('value' in fields[key]))) return fail();
  const refs = Object.fromEntries(keys.map(key => [key, fields[key].value])) as unknown as PreparedFactRefs;
  if (!Number.isSafeInteger(refs.parentJobId) || refs.parentJobId < 1
    || !Number.isSafeInteger(refs.childJobId) || refs.childJobId < 1 || refs.parentJobId === refs.childJobId
    || !Number.isSafeInteger(refs.ordinal) || refs.ordinal < 0 || refs.ordinal >= 25
    || !sha(refs.planDigest) || !sha(refs.snapshotDigest) || !sha(refs.factDigest)
    || typeof refs.requestId !== 'string' || requireUuid(refs.requestId) !== refs.requestId) return fail();
  return Object.freeze(refs);
}

/** Read-only canonical plan/roster proof; never adopts a UUID-only match. */
export async function readOriginalPreparedFact(tx: BrainEngine, refs: PreparedFactRefs) {
  const [parent] = await tx.executeRaw<Job>('SELECT * FROM minion_jobs WHERE id=$1', [refs.parentJobId]);
  const [child] = await tx.executeRaw<Job>('SELECT * FROM minion_jobs WHERE id=$1', [refs.childJobId]);
  if (!parent || !child || parent.result?.integrityFailure || parent.result?.planDigest !== refs.planDigest
    || child.queue !== EXTRACTION_CHILD_QUEUE || Number(child.parent_job_id) !== refs.parentJobId) return fail();
  const authority = parent.submission_authority;
  if (!authority || authority.kind !== 'autopilot_extraction' || authority.snapshotDigest !== refs.snapshotDigest) return fail();
  const snapshot = await readExtractionArtifact<ExtractionSnapshot>(tx, refs.parentJobId, SNAPSHOT_FILE, refs.snapshotDigest);
  if (!snapshot || snapshot.clientId !== authority.clientId || snapshot.sourceId !== authority.sourceId
    || snapshot.sourceIncarnation !== authority.sourceIncarnation || snapshot.requestId !== authority.requestId
    || snapshot.slug !== parent.data.slug || snapshot.task !== parent.data.task
    || typeof snapshot.prompt !== 'string' || snapshot.promptSha256 !== sha256(snapshot.prompt)) return fail();
  const plan = await readExtractionArtifact<ExtractionPlan>(tx, refs.parentJobId, PLAN_FILE, refs.planDigest);
  if (!plan || plan.snapshotDigest !== refs.snapshotDigest || !plan.outcome.ok || plan.outcome.completion !== 'provider'
    || !Array.isArray(plan.reservations) || plan.reservations.length > 25 || plan.outcome.facts.length !== plan.reservations.length
    || digest(buildExtractionPlan(snapshot, plan.outcome)) !== refs.planDigest) return fail();
  const roster = await tx.executeRaw<Job>('SELECT * FROM minion_jobs WHERE queue=$1 AND parent_job_id=$2 ORDER BY id LIMIT 26', [EXTRACTION_CHILD_QUEUE, refs.parentJobId]);
  if (roster.length !== plan.reservations.length) return fail();
  for (let i = 0; i < roster.length; i++) {
    const reservation = plan.reservations[i];
    const expected = { version: 1, kind: 'autopilot_extraction_child', clientId: snapshot.clientId,
      sourceId: snapshot.sourceId, sourceIncarnation: snapshot.sourceIncarnation,
      parentId: refs.parentJobId, planDigest: refs.planDigest, ...reservation };
    if (digest(roster[i].submission_authority) !== digest(expected) || digest(roster[i].data) !== digest(reservation)) return fail();
  }
  const reservation = plan.reservations[refs.ordinal];
  const fact = plan.outcome.facts[refs.ordinal];
  if (!reservation || Number(roster[refs.ordinal]?.id) !== refs.childJobId || reservation.ordinal !== refs.ordinal
    || reservation.requestId !== refs.requestId || reservation.factDigest !== refs.factDigest || digest(fact) !== refs.factDigest) return fail();
  return { parent, child, snapshot, plan, fact, roster };
}

/** Exact-one immutable wire artifact; missing is meaningful and never reconstructed here. */
export async function readPreparedFactIntent(tx: BrainEngine, refs: PreparedFactRefs): Promise<PreparedFactIntent | null> {
  const rows = await tx.executeRaw<{ sha256: string }>('SELECT sha256 FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2', [refs.childJobId, PREPARED_FACT_FILE]);
  if (!rows.length) return null;
  if (rows.length !== 1 || !sha(rows[0].sha256)) return fail();
  const intent = await readExtractionArtifact<PreparedFactIntent>(tx, refs.childJobId, PREPARED_FACT_FILE, rows[0].sha256);
  const original = await readOriginalPreparedFact(tx, refs);
  if (!intent || intent.version !== 1 || intent.kind !== 'prepared_fact_v1' || digest(intent.refs) !== digest(refs)
    || intent.client_id !== original.snapshot.clientId || intent.source_id !== original.snapshot.sourceId
    || intent.source_incarnation !== original.snapshot.sourceIncarnation || digest(intent.fact) !== refs.factDigest
    || !sha(intent.factoryBindingDigest) || typeof intent.slug !== 'string' || typeof intent.expected_revision !== 'string'
    || typeof intent.admittedAt !== 'string' || typeof intent.fence !== 'boolean'
    || !Number.isSafeInteger(intent.page_id) || intent.page_id < 1
    || intent.resolvedEntitySlug !== null && typeof intent.resolvedEntitySlug !== 'string') return fail();
  requireUuid(intent.expected_revision);
  return intent;
}

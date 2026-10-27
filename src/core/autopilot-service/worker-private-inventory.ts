/** Closed metadata-only coexistence recognition. Never authorizes private work/publication. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest, requireUuid } from '../persistence/digest.ts';
import { parseSubmissionAuthority } from '../minions/submission-authority.ts';
import { QUEUE } from './authority.ts';
import type { ServiceApproval } from './contracts.ts';
import type { WorkerControlApproval } from './worker-control-contract.ts';
import { assertServiceTaskAuthority, SERVICE_TASK_HEADER_BYTES, type ServiceTaskAuthority } from './queue-control.ts';
import { assertExtractionTaskHeader } from './extraction-producer.ts';
import { readPrivateOwnerHeader } from './extraction-owner-index.ts';
import { readExtractionArtifact, PLAN_FILE } from './extraction-plan.ts';
import type { OwnerDomainConfig } from './extraction-origin-owner.ts';
import { EXTRACTION_CHILD_QUEUE, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX, EXTRACTION_OWNER_EVENT_KEY_PREFIX,
  EXTRACTION_OWNER_KIND, EXTRACTION_OWNER_QUEUE, EXTRACTION_QUEUE,
  type ExtractionApproval, type ExtractionAuthority, type ExtractionPlan } from './extraction-contract.ts';

export interface WorkerPrivateDomains {
  serviceApprovals: readonly ServiceApproval[];
  extractionApprovals: readonly ExtractionApproval[];
  ownerDomains: readonly OwnerDomainConfig[];
}
interface HeaderRow {
  id: number; name: string; queue: string; status: string; parent_job_id: number | null;
  idempotency_key: string | null; data: Record<string, unknown>;
  submission_authority: Record<string, unknown> | null;
  result: { planDigest?: string } | null;
}
const columns = `id,name,queue,status,parent_job_id,idempotency_key,
  CASE WHEN octet_length(data::text)<=65536 THEN data ELSE NULL END AS data,
  CASE WHEN octet_length(submission_authority::text)<=${SERVICE_TASK_HEADER_BYTES} THEN submission_authority ELSE NULL END AS submission_authority,
  CASE WHEN octet_length(result::text)<=65536 THEN result ELSE NULL END AS result`;
const blocked = (): never => { throw new OperationError('worker_startup_blocked', 'A live job has unrecognized, malformed, or unconfigured retained authority.'); };
function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
/** Caller owns a READ ONLY snapshot and current worker authorization point. */
export async function validateWorkerPrivateInventory(tx: BrainEngine, worker: WorkerControlApproval, domains: WorkerPrivateDomains): Promise<void> {
  const sourceCache = new Map<string, string>();
  const source = async (id: string) => {
    if (sourceCache.has(id)) return sourceCache.get(id)!;
    const [row] = await tx.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [id]);
    if (!row || row.archived) return blocked();
    sourceCache.set(id, row.incarnation); return row.incarnation;
  };
  const parent = async (row: HeaderRow) => {
    const a = row.submission_authority;
    if (!record(a) || !record(row.data) || row.queue !== EXTRACTION_QUEUE || a.kind !== 'autopilot_extraction') return blocked();
    const approval = domains.extractionApprovals.find(p => p.clientId === a.clientId && p.sourceId === a.sourceId && p.task === row.name);
    if (!approval) return blocked();
    const version = a.discoveryVersion === undefined ? 1 : a.discoveryVersion === 2 ? 2 : blocked();
    assertExtractionTaskHeader({ name: row.name, data: row.data as unknown as { requestId: string; slug: string; task: string },
      submission_authority: a as unknown as ExtractionAuthority }, approval, await source(approval.sourceId), version);
    if (row.idempotency_key !== `${EXTRACTION_QUEUE}:${approval.clientId}:${a.requestId}`) return blocked();
    if (version === 2) {
      const b = a.ownership;
      if (!record(b) || !Number.isSafeInteger(b.indexId)) return blocked();
      const config = domains.ownerDomains.find(d => d.sourceId === a.sourceId && d.sourceIncarnation === a.sourceIncarnation);
      if (!config) return blocked();
      const [index] = await tx.executeRaw<HeaderRow>(`SELECT ${columns} FROM minion_jobs WHERE id=$1`, [b.indexId]);
      if (!index) return blocked();
      const data = await readPrivateOwnerHeader(tx, index as unknown as Parameters<typeof readPrivateOwnerHeader>[1], config);
      if (data.recordType !== 'event-owner' || data.tipJobId !== row.id || data.clientId !== a.clientId
        || data.tipRequestId !== a.requestId || data.tipSnapshotDigest !== a.snapshotDigest || data.tipOriginDigest !== a.originDigest
        || data.eventId !== a.originFailureId || data.attempt !== a.originAttempt
        || digest(b) !== digest({ version: 1, protocol: config.protocol, deploymentEpoch: config.deploymentEpoch,
          gateId: data.gateId, gateProofDigest: data.gateProofDigest, indexId: index.id, indexKey: data.indexKey,
          presenceDigest: data.presenceDigest, rootJobId: data.rootJobId, rootRequestId: data.rootRequestId, attempt: data.attempt })) return blocked();
    }
    return approval;
  };
  // Last-parent cache bounds child roster reads without retaining historical prompts.
  let cachedParentId = -1; let cachedPlan: ExtractionPlan | undefined;
  let after = 0;
  for (;;) {
    const rows = await tx.executeRaw<HeaderRow>(`SELECT ${columns} FROM minion_jobs WHERE id>$1
      AND status IN ('waiting','active','delayed','waiting-children','paused') ORDER BY id LIMIT 256`, [after]);
    if (!rows.length) break;
    for (const row of rows) {
      after = row.id;
      const a = row.submission_authority;
      if (!record(a)) return blocked();
      const kind = a.kind;
      const reservedKey = typeof row.idempotency_key === 'string' && [EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX].some(p => row.idempotency_key!.startsWith(p));
      if (row.queue === QUEUE || kind === 'autopilot_service') {
        if (kind !== 'autopilot_service' || !record(row.data)) return blocked();
        const approval = domains.serviceApprovals.find(p => p.clientId === a.clientId && p.sourceId === a.sourceId)
          ?? (a.clientId === worker.clientId && a.sourceId === worker.sourceId ? { clientId: worker.clientId, sourceId: worker.sourceId, roles: ['worker'] as const, tasks: worker.tasks } : undefined);
        if (!approval || a.sourceIncarnation !== await source(approval.sourceId) || typeof a.requestId !== 'string') return blocked();
        requireUuid(a.requestId);
        assertServiceTaskAuthority({ ...row, submission_authority: a as unknown as ServiceTaskAuthority },
          { clientId: approval.clientId, sourceId: approval.sourceId, approval });
        if (row.idempotency_key !== `${QUEUE}:${approval.clientId}:${a.requestId}`) return blocked();
      } else if (row.queue === EXTRACTION_QUEUE || kind === 'autopilot_extraction') {
        await parent(row);
      } else if (row.queue === EXTRACTION_CHILD_QUEUE || kind === 'autopilot_extraction_child') {
        if (row.queue !== EXTRACTION_CHILD_QUEUE || row.name !== 'extraction-child' || kind !== 'autopilot_extraction_child'
          || !Number.isSafeInteger(row.parent_job_id) || a.parentId !== row.parent_job_id) return blocked();
        const [owner] = await tx.executeRaw<HeaderRow>(`SELECT ${columns} FROM minion_jobs WHERE id=$1`, [row.parent_job_id]);
        if (!owner) return blocked();
        await parent(owner);
        const planDigest = owner.result?.planDigest;
        if (typeof planDigest !== 'string' || !/^[0-9a-f]{64}$/.test(planDigest)) return blocked();
        if (cachedParentId !== owner.id) {
          cachedPlan = await readExtractionArtifact<ExtractionPlan>(tx, owner.id, PLAN_FILE, planDigest);
          cachedParentId = owner.id;
        }
        const plan = cachedPlan;
        const reservation = plan?.reservations?.find(r => r.requestId === a.requestId);
        if (!plan || plan.snapshotDigest !== owner.submission_authority?.snapshotDigest || !reservation
          || digest(row.data) !== digest(reservation) || row.idempotency_key !== `${EXTRACTION_CHILD_QUEUE}:${a.clientId}:${reservation.requestId}`
          || digest(a) !== digest({ version: 1, kind: 'autopilot_extraction_child', clientId: owner.submission_authority?.clientId,
            sourceId: owner.submission_authority?.sourceId, sourceIncarnation: owner.submission_authority?.sourceIncarnation,
            parentId: owner.id, planDigest, ...reservation })) return blocked();
      } else if (row.queue === EXTRACTION_OWNER_QUEUE || kind === EXTRACTION_OWNER_KIND || reservedKey) {
        if (row.queue !== EXTRACTION_OWNER_QUEUE || kind !== EXTRACTION_OWNER_KIND) return blocked();
        const config = domains.ownerDomains.find(d => d.sourceId === a.sourceId && d.sourceIncarnation === a.sourceIncarnation);
        if (!config) return blocked();
        const data = await readPrivateOwnerHeader(tx, row as unknown as Parameters<typeof readPrivateOwnerHeader>[1], config);
        if (data.recordType === 'event-owner') {
          const [tip] = await tx.executeRaw<HeaderRow>(`SELECT ${columns} FROM minion_jobs WHERE id=$1`, [data.tipJobId]);
          if (!tip) return blocked();
          await parent(tip);
        }
      } else if (!parseSubmissionAuthority(a) || worker.queues.includes(row.queue)) {
        // Known generic authority is not an automatic transition into this
        // protected service worker. Preserve same-queue legacy work for an
        // explicit reviewed transition; unrelated known queues may coexist.
        return blocked();
      }
    }
  }
}

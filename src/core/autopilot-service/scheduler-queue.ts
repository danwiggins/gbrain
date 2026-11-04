/**
 * Autopilot scheduler enqueue path when a protected owner is installed.
 *
 * With owner files loaded, the protected worker claims only `autopilot_service`
 * rows its approval names, and its startup inventory refuses any legacy row in
 * its queue. The scheduler therefore submits through the owner's control
 * service (scheduler role, verified OAuth token, retained authority and
 * idempotency key) instead of MinionQueue.add on the facade. Job names map to
 * the protected task set; a name with no protected task is refused, never
 * enqueued. Without an owner the legacy MinionQueue path is returned unchanged.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { startAutopilotScheduler, type AutopilotSchedulerPort } from './runtime.ts';

/** Embedding remediation runs as the protected per-source embed-backfill task. */
const EMBED_REMEDIATION = new Set(['embed', 'embed-catch-up', 'embed-backfill']);
const DIRECT = new Set(['autopilot-cycle', 'autopilot-global-maintenance']);

type Add = (name: string, data?: Record<string, unknown>, opts?: { idempotency_key?: string }, submit?: unknown) => Promise<{ id: number; coalesced?: boolean }>;

export function protectedSchedulerQueue(port: AutopilotSchedulerPort): { add: Add } {
  return {
    async add(name, data = {}, opts = {}) {
      const key = `${name}:${typeof opts.idempotency_key === 'string' && opts.idempotency_key ? opts.idempotency_key : new Date().toISOString()}`;
      const str = (v: unknown) => typeof v === 'string' && v ? v : undefined;
      if (DIRECT.has(name)) {
        return port.submit({ task: name, sourceId: str(data.source_id), key, input: () => ({ ...data }) });
      }
      if (EMBED_REMEDIATION.has(name)) {
        return port.submit({ task: 'embed-backfill', sourceId: str(data.sourceId), key, eachSource: true,
          input: sourceId => ({ sourceId, reason: name === 'embed-backfill' && str(data.reason) ? data.reason : `autopilot_${name}` }) });
      }
      throw new OperationError('autopilot_task_unapproved',
        `'${String(name).slice(0, 80)}' has no protected autopilot task; not enqueued (the protected worker refuses legacy rows in its queue).`);
    },
  };
}

/** Protected path when the owner runtime starts; otherwise the caller's legacy queue. */
export async function autopilotSchedulerQueue<Q>(engine: BrainEngine, legacy: () => Q): Promise<Q | { add: Add }> {
  try { return protectedSchedulerQueue(await startAutopilotScheduler(engine)); }
  catch (error) {
    if (error instanceof OperationError && ['autopilot_owner_unavailable', 'owner_unavailable'].includes(error.code)) return legacy();
    throw error;
  }
}

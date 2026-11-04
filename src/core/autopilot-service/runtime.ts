/** Application-facing finite runtime. Raw engines remain in factory closures. */
import type { BrainEngine } from '../engine.ts';
import { loadConfigWithEngine } from '../config.ts';
import { OperationError } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import type { FactoryAutopilotBootstrap } from './factory-bootstrap.ts';
import { createWorkerControlPort } from './worker-control.ts';
import { installProtectedWorkerRuntime } from './worker-runtime-binding.ts';
import type { WorkerControlPort } from './worker-control-contract.ts';
import { resolveAutopilotPause } from './autopilot-pause.ts';
import { createAutopilotControlService } from './queue-control.ts';
import { digest } from '../persistence/digest.ts';
import { createHash } from 'node:crypto';
import { tryAcquireDbLock } from '../db-lock.ts';

export interface AutopilotRuntime {
  workerControlFor(queueName: string): WorkerControlPort;
}
/** Scheduler-side port: submits only protected tasks its owner approval names. */
export interface AutopilotSchedulerPort {
  /**
   * `key` is the scheduler's deterministic slot key; it derives the retained
   * request UUID, so a repeated tick replays the original row. `input` receives
   * the approval's bound source. Refuses (no row) any task without a scheduler
   * approval whose policy the same client's worker approval also holds.
   */
  submit(request: { task: string; sourceId?: string; key: string; input: (sourceId: string) => Record<string, unknown> }):
    Promise<{ id: number; coalesced: boolean; task: string; sourceId: string }>;
}
const starts = new WeakMap<BrainEngine, () => Promise<AutopilotRuntime>>();
const schedulers = new WeakMap<BrainEngine, () => Promise<AutopilotSchedulerPort>>();
/** Retained request identity: a UUID-shaped digest of client + slot key, never caller-chosen. */
function schedulerRequestId(clientId: string, key: string): string {
  const h = createHash('sha256').update(`gbrain-autopilot-scheduler-v1\0${clientId}\0${key}`).digest('hex').split('');
  h[12] = '5'; h[16] = ((parseInt(h[16], 16) & 3) | 8).toString(16);
  const x = h.join('');
  return `${x.slice(0, 8)}-${x.slice(8, 12)}-${x.slice(12, 16)}-${x.slice(16, 20)}-${x.slice(20, 32)}`;
}
function unavailable(): never {
  throw new OperationError('autopilot_owner_unavailable', 'This engine has no qualified protected autopilot runtime.');
}

/** Called only by createEngine, with the private raw engine and its public facade. */
export function bindFactoryAutopilotRuntime(raw: BrainEngine, facade: BrainEngine, bootstrap: FactoryAutopilotBootstrap): void {
  if (isDeploymentRuntime(raw) || !isDeploymentRuntime(facade) || starts.has(facade)) return unavailable();
  starts.set(facade, async () => {
    const config = await loadConfigWithEngine(raw);
    if (!config) return unavailable();
    const { owner, facts } = await bootstrap.initialize(config);
    // The only place holding raw engine + owner + facts: bind the protected
    // extraction/embedding pumps and the native completion verifier once. The
    // binders refuse the facade and refuse any later replacement.
    installProtectedWorkerRuntime(raw, owner, facts, config);
    // Typed pause control: read once here; every port of this runtime shares it.
    const pause = resolveAutopilotPause(config);
    return Object.freeze({
      workerControlFor(queueName: string): WorkerControlPort {
        const matches = owner.files.policy.workerApprovals.filter(a => a.queues.includes(queueName));
        if (typeof queueName !== 'string' || !queueName || matches.length !== 1) return unavailable();
        const approval = matches[0];
        // A fresh queue-specific port makes registered handler scope immutable
        // after its ready handshake. The private credential never crosses it.
        return createWorkerControlPort(raw, { enabled: true, approval,
          credential: { prepare: () => owner.credentials.prepare(approval.clientId),
            current: () => owner.credentials.current(approval.clientId) },
          privateDomains: { serviceApprovals: owner.files.policy.serviceApprovals,
            extractionApprovals: owner.files.policy.extractionApprovals, ownerDomains: owner.domains }, pause });
      },
    });
  });
  let scheduler: Promise<AutopilotSchedulerPort> | undefined;
  schedulers.set(facade, () => {
    scheduler ??= (async () => {
      const config = await loadConfigWithEngine(raw);
      if (!config) return unavailable();
      // Same factory-cached owner the worker binds; no worker pump is installed here.
      const { owner } = await bootstrap.initialize(config);
      const { workerApprovals, serviceApprovals } = owner.files.policy;
      const lanes = serviceApprovals.filter(a => a.roles.includes('scheduler')).flatMap(approval => {
        const workers = workerApprovals.filter(w => w.clientId === approval.clientId && w.sourceId === approval.sourceId);
        if (workers.length !== 1 || workers[0].queues.length !== 1) return [];
        const worker = workers[0];
        // Only a policy the worker will accept at claim (assertServiceTaskAuthority digest match).
        const tasks = approval.tasks.filter(t => worker.tasks.some(w => digest(w) === digest(t))).map(t => t.name);
        return [{ approval, queue: worker.queues[0], tasks,
          control: createAutopilotControlService(raw, { enabled: true, approvals: [approval], queue: worker.queues[0] }) }];
      });
      if (!lanes.length) return unavailable();
      return Object.freeze({
        async submit(request: Parameters<AutopilotSchedulerPort['submit']>[0]) {
          const lane = lanes.filter(l => l.tasks.includes(request.task) && (request.sourceId === undefined || l.approval.sourceId === request.sourceId));
          if (lane.length !== 1 || typeof request.key !== 'string' || !request.key) {
            throw new OperationError('autopilot_task_unapproved', `No single protected scheduler approval admits '${String(request.task).slice(0, 80)}'${request.sourceId === undefined ? '' : ` for source ${String(request.sourceId).slice(0, 80)}`}.`);
          }
          const { approval, queue, control } = lane[0];
          // Single flight per task and bound source, like the legacy maxPending/maxWaiting
          // guards; the check and the insert hold one per-client db lock across schedulers.
          const lock = await tryAcquireDbLock(raw, `autopilot-scheduler:${queue}:${approval.clientId}`, 2);
          if (!lock) throw new OperationError('autopilot_scheduler_busy', 'Another autopilot scheduler is submitting for this protected client.');
          try {
            const [inflight] = await raw.executeRaw<{ id: number }>(`SELECT id FROM minion_jobs WHERE queue=$1 AND name=$2
              AND status IN ('waiting','active','delayed','waiting-children','paused') AND submission_authority->>'kind'='autopilot_service'
              AND submission_authority->>'clientId'=$3 AND submission_authority->>'sourceId'=$4 ORDER BY id LIMIT 1`,
            [queue, request.task, approval.clientId, approval.sourceId]);
            const view = { task: request.task, sourceId: approval.sourceId };
            if (inflight) return { id: Number(inflight.id), coalesced: true, ...view };
            // Credential IO outside the control transaction; the service re-verifies the token itself.
            await owner.credentials.prepare(approval.clientId);
            const bearer = owner.credentials.current(approval.clientId);
            const requestId = schedulerRequestId(approval.clientId, request.key);
            const prior = await control.status(bearer, requestId);
            // Always through schedule(): a same-key replay with different input is an idempotency_conflict.
            const job = await control.schedule(bearer, { requestId, task: request.task, input: request.input(approval.sourceId), publications: [] });
            return { id: job.id, coalesced: prior !== null, ...view };
          } finally { await lock.release(); }
        },
      });
    })();
    // A failed start is not cached: provisioning can complete before a later tick.
    const pending = scheduler;
    void pending.catch(() => { if (scheduler === pending) scheduler = undefined; });
    return pending;
  });
}

/** Scheduler process only. Throws (unavailable) when no protected owner is installed. */
export async function startAutopilotScheduler(engine: BrainEngine): Promise<AutopilotSchedulerPort> {
  const start = schedulers.get(engine);
  if (!start) return unavailable();
  return start();
}

export function startAutopilotRuntime(engine: BrainEngine): Promise<AutopilotRuntime> {
  const start = starts.get(engine);
  if (!start) return unavailable();
  return start();
}

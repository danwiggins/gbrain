/** Protected finite controls for the existing Minion worker, default-off. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest } from '../persistence/digest.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { MinionQueue } from '../minions/queue.ts';
import { admissionKilled, resolveTtlNames, TTL_NOTICE_SHOWN_KEY, ttlNoticeGraceMs, type WaitingTtlTickResult } from '../minions/admission.ts';
import { serviceVerifier } from './authority.ts';
import { createExtractionProducer } from './extraction-producer.ts';
import { ownerDomainConfig } from './extraction-owner-index.ts';
import { normalizeServiceControlJson } from './queue-control.ts';
import { runWorkerExtractionPump, runWorkerEmbeddingMaintenancePump, runWorkerPhasePump, readWorkerExecutionBinding } from './worker-extraction-permit.ts';
import { tryAcquireDbLock } from '../db-lock.ts';
import { embedBackfillLockId, EMBED_BACKFILL_LOCK_TTL_MIN } from '../embed-backfill-lock.ts';
import { recordSpend } from '../spend-log.ts';
import { createWorkerQueueScope, lockWorkerQueueCall, prepareWorkerQueueCall, readWorkerQueueCall,
  workerQueueBinding, workerQueuePredicate, type WorkerQueueScope } from './worker-control-authority.ts';
import { validateWorkerPrivateInventory, type WorkerPrivateDomains } from './worker-private-inventory.ts';
import type { WorkerControlApproval, WorkerControlPort, WorkerCredential, WorkerStartupState } from './worker-control-contract.ts';
import { AUTOPILOT_RUNNING, autopilotPauseParksJob, type AutopilotPauseState } from './autopilot-pause.ts';

export function createWorkerControlPort(engine: BrainEngine, options: {
  enabled?: boolean;
  approval: WorkerControlApproval;
  credential: WorkerCredential;
  privateDomains: WorkerPrivateDomains;
  /** Constructor snapshot of the typed pause control; absent = running. */
  pause?: AutopilotPauseState;
}): WorkerControlPort {
  if (isDeploymentRuntime(engine)) throw new OperationError('permission_denied', 'Protected native worker construction requires its owner engine.');
  const enabled = options.enabled === true;
  const pause = options.pause ?? AUTOPILOT_RUNNING;
  // Paused autopilot names are never claimed and never TTL-swept: the rows stay
  // `waiting` untouched (no attempt, no status change) until unpause + restart.
  const parked = (name: string) => autopilotPauseParksJob(pause, name);
  const approval = normalizeServiceControlJson(options.approval);
  const domains = structuredClone(options.privateDomains);
  if (!domains || Object.keys(domains).sort().join(',') !== 'extractionApprovals,ownerDomains,serviceApprovals'
    || ![domains.serviceApprovals, domains.extractionApprovals, domains.ownerDomains].every(list => Array.isArray(list) && list.length <= 128)) {
    throw new OperationError('invalid_params', 'Invalid finite private worker domains.');
  }
  serviceVerifier(engine, domains.serviceApprovals);
  // Constructor-only validation: disabled producer performs no SQL or provider work.
  createExtractionProducer(engine, { enabled: false, approvals: domains.extractionApprovals, ownerDomains: domains.ownerDomains });
  domains.ownerDomains = domains.ownerDomains.map(ownerDomainConfig);
  const initialScope = createWorkerQueueScope(engine, approval, options.credential);
  let selectedScope: WorkerQueueScope | undefined;
  let queue: MinionQueue | undefined;
  let ready: Extract<WorkerStartupState, { state: 'ready' }> | undefined;
  let readySignature: string | undefined;
  const required = () => {
    if (!enabled || !queue || !ready || !selectedScope) throw new OperationError('worker_control_not_ready', 'The protected worker has no ready startup handshake.');
    return queue;
  };
  const native = async <T>(run: () => Promise<T>): Promise<T> => {
    try { return await run(); }
    catch (error) {
      if (error && typeof error === 'object' && 'code' in error && ['55P03', '57014'].includes(String(error.code))) {
        throw new OperationError('worker_control_busy', 'The native worker control transaction exceeded its bounded lock or statement wait.', 'Retain the original job and lease; do not infer completion or create a new intent.');
      }
      throw error;
    }
  };
  /** The permit's own binding, never the handler's selector. */
  const embeddingBinding = async (id: number, token: string) => {
    const binding = readWorkerExecutionBinding(engine, await required().prepareWorkerExtraction(id, token));
    if (binding.task !== 'embed-backfill') throw new OperationError('permission_denied', 'Only the protected embed-backfill task holds an embedding source lock or spend ledger.');
    return binding;
  };
  const waitingTtlTick = async (): Promise<WaitingTtlTickResult> => {
    const current = required(); const scope = selectedScope!;
    if (admissionKilled()) return { phase: 'killed', cancelled: 0, by_name: {} };
    const call = await prepareWorkerQueueCall(scope, engine);
    const decision = await engine.transaction(async tx => {
      await tx.executeRaw("SELECT set_config('lock_timeout','1000ms',true),set_config('statement_timeout','5000ms',true)");
      await lockWorkerQueueCall(tx, scope, call);
      const flag = (await tx.getConfig(TTL_NOTICE_SHOWN_KEY))?.trim() ?? '';
      if (flag === '') {
        const ttls = await resolveTtlNames(tx); let affected = 0;
        const where = workerQueuePredicate(scope, 2);
        for (const [name, hours] of ttls) {
          if (!workerQueueBinding(scope).tasks.includes(name) || parked(name)) continue;
          const [count] = await tx.executeRaw<{ count: string }>(`SELECT count(*)::text AS count FROM minion_jobs
            WHERE name=$1 AND status='waiting' AND updated_at<now()-($2*interval '1 hour') AND (${where.sql})`, [name, hours, ...where.params]);
          affected += Number(count.count);
        }
        // One fixed server-owned notice key, never a general configuration writer.
        await tx.setConfig(TTL_NOTICE_SHOWN_KEY, new Date().toISOString());
        return { phase: 'notice' as const, cancelled: 0, by_name: {}, affected };
      }
      if (flag !== 'true') {
        const at = Date.parse(flag);
        if (Number.isFinite(at) && Date.now() - at < ttlNoticeGraceMs()) return { phase: 'grace' as const, cancelled: 0, by_name: {} };
      }
      return undefined;
    });
    return decision ?? { phase: 'swept', ...await current.handleWaitingTTL({ skip: parked }) };
  };
  return Object.freeze({
    async startup(supplied) {
      if (!enabled) return { state: 'disabled', code: 'worker_control_disabled' };
      const input = normalizeServiceControlJson(supplied);
      if (!input || Object.keys(input).sort().join(',') !== 'queue,registeredNames' || typeof input.queue !== 'string'
        || !Array.isArray(input.registeredNames) || input.registeredNames.length > 256
        || input.registeredNames.some(name => typeof name !== 'string')) throw new OperationError('invalid_params', 'Invalid protected worker startup input.');
      const binding = workerQueueBinding(initialScope);
      if (!binding.queues.includes(input.queue)) return { state: 'unsupported', code: 'worker_queue_unapproved' };
      const supportedNames = binding.tasks.filter(name => input.registeredNames.includes(name)).sort();
      if (!supportedNames.length) return { state: 'unsupported', code: 'worker_handlers_unavailable' };
      const signature = digest({ queue: input.queue, supportedNames });
      if (readySignature && readySignature !== signature) return { state: 'blocked', code: 'worker_startup_binding_changed' };
      const scope = createWorkerQueueScope(engine, { ...approval, queues: [input.queue], tasks: approval.tasks.filter(task => supportedNames.includes(task.name)) }, options.credential);
      const call = await prepareWorkerQueueCall(scope, engine);
      await native(() => engine.transaction(async tx => {
        await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
        await tx.executeRaw('SELECT 1');
        await readWorkerQueueCall(tx, scope, call);
        await validateWorkerPrivateInventory(tx, { ...approval, queues: [input.queue] }, domains);
      }));
      if (readySignature && readySignature !== signature) return { state: 'blocked', code: 'worker_startup_binding_changed' };
      if (!ready) {
        selectedScope = scope;
        queue = new MinionQueue(engine, {}, scope);
        await queue.ensureSchema();
        readySignature = signature;
        ready = Object.freeze({ state: 'ready', protocol: 'worker-control-v1', bindingDigest: workerQueueBinding(scope).bindingDigest,
          queue: input.queue, supportedNames: Object.freeze(supportedNames) });
      }
      return ready;
    },
    claim: (token, duration, name, handlers) => native(() => {
      const current = required();
      if (name !== ready!.queue) throw new OperationError('permission_denied', 'This worker queue differs from its ready binding.');
      return current.claim(token, duration, name, handlers.filter(handler => ready!.supportedNames.includes(handler) && !parked(handler)));
    }),
    renewLock: (...args) => native(() => required().renewLock(...args)),
    completeJob: (...args) => native(() => required().completeJob(...args)),
    failJob: (...args) => native(() => required().failJob(...args)),
    releaseLeaseFullJob: (...args) => native(() => required().releaseLeaseFullJob(...args)),
    cancelJob: (...args) => native(() => required().cancelJob(...args)),
    handleTimeouts: () => native(() => required().handleTimeouts()),
    handleWallClockTimeouts: (...args) => native(() => required().handleWallClockTimeouts(...args)),
    promoteDelayed: () => native(() => required().promoteDelayed()),
    handleStalled: (...args) => native(() => required().handleStalled(...args)),
    updateProgress: (...args) => native(() => required().updateProgress(...args)),
    updateTokens: (...args) => native(() => required().updateTokens(...args)),
    readInbox: (...args) => native(() => required().readInbox(...args)),
    authorizeExecution: (...args) => native(() => required().authorizeWorkerExecution(...args)),
    runExtraction: (id, token, signal, shutdown) => native(async () =>
      runWorkerExtractionPump(engine, await required().prepareWorkerExtraction(id, token), signal, shutdown)),
    runEmbeddingMaintenance: (id, token, signal, shutdown) => native(async () =>
      runWorkerEmbeddingMaintenancePump(engine, await required().prepareWorkerExtraction(id, token), signal, shutdown)),
    runPhases: (id, token, signal, shutdown) => native(async () =>
      runWorkerPhasePump(engine, await required().prepareWorkerExtraction(id, token), pause, signal, shutdown)),
    acquireEmbeddingSourceLock: (id, token, sourceId) => native(async () => {
      const binding = await embeddingBinding(id, token);
      if (sourceId !== binding.sourceId) throw new OperationError('permission_denied', 'The embedding source differs from the original native binding.');
      const lock = await tryAcquireDbLock(engine, embedBackfillLockId(binding.sourceId), EMBED_BACKFILL_LOCK_TTL_MIN);
      return lock ? Object.freeze({ id: lock.id, acquiredAt: lock.acquiredAt, acquisitionToken: lock.acquisitionToken,
        release: () => lock.release(), refresh: (opts?: { signal?: AbortSignal }) => lock.refresh(opts) }) : null;
    }),
    settleEmbeddingSpend: (id, token, spendCents) => native(async () => {
      if (!Number.isSafeInteger(spendCents) || spendCents < 0 || spendCents > 100_000_000) {
        throw new OperationError('invalid_params', 'Embedding spend must be a bounded whole number of cents.');
      }
      const binding = await embeddingBinding(id, token);
      if (spendCents > 0) await recordSpend(engine, { clientId: binding.clientId, tokenName: null, operation: 'embed-backfill', spendCents });
    }),
    readClaimedJob: (...args) => native(() => required().readClaimedWorkerJob(...args)),
    appendLog: (...args) => native(() => required().appendWorkerLog(...args)),
    isActive: (...args) => native(() => required().isWorkerJobActive(...args)),
    releaseForPause: (...args) => native(() => required().releaseWorkerForPause(...args)),
    deferQuietHours: (...args) => native(() => required().deferWorkerQuietHours(...args)),
    waitingTtlTick: () => native(waitingTtlTick),
    autopilotPause: () => pause,
  } satisfies WorkerControlPort);
}

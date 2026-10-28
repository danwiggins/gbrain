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

export interface AutopilotRuntime {
  workerControlFor(queueName: string): WorkerControlPort;
}
const starts = new WeakMap<BrainEngine, () => Promise<AutopilotRuntime>>();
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
}

export function startAutopilotRuntime(engine: BrainEngine): Promise<AutopilotRuntime> {
  const start = starts.get(engine);
  if (!start) return unavailable();
  return start();
}

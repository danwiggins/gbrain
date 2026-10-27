/** Code-owned factory seam. No raw-engine accessor or caller-selected callback. */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { OperationError } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { createPreparedFactAdapter } from '../persistence/extracted-fact-admission.ts';
import type { PreparedFactAdapter } from '../persistence/extracted-fact-contract.ts';
import { registerAutopilotFactBootstrap } from './runtime-bootstrap.ts';
import { prepareProtectedOwner, type ProtectedOwnerRuntime } from './owner-runtime.ts';
import { createProtectedPublicationOwner } from './publication-owner.ts';

export interface FactoryAutopilotBootstrap {
  initialize(config: GBrainConfig): Promise<Readonly<{ owner: ProtectedOwnerRuntime; facts: PreparedFactAdapter }>>;
  /** Factory-private state. Never returned by a job/HTTP operation. */
  prepare(config: GBrainConfig, clientId: string): Promise<Readonly<{
    owner: ProtectedOwnerRuntime; facts: PreparedFactAdapter;
  }>>;
  close(): void;
}
function unavailable(): never {
  throw new OperationError('owner_unavailable', 'The protected autopilot runtime is unavailable.');
}

/** Registration itself performs no DB, filesystem, token or migration work. */
export function installFactoryAutopilotBootstrap(engine: BrainEngine): FactoryAutopilotBootstrap {
  if (isDeploymentRuntime(engine)) return unavailable();
  let closed = false;
  let preparing: Promise<Readonly<{ owner: ProtectedOwnerRuntime; facts: PreparedFactAdapter }>> | undefined;
  let installed: ProtectedOwnerRuntime | undefined;
  const ensure = (config: GBrainConfig) => {
    if (closed) return unavailable();
    if (!preparing) {
      preparing = (async () => {
        const owner = await prepareProtectedOwner(engine);
        if (closed) { owner.credentials.close(); return unavailable(); }
        try {
          const facts = await createPreparedFactAdapter(engine, config, createProtectedPublicationOwner(owner));
          if (closed) { owner.credentials.close(); return unavailable(); }
          installed = owner;
          return Object.freeze({ owner, facts });
        } catch (error) { owner.credentials.close(); throw error; }
      })();
      // A failed start does not cache an imaginary ready runtime. A later action
      // can retry after protected provisioning; no background repair is started.
      const pending = preparing;
      void pending.catch(() => { if (preparing === pending) preparing = undefined; });
    }
    return preparing;
  };
  const bootstrap: FactoryAutopilotBootstrap = Object.freeze({
    initialize: ensure,
    async prepare(config: GBrainConfig, clientId: string) {
      const state = await ensure(config);
      if (closed || !state.owner.files.policy.extractionApprovals.some(a => a.clientId === clientId)) return unavailable();
      // This is outside the native publication transaction. Every guard checks
      // this actual token again under S/A/token locks, including resumed work.
      await state.owner.credentials.prepare(clientId);
      if (closed) return unavailable();
      return state;
    },
    close() { closed = true; installed?.credentials.close(); },
  });
  registerAutopilotFactBootstrap(engine, async (config, clientId) => { await bootstrap.prepare(config, clientId); });
  return bootstrap;
}

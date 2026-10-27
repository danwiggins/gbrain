/** Exact-engine lifecycle hook installed only by the code-owned engine factory. */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { OperationError } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';

type Bootstrap = (config: GBrainConfig) => Promise<void>;
interface Registration { bootstrap: Bootstrap; pending?: Promise<void>; completed: boolean; }
const registrations = new WeakMap<BrainEngine, Registration>();

export function registerAutopilotFactBootstrap(engine: BrainEngine, bootstrap: Bootstrap): void {
  if (isDeploymentRuntime(engine) || typeof bootstrap !== 'function') {
    throw new OperationError('permission_denied', 'Autopilot bootstrap requires the private engine owner.');
  }
  const existing = registrations.get(engine);
  if (existing && existing.bootstrap !== bootstrap) {
    throw new OperationError('permission_denied', 'A live autopilot bootstrap cannot be rebound.');
  }
  if (!existing) registrations.set(engine, { bootstrap, completed: false });
}

/**
 * Called by the static prepared-fact preparer, after the native claim transaction
 * has closed and before publication begins. It is never called from a status read.
 * Every consumer entry point converges here; no private-family FIFO skipping.
 * An operator fixture may instead install its explicit fact owner directly.
 */
export async function ensureAutopilotFactBootstrap(engine: BrainEngine, config: GBrainConfig): Promise<void> {
  const registration = registrations.get(engine);
  if (!registration || registration.completed) return;
  if (registration.pending) return registration.pending;
  const pending = Promise.resolve().then(() => registration.bootstrap(config));
  registration.pending = pending;
  try {
    await pending;
    registration.completed = true;
  } finally {
    registration.pending = undefined;
  }
  // The preparer must still verify actual brain ID, owner binding and current
  // credentials on every call. This completion flag is not authorization.
}

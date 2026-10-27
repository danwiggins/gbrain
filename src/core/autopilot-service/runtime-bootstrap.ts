/** Exact-engine lifecycle hook installed only by the code-owned engine factory. */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { OperationError } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';

type Bootstrap = (config: GBrainConfig, clientId: string) => Promise<void>;
interface Registration { bootstrap: Bootstrap; pending: Map<string, Promise<void>>; }
const registrations = new WeakMap<BrainEngine, Registration>();

export function registerAutopilotFactBootstrap(engine: BrainEngine, bootstrap: Bootstrap): void {
  if (isDeploymentRuntime(engine) || typeof bootstrap !== 'function') {
    throw new OperationError('permission_denied', 'Autopilot bootstrap requires the private engine owner.');
  }
  const existing = registrations.get(engine);
  if (existing && existing.bootstrap !== bootstrap) {
    throw new OperationError('permission_denied', 'A live autopilot bootstrap cannot be rebound.');
  }
  if (!existing) registrations.set(engine, { bootstrap, pending: new Map() });
}

/**
 * Called by the static prepared-fact preparer, after the native claim transaction
 * has closed and before publication begins. It is never called from a status read.
 * Every consumer entry point converges here; no private-family FIFO skipping.
 * An operator fixture may instead install its explicit fact owner directly.
 */
export async function ensureAutopilotFactBootstrap(engine: BrainEngine, config: GBrainConfig, clientId: string): Promise<void> {
  if (typeof clientId !== 'string' || !clientId || clientId.length > 255) {
    throw new OperationError('permission_denied', 'A prepared fact requires its original native service principal.');
  }
  const registration = registrations.get(engine);
  if (!registration) return;
  const existing = registration.pending.get(clientId);
  if (existing) return existing;
  const pending = Promise.resolve().then(() => registration.bootstrap(config, clientId));
  registration.pending.set(clientId, pending);
  try {
    await pending;
  } finally {
    registration.pending.delete(clientId);
  }
  // The factory retains its immutable owner installation but prepares the
  // original principal's live credential outside the TX on EVERY action.
  // A successful earlier bootstrap is never cached authorization.
}

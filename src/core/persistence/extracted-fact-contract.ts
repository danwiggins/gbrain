import { AsyncLocalStorage } from 'node:async_hooks';
import type { BrainEngine } from '../engine.ts';
import type { FrozenExtractedFact } from '../autopilot-service/extraction-contract.ts';
import { OperationError } from '../ops/contract.ts';
import type { WriteAuthority } from './model.ts';
import type { WriteReceipt } from './types.ts';
import { isDeploymentRuntime } from './deployment-runtime.ts';
import { requireUuid } from './digest.ts';

export const PREPARED_FACT_OPERATION = 'extract_facts';
export const PREPARED_FACT_FILE = '.gbrain-autopilot-extraction-v1.prepared-fact-v1.json';
export interface PreparedFactRefs {
  parentJobId: number; childJobId: number; requestId: string; ordinal: number;
  planDigest: string; snapshotDigest: string; factDigest: string;
}
export interface FactSourceDependency {
  sourceId: string; sourceIncarnation: string; slug: string; pageId: number; revision: string;
  predecessorRequestId?: string; predecessorIntentDigest?: string;
}
/** Exact immutable native wire. Facts come only from the canonical private plan. */
export interface PreparedFactIntent {
  kind: 'prepared_fact_v1'; version: 1; refs: PreparedFactRefs;
  client_id: string; source_id: string; source_incarnation: string;
  slug: string; page_id: number; expected_revision: string; fence: boolean;
  sourceDependency: FactSourceDependency; factoryBindingDigest: string;
  fact: FrozenExtractedFact; resolvedEntitySlug: string | null; admittedAt: string;
}
export interface FactoryVerifiedPublication {
  authority: WriteAuthority; sourceDependency: FactSourceDependency; bindingDigest: string;
  /** Derived only from the exact protected private-input/target permission. */
  privatePagesAllowed: boolean;
}
export type PreparedFactPhase = 'admit' | 'apply' | 'status';
/** Server-only code, never a callback, raw engine or proof received from a worker. */
export type PreparedFactGuard = (tx: BrainEngine, refs: Readonly<PreparedFactRefs>, phase: PreparedFactPhase,
  concrete: Readonly<{ intentDigest: string; intent: PreparedFactIntent }>) => Promise<FactoryVerifiedPublication>;
export interface PreparedFactOwner { readonly bindingDigest: string; readonly guard: PreparedFactGuard; }
export interface PreparedFactAdapter {
  admit(refs: PreparedFactRefs): Promise<WriteReceipt>;
  status(refs: PreparedFactRefs): Promise<WriteReceipt | null>;
}
export interface PreparedFactAuthority {
  version: 1; brainId: string; bindingDigest: string; refs: PreparedFactRefs;
  sourceDependency: FactSourceDependency; intentDigest: string;
}
export interface InstalledFactOwner { readonly owner: PreparedFactOwner; readonly brainId: string; }
interface RegisteredFactOwner extends InstalledFactOwner { readonly registration: PreparedFactOwner; }
const owners = new WeakMap<BrainEngine, RegisteredFactOwner>();
const admission = new AsyncLocalStorage<PreparedFactAuthority>();
export class PreparedFactPermitUnavailableError extends OperationError {
  constructor() { super('owner_unavailable', 'The original prepared fact is parked pending its protected execution permit.'); }
}
/** One actual private engine/brain; transaction clones use captured closures, not this lookup. */
export async function installPreparedFactOwner(engine: BrainEngine, owner: PreparedFactOwner): Promise<InstalledFactOwner> {
  const fields = Object.getOwnPropertyDescriptors(owner);
  const keys = Reflect.ownKeys(owner);
  if (isDeploymentRuntime(engine) || keys.length !== 2 || keys.some(key => key !== 'bindingDigest' && key !== 'guard')
    || !fields.bindingDigest || !('value' in fields.bindingDigest) || !fields.guard || !('value' in fields.guard)
    || typeof fields.bindingDigest.value !== 'string' || !/^[a-f0-9]{64}$/.test(fields.bindingDigest.value)
    || typeof fields.guard.value !== 'function') {
    throw new OperationError('permission_denied', 'Prepared fact publication requires a private protected owner.');
  }
  const snapshot: PreparedFactOwner = Object.freeze({ bindingDigest: fields.bindingDigest.value, guard: fields.guard.value });
  const [brain] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  if (!brain || typeof brain.brain_id !== 'string') throw new OperationError('permission_denied', 'The prepared-fact brain is not initialized.');
  const brainId = requireUuid(brain.brain_id);
  const existing = owners.get(engine);
  if (existing && (existing.registration !== owner || existing.brainId !== brainId
    || existing.owner.bindingDigest !== snapshot.bindingDigest || existing.owner.guard !== snapshot.guard)) {
    throw new OperationError('permission_denied', 'A prepared-fact owner cannot be rebound on a live engine.');
  }
  const installed = existing ?? Object.freeze({ owner: snapshot, brainId, registration: owner });
  owners.set(engine, installed);
  return installed;
}
export function preparedFactOwner(engine: BrainEngine): InstalledFactOwner {
  const installed = owners.get(engine);
  if (!installed) throw new PreparedFactPermitUnavailableError();
  return installed;
}
export async function assertPreparedFactBrain(tx: BrainEngine, installed: InstalledFactOwner): Promise<void> {
  const [brain] = await tx.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  if (brain?.brain_id !== installed.brainId) throw new OperationError('permission_denied', 'The prepared-fact engine changed brains.');
}
export function withPreparedFactAdmission<T>(authority: PreparedFactAuthority, run: () => Promise<T>): Promise<T> {
  return admission.run(authority, run);
}
export function currentPreparedFactAdmission(): PreparedFactAuthority | undefined { return admission.getStore(); }

import { AsyncLocalStorage } from 'node:async_hooks';
import type { BrainEngine } from '../engine.ts';
import type { FrozenExtractedFact } from '../autopilot-service/extraction-contract.ts';
import { OperationError } from '../ops/contract.ts';
import type { SqlEngine, WriteAuthority, WriteRequest } from './model.ts';
import type { WriteReceipt } from './types.ts';
import { isDeploymentRuntime } from './deployment-runtime.ts';
import { requireUuid } from './digest.ts';
import { digest } from './digest.ts';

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
  statusOnly?: false;
  authority: WriteAuthority; sourceDependency: FactSourceDependency; bindingDigest: string;
  /** Derived only from the exact protected private-input/target permission. */
  privatePagesAllowed: boolean;
}
export type PreparedFactPhase = 'admit' | 'apply' | 'status';
/** Server-only code, never a callback, raw engine or proof received from a worker. */
export interface FactoryVerifiedAbsentStatus { statusOnly: true; bindingDigest: string; }
type PreparedFactGuardArgs = [phase: PreparedFactPhase, concrete: Readonly<{ intentDigest: string; intent: PreparedFactIntent }>]
  | [phase: 'status', concrete: Readonly<{ intentDigest: null; intent: null }>];
export type PreparedFactGuard = (tx: BrainEngine, refs: Readonly<PreparedFactRefs>, ...args: PreparedFactGuardArgs)
  => Promise<FactoryVerifiedPublication | FactoryVerifiedAbsentStatus>;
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
interface PrivatePublication {
  engine: SqlEngine; authority: PreparedFactAuthority; intent: PreparedFactIntent;
  targetRevision: string; privatePagesAllowed: boolean;
}
const privatePublication = new AsyncLocalStorage<PrivatePublication>();
interface PrivateReceipt {
  engine: SqlEngine; authority: PreparedFactAuthority; sourceId: string;
  sourceIncarnation: string; slug: string; clientId: string; privatePagesAllowed: boolean;
}
const privateReceipt = new AsyncLocalStorage<PrivateReceipt>();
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
  assertOutsidePreparedFactReceipt();
  return admission.run(authority, run);
}
export function currentPreparedFactAdmission(): PreparedFactAuthority | undefined { return admission.getStore(); }
export function requirePreparedFactPublication(value: FactoryVerifiedPublication | FactoryVerifiedAbsentStatus): FactoryVerifiedPublication {
  if (value.statusOnly === true) throw new OperationError('permission_denied', 'Status-only authority cannot publish a prepared fact.');
  return value;
}

/** A retained JSON marker alone never grants private access. */
export function withPreparedFactVisibility<T>(engine: SqlEngine, authority: PreparedFactAuthority,
  intent: PreparedFactIntent, verified: FactoryVerifiedPublication, run: () => Promise<T>): Promise<T> {
  assertOutsidePreparedFactReceipt();
  if (verified.bindingDigest !== authority.bindingDigest || digest(verified.sourceDependency) !== digest(intent.sourceDependency)) {
    throw new OperationError('permission_denied', 'The protected prepared-fact dependency changed.');
  }
  return privatePublication.run({ engine, authority, intent, targetRevision: intent.expected_revision, privatePagesAllowed: verified.privatePagesAllowed }, run);
}
export function assertOutsidePreparedFactReceipt(): void {
  if (privateReceipt.getStore()) throw new OperationError('permission_denied', 'A receipt visibility scope cannot authorize mutation.');
}
/** Actual historical receipt access is independent of today's target CAS. It
 * grants no body-read override and cannot enter a mutation context. Callers
 * first prove the full original plan/intent/native tuple with the read helper. */
export async function withPreparedFactReceiptVisibility<T>(engine: SqlEngine, row: WriteRequest,
  intent: PreparedFactIntent, verified: FactoryVerifiedPublication, run: () => Promise<T>): Promise<T> {
  const authority = row.authority.preparedFact;
  if (!authority || authority.intentDigest !== digest(intent) || authority.bindingDigest !== verified.bindingDigest
    || digest(verified.sourceDependency) !== digest(intent.sourceDependency) || row.operation !== PREPARED_FACT_OPERATION
    || row.principal_kind !== 'oauth_client' || row.principal_id !== intent.client_id
    || row.source_id !== intent.source_id || row.source_incarnation !== intent.source_incarnation
    || row.slug !== intent.slug || row.page_id !== intent.page_id) {
    throw new OperationError('permission_denied', 'The original private fact receipt binding is unavailable.');
  }
  const [native] = await engine.executeRaw(`SELECT id FROM persistence_requests WHERE id=$1::uuid AND digest=$2
    AND authority->'preparedFact'=$3::text::jsonb AND principal_kind='oauth_client' AND principal_id=$4
    AND source_id=$5 AND source_incarnation=$6::uuid AND slug=$7 AND page_id=$8`,
  [row.id, row.digest, JSON.stringify(authority), intent.client_id, intent.source_id, intent.source_incarnation, intent.slug, intent.page_id]);
  if (!native) throw new OperationError('permission_denied', 'The original native fact receipt is unavailable.');
  return privateReceipt.run({ engine, authority, sourceId: intent.source_id, sourceIncarnation: intent.source_incarnation,
    slug: intent.slug, clientId: intent.client_id, privatePagesAllowed: verified.privatePagesAllowed }, run);
}
export async function permitsPreparedFactPrivatePage(engine: SqlEngine, authority: WriteAuthority, slug: string): Promise<boolean> {
  const receipt = privateReceipt.getStore();
  if (receipt && receipt.privatePagesAllowed && receipt.engine === engine && receipt.slug === slug && authority.preparedFact
    && digest(receipt.authority) === digest(authority.preparedFact) && authority.principal.kind === 'oauth_client'
    && authority.principal.id === receipt.clientId && authority.sourceId === receipt.sourceId
    && authority.sourceIncarnation === receipt.sourceIncarnation) return true;
  const context = privatePublication.getStore();
  const retained = authority.preparedFact;
  if (!context || context.engine !== engine || !context.privatePagesAllowed || !retained
    || digest(retained) !== digest(context.authority) || authority.principal.kind !== 'oauth_client'
    || authority.principal.id !== context.intent.client_id || authority.sourceId !== context.intent.source_id
    || authority.sourceIncarnation !== context.intent.source_incarnation) return false;
  const target = slug === context.intent.slug ? { pageId: context.intent.page_id, revision: context.targetRevision }
    : slug === context.intent.sourceDependency.slug ? context.intent.sourceDependency : null;
  if (!target) return false;
  const [row] = await engine.executeRaw(`SELECT 1 FROM pages p JOIN sources s ON s.id=p.source_id
    WHERE p.source_id=$1 AND p.slug=$2 AND p.id=$3 AND p.knowledge_revision=$4::uuid
      AND s.incarnation=$5::uuid AND p.deleted_at IS NULL AND NOT s.archived`,
  [authority.sourceId, slug, target.pageId, target.revision, authority.sourceIncarnation]);
  return !!row;
}
export function assertPreparedFactAdmission(input: {
  principal: WriteAuthority['principal']; authority: WriteAuthority; requestId?: string;
  sourceId: string; sourceIncarnation: string; slug: string; pageId?: number | null;
  callerIntent: Record<string, unknown>; intent: Record<string, unknown>;
}): void {
  const { principal, authority } = input;
  const active = currentPreparedFactAdmission();
  if (!active || !authority.preparedFact || digest(active) !== digest(authority.preparedFact)
    || principal.kind !== 'oauth_client' || principal.id !== authority.principal.id || authority.remote !== true
    || input.requestId !== active.refs.requestId || input.sourceId !== authority.sourceId || input.sourceIncarnation !== authority.sourceIncarnation
    || input.slug !== input.intent.slug || input.pageId !== input.intent.page_id
    || input.intent.client_id !== principal.id || input.intent.source_id !== input.sourceId || input.intent.source_incarnation !== input.sourceIncarnation
    || digest(input.intent) !== active.intentDigest || digest(input.callerIntent) !== active.intentDigest) {
    throw new OperationError('permission_denied', 'Prepared facts require their protected native admission context.');
  }
}

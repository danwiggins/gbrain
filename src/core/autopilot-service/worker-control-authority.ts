/** Owner-only finite queue authority. Neither capability nor call exposes SQL/engine/credential. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { digest, requireUuid } from '../persistence/digest.ts';
import { isValidSourceId } from '../source-id.ts';
import { deny, lockService, serviceVerifier, type VerifiedService } from './authority.ts';
import { assertProtectedServiceQueue, assertServicePublicationReceipts, assertServiceTaskAuthority, normalizeServiceControlJson, type ServiceTaskAuthority } from './queue-control.ts';
import type { WorkerControlApproval, WorkerCredential } from './worker-control-contract.ts';

declare const scopeBrand: unique symbol;
declare const callBrand: unique symbol;
export interface WorkerQueueScope { readonly [scopeBrand]: true; }
export interface WorkerQueueCall { readonly [callBrand]: true; }
interface ScopeState {
  engine: BrainEngine;
  approval: WorkerControlApproval;
  credential: WorkerCredential;
  verify: ReturnType<typeof serviceVerifier>;
  bindingDigest: string;
}
const scopes = new WeakMap<object, ScopeState>();
const calls = new WeakMap<object, { scope: WorkerQueueScope; verified: VerifiedService }>();
function state(scope: WorkerQueueScope): ScopeState {
  const value = scopes.get(scope);
  if (!value) return deny('A native protected worker scope is required.');
  return value;
}
function callState(scope: WorkerQueueScope, call: WorkerQueueCall) {
  const value = calls.get(call);
  if (!value || value.scope !== scope) return deny('This worker call belongs to a different native scope.');
  return value;
}
export function assertWorkerQueueOwner(scope: WorkerQueueScope, engine: BrainEngine): void {
  if (state(scope).engine !== engine) return deny('This worker scope belongs to another native engine instance.');
}
/** Called only by the private owner factory with server-owned configuration. */
export function createWorkerQueueScope(engine: BrainEngine, supplied: WorkerControlApproval, credential: WorkerCredential): WorkerQueueScope {
  const approval = normalizeServiceControlJson(supplied);
  if (!approval || Object.keys(approval).sort().join(',') !== 'clientId,protocol,queues,sourceId,sourceIncarnation,tasks,version'
    || approval.version !== 1 || approval.protocol !== 'worker-control-v1' || !approval.clientId
    || !isValidSourceId(approval.sourceId) || !Array.isArray(approval.queues) || !approval.queues.length
    || approval.queues.length > 16 || new Set(approval.queues).size !== approval.queues.length
    || approval.queues.some(queue => typeof queue !== 'string' || !/^[a-z][a-z0-9_-]{0,79}$/.test(queue))
    || !Array.isArray(approval.tasks) || approval.tasks.length > 64
    || typeof credential?.prepare !== 'function' || typeof credential.current !== 'function') {
    throw new OperationError('invalid_params', 'Invalid protected worker configuration.');
  }
  approval.sourceIncarnation = requireUuid(approval.sourceIncarnation);
  approval.queues.forEach(assertProtectedServiceQueue);
  const verify = serviceVerifier(engine, [{ clientId: approval.clientId, sourceId: approval.sourceId,
    roles: ['worker'], tasks: approval.tasks }]);
  const token = Object.freeze({}) as WorkerQueueScope;
  scopes.set(token, { engine, approval, credential, verify, bindingDigest: digest(approval) });
  return token;
}
export function workerQueueBinding(scope: WorkerQueueScope) {
  const { approval, bindingDigest } = state(scope);
  return Object.freeze({ bindingDigest, queues: Object.freeze([...approval.queues]),
    tasks: Object.freeze(approval.tasks.map(task => task.name)) });
}
/** Credential IO/refresh must happen before a native queue transaction starts. */
export async function prepareWorkerQueueCall(scope: WorkerQueueScope, engine: BrainEngine): Promise<WorkerQueueCall> {
  const current = state(scope);
  if (current.engine !== engine) return deny('This worker scope belongs to another native engine instance.');
  await current.credential.prepare();
  const verified = await current.verify(current.credential.current(), 'worker');
  const call = Object.freeze({}) as WorkerQueueCall;
  calls.set(call, { scope, verified });
  return call;
}
/** Acquire S -> A -> individual token at the actual native transaction entry. */
export async function lockWorkerQueueCall(tx: BrainEngine, scope: WorkerQueueScope, call: WorkerQueueCall, sourceWrite = false): Promise<void> {
  const { verified } = callState(scope, call);
  const current = state(scope);
  // Completion may stamp fixed source freshness. Acquire stronger S BEFORE A,
  // rather than upgrading a shared source lock after another waiter holds S.
  if (sourceWrite) await tx.executeRaw('SELECT id FROM sources WHERE id=$1 FOR NO KEY UPDATE', [verified.sourceId]);
  if (await lockService(tx, verified) !== current.approval.sourceIncarnation) return deny('The protected worker source was replaced.');
}
/** Status has a read-only current authorization point, never a lease/control write. */
export async function readWorkerQueueCall(tx: BrainEngine, scope: WorkerQueueScope, call: WorkerQueueCall): Promise<void> {
  const { verified } = callState(scope, call);
  if (await lockService(tx, verified, undefined, [], true) !== state(scope).approval.sourceIncarnation) return deny('The protected worker source was replaced.');
}
/** Read proof shares native S/A/token locks; never upgrades A or locks a job. */
export async function shareWorkerQueueCall(tx: BrainEngine, scope: WorkerQueueScope, call: WorkerQueueCall): Promise<void> {
  const { verified } = callState(scope, call);
  await tx.executeRaw('SELECT id FROM sources WHERE id=$1 FOR SHARE', [verified.sourceId]);
  await tx.executeRaw('SELECT client_id FROM oauth_clients WHERE client_id=$1 FOR SHARE', [verified.clientId]);
  await tx.executeRaw("SELECT token_hash FROM oauth_tokens WHERE token_hash=$1 AND client_id=$2 AND token_type='access' FOR SHARE", [verified.tokenHash, verified.clientId]);
  await readWorkerQueueCall(tx, scope, call);
}
/** Closed SQL expression; no caller-supplied column names, operators or SQL. */
export function workerQueuePredicate(scope: WorkerQueueScope, offset: number, alias: '' | 'j' | 'c' | 'p' | 'm' = '') {
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > 32) throw new TypeError('Invalid native worker parameter offset.');
  const { approval: a } = state(scope); const column = alias ? `${alias}.` : '';
  const at = (index: number) => `$${offset + index}`;
  return { sql: `${column}queue=ANY(${at(1)}::text[]) AND ${column}name=ANY(${at(2)}::text[])
    AND ${column}submission_authority->>'kind'='autopilot_service'
    AND ${column}submission_authority->>'clientId'=${at(3)}
    AND ${column}submission_authority->>'sourceId'=${at(4)}
    AND ${column}submission_authority->>'sourceIncarnation'=${at(5)}`,
  params: [[...a.queues], a.tasks.map(task => task.name), a.clientId, a.sourceId, a.sourceIncarnation] };
}
export interface WorkerControlRow {
  id: number; name: string; queue: string; data: Record<string, unknown>;
  submission_authority: ServiceTaskAuthority; status: string; lock_token: string | null;
  parent_job_id: number | null;
  claim_generation: string | number;
}
/** Validate actual retained row after the native path obtains its graph locks. */
export async function assertWorkerQueueRow(tx: BrainEngine, scope: WorkerQueueScope, call: WorkerQueueCall,
  row: WorkerControlRow, options: { lockToken?: string; completion?: boolean; readOnly?: boolean } = {}): Promise<void> {
  const { verified } = callState(scope, call); const { approval } = state(scope);
  if (!approval.queues.includes(row.queue) || !row.data || typeof row.data !== 'object' || Array.isArray(row.data)
    || row.submission_authority?.sourceIncarnation !== approval.sourceIncarnation) return deny('This job is outside its immutable worker scope.');
  let authority: ServiceTaskAuthority;
  try { authority = assertServiceTaskAuthority(row, verified); }
  catch (error) {
    if (error instanceof TypeError) return deny('The retained worker job authority is malformed.');
    throw error;
  }
  if (await lockService(tx, verified, authority.policy, authority.publications, options.readOnly === true) !== approval.sourceIncarnation) return deny('The worker source incarnation changed.');
  if (options.lockToken !== undefined) {
    if (row.status !== 'active' || row.lock_token !== options.lockToken) return deny('The worker job lease is no longer current.');
    const generation = String(row.claim_generation);
    if (!/^[1-9][0-9]*$/.test(generation)) return deny('The worker job lease generation is invalid.');
    const [lease] = await tx.executeRaw<{ live: boolean }>(`SELECT lock_until>clock_timestamp() AS live FROM minion_jobs
      WHERE id=$1 AND status='active' AND lock_token=$2 AND claim_generation=$3::bigint`, [row.id, options.lockToken, generation]);
    if (!lease?.live) return deny('The worker job lease expired.');
  }
  if (options.completion) await assertServicePublicationReceipts(tx, verified, authority);
}

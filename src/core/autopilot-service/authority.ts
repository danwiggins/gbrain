import type { BrainEngine } from '../engine.ts';
import type { AuthInfo } from '../ops/contract.ts';
import { OperationError } from '../ops/contract.ts';
import { slugUnderBoundPrefixes } from '../ops/context.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { isValidSourceId } from '../source-id.ts';
import { hashToken } from '../utils.ts';
import type { ServiceApproval, TaskPolicy, RequiredPublication } from './contracts.ts';

export const QUEUE = 'autopilot-service-v1';
export function deny(message: string): never { throw new OperationError('permission_denied', message); }
export interface VerifiedService {
  clientId: string;
  sourceId: string;
  approval: ServiceApproval;
  tokenHash: string;
}
const CANONICAL = new Set(['put_page', 'capture', 'delete_page', 'restore_page', 'revert_version',
  'add_tag', 'remove_tag', 'add_link', 'remove_link', 'add_timeline_entry', 'remember',
  'forget', 'forget_fact', 'takes_add', 'takes_update', 'takes_supersede', 'takes_resolve']);

export function serviceVerifier(engine: BrainEngine, supplied: readonly ServiceApproval[]) {
  const approvals = structuredClone(supplied);
  const ids = new Set<string>();
  for (const a of approvals) {
    if (!a.clientId || ids.has(a.clientId) || !isValidSourceId(a.sourceId) || !a.roles.length
      || a.roles.some(r => !['scheduler', 'worker'].includes(r)) || !a.tasks.length) deny('Invalid protected service approval.');
    ids.add(a.clientId);
    const tasks = new Set<string>();
    for (const t of a.tasks) {
      if (!/^[a-z][a-z0-9_-]{0,79}$/.test(t.name) || tasks.has(t.name)
        || typeof t.requiresPublication !== 'boolean' || !Array.isArray(t.publicationOperations)
        || t.publicationOperations.some(op => !CANONICAL.has(op))
        || t.requiresPublication && !t.publicationOperations.length) deny('Invalid protected task policy.');
      tasks.add(t.name);
    }
  }
  const provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine),
    transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  return async (bearer: string, role: 'scheduler' | 'worker' | 'read'): Promise<VerifiedService> => {
    if (typeof bearer !== 'string' || !bearer || bearer.length > 8192) deny('A service credential is required.');
    let auth: AuthInfo;
    try { auth = await provider.verifyAccessToken(bearer) as unknown as AuthInfo; }
    catch { return deny('The service credential is invalid or revoked.'); }
    const a = approvals.find(value => value.clientId === auth.principal?.id);
    if (!a || auth.principal?.kind !== 'oauth_client' || auth.sourceId !== a.sourceId
      || auth.fenceProjectionDegraded || auth.grantProjectionDegraded
      || !auth.scopes.includes('write') || role !== 'read' && !a.roles.includes(role)) deny('The service grant excludes this control operation.');
    return { clientId: a.clientId, sourceId: a.sourceId, approval: a, tokenHash: hashToken(bearer) };
  };
}

/** Source then credential locks follow canonical publication lock ordering. */
export async function lockService(tx: BrainEngine, verified: VerifiedService, task?: TaskPolicy,
  publications: readonly RequiredPublication[] = [], readOnly = false): Promise<string> {
  const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>(
    `SELECT incarnation,archived FROM sources WHERE id=$1${readOnly ? '' : ' FOR SHARE'}`, [verified.sourceId]);
  if (!source || source.archived) deny('The service source is not active.');
  const [grant] = await tx.executeRaw<{ deleted_at: unknown; scope: string | null; source_id: string;
    allowed_operations: string[] | null; bound_slug_prefixes: string[] | null }>(
    `SELECT deleted_at,scope,source_id,allowed_operations,bound_slug_prefixes FROM oauth_clients WHERE client_id=$1${readOnly ? '' : ' FOR UPDATE'}`, [verified.clientId]);
  // Narrow null-scope guard matches root-owned control hardening20e08d.
  if (!grant || grant.deleted_at != null || grant.source_id !== verified.sourceId
    || typeof grant.scope !== 'string' || !grant.scope.split(/\s+/).includes('write')) deny('The current service grant excludes this source.');
  // The token row is checked in the same control transaction as the change.
  // A write's authorization linearizes at this live-token lock: revocation
  // that won first is observed, while later DELETE waits for this transaction.
  const [credential] = await tx.executeRaw<{ live: boolean; scopes: string[] | null }>(
    `SELECT expires_at>EXTRACT(EPOCH FROM clock_timestamp()) AS live,scopes FROM oauth_tokens
      WHERE token_hash=$1 AND client_id=$2 AND token_type='access'${readOnly ? '' : ' FOR SHARE'}`,
    [verified.tokenHash, verified.clientId]);
  if (!credential?.live || !credential.scopes?.includes('write')) deny('The individual service token is expired or revoked.');
  if (task && !verified.approval.tasks.some(t => t.name === task.name)) deny('The service task was removed.');
  for (const p of publications) {
    if (p.sourceIncarnation !== source.incarnation
      || grant.allowed_operations !== null && !grant.allowed_operations.includes(p.operation)
      || grant.bound_slug_prefixes !== null && !slugUnderBoundPrefixes(grant.bound_slug_prefixes, p.slug)) deny('The current service grant excludes a required publication.');
  }
  return source.incarnation;
}

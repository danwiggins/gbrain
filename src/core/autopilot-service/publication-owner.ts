/** Private factory authority for canonical prepared facts; never exposed to jobs. */
import type { BrainEngine } from '../engine.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { slugUnderBoundPrefixes } from '../ops/context.ts';
import { hashToken } from '../utils.ts';
import { digest } from '../persistence/digest.ts';
import { authorizeWrite } from '../persistence/authority.ts';
import { excludesPrivateWrites } from '../persistence/page-visibility.ts';
import { readOriginalPreparedFact, readOriginalExtractionPlan } from '../persistence/extracted-fact-admission.ts';
import { PreparedFactPermitUnavailableError, type PreparedFactGuard, type PreparedFactOwner, type PreparedFactRefs } from '../persistence/extracted-fact-contract.ts';
import type { WriteAuthority } from '../persistence/model.ts';
import { isFactsExtractionEnabled } from '../facts/extract.ts';
import { isLoadedAutopilotOwnerFiles } from './owner-files.ts';
import type { ProtectedOwnerRuntime } from './owner-runtime.ts';
import { EXTRACTION_QUEUE, type ExtractionAuthority } from './extraction-contract.ts';
import { ExtractionIntegrityError } from './extraction-plan.ts';
import { assertIndexedOwner } from './extraction-owner-index.ts';
import { REALTIME_RECOVERY_TASK, validateRealtimeRecoveryOrigin } from './extraction-realtime-origin.ts';

function deny(): never {
  throw new OperationError('permission_denied', 'The protected original extraction publication permit is unavailable.');
}
function corrupt(): never { throw new ExtractionIntegrityError(); }

/** Actual protected authority for a canonical parent, including zero-child plans. */
export async function verifyProtectedExtractionParent(runtime: ProtectedOwnerRuntime, tx: BrainEngine,
  refs: Pick<PreparedFactRefs, 'parentJobId' | 'planDigest' | 'snapshotDigest'>,
  phase: 'admit' | 'apply' | 'status' | 'complete') {
  const { files, domains, credentials } = runtime;
  if (!isLoadedAutopilotOwnerFiles(files)) return deny();
  const original = await readOriginalExtractionPlan(tx, refs.parentJobId, refs.planDigest, refs.snapshotDigest);
  const { parent, snapshot } = original;
  const a = parent.submission_authority as unknown as ExtractionAuthority;
  const approval = files.policy.extractionApprovals.find(p => p.clientId === snapshot.clientId
    && p.sourceId === snapshot.sourceId && p.task === snapshot.task);
  if (!approval || !approval.roles.includes('worker') || a.approvalDigest !== digest(approval)
    || digest(snapshot.recipe) !== digest(approval.recipe)
    || approval.inputPrefixes !== null && !slugUnderBoundPrefixes(approval.inputPrefixes, snapshot.slug)) return deny();
  const [header] = await tx.executeRaw<{ name: string; queue: string }>('SELECT name,queue FROM minion_jobs WHERE id=$1', [refs.parentJobId]);
  if (!header || header.queue !== EXTRACTION_QUEUE || header.name !== approval.task
    || a.version !== 1 || a.kind !== 'autopilot_extraction' || a.sourceIncarnation !== snapshot.sourceIncarnation
    || a.requestId !== snapshot.requestId || a.requestDigest !== digest(parent.data)
    || a.snapshotDigest !== refs.snapshotDigest || (a.discoveryVersion ?? 1) !== snapshot.version
    || snapshot.providerMode !== 'native-extractor-v1'
    || Object.keys(parent.data).sort().join(',') !== 'requestId,slug,task') return corrupt();
  const [brain] = await tx.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
  if (brain?.brain_id !== files.policy.brainId) return deny();
  // S then A then token. SHARE only: this guard also runs under native P locks;
  // it must never upgrade a shared principal lock or acquire J/I/E locks.
  const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>(
    'SELECT incarnation,archived FROM sources WHERE id=$1 FOR SHARE', [snapshot.sourceId]);
  if (!source || source.archived || source.incarnation !== snapshot.sourceIncarnation) return deny();
  const domain = domains.find(d => d.sourceId === snapshot.sourceId && d.sourceIncarnation === source.incarnation);
  if (!domain) return deny();
  const [client] = await tx.executeRaw<{ deleted_at: unknown; source_id: string; scope: string | null }>(
    'SELECT deleted_at,source_id,scope FROM oauth_clients WHERE client_id=$1 FOR SHARE', [snapshot.clientId]);
  if (!client || client.deleted_at != null || client.source_id !== snapshot.sourceId
    || !client.scope?.split(/\s+/).includes('read') || !client.scope.split(/\s+/).includes('write')) return deny();
  let bearer: string;
  try { bearer = credentials.current(snapshot.clientId); } // memory only; caller prepared outside TX
  catch (error) {
    if (error instanceof OperationError && error.code === 'autopilot_credential_unavailable') {
      throw new PreparedFactPermitUnavailableError();
    }
    throw error;
  }
  const [token] = await tx.executeRaw<{ live: boolean; scopes: string[] | null }>(
    `SELECT expires_at>EXTRACT(EPOCH FROM clock_timestamp()) AS live,scopes FROM oauth_tokens
      WHERE token_hash=$1 AND client_id=$2 AND token_type='access' FOR SHARE`, [hashToken(bearer), snapshot.clientId]);
  if (!token || !token.scopes?.includes('read') || !token.scopes.includes('write')) return deny();
  // Natural expiry after outside-TX preparation parks this original request.
  // Missing/revoked tokens and removed client grants remain explicit denial.
  if (!token.live) throw new PreparedFactPermitUnavailableError();
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(tx) });
  let auth: AuthInfo;
  try { auth = await oauth.verifyAccessToken(bearer) as unknown as AuthInfo; }
  catch (error) {
    // Expiry can cross its wall-clock boundary between the locked check and
    // the native verifier. No credential is refreshed in this transaction.
    const [now] = await tx.executeRaw<{ live: boolean }>(
      `SELECT expires_at>EXTRACT(EPOCH FROM clock_timestamp()) AS live FROM oauth_tokens
        WHERE token_hash=$1 AND client_id=$2 AND token_type='access'`, [hashToken(bearer), snapshot.clientId]);
    if (now?.live === false) throw new PreparedFactPermitUnavailableError();
    throw error;
  }
  if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== snapshot.clientId
    || auth.sourceId !== snapshot.sourceId || auth.sourceActive === false
    || auth.fenceProjectionDegraded || auth.grantProjectionDegraded
    || !auth.scopes.includes('read') || !auth.scopes.includes('write')
    || auth.boundSourceId != null && auth.boundSourceId !== snapshot.sourceId
    || auth.boundBrainId != null && auth.boundBrainId !== files.policy.brainId
    || auth.boundTools != null && !auth.boundTools.some(t => t.replace(/^(?:brain_|mcp__gbrain__)/, '') === 'extract_facts')
    || auth.allowedOperations != null && !auth.allowedOperations.includes('extract_facts')) return deny();
  if (snapshot.version === 2) {
    validateRealtimeRecoveryOrigin(snapshot);
    if (snapshot.task !== REALTIME_RECOVERY_TASK || !a.ownership || a.originDigest !== digest(snapshot.origin)
      || a.originFailureId !== snapshot.origin.failure.id) return corrupt();
    await assertIndexedOwner(tx, snapshot, { id: refs.parentJobId, authority: a }, domain,
      { allowHistorical: phase === 'status' });
  } else if (snapshot.task === REALTIME_RECOVERY_TASK || a.ownership || a.originDigest || a.replacement) return corrupt();
  if (phase !== 'status' && !await isFactsExtractionEnabled(tx)) {
    throw new OperationError('extraction_disabled', 'Extraction publication is paused by current policy.');
  }
  return { ...original, auth };
}

export function createProtectedPublicationOwner(runtime: ProtectedOwnerRuntime): PreparedFactOwner {
  const { files } = runtime;
  if (!isLoadedAutopilotOwnerFiles(files)) return deny();
  const guard: PreparedFactGuard = async (tx, refs, phase, concrete) => {
    const { snapshot, auth } = await verifyProtectedExtractionParent(runtime, tx, refs, phase);
    await readOriginalPreparedFact(tx, refs); // exact child/ordinal, not merely its parent
    // Absent status neither resolves an entity nor admits anything. Native
    // operation/source/token checks above are sufficient for this empty result;
    // applying input write prefixes would incorrectly narrow a source read.
    if (concrete.intent === null) return { statusOnly: true, bindingDigest: files.bindingDigest };
    const intent = concrete.intent;
    if (concrete.intentDigest !== digest(intent) || intent.factoryBindingDigest !== files.bindingDigest
      || digest(intent.refs) !== digest(refs) || intent.client_id !== snapshot.clientId
      || intent.source_id !== snapshot.sourceId || intent.source_incarnation !== snapshot.sourceIncarnation
      || digest(intent.fact) !== refs.factDigest) return corrupt();
    const authority: WriteAuthority = {
      version: 1, principal: { kind: 'oauth_client', id: snapshot.clientId }, remote: true,
      sourceId: snapshot.sourceId, sourceIncarnation: snapshot.sourceIncarnation,
      excludePrivate: await excludesPrivateWrites(tx, true), autoLinkTrusted: false,
      scopes: [...auth.scopes], operations: auth.allowedOperations == null ? null : [...auth.allowedOperations],
      slugPrefixes: auth.boundSlugPrefixes == null ? null : [...auth.boundSlugPrefixes], takesHolders: ['world'],
    };
    // Target grant applies even for database-only facts. The original snapshot
    // remains a read dependency, never a pretext to evade target restrictions.
    await authorizeWrite(tx, authority, 'extract_facts', intent.slug, true);
    return { authority, sourceDependency: intent.sourceDependency, bindingDigest: files.bindingDigest,
      privatePagesAllowed: files.policy.privateExtractionSources.some(p => p.clientId === snapshot.clientId
        && p.sourceId === snapshot.sourceId && p.sourceIncarnation === snapshot.sourceIncarnation) };
  };
  return Object.freeze({ bindingDigest: files.bindingDigest, guard });
}

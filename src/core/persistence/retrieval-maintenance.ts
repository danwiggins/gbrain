import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { validatePageSlug, slugUnderBoundPrefixes } from '../ops/context.ts';
import { isValidSourceId } from '../source-id.ts';
import { assertPageRevision } from '../page-state/types.ts';
import { readProjectionSnapshot, retrievalRebuildContext } from '../page-state/projections.ts';
import { persistenceEngine } from './deployment-runtime.ts';
import { currentVerifiedLocalWriter, localHostId } from './identity.ts';
import { getWorktreeBinding } from './ownership.ts';
import { authorizeStoredRequest, authorizeWrite } from './authority.ts';
import { admitWrite, assertReplayIntent, getWriteRequest, intentDigest, receiptFor } from './journal.ts';
import { requireUuid } from './digest.ts';
import type { WriteAuthority } from './model.ts';
import { RETRIEVAL_MAINTENANCE, withRetrievalMaintenanceAdmission } from './retrieval-maintenance-policy.ts';
import { maintenanceAttemptBudget } from './retrieval-budget.ts';
import { digest } from './digest.ts';

const invalid = () => new OperationError('invalid_params', 'Retrieval maintenance requires exact original target and plan bindings.');
const sha = (value: unknown): value is string => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
export async function inspectRetrievalTarget(engine: BrainEngine, sourceId: string, slug: string) {
  return engine.transaction(async tx => {
    const prepared = await readProjectionSnapshot(tx, slug, sourceId, { allowUnsealed: true });
    if (!prepared || prepared.snapshot.page.deleted_at) throw new OperationError('page_not_found', 'The maintenance page is unavailable.');
    // Page is a read projection, not the database metadata row. Keep this
    // eligibility read under the same native page lock and exact identities.
    const [metadata] = await tx.executeRaw<{ page_kind: string }>(`SELECT p.page_kind FROM pages p JOIN sources s ON s.id=p.source_id
      WHERE p.id=$1 AND p.source_id=$2 AND p.knowledge_revision=$3::uuid AND s.incarnation=$4::uuid
        AND p.deleted_at IS NULL AND NOT s.archived`,
    [prepared.snapshot.page.id, sourceId, prepared.snapshot.revision, prepared.snapshot.sourceIncarnation]);
    if (!metadata) throw new OperationError('source_changed', 'The maintenance page or source identity changed.');
    if (metadata.page_kind !== 'markdown' || ![null, undefined, 'none', 'title'].includes(prepared.snapshot.page.contextual_retrieval_mode)) {
      throw new OperationError('invalid_params', 'This maintenance slice supports markdown with stored none/title context only.');
    }
    return { prepared, context: await retrievalRebuildContext(tx, prepared.snapshot) };
  });
}

/** Invoked only inside the existing authenticated local administration lane. No content write handler calls it. */
export async function runRetrievalMaintenanceAdministration(engine: BrainEngine, params: Record<string, unknown>): Promise<Record<string, unknown>> {
  engine = persistenceEngine(engine);
  const writer = currentVerifiedLocalWriter();
  if (!writer || writer.remote || writer.principal.kind !== 'local_cli' || writer.grant.operations !== null) {
    throw new OperationError('permission_denied', 'Retrieval maintenance requires the current unrestricted trusted CLI registration.');
  }
  const { source_id: sourceId, slug } = params;
  if (typeof sourceId !== 'string' || !isValidSourceId(sourceId) || typeof slug !== 'string') throw invalid();
  validatePageSlug(slug);
  if (slug !== slug.toLowerCase() || !(writer.grant.sourceIds.includes('*') || writer.grant.sourceIds.includes(sourceId))
    || writer.grant.slugPrefixes && !slugUnderBoundPrefixes(writer.grant.slugPrefixes, slug)) {
    throw new OperationError('permission_denied', 'The maintenance target exceeds this trusted registration.');
  }
  const keys = params.action === 'preview' ? ['action', 'source_id', 'slug']
    : ['action', 'source_id', 'slug', 'request_id', 'source_incarnation', 'page_id', 'expected_revision', 'plan_sha256', 'indexing_context', 'attempt_budget'];
  if (!['preview', 'admit'].includes(String(params.action)) || Object.keys(params).some(key => !keys.includes(key))) throw invalid();
  const [source] = await engine.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [sourceId]);
  if (!source || source.archived) throw new OperationError('source_changed', 'The maintenance source is not active.');
  const plan = params.action === 'preview' ? '0'.repeat(64) : params.plan_sha256;
  if (!sha(plan)) throw invalid();
  const budget = Object.prototype.hasOwnProperty.call(params, 'attempt_budget') ? maintenanceAttemptBudget(params.attempt_budget) : undefined;
  const budgetContext = sha(params.indexing_context) ? params.indexing_context : undefined;
  if (budget && !budgetContext) throw invalid();
  const authority: WriteAuthority = { version: 1, principal: { ...writer.principal }, remote: false,
    sourceId, sourceIncarnation: source.incarnation, scopes: [...writer.grant.scopes], operations: null,
    slugPrefixes: writer.grant.slugPrefixes, databaseOnlyReason: 'relational_state', retrievalMaintenance: { version: 1, planSha256: plan,
      ...(budget ? { attemptBudgetDigest: digest(budget), indexingContext: budgetContext } : {}) } };
  await authorizeWrite(engine, authority, RETRIEVAL_MAINTENANCE, slug);
  if (params.action === 'preview') {
    const target = await inspectRetrievalTarget(engine, sourceId, slug);
    return { source_id: sourceId, source_incarnation: source.incarnation, slug, page_id: target.prepared.snapshot.page.id,
      expected_revision: target.prepared.snapshot.revision, indexing_context: target.context, provider_calls: 0 };
  }
  const requestId = requireUuid(params.request_id as string);
  requireUuid(params.expected_revision as string); requireUuid(params.source_incarnation as string);
  if (!Number.isSafeInteger(params.page_id) || Number(params.page_id) < 1 || !sha(params.indexing_context)) throw invalid();
  const intent = { ...params }; delete intent.action; delete intent.request_id;
  if (budget) intent.attempt_budget = budget;
  const original = await getWriteRequest(engine, writer.principal, requestId);
  if (original) {
    await authorizeStoredRequest(engine, original);
    assertReplayIntent(original, intentDigest({ operation: RETRIEVAL_MAINTENANCE, sourceId, slug, callerIntent: intent }));
    return { write_request: receiptFor(original) };
  }
  if (params.source_incarnation !== source.incarnation) throw new OperationError('source_changed', 'The maintenance source incarnation changed.');
  const target = await inspectRetrievalTarget(engine, sourceId, slug);
  assertPageRevision(target.prepared.snapshot, { expectedRevision: params.expected_revision as string });
  if (target.prepared.snapshot.page.id !== params.page_id) throw new OperationError('page_identity_changed', 'The maintenance page identity changed.');
  if (target.context !== params.indexing_context) throw new OperationError('invalid_params', 'The original retrieval configuration changed.');
  const binding = await getWorktreeBinding(engine, sourceId);
  if (binding && (binding.owner_host_id !== localHostId() || binding.state !== 'active' || binding.source_incarnation !== source.incarnation)) {
    throw new OperationError('owner_unavailable', 'Maintenance requires the active source owner.');
  }
  const row = await withRetrievalMaintenanceAdmission(writer.principal, () => admitWrite(engine, {
    principal: writer.principal, operation: RETRIEVAL_MAINTENANCE, sourceId, sourceIncarnation: source.incarnation,
    slug, pageId: params.page_id as number, requestId, callerIntent: intent, intent, authority,
    worktreeId: binding?.worktree_id, topologyGeneration: binding?.topology_generation,
  }));
  return { write_request: receiptFor(row) };
}

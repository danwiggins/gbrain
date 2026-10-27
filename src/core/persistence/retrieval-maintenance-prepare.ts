import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { assertPageRevision } from '../page-state/types.ts';
import { queuePageProjection } from '../page-state/projections.ts';
import type { WriteRequest } from './model.ts';
import type { PreparedMutation } from './coordinator.ts';
import { inspectRetrievalTarget } from './retrieval-maintenance.ts';
import { assertRetrievalMaintenanceAuthority } from './retrieval-maintenance-policy.ts';
import { maintenanceAttemptBudget } from './retrieval-budget.ts';
import { digest } from './digest.ts';

export async function prepareRetrievalMaintenance(engine: BrainEngine, row: WriteRequest): Promise<PreparedMutation> {
  assertRetrievalMaintenanceAuthority(row.authority);
  const intent = row.intent;
  if (!intent || intent.source_id !== row.source_id || intent.slug !== row.slug || intent.page_id !== row.page_id
    || intent.source_incarnation !== row.source_incarnation || intent.plan_sha256 !== row.authority.retrievalMaintenance?.planSha256) {
    throw new OperationError('storage_error', 'Maintenance lost its original target bindings.');
  }
  const budget = Object.prototype.hasOwnProperty.call(intent, 'attempt_budget') ? maintenanceAttemptBudget(intent.attempt_budget) : undefined;
  const authority = row.authority.retrievalMaintenance!;
  if (budget ? authority.attemptBudgetDigest !== digest(budget) || authority.indexingContext !== intent.indexing_context
    : authority.attemptBudgetDigest !== undefined || authority.indexingContext !== undefined) {
    throw new OperationError('storage_error', 'Maintenance lost its original immutable budget binding.');
  }
  const validate = async (tx: BrainEngine) => {
    const target = await inspectRetrievalTarget(tx, row.source_id, row.slug);
    assertPageRevision(target.prepared.snapshot, { expectedRevision: intent.expected_revision as string });
    if (target.prepared.snapshot.page.id !== row.page_id || target.prepared.snapshot.sourceIncarnation !== row.source_incarnation) {
      throw new OperationError('page_identity_changed', 'The maintenance page identity changed.');
    }
    if (target.context !== intent.indexing_context) throw new OperationError('invalid_params', 'The original retrieval configuration changed.');
  };
  await validate(engine);
  return { observedRevision: intent.expected_revision as string, derivedOnly: true, validate,
    apply: async tx => {
      await queuePageProjection(tx, row.source_id, row.slug, 'operator_retrieval_maintenance');
      await tx.executeRaw(`INSERT INTO persistence_effects(request_id,kind,revision,data,source_id,source_incarnation,worktree_id)
        VALUES($1::uuid,'embedding',$2::uuid,$3::text::jsonb,$4,$5::uuid,$6::uuid) ON CONFLICT(request_id,kind) DO NOTHING`,
      [row.id, intent.expected_revision, JSON.stringify({ slug: row.slug, page_id: row.page_id,
        maintenance: budget ? { version: 2, plan_sha256: intent.plan_sha256, indexing_context: intent.indexing_context,
          budget_state: 'armed', limits: budget, attempts: [] }
          : { version: 1, plan_sha256: intent.plan_sha256, indexing_context: intent.indexing_context, budget_state: 'unarmed' } }),
        row.source_id, row.source_incarnation, row.worktree_id]);
      return { maintenance: { kind: 'retrieval_rebuild_v1', enrollment: 'committed', projection: 'queued',
        embedding: budget ? 'queued' : 'budget_required', ...(budget ? { attempt_budget_digest: digest(budget) } : {}) } };
    } };
}

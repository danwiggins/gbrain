import { isRetrievalMaintenance } from './retrieval-maintenance-policy.ts';
import { OperationError } from '../ops/contract.ts';
import { isTerminal, type WriteRequest } from './model.ts';

/** Deployment-owned code policy. Neither grants, config rows nor request bodies can relax it. */
export function assertDeploymentForce(force: unknown): void {
  if (force !== undefined && typeof force !== 'boolean') {
    throw new OperationError('invalid_params', 'force must be a boolean.');
  }
  if (force === true) {
    throw new OperationError('permission_denied', 'Forced content mutations are disabled by deployment policy.',
      'Read the current revision and submit a conditional edit with a new request_id.');
  }
}

const PAGE_MUTATIONS = new Set([
  'put_page', 'capture', 'delete_page', 'restore_page', 'revert_version',
  'add_tag', 'remove_tag', 'add_timeline_entry', 'remember', 'forget', 'forget_fact',
  'add_link', 'remove_link',
  'takes_add', 'takes_update', 'takes_supersede', 'takes_resolve',
]);
const SYNC_KINDS = new Set(['managed_sync_import', 'managed_sync_delete', 'managed_sync_checkpoint']);

/** Canonical operation names only. A new alias must map here before it can be admitted. */
export function assertDeploymentMutation(operation: string, intent: Record<string, unknown>): void {
  assertDeploymentForce(intent.force);
  if (!PAGE_MUTATIONS.has(operation) && !isRetrievalMaintenance(operation)
    && !(operation === 'extract_facts' && (intent.kind === 'prepared_fact_v1' || intent.kind === 'conversation_facts_v1'))
    && !(operation === 'submit_job' && SYNC_KINDS.has(String(intent.kind)))) {
    throw new OperationError('permission_denied', 'This mutation has no reviewed deployment persistence contract.');
  }
}

/** Terminal receipts are historical facts, including compacted receipts without intent. */
export function assertDeploymentStoredMutation(row: Pick<WriteRequest, 'state' | 'operation' | 'intent'>): void {
  if (isTerminal(row)) return;
  if (!row.intent) throw new OperationError('storage_error', 'A pending mutation lost its retained intent.');
  assertDeploymentMutation(row.operation, row.intent);
}

export function denyUncoordinatedUpload(): never {
  throw new OperationError('permission_denied', 'This upload path is disabled pending a reviewed durable mutation contract.',
    'Use put_page or capture with a retained request_id and the revision actually edited.');
}

// Authority scopes also label diagnostics. Their existing admin/localOnly/source
// gates stay authoritative; a scope label alone is not a content mutation.
const DIAGNOSTICS = new Set([
  'get_stats', 'get_health', 'run_doctor', 'quarantine_list', 'get_usage',
  'get_status_snapshot', 'search_stats', 'search_tune', 'cache_stats',
  'get_job', 'list_jobs', 'get_job_progress', 'get_job_stats', 'file_list', 'file_url',
  'reload_schema_pack',
]);

/** All registry callers, including unrestricted OAuth clients and local agents. */
export function assertDeploymentOperation(operation: { name: string; scope?: string; mutating?: boolean }, params: Record<string, unknown>): void {
  if (DIAGNOSTICS.has(operation.name) && operation.mutating !== true) return;
  if (operation.name === 'request_tools' && params.surface !== undefined) {
    throw new OperationError('permission_denied', 'Dynamic mutation-surface enrollment is disabled by deployment policy.');
  }
  if (['get_write_request', 'list_write_requests', 'cancel_write_request'].includes(operation.name)) return;
  if (operation.name === 'think' && !params.save && !params.take) return;
  if (operation.name === 'request_tools' && params.surface === undefined) return;
  if (operation.mutating === true && !PAGE_MUTATIONS.has(operation.name)) {
    throw new OperationError('permission_denied', 'This mutating operation has no reviewed durable persistence contract.');
  }
  if (operation.scope !== 'read' && operation.scope !== undefined && !PAGE_MUTATIONS.has(operation.name)) {
    throw new OperationError('permission_denied', 'This operation is disabled pending a reviewed durable persistence contract.');
  }
}

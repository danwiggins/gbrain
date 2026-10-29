/** Fixed diagnostics only: never copy arbitrary exception codes, messages or SQL. */
export function maintenanceFailureReason(error: unknown): string {
  const code = error && typeof error === 'object' && 'code' in error ? error.code : undefined;
  switch (code) {
    case 'writer_coordinator_required': return 'writer_coordinator_required';
    case 'permission_denied': return 'permission_denied';
    case '42501': return 'permission_denied';
    case '42P01': return 'missing_relation';
    case '25006': return 'read_only_transaction';
    case '23503': return 'foreign_key_violation';
    case '23505': return 'unique_violation';
    case '23514': return 'check_violation';
    case '08006': return 'connection_failure';
    case '40001': return 'serialization_failure';
    case '40P01': return 'deadlock';
    default: return 'unexpected_error';
  }
}

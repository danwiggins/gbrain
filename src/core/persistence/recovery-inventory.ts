/** Closed recovery metadata only. This module grants no export/import capability. */
export const NATIVE_RECOVERY_FORMAT = 'gbrain-native-row-recovery-v1' as const;
export const NATIVE_RECOVERY_SCHEMA = '159' as const;
export const RECOVERY_CLASSES = Object.freeze([
  'content', 'revisions', 'relationships', 'attachments', 'identities', 'permissions',
  'queued_work', 'extracted_data', 'aliases', 'source_checkpoints', 'tombstones', 'external_blobs',
] as const);
export type RecoveryClass = typeof RECOVERY_CLASSES[number];

// Source census at b690777d657cb2982acdd3368814e6571e6badc9: schema.sql,
// migrate.ts and PGLite schema/bootstrap. No known table may be silently absent.
// Live catalog qualification is still required before this inventory can import.
// Class membership is not a purge policy or permission to omit derived rows.
const CLASS_TABLES: Readonly<Record<RecoveryClass, readonly string[]>> = Object.freeze({
  content: Object.freeze(['pages', 'raw_data']),
  revisions: Object.freeze(['page_versions', 'page_generation_clock', 'page_write_guards']),
  relationships: Object.freeze(['links', 'tags', 'timeline_entries', 'entity_identities', 'take_domain_assignments']),
  attachments: Object.freeze(['files', 'minion_attachments']),
  identities: Object.freeze(['sources', 'persistence_brain', 'persistence_worktrees', 'persistence_host_bindings',
    'persistence_source_bindings', 'persistence_local_writers']),
  permissions: Object.freeze(['config', 'access_tokens', 'oauth_clients', 'oauth_codes', 'oauth_tokens', 'oauth_grant_audit',
    'persistence_local_writers']),
  queued_work: Object.freeze(['minion_jobs', 'minion_inbox', 'subagent_messages', 'subagent_tool_executions',
    'subagent_rate_leases', 'persistence_requests', 'persistence_effects', 'persistence_counters',
    'persistence_topology_changes', 'page_projection_jobs', 'gbrain_cycle_locks', 'budget_ledger', 'budget_reservations',
    'mcp_spend_reservations', 'mcp_spend_log', 'minion_budget_log', 'minion_lease_pressure_log', 'minion_self_fix_log',
    'migration_impact_log']),
  extracted_data: Object.freeze(['content_chunks', 'facts', 'takes', 'code_edges_chunk', 'code_edges_symbol',
    'synthesis_evidence', 'extract_rollup_7d', 'take_proposals', 'open_loops', 'loop_suppressions', 'drift_decisions',
    'dream_verdicts', 'calibration_profiles', 'take_grade_cache', 'take_nudge_log', 'eval_candidates',
    'eval_capture_failures', 'eval_contradictions_cache', 'eval_contradictions_runs', 'eval_takes_quality_runs',
    'search_telemetry', 'chat_usage_log', 'mcp_request_log', 'query_cache', 'code_traversal_cache',
    'conversation_parser_llm_cache', 'think_ab_results']),
  aliases: Object.freeze(['slug_aliases', 'page_aliases']),
  source_checkpoints: Object.freeze(['op_checkpoints', 'op_checkpoint_paths', 'extract_atoms_transcript_state',
    'context_volunteer_events', 'session_context_state', 'ingest_log', 'file_migration_ledger']),
  tombstones: Object.freeze(['pages', 'sources', 'facts', 'takes', 'fact_withdrawals']),
  // These tables may point outside SQL. A table row is not evidence that its
  // external bytes exist: the exporter must inventory/hash every actual asset.
  external_blobs: Object.freeze(['files', 'minion_attachments', 'raw_data', 'persistence_host_bindings']),
});

export interface RecoveryTableSpec {
  readonly table: string;
  readonly classes: readonly RecoveryClass[];
}
const byTable = new Map<string, RecoveryClass[]>();
for (const dataClass of RECOVERY_CLASSES) {
  const names = CLASS_TABLES[dataClass];
  if (new Set(names).size !== names.length) throw new Error('Duplicate source-owned recovery table');
  for (const table of names) {
    if (!/^[a-z_][a-z0-9_]*$/.test(table)) throw new Error('Invalid source-owned recovery table');
    const classes = byTable.get(table) ?? [];
    classes.push(dataClass); byTable.set(table, classes);
  }
}
export const RECOVERY_TABLES: readonly RecoveryTableSpec[] = Object.freeze([...byTable.entries()]
  .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
  .map(([table, classes]) => Object.freeze({ table, classes: Object.freeze(classes) })));

export type RecoveryEngine = 'postgres' | 'pglite';
// Closed, source-cited engine-conditional DDL at b690777d65. migrate.ts v23
// (files_source_id_page_id_ledger) returns before any DDL on PGLite, and
// pglite-schema.ts never creates the ledger, so a PGLite schema159 brain cannot
// hold it. This is a declared absence, not an omission: every row-bearing
// relation an actual catalog contains is still captured.
const ENGINE_ABSENT_TABLES: Readonly<Record<RecoveryEngine, readonly string[]>> = Object.freeze({
  postgres: Object.freeze([] as string[]),
  pglite: Object.freeze(['file_migration_ledger']),
});
for (const names of Object.values(ENGINE_ABSENT_TABLES)) {
  for (const name of names) if (!byTable.has(name)) throw new Error('Engine-absent recovery table is not source-owned');
}
const TABLES_BY_ENGINE: Readonly<Record<RecoveryEngine, readonly RecoveryTableSpec[]>> = Object.freeze({
  postgres: Object.freeze(RECOVERY_TABLES.filter(row => !ENGINE_ABSENT_TABLES.postgres.includes(row.table))),
  pglite: Object.freeze(RECOVERY_TABLES.filter(row => !ENGINE_ABSENT_TABLES.pglite.includes(row.table))),
});
/** Source-owned tables that the given engine's schema159 DDL actually creates. */
export function recoveryTablesFor(engine: unknown): readonly RecoveryTableSpec[] {
  if (engine !== 'postgres' && engine !== 'pglite') refuse('Unknown recovery engine.');
  return TABLES_BY_ENGINE[engine];
}

export class NativeRecoveryUnqualified extends Error {
  readonly code = 'recovery_unqualified';
  readonly servingFenced = true;
  constructor(reason: string) { super(reason); this.name = 'NativeRecoveryUnqualified'; }
}
function refuse(reason: string): never { throw new NativeRecoveryUnqualified(reason); }

/** Unknown, duplicate, missing or non-public storage cannot become an omission. */
export function assertRecoveryTableInventory(schema: unknown, rows: unknown, engine: RecoveryEngine): void {
  const expected = recoveryTablesFor(engine);
  if (schema !== NATIVE_RECOVERY_SCHEMA || !Array.isArray(rows) || rows.length !== expected.length) {
    refuse('The recovery schema/table inventory is not qualified.');
  }
  const remaining = new Set(expected.map(row => row.table));
  for (const row of rows) {
    if (!row || typeof row !== 'object' || Array.isArray(row)) refuse('Malformed recovery table inventory.');
    const entry = row as Record<string, unknown>;
    if (Object.keys(entry).sort().join(',') !== 'schema,table' || entry.schema !== 'public'
      || typeof entry.table !== 'string' || !remaining.delete(entry.table)) refuse('Unqualified recovery table inventory.');
  }
  if (remaining.size) refuse('The recovery table inventory is incomplete.');
}

export interface RecoveryIdentity {
  format: typeof NATIVE_RECOVERY_FORMAT;
  schema: typeof NATIVE_RECOVERY_SCHEMA;
  engine: RecoveryEngine;
  brainId: string;
  producerSource: string;
  producerArtifactSha256: string;
  schemaSha256: string;
}
const IDENTITY_KEYS = ['format', 'schema', 'engine', 'brainId', 'producerSource', 'producerArtifactSha256', 'schemaSha256'] as const;
/** Expected identity is captured independently by the protected native caller.
 * Package metadata is never allowed to attest its own producer or target. */
export function assertRecoveryIdentity(actual: unknown, expected: Readonly<RecoveryIdentity>): asserts actual is RecoveryIdentity {
  if (!actual || typeof actual !== 'object' || Array.isArray(actual)
    || Object.keys(actual).sort().join(',') !== [...IDENTITY_KEYS].sort().join(',')) refuse('Malformed recovery identity.');
  const identity = actual as Record<string, unknown>;
  if (identity.format !== NATIVE_RECOVERY_FORMAT || identity.schema !== NATIVE_RECOVERY_SCHEMA
    || identity.engine !== 'postgres' && identity.engine !== 'pglite'
    || typeof identity.brainId !== 'string' || !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(identity.brainId)
    || typeof identity.producerSource !== 'string' || !/^[a-f0-9]{40}$/.test(identity.producerSource)
    || ['producerArtifactSha256', 'schemaSha256'].some(key => typeof identity[key] !== 'string' || !/^[a-f0-9]{64}$/.test(identity[key] as string))) {
    refuse('Unqualified recovery identity.');
  }
  for (const key of IDENTITY_KEYS) if (identity[key] !== expected[key]) refuse('Recovery producer, schema or brain identity changed.');
}

/** Journal positions are native bigint strings, never lossy JavaScript numbers. */
export function recoveryPosition(value: unknown): bigint {
  if (typeof value !== 'string' || !/^(0|[1-9][0-9]*)$/.test(value) || value.length > 19) refuse('Malformed recovery journal position.');
  const position = BigInt(value);
  if (position > 9_223_372_036_854_775_807n) refuse('Recovery journal position exceeds its native bigint range.');
  return position;
}
export function assertRecoveryInterval(backup: unknown, start: unknown, end: unknown): void {
  const before = recoveryPosition(backup), first = recoveryPosition(start), last = recoveryPosition(end);
  if (before !== first || first > last) refuse('The recovery journal interval is incomplete or reversed.');
  // BIGSERIAL allocations can have gaps after rolled-back transactions. The
  // exporter must prove snapshot completeness, not infer it from sequence gaps.
}

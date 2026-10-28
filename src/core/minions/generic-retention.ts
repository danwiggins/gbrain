/** Conservative, bounded generic history expiry. No private lifecycle is granted. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { assertGenericJobDomain } from './generic-domain.ts';
import { originalGenericAuthority, type GenericAuthorityRow } from './generic-authority.ts';
import { assertAutomaticRetention, currentRetentionDecision } from '../retention-policy.ts';

export const GENERIC_RETENTION_BATCH_SIZE = 256;
type Reason = 'privateDomain' | 'unreviewedAuthority' | 'changedEligibility' | 'connectedJobs' | 'attachments' | 'dependentHistory';
export interface GenericPruneOptions { olderThan: Date; status: string[]; dryRun?: boolean; afterId?: number; upperId?: number }
export interface GenericPruneReport {
  status: 'completed' | 'incomplete' | 'dry-run' | 'retention-held';
  visited: number; scanned: number; eligible: number; deleted: number; excluded: Record<Reason, number>;
  remaining: boolean; nextCursorId: number;
  scope: { afterId: number; throughId: number; upperId: number; cutoff: string; batchSize: number };
}
const TERMINAL = new Set(['completed', 'failed', 'dead', 'cancelled']);
const TUPLE = "jsonb_build_object('queue',queue,'authority',submission_authority,'status',status,'updated_at',updated_at)::text";
const META = `id,queue,status,submission_authority,jsonb_typeof(submission_authority) AS authority_type,${TUPLE} AS original_tuple`;
type Candidate = GenericAuthorityRow & { id: number; status: string; original_tuple: string };
type Ref = { table: string; column: string; action: 'n' | 'c'; reason: 'connectedJobs' | 'attachments' | 'dependentHistory' };
// Source-owned lifecycle census. Enumeration below validates it, never widens it.
export const GENERIC_RETENTION_REFERENCES: readonly Ref[] = Object.freeze(([
  { table: 'minion_jobs', column: 'parent_job_id', action: 'n', reason: 'connectedJobs' },
  { table: 'minion_jobs', column: 'budget_owner_job_id', action: 'n', reason: 'connectedJobs' },
  { table: 'minion_jobs', column: 'private_queue_owner_job_id', action: 'n', reason: 'connectedJobs' },
  { table: 'minion_inbox', column: 'job_id', action: 'c', reason: 'dependentHistory' },
  { table: 'minion_attachments', column: 'job_id', action: 'c', reason: 'attachments' },
  { table: 'subagent_messages', column: 'job_id', action: 'c', reason: 'dependentHistory' },
  { table: 'subagent_tool_executions', column: 'job_id', action: 'c', reason: 'dependentHistory' },
  { table: 'subagent_rate_leases', column: 'owner_job_id', action: 'c', reason: 'dependentHistory' },
  { table: 'mcp_spend_reservations', column: 'job_id', action: 'n', reason: 'dependentHistory' },
  { table: 'minion_lease_pressure_log', column: 'job_id', action: 'n', reason: 'dependentHistory' },
  { table: 'minion_budget_log', column: 'job_id', action: 'n', reason: 'dependentHistory' },
  { table: 'minion_self_fix_log', column: 'parent_id', action: 'n', reason: 'dependentHistory' },
  { table: 'minion_self_fix_log', column: 'child_id', action: 'n', reason: 'dependentHistory' },
  { table: 'migration_impact_log', column: 'job_id', action: 'n', reason: 'dependentHistory' },
] as Ref[]).map(ref => Object.freeze(ref)));
export const GENERIC_RETENTION_CATALOG_SQL = `SELECT n.nspname AS source_schema,t.relname AS source_table,a.attname AS source_column,
  c.confdeltype::text AS delete_action,cardinality(c.conkey)::text AS source_columns,cardinality(c.confkey)::text AS target_columns,
  target.attname AS target_column,tn.nspname AS target_schema
  FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class t ON t.oid=c.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
  JOIN pg_catalog.pg_class tt ON tt.oid=c.confrelid JOIN pg_catalog.pg_namespace tn ON tn.oid=tt.relnamespace
  LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=c.conkey[1]
  LEFT JOIN pg_catalog.pg_attribute target ON target.attrelid=c.confrelid AND target.attnum=c.confkey[1]
  WHERE c.contype='f' AND c.confrelid='minion_jobs'::regclass ORDER BY n.nspname,t.relname,a.attname`;

function refuse(): never { throw new OperationError('permission_denied', 'Generic job retention schema or eligibility is unqualified; the batch is retained.'); }
function id(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) refuse();
  return value;
}
export function verifyGenericRetentionCatalog(rows: Record<string, unknown>[]): void {
  if (!Array.isArray(rows) || rows.length !== GENERIC_RETENTION_REFERENCES.length) refuse();
  const expected = new Map(GENERIC_RETENTION_REFERENCES.map(ref => [`${ref.table}.${ref.column}`, ref]));
  for (const row of rows) {
    if (!row || row.source_schema !== 'public' || row.target_schema !== 'public' || row.source_columns !== '1'
        || row.target_columns !== '1' || row.target_column !== 'id') refuse();
    const key = `${row.source_table}.${row.source_column}`, ref = expected.get(key);
    if (!ref || row.delete_action !== ref.action) refuse();
    expected.delete(key);
  }
  if (expected.size) refuse();
}
function classify(row: Candidate): Reason | null {
  id(row.id);
  try { assertGenericJobDomain(row); } catch { return 'privateDomain'; }
  try { originalGenericAuthority(row); } catch { return 'unreviewedAuthority'; }
  if (!TERMINAL.has(row.status) || typeof row.original_tuple !== 'string' || !row.original_tuple) refuse();
  return null;
}
export function emptyGenericPruneReport(opts: GenericPruneOptions, held = false): GenericPruneReport {
  const afterId = opts.afterId ?? 0;
  const upperId = opts.upperId ?? 2_147_483_647;
  if (!Number.isSafeInteger(afterId) || afterId < 0 || afterId > 2_147_483_647
      || !Number.isSafeInteger(upperId) || upperId < afterId || upperId > 2_147_483_647
      || !Number.isFinite(opts.olderThan.getTime()) || !Array.isArray(opts.status)
      || (opts.dryRun !== undefined && typeof opts.dryRun !== 'boolean')
      || opts.status.some(status => !TERMINAL.has(status))) throw new OperationError('invalid_params', 'Invalid generic retention scope.');
  return { status: held ? 'retention-held' : opts.dryRun ? 'dry-run' : 'completed', visited: 0, scanned: 0, eligible: 0, deleted: 0,
    excluded: { privateDomain: 0, unreviewedAuthority: 0, changedEligibility: 0, connectedJobs: 0, attachments: 0, dependentHistory: 0 },
    remaining: false, nextCursorId: afterId,
    scope: { afterId, throughId: afterId, upperId, cutoff: opts.olderThan.toISOString(), batchSize: GENERIC_RETENTION_BATCH_SIZE } };
}

/** Clamp execution conservatively without changing the caller's admitted scope.
 * Canonical UTC avoids interpreting a server DateStyle through JavaScript. */
export async function conservativeGenericRetentionCutoff(engine: BrainEngine, requested: Date, hours: number | undefined): Promise<string> {
  const requestedMs = requested.getTime();
  if (!Number.isFinite(requestedMs) || typeof hours !== 'number' || !Number.isSafeInteger(hours) || hours <= 0) refuse();
  const rows = await engine.executeRaw<{ cutoff: unknown }>(`SELECT to_char(LEAST($1::text::timestamptz,
    statement_timestamp()-($2::double precision*interval '1 hour')) AT TIME ZONE 'UTC',
    'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS cutoff`, [requested.toISOString(), hours]);
  const cutoff = Array.isArray(rows) && rows.length === 1 ? rows[0]?.cutoff : undefined;
  if (typeof cutoff !== 'string' || !Number.isFinite(Date.parse(cutoff))
      || new Date(cutoff).toISOString() !== cutoff || Date.parse(cutoff) > requestedMs) refuse();
  return cutoff;
}

/** No concurrent schema migration is permitted by this qualified contract.
 * One batch plus a one-row lookahead is bounded; caller owns durable continuation. */
export async function pruneGenericBatch(engine: BrainEngine, opts: GenericPruneOptions): Promise<GenericPruneReport> {
  const report = emptyGenericPruneReport(opts);
  const statuses = [...opts.status], dryRun = opts.dryRun === true;
  const checkPolicy = () => {
    assertAutomaticRetention('receipt-history');
    const decision = currentRetentionDecision('receipt-history');
    if (decision.status !== 'approved-window' || !Number.isSafeInteger(decision.hours) || decision.hours! <= 0) {
      throw new OperationError('retention_held', 'Generic job retention is held by the current operator window.');
    }
    return decision.hours!;
  };
  const admittedHours = !dryRun ? checkPolicy() : null;
  return engine.transaction(async tx => {
    if (admittedHours !== null) {
      // A longer current window may only move actual execution older. The
      // persisted admission cutoff/upper ID remain unchanged in the controller.
      report.scope.cutoff = await conservativeGenericRetentionCutoff(tx, new Date(report.scope.cutoff), admittedHours);
    }
    verifyGenericRetentionCatalog(await tx.executeRaw<Record<string, unknown>>(GENERIC_RETENTION_CATALOG_SQL));
    // Page the primary key BEFORE age/state filtering. Sparse eligible history
    // cannot force loading all lifetime metadata or strand the cursor on gaps.
    const page = await tx.executeRaw<{ id: number }>(`SELECT id FROM minion_jobs WHERE id>$1 AND id<=$2 ORDER BY id LIMIT ${GENERIC_RETENTION_BATCH_SIZE}`, [report.scope.afterId, report.scope.upperId]);
    if (!Array.isArray(page) || page.length > GENERIC_RETENTION_BATCH_SIZE) refuse();
    let previous = report.scope.afterId;
    for (const row of page) { if (!row || id(row.id) <= previous || row.id > report.scope.upperId) refuse(); previous = row.id; }
    const pageIds = page.map(row => row.id), pageSet = new Set(pageIds);
    report.visited = page.length;
    report.nextCursorId = report.scope.throughId = previous;
    const rows = page.length ? await tx.executeRaw<Candidate>(`SELECT ${META} FROM minion_jobs
      WHERE id=ANY($1::int[]) AND status=ANY($2::text[]) AND updated_at<$3::text::timestamptz ORDER BY id`,
    [pageIds, statuses, report.scope.cutoff]) : [];
    if (!Array.isArray(rows) || rows.length > GENERIC_RETENTION_BATCH_SIZE) refuse();
    const originals = new Map<number, Candidate>();
    let priorCandidate = report.scope.afterId;
    for (const row of rows) {
      if (!row || typeof row !== 'object' || Array.isArray(row)) refuse();
      if (id(row.id) <= priorCandidate || !pageSet.has(row.id)) refuse();
      priorCandidate = row.id; report.scanned++;
      const reason = classify(row);
      if (reason) report.excluded[reason]++; else originals.set(row.id, row);
    }
    // A preview is advisory and must work in a real READ ONLY transaction.
    // Actual deletion still locks and rechecks the same targets in ID order.
    const locked = originals.size ? await tx.executeRaw<Candidate>(`SELECT ${META} FROM minion_jobs
      WHERE id=ANY($1::int[]) AND status=ANY($2::text[]) AND updated_at<$3::text::timestamptz ORDER BY id${dryRun ? '' : ' FOR UPDATE'}`,
    [[...originals.keys()], statuses, report.scope.cutoff]) : [];
    // Each source-owned reference table is probed once for this bounded ID
    // set. DISTINCT limits each arm to256 narrow IDs, rather than256 repeated
    // table scans or materialized history payloads.
    const arms = GENERIC_RETENTION_REFERENCES.flatMap(ref => [
      `SELECT DISTINCT r."${ref.column}" AS id,'${ref.reason}'::text AS reason FROM public."${ref.table}" r WHERE r."${ref.column}"=ANY($1::int[])`,
      ...(ref.reason === 'connectedJobs' ? [`SELECT j.id,'connectedJobs'::text AS reason FROM public.minion_jobs j WHERE j.id=ANY($1::int[]) AND j."${ref.column}" IS NOT NULL`] : []),
    ]);
    const relations = locked.length ? await tx.executeRaw<{ id: number } & Record<Ref['reason'], unknown>>(`SELECT c.id,
      COALESCE(bool_or(r.reason='connectedJobs'),false) AS "connectedJobs",
      COALESCE(bool_or(r.reason='attachments'),false) AS attachments,
      COALESCE(bool_or(r.reason='dependentHistory'),false) AS "dependentHistory"
      FROM unnest($1::int[]) c(id) LEFT JOIN (${arms.join(' UNION ALL ')}) r ON r.id=c.id GROUP BY c.id ORDER BY c.id`, [locked.map(row => id(row.id))]) : [];
    const relationMap = new Map<number, Record<Ref['reason'], unknown>>();
    const reasons = ['connectedJobs', 'attachments', 'dependentHistory'] as const;
    for (const row of relations) {
      if (!row || relationMap.has(id(row.id)) || !reasons.every(reason => typeof row[reason] === 'boolean')
          || Object.keys(row).some(key => key !== 'id' && !reasons.includes(key as Ref['reason']))) refuse();
      relationMap.set(row.id, row);
    }
    if (relationMap.size !== locked.length) refuse();
    const current = new Map<number, Candidate>();
    for (const row of locked) {
      if (!row || typeof row !== 'object' || Array.isArray(row)) refuse();
      const prior = originals.get(id(row.id));
      if (!prior || current.has(row.id)) refuse();
      current.set(row.id, row);
      const reason = classify(row);
      if (reason) { report.excluded[reason]++; continue; }
      if (row.original_tuple !== prior.original_tuple) { report.excluded.changedEligibility++; continue; }
      // No further job locks. Incoming FK inserts need a conflicting key-share
      // lock on this held target before they can commit a new reference.
      const references = relationMap.get(row.id);
      if (!references) refuse();
      const excluded = reasons.find(reason => references[reason] === true);
      if (excluded) { report.excluded[excluded]++; continue; }
      report.eligible++;
      if (!dryRun) {
        const currentHours = checkPolicy();
        const deleted = await tx.executeRaw<{ id: number }>(`DELETE FROM minion_jobs WHERE id=$1 AND queue=$2
          AND submission_authority=$3::jsonb AND status=ANY($4::text[]) AND updated_at<$5::text::timestamptz
          AND $5::text::timestamptz<=statement_timestamp()-($6::double precision*interval '1 hour')
          AND ${TUPLE}=$7 RETURNING id`,
        [row.id, row.queue, row.submission_authority, statuses, report.scope.cutoff, currentHours, row.original_tuple]);
        if (!Array.isArray(deleted) || deleted.length !== 1 || id(deleted[0].id) !== row.id) refuse();
        report.deleted++;
      }
    }
    report.excluded.changedEligibility += originals.size - current.size;
    const remaining = await tx.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE id>$1 AND id<=$2 ORDER BY id LIMIT 1', [previous, report.scope.upperId]);
    if (!Array.isArray(remaining) || remaining.length > 1 || remaining.some(row => id(row.id) <= previous || row.id > report.scope.upperId)) refuse();
    report.remaining = remaining.length === 1;
    // Intentional holds are normal retained counts, not an endless warning.
    // Incomplete means the admitted range still has unvisited IDs; schema,
    // driver and policy failures already throw and roll back the transaction.
    if (report.remaining && !dryRun) report.status = 'incomplete';
    if (report.scanned !== report.eligible + Object.values(report.excluded).reduce((a, b) => a + b, 0)) refuse();
    return report;
  });
}

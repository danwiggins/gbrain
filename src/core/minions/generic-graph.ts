/** Transaction-local generic graph fence; it grants no publication authority. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { assertGenericJobDomain } from './generic-domain.ts';
import { originalGenericAuthority, type GenericAuthorityRow } from './generic-authority.ts';

export interface GenericGraphRow extends GenericAuthorityRow {
  id: number; parent_job_id: number | null; status: string;
}
const TERMINAL = new Set(['completed', 'failed', 'dead', 'cancelled']);

async function discover(engine: BrainEngine, ids: readonly number[]): Promise<GenericGraphRow[]> {
  return engine.executeRaw<GenericGraphRow>(`WITH RECURSIVE component(id) AS (
    SELECT id FROM minion_jobs WHERE id = ANY($1::int[])
    UNION
    SELECT related.id FROM component c
      JOIN minion_jobs node ON node.id=c.id
      JOIN minion_jobs related ON related.parent_job_id=node.id OR related.id=node.parent_job_id
  ) SELECT id,parent_job_id,status,queue,submission_authority,jsonb_typeof(submission_authority) AS authority_type
    FROM minion_jobs WHERE id IN (SELECT id FROM component) ORDER BY id`, [ids]);
}

/** Caller already holds its transaction (and any delegated OAuth-client lock).
 * The complete component locks in one ascending-ID order, matching bulk parent
 * locks across unrelated graphs. Normal admission creates parents before their
 * children, and every parent is locked before any child UPDATE/bookkeeping.
 * Re-discovery catches children admitted before their parent lock was acquired.
 * Generic admission also takes this fence before insertion, closing that race.
 * Explicit owner control retains unknown generic legacy recovery. This mode does not authorize worker execution. */
export async function lockGenericJobGraph(engine: BrainEngine, ids: readonly number[], mode: 'worker' | 'owner-admission' | 'owner-cancel'): Promise<Map<number, GenericGraphRow>> {
  const locked = new Set<number>();
  let highestLocked = -Infinity;
  let rows = await discover(engine, ids);
  while (true) {
    const pending = rows.filter(row => !locked.has(row.id));
    if (pending.length) {
      const prior = new Map(pending.map(row => [row.id, row.parent_job_id]));
      const pendingIds = pending.map(row => row.id).sort((a, b) => a - b);
      if (pendingIds[0] <= highestLocked) throw new OperationError('permission_denied', 'Generic graph expanded below held lock order; retry the original control request.');
      const actual = await engine.executeRaw<{ id: number; parent_job_id: number | null }>(
        'SELECT id,parent_job_id FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id FOR UPDATE', [pendingIds]);
      const actualIds = new Set(actual.map(row => row.id));
      for (const row of actual) {
        if (row.parent_job_id !== prior.get(row.id) && row.parent_job_id !== null && !locked.has(row.parent_job_id) && !actualIds.has(row.parent_job_id)) {
          throw new OperationError('permission_denied', 'Generic graph changed during validation; retry the original control request.');
        }
        locked.add(row.id);
        highestLocked = Math.max(highestLocked, row.id);
      }
    }
    rows = await discover(engine, ids);
    if (rows.every(row => locked.has(row.id))) break;
  }
  const requested = new Set(ids);
  for (const row of rows) {
    assertGenericJobDomain(row);
    if (mode === 'worker' && (requested.has(row.id) || !TERMINAL.has(row.status))) originalGenericAuthority(row);
  }
  return new Map(rows.map(row => [row.id, row]));
}

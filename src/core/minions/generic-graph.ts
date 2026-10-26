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
 * Lock parents before children; unrelated parents at each layer retain ID order.
 * Re-discovery catches children admitted before their parent lock was acquired.
 * Generic admission also takes this fence before insertion, closing that race.
 * Explicit owner control retains unknown generic legacy recovery. This mode does not authorize worker execution. */
export async function lockGenericJobGraph(engine: BrainEngine, ids: readonly number[], mode: 'worker' | 'owner-admission' | 'owner-cancel'): Promise<Map<number, GenericGraphRow>> {
  const locked = new Set<number>();
  let rows = await discover(engine, ids);
  while (true) {
    const pending = new Map(rows.filter(row => !locked.has(row.id)).map(row => [row.id, row]));
    while (pending.size) {
      let ready = [...pending.values()].filter(row => row.parent_job_id === null || locked.has(row.parent_job_id) || !pending.has(row.parent_job_id));
      if (!ready.length) {
        if (mode !== 'owner-cancel') throw new OperationError('permission_denied', 'Cyclic generic graph requires explicit local recovery.');
        // No parent-first order exists for a corrupt cycle. Only explicit owner
        // cancellation may recover it; all cycle rows lock in stable ID order.
        ready = [...pending.values()];
      }
      const readyIds = ready.map(row => row.id).sort((a, b) => a - b);
      const actual = await engine.executeRaw<{ id: number; parent_job_id: number | null }>(
        'SELECT id,parent_job_id FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id FOR UPDATE', [readyIds]);
      for (const row of actual) {
        if (row.parent_job_id !== pending.get(row.id)?.parent_job_id && row.parent_job_id !== null && !locked.has(row.parent_job_id)) {
          throw new OperationError('permission_denied', 'Generic graph changed during validation; retry the original control request.');
        }
        locked.add(row.id);
      }
      for (const id of readyIds) pending.delete(id);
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

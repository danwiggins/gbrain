/** Seed authorization precedes graph acquisition; it grants no new authority. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import type { MinionJobStatus } from './types.ts';

// Include the actual JSONB type so SQL NULL and JSONB null stay distinct.
const SEED_TUPLE = "jsonb_build_array(queue,jsonb_typeof(submission_authority),submission_authority,data->>'__owner_client_id')::text";
interface CancelSeed { id: number; source_tuple: string }

export async function selectGenericCancelSeeds(tx: BrainEngine, ids: readonly number[],
  statuses: readonly MinionJobStatus[] | null, owner: string | null): Promise<CancelSeed[]> {
  const rows = await tx.executeRaw<CancelSeed>(`SELECT id,${SEED_TUPLE} AS source_tuple
    FROM minion_jobs WHERE id=ANY($1::int[])
      AND ($2::text[] IS NULL OR status=ANY($2::text[]))
      AND ($3::text IS NULL OR data->>'__owner_client_id'=$3::text)
    ORDER BY id`, [ids, statuses, owner]);
  if (rows.some(row => typeof row.source_tuple !== 'string')) throw new OperationError('permission_denied', 'Missing original cancellation source tuple.');
  return rows;
}

/** All selected graphs are locked. Identity drift refuses the whole explicit
 * operation; status-only changes retain the original rootStatuses semantics. */
export async function recheckGenericCancelSeeds(tx: BrainEngine, seeds: readonly CancelSeed[],
  statuses: readonly MinionJobStatus[] | null): Promise<number[]> {
  const current = await tx.executeRaw<CancelSeed & { status: MinionJobStatus }>(
    `SELECT id,status,${SEED_TUPLE} AS source_tuple FROM minion_jobs WHERE id=ANY($1::int[]) ORDER BY id`, [seeds.map(row => row.id)]);
  const byId = new Map(current.map(row => [row.id, row]));
  const eligible: number[] = [];
  for (const seed of seeds) {
    const row = byId.get(seed.id);
    if (!row || row.source_tuple !== seed.source_tuple) throw new OperationError('permission_denied', 'Cancellation source identity changed during authorization.');
    if (statuses === null || statuses.includes(row.status)) eligible.push(row.id);
  }
  return eligible;
}

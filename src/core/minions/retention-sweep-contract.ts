/** Fixed source-owned namespace in the existing checkpoint store; no new grant. */
import { createHash } from 'node:crypto';
import { OperationError } from '../ops/contract.ts';

export const RETENTION_SWEEP_OP = 'managed-job-retention';
export const RETENTION_SWEEP_FINGERPRINT = createHash('sha256').update('managed-job-retention-v1').digest('hex').slice(0, 8);
export interface RetentionSweepHeader {
  version: 1; cutoff: string; afterId: number; upperId: number; state: 'running' | 'observed-end';
}
export function assertGenericCheckpointOp(op: unknown): void {
  if (typeof op !== 'string') throw new OperationError('invalid_params', 'A checkpoint operation must be a string.');
  if (op === RETENTION_SWEEP_OP) throw new OperationError('permission_denied', 'Managed retention progress is reserved for its qualified lifecycle.');
}
export function retentionSweepUnavailable(): never {
  throw new OperationError('permission_denied', 'Managed retention state is unavailable or malformed; restore the qualified checkpoint and job snapshot together.');
}
export function parseRetentionSweepHeader(value: unknown): RetentionSweepHeader {
  let records: unknown = value;
  try { if (typeof records === 'string') records = JSON.parse(records); } catch { retentionSweepUnavailable(); }
  if (!Array.isArray(records) || records.length !== 1) retentionSweepUnavailable();
  const record = records[0] as Record<string, unknown>;
  if (!record || typeof record !== 'object' || Array.isArray(record)
      || Object.keys(record).sort().join(',') !== 'afterId,cutoff,state,upperId,version'
      || record.version !== 1 || !['running', 'observed-end'].includes(record.state as string)
      || typeof record.cutoff !== 'string' || !Number.isFinite(Date.parse(record.cutoff))
      || new Date(record.cutoff).toISOString() !== record.cutoff
      || typeof record.afterId !== 'number' || !Number.isSafeInteger(record.afterId) || record.afterId < 0
      || typeof record.upperId !== 'number' || !Number.isSafeInteger(record.upperId) || record.upperId < record.afterId
      || record.upperId > 2_147_483_647) retentionSweepUnavailable();
  return record as unknown as RetentionSweepHeader;
}

/** Validate durable generic worker authority without changing its original tuple. */
import { OperationError } from '../ops/contract.ts';
import { assertGenericJobDomain } from './generic-domain.ts';
import { parseSubmissionAuthority } from './submission-authority.ts';

export interface GenericAuthorityRow {
  queue: string;
  submission_authority: unknown;
  authority_type: string | null;
}
export function originalGenericAuthority(row: GenericAuthorityRow): Record<string, unknown> {
  if (row.authority_type !== 'object') throw new OperationError('permission_denied', 'Malformed generic job authority requires explicit local review.');
  assertGenericJobDomain(row);
  if (!parseSubmissionAuthority(row.submission_authority)) throw new OperationError('permission_denied', 'Unsupported generic job authority requires explicit local review.');
  const original = typeof row.submission_authority === 'string' ? JSON.parse(row.submission_authority) : row.submission_authority;
  return structuredClone(original) as Record<string, unknown>;
}

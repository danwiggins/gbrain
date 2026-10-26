/** Generic MinionQueue must never act as a private authenticated producer. */
import { QUEUE as SERVICE_QUEUE } from '../autopilot-service/authority.ts';
import { EXTRACTION_CHILD_QUEUE, EXTRACTION_QUEUE } from '../autopilot-service/extraction-contract.ts';
import { OperationError } from '../ops/contract.ts';

const PRIVATE_KINDS = ['autopilot_service', 'autopilot_extraction', 'autopilot_extraction_child'] as const;
const PRIVATE_QUEUES = [SERVICE_QUEUE, EXTRACTION_QUEUE, EXTRACTION_CHILD_QUEUE] as const;

export function assertGenericJobDomain(job: { queue: unknown; submission_authority: unknown }): void {
  let authority = job.submission_authority;
  if (typeof authority === 'string') { try { authority = JSON.parse(authority); } catch { authority = null; } }
  const kind = authority && typeof authority === 'object' && !Array.isArray(authority)
    ? (authority as Record<string, unknown>).kind : undefined;
  if (typeof job.queue !== 'string' || PRIVATE_QUEUES.some(queue => queue === job.queue)
      || PRIVATE_KINDS.some(privateKind => privateKind === kind)) {
    throw new OperationError('permission_denied', 'Private service jobs require their authenticated producer.');
  }
}

/** Only internal aliases are accepted; all values below are fixed protocol constants.
 * Missing/unknown generic authority still belongs to the existing legacy-review
 * gate. This predicate excludes private rows, and grants no execution authority. */
export function genericJobDomainSql(alias = 'minion_jobs'): string {
  if (!/^[a-z_][a-z0-9_]*$/.test(alias)) throw new Error('Invalid internal generic job SQL alias');
  return `${alias}.queue IS NOT NULL
    AND ${alias}.queue NOT IN (${PRIVATE_QUEUES.map(queue => `'${queue}'`).join(', ')})
    AND COALESCE(${alias}.submission_authority->>'kind', '') NOT IN (${PRIVATE_KINDS.map(kind => `'${kind}'`).join(', ')})`;
}

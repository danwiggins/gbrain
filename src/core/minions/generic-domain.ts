/** Generic MinionQueue must never act as a private authenticated producer. */
import { QUEUE as SERVICE_QUEUE } from '../autopilot-service/authority.ts';
import { EXTRACTION_CHILD_QUEUE, EXTRACTION_QUEUE, EXTRACTION_OWNER_QUEUE, EXTRACTION_OWNER_KIND, EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX } from '../autopilot-service/extraction-contract.ts';
import { OperationError } from '../ops/contract.ts';

const PRIVATE_KINDS = ['autopilot_service', 'autopilot_extraction', 'autopilot_extraction_child', EXTRACTION_OWNER_KIND] as const;
const PRIVATE_QUEUES = [SERVICE_QUEUE, EXTRACTION_QUEUE, EXTRACTION_CHILD_QUEUE, EXTRACTION_OWNER_QUEUE] as const;

/** These keys share the global unique index. Refuse even an absent key so a
 * generic caller cannot preoccupy a private event or domain identity. */
export function assertGenericJobKey(key: string | undefined): void {
  if (key?.startsWith(EXTRACTION_OWNER_EVENT_KEY_PREFIX) || key?.startsWith(EXTRACTION_OWNER_DOMAIN_KEY_PREFIX)) {
    throw new OperationError('permission_denied', 'Private service identities require their authenticated producer.');
  }
}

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

/** Original-authority CAS fragment for one guarded leaf UPDATE (complete, fail,
 * lease release, progress, renewal, tokens). The mode is fixed by how the queue
 * was constructed (protected worker scope or not) and is NEVER inferred from a
 * parameter value, so a NULL original authority cannot mean "CAS off":
 * - scoped: the native fence (controlTarget) has already locked and asserted
 *   the row in this transaction; the CAS parameters must be SQL NULL and any
 *   non-NULL value fails closed.
 * - generic: compares the ORIGINAL stored bytes (and queue). A NULL parameter
 *   compares as NULL and matches no row: legacy SQL-NULL authority is refused
 *   here, never matched as "any row" (owner review: jobs authorize-legacy). */
export function genericAuthorityCasSql(scoped: boolean, authorityParam: number, queueParam?: number): string {
  for (const param of [authorityParam, queueParam]) {
    if (param !== undefined && (!Number.isSafeInteger(param) || param < 1)) throw new Error('Invalid internal generic CAS parameter');
  }
  const queueSql = queueParam === undefined ? '' : scoped ? ` AND $${queueParam}::text IS NULL` : ` AND queue = $${queueParam}::text`;
  return scoped
    ? `($${authorityParam}::jsonb IS NULL${queueSql})`
    : `(submission_authority = $${authorityParam}::jsonb${queueSql})`;
}

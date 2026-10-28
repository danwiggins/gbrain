/** Replay is conditional on its original source, never a refreshed job identity. */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { lockDelegatedSubmission } from './delegated-admission.ts';
import { snapshotFromJob } from './delegated-policy.ts';
import { genericJobDomainSql } from './generic-domain.ts';
import { authorizeJobExecution, parseSubmissionAuthority } from './submission-authority.ts';
import type { MinionJob } from './types.ts';

// Compare actual JSONB values, including SQL/JSON null and raw authority metadata.
// All fields copied by replay plus its original terminal state form this tuple.
export const REPLAY_SOURCE_TUPLE = 'jsonb_build_array(name,queue,status,submission_authority,data,priority,max_attempts,backoff_type,backoff_delay,backoff_jitter)';
export interface GenericReplaySource {
  readonly id: number;
  readonly tuple: string;
  readonly job: Pick<MinionJob, 'id' | 'name' | 'data' | 'submission_authority'>;
}

export function captureReplaySource(stored: Record<string, unknown>, job: MinionJob): GenericReplaySource {
  if (typeof stored.replay_tuple !== 'string') throw new OperationError('permission_denied', 'Missing original replay source tuple.');
  return structuredClone({ id: job.id, tuple: stored.replay_tuple,
    job: { id: job.id, name: job.name, data: job.data, submission_authority: job.submission_authority } });
}

/** Same source-before-principal order as persistence topology/publication;
 * the caller takes its one ordered graph lock only after these guards.
 * Existing delegated admission retains its client UPDATE/capacity semantics. */
export async function lockReplayAuthority(tx: BrainEngine, original: GenericReplaySource,
  delegatedClientId: string | undefined, name: string, data: Record<string, unknown> | undefined): Promise<number | null> {
  const authority = parseSubmissionAuthority(original.job.submission_authority);
  if (!authority) throw new OperationError('permission_denied', 'Unsupported original replay authority.');
  const sourceId = authority.kind === 'application' ? snapshotFromJob(original.job.data)?.sourceId : authority.grant.sourceId;
  if (sourceId) await tx.executeRaw('SELECT id FROM sources WHERE id=$1 FOR SHARE', [sourceId]);
  const limit = await lockDelegatedSubmission(tx, delegatedClientId, name, data);
  if (authority.kind === 'remote_generic') {
    if (authority.principal.kind === 'oauth_client') await tx.executeRaw('SELECT client_id FROM oauth_clients WHERE client_id=$1 FOR SHARE', [authority.principal.id]);
    else await tx.executeRaw('SELECT id FROM access_tokens WHERE id=$1 FOR SHARE', [authority.principal.id]);
  }
  return limit;
}

/** Caller holds the original source/principal and entire source-job graph.
 * Only the captured original is reauthorized; replacement row data is not used. */
export async function assertReplaySource(tx: BrainEngine, original: GenericReplaySource): Promise<void> {
  const rows = await tx.executeRaw(`SELECT id FROM minion_jobs WHERE id=$1
    AND ${genericJobDomainSql()} AND ${REPLAY_SOURCE_TUPLE}=$2::text::jsonb`, [original.id, original.tuple]);
  if (!rows.length) throw new OperationError('permission_denied', 'Original replay source changed; submit a new job after reviewing its current identity.');
  await authorizeJobExecution(tx, original.job);
}

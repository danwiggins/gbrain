import type { OperationError } from '../ops/contract.ts';
import { isWriteRequestId } from './types.ts';

/** Only this bounded pair may survive a revision failure; never copy error objects. */
export interface RevisionConflictEvidence {
  expected_revision: string | null;
  current_revision: string | null;
}
export function readRevisionConflictEvidence(value: unknown): RevisionConflictEvidence | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const row = value as Record<string, unknown>;
  const revision = (item: unknown): item is string | null => item === null || isWriteRequestId(item);
  if (!revision(row.expected_revision) || !revision(row.current_revision)) return undefined;
  return { expected_revision: row.expected_revision, current_revision: row.current_revision };
}
export function copyRevisionConflictEvidence(error: OperationError, value: unknown): void {
  if (error.code !== 'revision_conflict') return;
  const evidence = readRevisionConflictEvidence(value);
  if (!evidence) return;
  error.expectedRevision = evidence.expected_revision;
  error.currentRevision = evidence.current_revision;
  error.detail = JSON.stringify(evidence);
}

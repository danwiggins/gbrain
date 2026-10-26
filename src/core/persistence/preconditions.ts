import { OperationError } from '../ops/contract.ts';
import { isWriteRequestId, type MutationPrecondition } from './types.ts';

export function parseWriteRequestId(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (!isWriteRequestId(value)) {
    throw new OperationError('invalid_params', 'request_id must be a UUID.',
      'Persist a caller-generated UUID and the original intent before delivery. Reuse both after an uncertain response; a new intent requires a new UUID.');
  }
  return value.toLowerCase();
}

/** Admission requires an identity already retained by the caller, never a new server UUID. */
export function requireWriteRequestId(value: unknown): string {
  const requestId = parseWriteRequestId(value);
  if (requestId === undefined) throw new OperationError('invalid_params', 'request_id is required and must be a caller-supplied UUID.',
    'Persist the UUID and original intent before delivery, then pass request_id (CLI: --request-id UUID). Reuse both after an uncertain response; a new intent requires a new UUID.');
  return requestId;
}

/** Syntax only; the coordinator checks the revision under its mutation lock. */
export function parseMutationPrecondition(params: Record<string, unknown>): MutationPrecondition {
  const expected = params.expected_revision;
  if (expected !== undefined && !isWriteRequestId(expected)) {
    throw new OperationError('invalid_params', 'expected_revision must be the UUID returned by a page read.',
      'Read the current page and pass its revision unchanged.');
  }
  if (params.force !== undefined && typeof params.force !== 'boolean') {
    throw new OperationError('invalid_params', 'force must be a boolean.', 'Use the observed revision for a conditional edit.');
  }
  if (expected !== undefined && params.force === true) {
    throw new OperationError('invalid_params', 'expected_revision and force: true are mutually exclusive.',
      'Use the observed revision for a conditional edit. Forced replacement is disabled by deployment policy.');
  }
  const requestId = parseWriteRequestId(params.request_id);
  return {
    ...(expected !== undefined ? { expected_revision: expected.toLowerCase() } : {}),
    ...(params.force !== undefined ? { force: params.force } : {}),
    ...(requestId !== undefined ? { request_id: requestId } : {}),
  };
}

/** Keep wire idempotency separate from engine row preconditions. */
export function engineMutationPrecondition(precondition: MutationPrecondition): { expectedRevision?: string; force?: boolean } {
  return {
    ...(precondition.expected_revision !== undefined ? { expectedRevision: precondition.expected_revision } : {}),
    ...(precondition.force !== undefined ? { force: precondition.force } : {}),
  };
}

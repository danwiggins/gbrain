import { AsyncLocalStorage } from 'node:async_hooks';
import { OperationError } from '../ops/contract.ts';
import type { Principal, WriteAuthority } from './model.ts';

export const RETRIEVAL_MAINTENANCE = 'retrieval_rebuild_page';
const admission = new AsyncLocalStorage<Principal>();
export const isRetrievalMaintenance = (operation: string) => operation === RETRIEVAL_MAINTENANCE;
/** Internal trusted-administration capability; no request field can enter this context. */
export function withRetrievalMaintenanceAdmission<T>(principal: Principal, run: () => Promise<T>): Promise<T> {
  return admission.run(principal, run);
}
export function assertRetrievalMaintenanceAuthority(authority: WriteAuthority): void {
  if (authority.principal.kind !== 'local_cli' || authority.remote !== false
    || authority.retrievalMaintenance?.version !== 1
    || !/^[a-f0-9]{64}$/.test(authority.retrievalMaintenance.planSha256)) {
    throw new OperationError('permission_denied', 'Retrieval maintenance requires retained trusted local administration authority.');
  }
}
export function assertRetrievalMaintenanceAdmission(principal: Principal, authority: WriteAuthority): void {
  assertRetrievalMaintenanceAuthority(authority);
  const active = admission.getStore();
  if (!active || active.kind !== 'local_cli' || active.id !== principal.id || principal.kind !== 'local_cli'
    || authority.principal.id !== principal.id) {
    throw new OperationError('permission_denied', 'Retrieval maintenance cannot be admitted through ordinary write operations.');
  }
}

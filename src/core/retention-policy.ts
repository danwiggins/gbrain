import { AsyncLocalStorage } from 'node:async_hooks';
import { constants, closeSync, fstatSync, lstatSync, openSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { OperationError } from './ops/contract.ts';

export const RETENTION_CLASSES = ['pages', 'sources', 'source-content', 'checkpoints', 'receipt-history', 'recovery-artifacts', 'audit-history'] as const;
export type RetentionClass = typeof RETENTION_CLASSES[number];
export type RetentionPolicy = { version: 1; state: 'hold' } | {
  version: 1; state: 'approved-window'; approval: { record: string; approvedBy: string; approvedAt: string };
  classes: Partial<Record<RetentionClass, { hours: number; backupRecoveryDependency: string }>>;
};
export interface RetentionDecision { status: 'retention-held' | 'approved-window'; reason: string; hours?: number }
const automatic = new AsyncLocalStorage<ReadonlySet<RetentionClass>>();
// Deliberately no content config, DB key, request field, CLI flag or environment override.
export const OPERATOR_RETENTION_POLICY_PATH = process.platform === 'win32'
  ? 'C:\\ProgramData\\GBrain\\retention-policy.json' : '/etc/gbrain/retention-policy.json';

/** Pure schema validation also serves synthetic fixtures; it confers no runtime authority. */
export function parseRetentionPolicy(value: unknown): RetentionPolicy {
  const p = value as RetentionPolicy;
  if (!p || typeof p !== 'object' || p.version !== 1) throw new Error('invalid policy version');
  if (p.state === 'hold' && Object.keys(p).every(k => ['version', 'state'].includes(k))) return p;
  if (p.state !== 'approved-window' || !p.approval || !p.classes || Array.isArray(p.classes)) throw new Error('invalid policy state');
  if (Object.keys(p).some(k => !['version','state','approval','classes'].includes(k))
    || Object.keys(p.approval).some(k => !['record','approvedBy','approvedAt'].includes(k))
    || Object.keys(p.classes).some(k => !RETENTION_CLASSES.includes(k as RetentionClass))) throw new Error('unknown policy field');
  for (const field of ['record','approvedBy','approvedAt'] as const) {
    if (typeof p.approval[field] !== 'string' || !p.approval[field].trim()) throw new Error('missing approval record');
  }
  if (!Number.isFinite(Date.parse(p.approval.approvedAt))) throw new Error('invalid approval date');
  for (const window of Object.values(p.classes)) {
    if (!window || Object.keys(window).some(k => !['hours','backupRecoveryDependency'].includes(k))
      || !Number.isSafeInteger(window.hours) || window.hours <= 0
      || typeof window.backupRecoveryDependency !== 'string' || !window.backupRecoveryDependency.trim()) throw new Error('invalid class window');
  }
  return p;
}
export function retentionDecision(policy: RetentionPolicy, dataClass: RetentionClass): RetentionDecision {
  const window = policy.state === 'approved-window' ? policy.classes[dataClass] : undefined;
  return window ? { status: 'approved-window', reason: 'operator-approved class window', hours: window.hours }
    : { status: 'retention-held', reason: policy.state === 'hold' ? 'operator hold' : 'class has no approved window' };
}
export function olderThanRetentionWindow(ageHours: number, decision: RetentionDecision): boolean {
  return decision.status === 'approved-window' && Number.isFinite(ageHours) && ageHours > decision.hours!;
}
function warning(reason: string): void {
  console.error(`[retention-policy] retention-held: ${reason}; operator owns ${OPERATOR_RETENTION_POLICY_PATH}`);
}
/** Root-owned immutable-to-engine policy. Windows remains held until an ACL-verifying loader is qualified. */
export function loadRetentionPolicy(): RetentionPolicy {
  let fd: number | undefined;
  try {
    if (process.platform === 'win32') throw new Error('operator policy ownership cannot be verified on this platform');
    for (let path = dirname(OPERATOR_RETENTION_POLICY_PATH); ; path = dirname(path)) {
      const stat = lstatSync(path);
      if (!stat.isDirectory() || stat.isSymbolicLink() || stat.uid !== 0 || (stat.mode & 0o022)) throw new Error('untrusted policy directory');
      if (dirname(path) === path) break;
    }
    const leaf = lstatSync(OPERATOR_RETENTION_POLICY_PATH);
    if (!leaf.isFile() || leaf.isSymbolicLink() || leaf.uid !== 0 || (leaf.mode & 0o022) || leaf.nlink !== 1) throw new Error('untrusted policy file');
    fd = openSync(OPERATOR_RETENTION_POLICY_PATH, constants.O_RDONLY | constants.O_NOFOLLOW);
    const opened = fstatSync(fd);
    if (opened.dev !== leaf.dev || opened.ino !== leaf.ino || opened.size > 64 * 1024) throw new Error('changed or oversized policy file');
    return parseRetentionPolicy(JSON.parse(readFileSync(fd, 'utf8')));
  } catch {
    // Do not echo untrusted policy bytes or filesystem errors with private paths.
    warning('missing, unreadable, malformed or untrusted operator policy');
    return { version: 1, state: 'hold' };
  } finally { if (fd !== undefined) closeSync(fd); }
}
export function currentRetentionDecision(dataClass: RetentionClass): RetentionDecision {
  const decision = retentionDecision(loadRetentionPolicy(), dataClass);
  if (decision.status === 'retention-held') warning(`${dataClass}: ${decision.reason}`);
  return decision;
}
/** Only engine maintenance calls this; no transport operation exposes a policy or capability parameter. */
export async function withAutomaticRetention<T>(dataClass: RetentionClass, action: (hours: number) => Promise<T>): Promise<T | RetentionDecision> {
  const decision = currentRetentionDecision(dataClass);
  if (decision.status === 'retention-held') return decision;
  return automatic.run(new Set([dataClass]), () => action(decision.hours!));
}
export function assertAutomaticRetention(dataClass: RetentionClass, hours?: number): void {
  const decision = currentRetentionDecision(dataClass);
  if (!automatic.getStore()?.has(dataClass) || decision.status !== 'approved-window'
    || hours !== undefined && (!Number.isFinite(hours) || hours < decision.hours!)) {
    throw new OperationError('retention_held', 'Irreversible deletion is held by deployment retention policy. Manual purge requires a separately governed operator operation.');
  }
}
export function denyManualPurge(): never {
  throw new OperationError('permission_denied', 'Manual irreversible purge is disabled for content, service and local CLI callers. A separately governed operator operation is required.');
}

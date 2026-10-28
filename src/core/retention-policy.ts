import { AsyncLocalStorage } from 'node:async_hooks';
import { constants, closeSync, fstatSync, lstatSync, openSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { OperationError } from './ops/contract.ts';

// 'volunteer-telemetry' = context_volunteer_events. Its own class so no other approval implies it.
export const RETENTION_CLASSES = ['pages', 'sources', 'source-content', 'checkpoints', 'receipt-history', 'recovery-artifacts', 'audit-history', 'volunteer-telemetry'] as const;
export type RetentionClass = typeof RETENTION_CLASSES[number];
export type RetentionPolicy = { version: 1; state: 'hold' } | {
  version: 1; state: 'approved-window'; approval: { record: string; approvedBy: string; approvedAt: string };
  classes: Partial<Record<RetentionClass, { hours: number; backupRecoveryDependency: string }>>;
};
export interface RetentionDecision { status: 'retention-held' | 'approved-window'; reason: string; hours?: number }
const automatic = new AsyncLocalStorage<ReadonlyMap<RetentionClass, number>>();
// Deliberately no content config, DB key, request field, CLI flag or environment override.
export const OPERATOR_RETENTION_POLICY_PATH = process.platform === 'win32'
  ? 'C:\\ProgramData\\GBrain\\retention-policy.json' : '/etc/gbrain/retention-policy.json';

/** Pure schema validation also serves synthetic fixtures; it confers no runtime authority. */
export function parseRetentionPolicy(value: unknown): RetentionPolicy {
  const p = value as RetentionPolicy;
  if (!p || typeof p !== 'object' || p.version !== 1) throw new Error('invalid policy version');
  if (p.state === 'hold' && Object.keys(p).every(k => ['version', 'state'].includes(k))) return p;
  if (p.state !== 'approved-window' || !p.approval || typeof p.approval !== 'object' || Array.isArray(p.approval)
    || !p.classes || typeof p.classes !== 'object' || Array.isArray(p.classes)) throw new Error('invalid policy state');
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
/** Fixed diagnostic label only; never policy bytes, filesystem errors or private paths. */
export type RetentionPolicyProblem = 'missing' | 'untrusted' | 'unreadable' | 'malformed' | 'unverifiable-platform';
/** Root-owned immutable-to-engine policy. Windows remains held until an ACL-verifying loader is qualified. */
export function inspectRetentionPolicy(): { policy: RetentionPolicy; problem?: RetentionPolicyProblem } {
  let fd: number | undefined;
  let text: string | undefined;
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
    text = readFileSync(fd, 'utf8');
    return { policy: parseRetentionPolicy(JSON.parse(text)) };
  } catch (error) {
    // Do not echo untrusted policy bytes or filesystem errors with private paths.
    warning('missing, unreadable, malformed or untrusted operator policy');
    const code = error && typeof error === 'object' && 'code' in error ? (error as { code?: unknown }).code : undefined;
    const problem: RetentionPolicyProblem = process.platform === 'win32' ? 'unverifiable-platform'
      : text !== undefined ? 'malformed' : code === 'ENOENT' ? 'missing' : typeof code === 'string' ? 'unreadable' : 'untrusted';
    return { policy: { version: 1, state: 'hold' }, problem };
  } finally { if (fd !== undefined) closeSync(fd); }
}
export function loadRetentionPolicy(): RetentionPolicy {
  return inspectRetentionPolicy().policy;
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
  // Source deletion cascades into retained pages/versions; both classes must authorize it.
  const pages = dataClass === 'sources' ? currentRetentionDecision('pages') : undefined;
  if (pages?.status === 'retention-held') return { status: 'retention-held', reason: 'source cascade requires an approved page window' };
  const hours = Math.max(decision.hours!, pages?.hours ?? 0);
  return automatic.run(new Map([[dataClass, hours]]), () => action(hours));
}
export function assertAutomaticRetention(dataClass: RetentionClass, hours?: number): void {
  const decision = currentRetentionDecision(dataClass);
  const admittedHours = automatic.getStore()?.get(dataClass);
  const requestedHours = hours ?? admittedHours;
  const pages = dataClass === 'sources' ? currentRetentionDecision('pages') : undefined;
  if (admittedHours === undefined || decision.status !== 'approved-window' || pages?.status === 'retention-held'
    || requestedHours === undefined || !Number.isFinite(requestedHours)
    || requestedHours < Math.max(decision.hours ?? Infinity, pages?.hours ?? 0)
    || admittedHours < Math.max(decision.hours ?? Infinity, pages?.hours ?? 0)) {
    throw new OperationError('retention_held', 'Irreversible deletion is held by deployment retention policy. Manual purge requires a separately governed operator operation.');
  }
}
export function denyManualPurge(): void {
  throw new OperationError('permission_denied', 'Manual irreversible purge is disabled for content, service and local CLI callers. A separately governed operator operation is required.');
}

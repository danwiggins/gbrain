/** Server bootstrap only. No request, environment or brain config selects these files. */
import { closeSync, constants, fstatSync, lstatSync, openSync, readSync } from 'node:fs';
import { dirname } from 'node:path';
import { OperationError } from '../ops/contract.ts';
import { digest, requireUuid } from '../persistence/digest.ts';
import { isValidSourceId } from '../source-id.ts';
import type { ServiceApproval } from './contracts.ts';
import type { ExtractionApproval } from './extraction-contract.ts';
import type { OwnerDomainConfig } from './extraction-origin-owner.ts';
import type { WorkerControlApproval } from './worker-control-contract.ts';

const POLICY_PATH = '/etc/gbrain/autopilot-owner.json';
const CREDENTIALS_PATH = '/etc/gbrain/autopilot-credentials.json';
const MAX_BYTES = 65536;
const loadedFiles = new WeakSet<object>();
export interface AutopilotOwnerPolicy {
  version: 1;
  brainId: string;
  workerApprovals: readonly WorkerControlApproval[];
  serviceApprovals: readonly ServiceApproval[];
  extractionApprovals: readonly ExtractionApproval[];
  ownerDomains: readonly OwnerDomainConfig[];
  /** Service-only private input/derived-fact permission, never a remote read opt-out. */
  privateExtractionSources: readonly { clientId: string; sourceId: string; sourceIncarnation: string }[];
}
export interface ServiceCredential { clientId: string; clientSecret: string; }
export interface AutopilotOwnerFiles {
  policy: AutopilotOwnerPolicy;
  bindingDigest: string;
  credentials: readonly ServiceCredential[];
}
function unavailable(): never {
  // Never retain parser, file, token or credential error contents in a job/log.
  throw new OperationError('autopilot_owner_unavailable', 'Protected autopilot owner files are missing, invalid or untrusted.');
}
function exact(value: unknown, keys: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) return unavailable();
  const own = Reflect.ownKeys(value);
  const fields = Object.getOwnPropertyDescriptors(value);
  if (own.length !== keys.length || own.some(k => typeof k !== 'string' || !keys.includes(k))
    || Object.values(fields).some(f => !f.enumerable || !('value' in f))) return unavailable();
  return Object.fromEntries(keys.map(key => [key, fields[key].value]));
}
function freezeJson<T>(value: T): T {
  if (value && typeof value === 'object') {
    for (const child of Object.values(value)) freezeJson(child);
    Object.freeze(value);
  }
  return value;
}
/** Pure decoder; native constructors still validate each complete approval before startup. */
export function decodeAutopilotOwnerFiles(policyBytes: string, credentialBytes: string): AutopilotOwnerFiles {
  try {
    if (Buffer.byteLength(policyBytes) > MAX_BYTES || Buffer.byteLength(credentialBytes) > MAX_BYTES) return unavailable();
    const p = exact(JSON.parse(policyBytes), ['version', 'brainId', 'workerApprovals', 'serviceApprovals', 'extractionApprovals', 'ownerDomains', 'privateExtractionSources']);
    const c = exact(JSON.parse(credentialBytes), ['version', 'clients']);
    if (p.version !== 1 || c.version !== 1 || typeof p.brainId !== 'string'
      || !Array.isArray(p.workerApprovals)
      || !Array.isArray(p.serviceApprovals) || !Array.isArray(p.extractionApprovals)
      || !Array.isArray(p.ownerDomains) || !Array.isArray(p.privateExtractionSources) || !Array.isArray(c.clients)
      || p.workerApprovals.length + p.serviceApprovals.length + p.extractionApprovals.length === 0
      || p.workerApprovals.length > 32
      || p.serviceApprovals.length > 32 || p.extractionApprovals.length > 32
      || p.ownerDomains.length > 32 || p.privateExtractionSources.length > 32 || c.clients.length > 64) return unavailable();
    requireUuid(p.brainId);
    const clients = new Set<string>();
    for (const approval of [...p.workerApprovals, ...p.serviceApprovals, ...p.extractionApprovals]) {
      if (!approval || typeof approval.clientId !== 'string' || !approval.clientId
        || approval.clientId.length > 255) return unavailable();
      clients.add(approval.clientId);
    }
    const privateBindings = new Set<string>();
    for (const raw of p.privateExtractionSources) {
      const entry = exact(raw, ['clientId', 'sourceId', 'sourceIncarnation']);
      if (typeof entry.clientId !== 'string' || typeof entry.sourceId !== 'string'
        || !isValidSourceId(entry.sourceId) || typeof entry.sourceIncarnation !== 'string'
        || !p.extractionApprovals.some(a => a.clientId === entry.clientId && a.sourceId === entry.sourceId)) return unavailable();
      requireUuid(entry.sourceIncarnation);
      const key = JSON.stringify([entry.clientId, entry.sourceId]);
      if (privateBindings.has(key)) return unavailable();
      privateBindings.add(key);
    }
    const seen = new Set<string>();
    const credentials = c.clients.map(raw => {
      const row = exact(raw, ['clientId', 'clientSecret']);
      if (typeof row.clientId !== 'string' || !clients.has(row.clientId) || seen.has(row.clientId)
        || typeof row.clientSecret !== 'string' || !row.clientSecret || row.clientSecret.length > 8192) return unavailable();
      seen.add(row.clientId);
      return Object.freeze({ clientId: row.clientId, clientSecret: row.clientSecret });
    });
    if (seen.size !== clients.size) return unavailable();
    const policy = freezeJson(structuredClone(p)) as unknown as AutopilotOwnerPolicy;
    return Object.freeze({ policy, bindingDigest: digest(policy), credentials: Object.freeze(credentials) });
  } catch { return unavailable(); }
}
function protectedText(path: string, secret: boolean): string {
  let fd: number | undefined;
  try {
    if (process.platform === 'win32') return unavailable();
    for (let parent = dirname(path); ; parent = dirname(parent)) {
      const stat = lstatSync(parent);
      if (!stat.isDirectory() || stat.isSymbolicLink() || stat.uid !== 0 || (stat.mode & 0o022)) return unavailable();
      if (dirname(parent) === parent) break;
    }
    const leaf = lstatSync(path);
    if (!leaf.isFile() || leaf.isSymbolicLink() || leaf.uid !== 0 || leaf.nlink !== 1
      || (leaf.mode & (secret ? 0o027 : 0o022)) || leaf.size > MAX_BYTES) return unavailable();
    fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
    const opened = fstatSync(fd);
    if (opened.dev !== leaf.dev || opened.ino !== leaf.ino || opened.size > MAX_BYTES
      || !opened.isFile() || opened.uid !== 0 || opened.nlink !== 1
      || (opened.mode & (secret ? 0o027 : 0o022))) return unavailable();
    const bytes = Buffer.alloc(MAX_BYTES + 1);
    let length = 0;
    while (length < bytes.length) {
      const count = readSync(fd, bytes, length, bytes.length - length, null);
      if (count === 0) break;
      length += count;
    }
    if (length > MAX_BYTES) return unavailable();
    return new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(0, length));
  } catch { return unavailable(); }
  finally { if (fd !== undefined) closeSync(fd); }
}
/** The actual production loader has no alternate path or injected filesystem seam. */
export function loadAutopilotOwnerFiles(): AutopilotOwnerFiles {
  const files = decodeAutopilotOwnerFiles(protectedText(POLICY_PATH, false), protectedText(CREDENTIALS_PATH, true));
  loadedFiles.add(files);
  return files;
}
/** Decoding caller-supplied JSON alone never creates a protected runtime permit. */
export function isLoadedAutopilotOwnerFiles(value: AutopilotOwnerFiles): boolean { return loadedFiles.has(value); }

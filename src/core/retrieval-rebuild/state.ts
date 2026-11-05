/**
 * Operator-owned rebuild state directory: the plan receipt (create-once),
 * an fsync'd hash-chained journal of every paid reservation and settlement,
 * per-window receipts and the completion receipt (create-once).
 *
 * The database is the authority for which vectors are installed (a retained
 * installation is never paid for again because the readiness proof skips it).
 * The journal is the authority for cumulative spend across windows: an
 * unsettled reservation (a crash between dispatch and settlement) counts at its
 * reserved policy estimate, i.e. it is treated as spent, never refunded.
 */
import { closeSync, existsSync, fstatSync, fsyncSync, ftruncateSync, mkdirSync, openSync, readFileSync, realpathSync, statSync, writeSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';
import { sha256 } from '../persistence/digest.ts';
import { OperationError } from '../ops/contract.ts';

export const PLAN_FORMAT = 'gbrain-retrieval-rebuild-plan-v1';
export const WINDOW_FORMAT = 'gbrain-retrieval-rebuild-window-v1';
export const COMPLETION_FORMAT = 'gbrain-retrieval-rebuild-completion-v1';

const refuse = (code: string, message: string): never => { throw new OperationError(code, message); };

export function stateDir(path: unknown, create: boolean): string {
  if (typeof path !== 'string' || !isAbsolute(path) || path.includes('\0')) refuse('invalid_params', '--state-dir must be an absolute directory path.');
  const dir = path as string;
  if (!existsSync(dir)) {
    if (!create) refuse('state_missing', 'The rebuild state directory does not exist; run plan first.');
    mkdirSync(dir, { recursive: false, mode: 0o700 });
  }
  if (!statSync(dir).isDirectory()) refuse('invalid_params', '--state-dir must be a directory.');
  return realpathSync.native(dir);
}

function writeAll(fd: number, bytes: Buffer) { for (let o = 0; o < bytes.length;) o += writeSync(fd, bytes, o, bytes.length - o); }
/** Create-once, fsync'd. Returns the sha256 of the exact bytes written. */
export function writeOnce(path: string, value: unknown): string {
  const bytes = Buffer.from(JSON.stringify(value, null, 2) + '\n', 'utf8');
  let fd: number;
  try { fd = openSync(path, 'wx', 0o600); } catch { return refuse('receipt_exists', `${path} already exists; receipts are never overwritten.`); }
  try { writeAll(fd, bytes); fsyncSync(fd); } finally { closeSync(fd); }
  return sha256(bytes);
}

export function readPinned<T>(path: string, expectedSha: unknown, label: string): T {
  if (typeof expectedSha !== 'string' || !/^[a-f0-9]{64}$/.test(expectedSha)) refuse('invalid_params', `The pinned ${label} sha256 is required.`);
  if (!existsSync(path)) refuse('state_missing', `${label} receipt is missing.`);
  const bytes = readFileSync(path);
  if (sha256(bytes) !== expectedSha) refuse('plan_changed', `The ${label} receipt does not match its pinned sha256.`);
  return JSON.parse(bytes.toString('utf8')) as T;
}

export type JournalKind = 'window_start' | 'reserve' | 'send' | 'open' | 'settle' | 'page' | 'window_end' | 'window_failed';
export interface JournalRecord {
  seq: number; prev: string; at: string; kind: JournalKind; plan_sha256: string; window: number;
  [field: string]: unknown;
}
export interface JournalState {
  path: string; records: JournalRecord[]; lastSha: string; tornTail: boolean;
  /** Byte length of the last complete record boundary (the torn suffix starts here). */
  validBytes: number;
  settledUsd: number; unsettledUsd: number; unsettled: number[];
  windows: number; installedPages: number; adoptedChunks: number; embeddedChunks: number; paidUninstalled: number;
}

function countPage(j: JournalState, record: JournalRecord) {
  if (record.kind !== 'page') return;
  if (record.outcome === 'projected') j.adoptedChunks += Number(record.adopted_chunks ?? 0);
  if (record.outcome === 'installed') { j.installedPages++; j.embeddedChunks += Number(record.embedded_chunks ?? 0); }
}

export function loadJournal(dir: string, planSha: string): JournalState {
  const path = join(dir, 'journal.jsonl');
  const state: JournalState = { path, records: [], lastSha: planSha, tornTail: false, validBytes: 0, settledUsd: 0, unsettledUsd: 0, unsettled: [],
    windows: 0, installedPages: 0, adoptedChunks: 0, embeddedChunks: 0, paidUninstalled: 0 };
  if (!existsSync(path)) return state;
  const bytes = readFileSync(path);
  // 0x0A never occurs inside a UTF-8 multi-byte sequence: a byte boundary.
  state.validBytes = bytes.lastIndexOf(0x0a) + 1;
  // A crash mid-append. Every reservation is fsync'd BEFORE its dispatch, so
  // a torn final line was never followed by a provider call.
  state.tornTail = state.validBytes < bytes.length;
  const text = bytes.subarray(0, state.validBytes).toString('utf8');
  const reserved = new Map<number, number>();
  for (const line of text.split('\n').filter(Boolean)) {
    let record: JournalRecord;
    try { record = JSON.parse(line); } catch { return refuse('journal_corrupt', 'The rebuild journal has an unreadable record.'); }
    if (record.prev !== state.lastSha || record.seq !== state.records.length + 1 || record.plan_sha256 !== planSha) {
      refuse('journal_corrupt', 'The rebuild journal chain is broken or belongs to another plan.');
    }
    state.lastSha = sha256(line); state.records.push(record);
    // A failed window takes its number too (its receipt holds windows/<n>.json), started or not.
    if (record.kind === 'window_start' || record.kind === 'window_failed') state.windows = Math.max(state.windows, record.window);
    if (record.kind === 'reserve') reserved.set(record.seq, Number(record.estimate_usd));
    if (record.kind === 'settle') {
      if (!reserved.has(Number(record.reserve_seq))) refuse('journal_corrupt', 'A settlement names no open reservation.');
      reserved.delete(Number(record.reserve_seq)); state.settledUsd += Number(record.actual_usd);
      if (record.installed !== true) state.paidUninstalled++;
    }
    countPage(state, record);
  }
  state.unsettled = [...reserved.keys()];
  state.unsettledUsd = [...reserved.values()].reduce((a, b) => a + b, 0);
  return state;
}

export const cumulativeUsd = (j: JournalState) => j.settledUsd + j.unsettledUsd;

/** Reservations with no settlement: a dispatch whose outcome is unknown (crash
 * between reservation and settlement). Their spend is counted; they are never
 * re-sent automatically. */
export interface OpenReservation { seq: number; page_id: number; revision: string; estimate_usd: number; window: number;
  /** From the failing path's 'open' record; null after a process crash (no record). */
  error_class: string | null }
export function openReservations(j: JournalState): OpenReservation[] {
  const open = new Set(j.unsettled);
  const cls = new Map(j.records.filter(r => r.kind === 'open').map(r => [Number(r.reserve_seq), String(r.error_class ?? r.error ?? '')]));
  return j.records.filter(r => r.kind === 'reserve' && open.has(r.seq))
    .map(r => ({ seq: r.seq, page_id: Number(r.page_id), revision: String(r.revision), estimate_usd: Number(r.estimate_usd), window: r.window,
      error_class: cls.get(r.seq) ?? null }));
}

/** Pages an operator quarantined (receipted); never dispatched again under this plan. */
export function quarantinedPages(j: JournalState): Set<number> {
  return new Set(j.records.filter(r => r.kind === 'page' && r.outcome === 'quarantined').map(r => Number(r.page_id)));
}

/**
 * Plan targets this plan's journal records as installed (outcome `installed`,
 * written only after the installed-vector proof passed and the install
 * committed): page id -> the planned revision it was installed at. A window
 * resumes past these without per-page reads; the window that would write the
 * completion receipt re-proves them against the database in bulk first.
 */
export function journalInstalledTargets(j: JournalState): Map<number, string> {
  const out = new Map<number, string>();
  for (const r of j.records) if (r.kind === 'page' && r.outcome === 'installed') out.set(Number(r.page_id), String(r.revision));
  return out;
}

/** Truncate ONLY the torn suffix in place; the durable prefix is never rewritten.
 * Idempotent: a crash during the truncate leaves either the torn or the repaired
 * file, and both load to the same records. */
export function repairTornTail(j: JournalState): void {
  const fd = openSync(j.path, 'r+');
  try {
    if (fstatSync(fd).size > j.validBytes) { ftruncateSync(fd, j.validBytes); fsyncSync(fd); }
  } finally { closeSync(fd); }
  j.tornTail = false;
}

/** Append + fsync before returning. A torn tail is truncated away first. */
export function appendJournal(j: JournalState, record: Omit<JournalRecord, 'seq' | 'prev' | 'at' | 'plan_sha256'> & { plan_sha256: string }): JournalRecord {
  if (j.tornTail) repairTornTail(j);
  const full = { seq: j.records.length + 1, prev: j.lastSha, at: new Date().toISOString(), ...record } as JournalRecord;
  const line = JSON.stringify(full);
  const out = Buffer.from(line + '\n', 'utf8');
  const fd = openSync(j.path, 'a', 0o600);
  try { writeAll(fd, out); fsyncSync(fd); } finally { closeSync(fd); }
  j.records.push(full); j.lastSha = sha256(line); j.validBytes += out.length;
  if (full.kind === 'window_start' || full.kind === 'window_failed') j.windows = Math.max(j.windows, full.window);
  if (full.kind === 'reserve') { j.unsettled.push(full.seq); j.unsettledUsd += Number(full.estimate_usd); }
  if (full.kind === 'settle') {
    const open = j.records.find(r => r.seq === full.reserve_seq);
    j.unsettled = j.unsettled.filter(s => s !== full.reserve_seq); j.unsettledUsd -= Number(open?.estimate_usd ?? 0);
    j.settledUsd += Number(full.actual_usd); if (full.installed !== true) j.paidUninstalled++;
  }
  countPage(j, full);
  return full;
}

export function journalDigest(j: JournalState): { path: string; records: number; sha256: string | null } {
  return { path: j.path, records: j.records.length, sha256: existsSync(j.path) ? sha256(readFileSync(j.path)) : null };
}

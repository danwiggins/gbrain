/**
 * Fenced same-schema159 native restore verification and reconciliation.
 *
 * Recovery reuses the engine's NATIVE dump/restore lifecycle only: PGLite
 * dumpDataDir/extractPgliteDump, or pg_dump/pg_restore run by the protected
 * operator harness. Historical rows are never re-inserted through live
 * mutation triggers, and this module contains no general row importer: the
 * only rows it writes are the CURRENT revocation/config overlay, applied to an
 * already verified fenced target before any activation decision.
 *
 * Nothing here activates serving, resubmits an API request, allocates a new
 * request identity, rolls back to schema145 or claims RPO=0. Every result is
 * serving-fenced and records production_gates_passed: [].
 */
import { chmodSync, closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, writeSync } from 'node:fs';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import type { BrainEngine } from '../engine.ts';
import { confinedPath } from '../agent-install/state.ts';
import { extractPgliteDump, hashFile, readBackupArchive, type ArchiveManifest } from '../backup/archive.ts';
import { digest } from './digest.ts';
import { parseNativeRecoveryCatalog, recoveryCatalogFingerprint, type NativeRecoveryCatalog } from './recovery-catalog.ts';
import { createNativeRecoveryCapture } from './recovery-export.ts';
import { NativeRecoveryUnqualified, recoveryPosition, type RecoveryIdentity } from './recovery-inventory.ts';
import { checkedRecoveryStaging, type RecoveryRowFile, type RecoverySequenceImage } from './recovery-rows.ts';

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const TERMINAL = new Set(['committed', 'conflict', 'failed', 'cancelled']);
function refuse(message: string, details?: Record<string, unknown>): never {
  const error = new NativeRecoveryUnqualified(message);
  if (details) Object.assign(error, { details });
  throw error;
}

export interface NativeRecoveryEvidence {
  root: string;
  manifest: ArchiveManifest;
  capture: Record<string, unknown>;
  catalog: NativeRecoveryCatalog;
  sequences: RecoverySequenceImage[];
  tables: RecoveryRowFile[];
  journal: { first: string; last: string; count: string };
}

/** Extract and validate a 4a18-format capture into an empty private directory. */
export function readNativeRecoveryEvidence(archive: string, directory: string): NativeRecoveryEvidence {
  const root = checkedRecoveryStaging(directory);
  const manifest = readBackupArchive(resolve(archive), root);  // checksum/size/path bounded
  if (manifest.kind !== 'gbrain-native-capture' || manifest.serving_fenced !== true
    || manifest.qualification !== 'unqualified-capture') refuse('Not a fenced native recovery capture.');
  const read = (name: string) => readFileSync(confinedPath(root, name), 'utf8');
  const capture = JSON.parse(read('capture.json')) as Record<string, unknown>;
  const catalog = parseNativeRecoveryCatalog(read('catalog.json').trimEnd());
  const sequences = JSON.parse(read('sequences.json')) as RecoverySequenceImage[];
  const tables = capture.tables as RecoveryRowFile[];
  const journal = capture.journalSnapshotOnly as NativeRecoveryEvidence['journal'];
  if (capture.format !== 'gbrain-native-capture-v1' || capture.servingFenced !== true || !Array.isArray(tables)
    || !Array.isArray(sequences) || !journal || typeof journal !== 'object') refuse('Malformed native capture metadata.');
  if (catalog.brainId !== manifest.brain_id || catalog.schema !== manifest.schema
    || recoveryCatalogFingerprint(catalog) !== manifest.schema_sha256) refuse('Capture catalog differs from its archive binding.');
  const entries = new Map(manifest.entries.map(entry => [entry.path, entry]));
  const keys = new Set<string>();
  for (const table of tables) {
    const entry = entries.get(table.path);
    const key = JSON.stringify([table.schema, table.table]);
    if (!entry || entry.sha256 !== table.sha256 || entry.size !== table.size || keys.has(key)
      || table.encoding !== 'native-text-array-v1') refuse('Capture row inventory differs from its archive entries.');
    keys.add(key); recoveryPosition(table.rows);
  }
  for (const row of sequences) {
    if (!row || typeof row.schema !== 'string' || typeof row.name !== 'string' || typeof row.lastValue !== 'string'
      || typeof row.isCalled !== 'boolean') refuse('Malformed captured sequence state.');
  }
  for (const value of [journal.first, journal.last, journal.count]) recoveryPosition(value);
  return { root, manifest, capture, catalog, sequences, tables, journal };
}

/** Exact native row text lines of one captured table (sorted, C collation). */
export function evidenceRowImages(evidence: NativeRecoveryEvidence, schema: string, table: string): string[] {
  const file = evidence.tables.find(row => row.schema === schema && row.table === table);
  if (!file) refuse('Captured table is missing: ' + schema + '.' + table);
  const raw = readFileSync(confinedPath(evidence.root, file.path));
  const hash = hashFile(confinedPath(evidence.root, file.path));
  if (hash.sha256 !== file.sha256 || hash.size !== file.size) refuse('Captured row image changed after extraction.');
  return raw.length ? raw.toString('utf8').slice(0, -1).split('\n') : [];
}
function evidenceRecords(evidence: NativeRecoveryEvidence, schema: string, table: string): Array<Record<string, string | null>> {
  const relation = evidence.catalog.relations.find(row => row.schema === schema && row.name === table);
  if (!relation) refuse('Captured relation is missing: ' + schema + '.' + table);
  const names = relation.columns.map(column => column.name);
  return evidenceRowImages(evidence, schema, table).map(image => {
    const values = JSON.parse(image) as Array<string | null>;
    return Object.fromEntries(names.map((name, index) => [name, values[index]]));
  });
}

export interface NativeRecoveryComparison {
  equal: boolean;
  mismatches: string[];
  changedTables: string[];
  tables: number;
  rows: string;
  sequences: number;
  rolesEqual: boolean;
  membershipsEqual: boolean;
}
/** Pure exact comparison of two captures. Roles/memberships are outside the
 * structural fingerprint, so they are compared (and refused) separately. */
export function compareNativeRecoveryEvidence(source: NativeRecoveryEvidence, target: NativeRecoveryEvidence): NativeRecoveryComparison {
  const mismatches: string[] = [], changedTables = new Set<string>();
  if (source.catalog.brainId !== target.catalog.brainId) mismatches.push('brain_id');
  if (source.catalog.schema !== target.catalog.schema) mismatches.push('schema_version');
  if (recoveryCatalogFingerprint(source.catalog) !== recoveryCatalogFingerprint(target.catalog)) mismatches.push('catalog_fingerprint');
  const rolesEqual = digest(source.catalog.roles) === digest(target.catalog.roles);
  const membershipsEqual = digest(source.catalog.memberships) === digest(target.catalog.memberships);
  if (!rolesEqual) mismatches.push('roles');
  if (!membershipsEqual) mismatches.push('memberships');
  const tableMap = (e: NativeRecoveryEvidence) => new Map(e.tables.map(t => [`${t.schema}.${t.table}`, t]));
  const left = tableMap(source), right = tableMap(target);
  let rows = 0n;
  for (const [key, table] of left) {
    rows += BigInt(table.rows);
    const other = right.get(key);
    if (!other) { mismatches.push('table_missing:' + key); changedTables.add(key); continue; }
    if (other.kind !== table.kind || other.rows !== table.rows || other.size !== table.size || other.sha256 !== table.sha256) {
      const [schema, name] = [table.schema, table.table];
      const a = new Set(evidenceRowImages(source, schema, name)), b = new Set(evidenceRowImages(target, schema, name));
      const missing = [...a].filter(x => !b.has(x)).length, extra = [...b].filter(x => !a.has(x)).length;
      mismatches.push(`table_changed:${key}:rows=${table.rows}->${other.rows}:missing=${missing}:extra=${extra}`);
      changedTables.add(key);
    }
  }
  for (const key of right.keys()) if (!left.has(key)) { mismatches.push('table_extra:' + key); changedTables.add(key); }
  const seq = (e: NativeRecoveryEvidence) => new Map(e.sequences.map(s => [`${s.schema}.${s.name}`, `${s.lastValue}/${s.isCalled}`]));
  const sa = seq(source), sb = seq(target);
  for (const [key, value] of sa) if (sb.get(key) !== value) mismatches.push(`sequence_changed:${key}:${value}->${sb.get(key) ?? 'missing'}`);
  for (const key of sb.keys()) if (!sa.has(key)) mismatches.push('sequence_extra:' + key);
  for (const field of ['first', 'last', 'count'] as const) {
    if (source.journal[field] !== target.journal[field]) mismatches.push(`journal_${field}:${source.journal[field]}->${target.journal[field]}`);
  }
  mismatches.sort();
  return { equal: mismatches.length === 0, mismatches, changedTables: [...changedTables].sort(), tables: left.size,
    rows: rows.toString(), sequences: sa.size, rolesEqual, membershipsEqual };
}

/** Owner-selected sequence policy. There is deliberately no default: the
 * operator must choose. `strict` requires sequence equality (logical dump
 * path). `ahead-only` accepts a restored sequence whose NEXT value is at or
 * beyond the captured one (physical/PITR restores replay WAL-logged values,
 * up to SEQ_LOG_VALS ahead) and records every delta. A sequence behind the
 * capture, or missing/extra, is refused under both policies. */
export type SequencePolicy = 'strict' | 'ahead-only';
export const SEQUENCE_POLICIES: readonly SequencePolicy[] = Object.freeze(['strict', 'ahead-only']);
export interface SequenceDelta { sequence: string; captured: string; restored: string; delta: string }
export function applySequencePolicy(source: NativeRecoveryEvidence, target: NativeRecoveryEvidence,
  comparison: NativeRecoveryComparison, policy: unknown): { comparison: NativeRecoveryComparison; sequenceDeltas: SequenceDelta[] } {
  if (policy !== 'strict' && policy !== 'ahead-only') refuse('An explicit sequence policy (strict or ahead-only) is required.');
  if (policy === 'strict') return { comparison, sequenceDeltas: [] };
  const next = (s: RecoverySequenceImage) => recoveryPosition(s.lastValue) + (s.isCalled ? 1n : 0n);
  const restored = new Map(target.sequences.map(s => [`${s.schema}.${s.name}`, s]));
  const accepted = new Set<string>(), sequenceDeltas: SequenceDelta[] = [];
  for (const captured of source.sequences) {
    const key = `${captured.schema}.${captured.name}`, other = restored.get(key);
    if (!other) continue;
    const a = `${captured.lastValue}/${captured.isCalled}`, b = `${other.lastValue}/${other.isCalled}`;
    if (a === b || next(other) < next(captured)) continue;
    accepted.add(`sequence_changed:${key}:${a}->${b}`);
    sequenceDeltas.push({ sequence: key, captured: a, restored: b, delta: (next(other) - next(captured)).toString() });
  }
  const mismatches = comparison.mismatches.filter(m => !accepted.has(m));
  sequenceDeltas.sort((x, y) => x.sequence < y.sequence ? -1 : x.sequence > y.sequence ? 1 : 0);
  return { comparison: { ...comparison, equal: mismatches.length === 0, mismatches }, sequenceDeltas };
}

/** Capture the restored target with the same native capture and prove exact
 * row/catalog/sequence/role/journal equality with the source capture. */
export async function verifyRestoredNativeTarget(target: BrainEngine, source: NativeRecoveryEvidence, options: {
  captureDirectory: string; evidenceDirectory: string; expected: Readonly<RecoveryIdentity>;
}): Promise<{ comparison: NativeRecoveryComparison; evidence: NativeRecoveryEvidence; archive: string }> {
  if (options.expected.brainId !== source.catalog.brainId) refuse('Expected restore brain differs from the source capture.');
  const captured = await createNativeRecoveryCapture(target, { directory: options.captureDirectory, expected: options.expected });
  const evidence = readNativeRecoveryEvidence(captured.archive, options.evidenceDirectory);
  const comparison = compareNativeRecoveryEvidence(source, evidence);
  if (!comparison.equal) refuse('Restored target differs from the native capture.', { mismatches: comparison.mismatches });
  return { comparison, evidence, archive: captured.archive };
}

// ---------------------------------------------------------------------------
// Surviving acknowledgement / cursor evidence reconciliation (pure, read-only)

export interface AcknowledgedRequest {
  id: string;
  principalKind: string;
  principalId: string;
  requestId: string;
  sequence: string;
  state: 'committed' | 'conflict' | 'failed' | 'cancelled';
  /** digest() of the acknowledged outcome object the caller retained. */
  outcomeSha256: string;
}
/** An exact native row image retained outside the database, e.g. a newer cursor. */
export interface AcknowledgedRowImage { schema: string; table: string; image: string }
export interface SurvivingRecoveryEvidence { acknowledged: AcknowledgedRequest[]; rowImages: AcknowledgedRowImage[] }
export type PendingDecision = 'retained_queued_native_fifo' | 'native_expired_claim_release' | 'native_publication_recovery';
export interface JournalReconciliation {
  status: 'reconciled' | 'refused';
  refusals: Array<{ code: string; id?: string; table?: string }>;
  acknowledgedPresent: number;
  pending: Array<{ id: string; requestId: string; sequence: string; state: string; decision: PendingDecision }>;
  terminalUnacknowledged: number;
  rowImagesPresent: number;
  servingFenced: true;
}

/** Decide every restored journal row against surviving acknowledgements.
 * Acknowledged history is never re-created: a missing or non-terminal
 * acknowledged request, or a newer retained row image the restore lacks
 * (older159 / newer-cursor), REFUSES activation. Pending requests keep their
 * original identity and are assigned an existing native-path outcome. */
export function reconcileRecoveredJournal(target: NativeRecoveryEvidence, surviving: SurvivingRecoveryEvidence): JournalReconciliation {
  if (!surviving || !Array.isArray(surviving.acknowledged) || !Array.isArray(surviving.rowImages)) refuse('Malformed surviving evidence.');
  const rows = evidenceRecords(target, 'public', 'persistence_requests');
  const byId = new Map(rows.map(row => [row.id!, row]));
  const refusals: JournalReconciliation['refusals'] = [];
  const acked = new Set<string>();
  let present = 0;
  for (const ack of surviving.acknowledged) {
    if (!ack || !UUID.test(ack.id) || !UUID.test(ack.requestId) || !TERMINAL.has(ack.state)
      || !/^[a-f0-9]{64}$/.test(ack.outcomeSha256) || typeof ack.principalId !== 'string') refuse('Malformed acknowledged request evidence.');
    recoveryPosition(ack.sequence);
    if (acked.has(ack.id)) { refusals.push({ code: 'duplicate_acknowledgement', id: ack.id }); continue; }
    acked.add(ack.id);
    const row = byId.get(ack.id);
    if (!row) { refusals.push({ code: 'acknowledged_request_missing', id: ack.id }); continue; }
    if (row.request_id !== ack.requestId || row.principal_kind !== ack.principalKind || row.principal_id !== ack.principalId
      || row.sequence !== ack.sequence) { refusals.push({ code: 'acknowledged_identity_changed', id: ack.id }); continue; }
    if (!TERMINAL.has(row.state!)) { refusals.push({ code: 'acknowledged_but_restored_nonterminal', id: ack.id }); continue; }
    if (row.state !== ack.state || row.outcome === null || digest(JSON.parse(row.outcome!)) !== ack.outcomeSha256) {
      refusals.push({ code: 'acknowledged_outcome_changed', id: ack.id }); continue;
    }
    present++;
  }
  let images = 0;
  const cache = new Map<string, Set<string>>();
  for (const image of surviving.rowImages) {
    if (!image || typeof image.schema !== 'string' || typeof image.table !== 'string' || typeof image.image !== 'string') refuse('Malformed retained row image.');
    const key = `${image.schema}.${image.table}`;
    if (!cache.has(key)) cache.set(key, new Set(evidenceRowImages(target, image.schema, image.table)));
    if (cache.get(key)!.has(image.image)) images++;
    else refusals.push({ code: 'acknowledged_row_image_missing', table: key });
  }
  const pending: JournalReconciliation['pending'] = [];
  let terminalUnacknowledged = 0;
  for (const row of [...rows].sort((a, b) => (BigInt(a.sequence!) < BigInt(b.sequence!) ? -1 : 1))) {
    if (TERMINAL.has(row.state!)) { if (!acked.has(row.id!)) terminalUnacknowledged++; continue; }
    // Existing native paths only (consumer.ts / coordinator.ts): no resubmission.
    const decision: PendingDecision = row.state === 'recovering' || row.recovery !== null ? 'native_publication_recovery'
      : row.state === 'running' ? 'native_expired_claim_release' : 'retained_queued_native_fifo';
    pending.push({ id: row.id!, requestId: row.request_id!, sequence: row.sequence!, state: row.state!, decision });
  }
  refusals.sort((a, b) => JSON.stringify(a) < JSON.stringify(b) ? -1 : 1);
  return { status: refusals.length ? 'refused' : 'reconciled', refusals, acknowledgedPresent: present, pending,
    terminalUnacknowledged, rowImagesPresent: images, servingFenced: true };
}

// ---------------------------------------------------------------------------
// Current revocation / config overlay (the only target write in this module)

export interface CurrentAuthOverlay {
  format: 'gbrain-current-auth-overlay-v1';
  epoch: string;
  capturedAt: string;
  accessTokens: Array<{ id: string; revokedAt: string }>;
  oauthClients: Array<{ clientId: string; revokedAt: string }>;
  localWriters: Array<{ id: string; revokedAt: string }>;
  config: Array<{ key: string; value: string }>;
}
/** Tables the overlay may change; anything else changing is a refusal. */
export const OVERLAY_TABLES = Object.freeze(['public.access_tokens', 'public.config', 'public.oauth_clients',
  'public.oauth_codes', 'public.oauth_tokens', 'public.persistence_local_writers']);
const IMMUTABLE_CONFIG = new Set(['version', 'embedding_model', 'embedding_dimensions']);
function instant(value: unknown): string {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$/.test(value) || Number.isNaN(Date.parse(value))) {
    refuse('Overlay timestamps must be explicit UTC instants.');
  }
  return value;
}
export function parseCurrentAuthOverlay(value: unknown): CurrentAuthOverlay {
  const o = value as CurrentAuthOverlay;
  if (!o || typeof o !== 'object' || Object.keys(o).sort().join(',') !== 'accessTokens,capturedAt,config,epoch,format,localWriters,oauthClients'
    || o.format !== 'gbrain-current-auth-overlay-v1' || !Array.isArray(o.accessTokens) || !Array.isArray(o.oauthClients)
    || !Array.isArray(o.localWriters) || !Array.isArray(o.config)) refuse('Malformed current-auth overlay.');
  if (recoveryPosition(o.epoch) < 1n) refuse('Overlay epoch must be positive.');
  instant(o.capturedAt);
  const seen = new Set<string>();
  const once = (key: string) => { if (seen.has(key)) refuse('Duplicate overlay entry.'); seen.add(key); };
  for (const [kind, list] of [['token', o.accessTokens], ['writer', o.localWriters]] as const) {
    for (const t of list) { if (!UUID.test(t?.id)) refuse('Overlay ids must be UUIDs.'); instant(t.revokedAt); once(kind + ':' + t.id); }
  }
  for (const c of o.oauthClients) { if (typeof c?.clientId !== 'string' || !c.clientId) refuse('Malformed overlay client.'); instant(c.revokedAt); once('client:' + c.clientId); }
  for (const c of o.config) {
    if (typeof c?.key !== 'string' || !c.key || typeof c.value !== 'string' || IMMUTABLE_CONFIG.has(c.key)) refuse('Overlay config may not change schema or embedding identity.');
    once('config:' + c.key);
  }
  return o;
}

/** Union semantics: a restored revocation is never cleared, an earlier restored
 * revocation time is kept, and a credential absent from the restore is recorded
 * (it cannot authenticate). Client revocation mirrors oauth-grants.ts
 * revokeClient: mark deleted and remove its codes and tokens (sessions). */
export async function applyCurrentAuthOverlay(target: BrainEngine, input: unknown,
  options: { guard?: (tx: BrainEngine) => Promise<void> } = {}) {
  // Schema-qualified: a session search_path can never redirect a revocation.
  const overlay = parseCurrentAuthOverlay(input);
  return target.transaction(async tx => {
    // The caller's identity proof runs in the SAME session and transaction as the writes.
    if (options.guard) await options.guard(tx);
    const result = { accessTokensRevoked: [] as string[], accessTokensAbsent: [] as string[],
      oauthClientsRevoked: [] as string[], oauthClientsAbsent: [] as string[], oauthTokensDeleted: 0,
      localWritersRevoked: [] as string[], localWritersAbsent: [] as string[], configApplied: [] as string[],
      epoch: overlay.epoch, servingFenced: true as const, production_gates_passed: [] as string[] };
    for (const t of overlay.accessTokens) {
      const rows = await tx.executeRaw(`UPDATE public.access_tokens SET revoked_at=COALESCE(revoked_at,$2::timestamptz)
        WHERE id=$1::uuid RETURNING id`, [t.id, t.revokedAt]);
      (rows.length ? result.accessTokensRevoked : result.accessTokensAbsent).push(t.id);
    }
    for (const c of overlay.oauthClients) {
      const rows = await tx.executeRaw(`UPDATE public.oauth_clients SET deleted_at=COALESCE(deleted_at,$2::timestamptz)
        WHERE client_id=$1 RETURNING client_id`, [c.clientId, c.revokedAt]);
      if (!rows.length) { result.oauthClientsAbsent.push(c.clientId); continue; }
      result.oauthClientsRevoked.push(c.clientId);
      await tx.executeRaw('DELETE FROM public.oauth_codes WHERE client_id=$1', [c.clientId]);
      result.oauthTokensDeleted += (await tx.executeRaw('DELETE FROM public.oauth_tokens WHERE client_id=$1 RETURNING 1', [c.clientId])).length;
    }
    for (const w of overlay.localWriters) {
      const rows = await tx.executeRaw(`UPDATE public.persistence_local_writers SET revoked_at=COALESCE(revoked_at,$2::timestamptz)
        WHERE id=$1::uuid RETURNING id`, [w.id, w.revokedAt]);
      (rows.length ? result.localWritersRevoked : result.localWritersAbsent).push(w.id);
    }
    for (const c of overlay.config) {
      await tx.executeRaw(`INSERT INTO public.config(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, [c.key, c.value]);
      result.configApplied.push(c.key);
    }
    return result;
  });
}

/** Pure: an overlay may change only OVERLAY_TABLES; structure and every other
 * row, sequence and role must stay byte-identical to the verified restore. */
export function assertOverlayOnlyDelta(comparison: NativeRecoveryComparison): void {
  const other = comparison.mismatches.filter(m => !m.startsWith('table_changed:')
    || !OVERLAY_TABLES.includes(m.split(':')[1]));
  if (other.length) refuse('Current-auth overlay changed restored state outside its tables.', { mismatches: other });
}

// ---------------------------------------------------------------------------
// PGLite native dump / fresh fenced restore (existing primitives only)

export async function createNativePgliteDump(engine: BrainEngine, file: string): Promise<{ file: string; size: number; sha256: string }> {
  if (engine.kind !== 'pglite') refuse('PGLite native dump requires a PGLite engine.');
  if (!isAbsolute(file) || existsSync(file) || !existsSync(dirname(file))) refuse('Dump output must be a new absolute path in an existing private directory.');
  // Sequences are not MVCC and WAL-log up to 32 values ahead. A physical image
  // taken without a checkpoint restores through crash recovery and replays
  // those records, so sequences come back AHEAD of the captured state. A
  // checkpoint at the quiescent dump point makes the image exact.
  await engine.executeRaw('CHECKPOINT');
  const db = (engine as unknown as { db: { dumpDataDir(c: 'none'): Promise<Blob> } }).db;
  const bytes = new Uint8Array(await (await db.dumpDataDir('none')).arrayBuffer());
  const fd = openSync(file, 'wx', 0o600);
  try {
    for (let offset = 0; offset < bytes.length;) offset += writeSync(fd, bytes, offset, bytes.length - offset);
    fsyncSync(fd);
  } finally { closeSync(fd); }
  return { file, ...hashFile(file) };
}
/** Restore into a NEW absent directory. No initSchema, migration, job
 * quarantine, worker or provider runs (unlike restorePgliteBackup, which
 * cancels non-terminal jobs and so rewrites history). */
export function restoreNativePgliteDump(file: string, expected: { size: number; sha256: string }, target: string): string {
  const actual = hashFile(file);
  if (actual.size !== expected.size || actual.sha256 !== expected.sha256) refuse('Native dump differs from its retained identity.');
  if (!isAbsolute(target) || existsSync(target) || !existsSync(dirname(target))) refuse('Restore only into a new, absent target directory.');
  mkdirSync(target, { mode: 0o700 }); chmodSync(target, 0o700);
  extractPgliteDump(file, target);
  if (readFileSync(join(target, 'PG_VERSION'), 'utf8').trim() !== '17') refuse('Unsupported PGLite cluster version.');
  return target;
}

// ---------------------------------------------------------------------------

export const G5_UNPROVEN_BOUNDARIES = Object.freeze(['production-producer-quiescence', 'executing-compiled-artifact-binding',
  'real-backup-identity', 'pitr-restore', 'external-objects-and-provider-storage', 'transaction-pooler-route',
  'production-role-separation', 'serving-activation']);
/** Final fenced decision for an operator. Never activates; never a production gate. */
export function nativeRecoveryDecision(input: { restore: NativeRecoveryComparison; reconciliation: JournalReconciliation;
  overlay: { epoch: string } | null; overlayDelta: NativeRecoveryComparison | null }) {
  const reasons: string[] = [];
  if (!input.restore.equal) reasons.push('restore_not_exact');
  if (input.reconciliation.status !== 'reconciled') reasons.push('journal_unreconciled');
  if (!input.overlay || !input.overlayDelta) reasons.push('current_auth_overlay_not_applied');
  else { try { assertOverlayOnlyDelta(input.overlayDelta); } catch { reasons.push('overlay_delta_outside_auth_tables'); } }
  return { status: reasons.length ? 'refused' as const : 'verified_fenced' as const, reasons,
    pending: input.reconciliation.pending, servingFenced: true as const, servingActivated: false as const,
    unprovenBoundaries: G5_UNPROVEN_BOUNDARIES, production_gates_passed: [] as string[] };
}

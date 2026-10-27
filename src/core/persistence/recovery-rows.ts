/** Complete native row images. No row writes, API replay or serving activation. */
import { createHash } from 'node:crypto';
import { closeSync, fsyncSync, lstatSync, openSync, readdirSync, writeSync } from 'node:fs';
import type { BrainEngine } from '../engine.ts';
import { assertNoSymlinks, checkedRoot, confinedPath } from '../agent-install/state.ts';
import { NativeRecoveryUnqualified, recoveryPosition } from './recovery-inventory.ts';
import { parseNativeRecoveryCatalog, type NativeRecoveryCatalog, type RecoveryRelation } from './recovery-catalog.ts';

const MAX_ROW_BYTES = 16 * 1024 * 1024;
const MAX_CAPTURE_BYTES = 8 * 1024 * 1024 * 1024;
const FETCH_ROWS = 16;
type NativeSql = Pick<BrainEngine, 'executeRaw'>;
export interface RecoveryRowFile {
  encoding: 'native-text-array-v1';
  schema: string;
  table: string;
  kind: RecoveryRelation['kind'];
  path: string;
  rows: string;
  size: number;
  sha256: string;
}
export interface RecoverySequenceImage { schema: string; name: string; lastValue: string; isCalled: boolean }
function refuse(message: string): never { throw new NativeRecoveryUnqualified(message); }

/** Only catalog-derived identifiers enter SQL, with SQL identifier quoting. */
export function recoverySqlIdentifier(value: unknown): string {
  if (typeof value !== 'string' || !value || Buffer.byteLength(value) > 63 || value.includes('\0')) {
    return refuse('Malformed native recovery relation identity.');
  }
  return '"' + value.replaceAll('"', '""') + '"';
}
function qualified(relation: { schema: string; name: string }): string {
  return `${recoverySqlIdentifier(relation.schema)}.${recoverySqlIdentifier(relation.name)}`;
}

/** A private caller-owned staging directory follows existing backup handling.
 * Windows source work is supported; sensitive export execution requires POSIX
 * ownership/mode qualification. The caller retains failed partial captures. */
export function checkedRecoveryStaging(directory: string): string {
  const root = checkedRoot(directory);
  const stat = lstatSync(root);
  if (typeof process.getuid !== 'function' || !stat.isDirectory() || stat.uid !== process.getuid()
    || (stat.mode & 0o077) !== 0 || readdirSync(root).length !== 0) {
    return refuse('Recovery staging must be an empty private caller-owned directory.');
  }
  return root;
}

/** Every column is native TYPE::text inside an ordered JSON string/null array.
 * Converting a whole row to JSONB would destroy original json-column whitespace
 * and duplicate keys. JSON.parse would also risk numeric rounding. Column text
 * remains opaque; C collation produces a stable full multiset of complete rows;
 * duplicate identical rows are retained, rather than silently deduplicated. */
export function recoveryRowBytes(value: unknown, declaredBytes: unknown, columns: number): Buffer {
  const size = recoveryPosition(declaredBytes);
  if (!Number.isSafeInteger(columns) || columns < 0 || columns > 1600
    || typeof value !== 'string' || size > BigInt(MAX_ROW_BYTES) || value[0] !== '['
    || value.at(-1) !== ']' || /[\r\n\0]/.test(value)) return refuse('Malformed or oversized native recovery row image.');
  const bytes = Buffer.from(value, 'utf8');
  if (BigInt(bytes.length) !== size || bytes.toString('utf8') !== value) return refuse('Native row encoding changed.');
  // Validate only the string/null envelope. Preserve the original bytes; values
  // never become JavaScript numbers, Dates or reserialized JSON column payloads.
  let envelope: unknown; try { envelope = JSON.parse(value); } catch { refuse('Malformed native row envelope.'); }
  if (!Array.isArray(envelope) || envelope.length !== columns || envelope.some(column => column !== null
    && (typeof column !== 'string' || Buffer.from(column, 'utf8').toString('utf8') !== column))) {
    refuse('Native row column identity or text encoding changed.');
  }
  return bytes;
}
export function recoveryRowExpression(relation: Pick<RecoveryRelation, 'columns'>): string {
  if (!Array.isArray(relation.columns)) return refuse('Malformed recovery column inventory.');
  return relation.columns.length
    ? `to_jsonb(ARRAY[${relation.columns.map(column => `r.${recoverySqlIdentifier(column.name)}::text`).join(',')}]::text[])::text`
    : "'[]'::text";
}
function writeAll(fd: number, bytes: Buffer): void {
  let offset = 0;
  while (offset < bytes.length) {
    const count = writeSync(fd, bytes, offset, bytes.length - offset);
    if (!count) refuse('Recovery staging write did not advance.');
    offset += count;
  }
}

async function countRows(tx: NativeSql, table: string): Promise<bigint> {
  const rows = await tx.executeRaw<{ count: unknown }>(`SELECT count(*)::text AS count FROM ONLY ${table}`);
  if (!Array.isArray(rows) || rows.length !== 1) return refuse('Unqualified native row count.');
  return recoveryPosition(rows[0].count);
}

async function captureTable(tx: NativeSql, relation: RecoveryRelation, path: string, root: string,
  budget: { bytes: number }): Promise<RecoveryRowFile> {
  const table = qualified(relation), expectedRows = await countRows(tx, table);
  const file = confinedPath(root, path);
  assertNoSymlinks(file);
  const fd = openSync(file, 'wx', 0o600), hash = createHash('sha256');
  let count = 0n, size = 0, previous: Buffer | undefined;
  try {
    // ONLY prevents partition/inheritance children being exported twice. Their
    // own catalog entries are captured independently in the same SQL snapshot.
    await tx.executeRaw(`DECLARE gbrain_recovery_rows NO SCROLL CURSOR FOR
      SELECT CASE WHEN octet_length(image)<=${MAX_ROW_BYTES} THEN image ELSE NULL END AS row_image,
        octet_length(image)::text AS row_bytes
      FROM (SELECT ${recoveryRowExpression(relation)} AS image FROM ONLY ${table} AS r) native_rows
      ORDER BY image COLLATE "C"`);
    for (;;) {
      const batch = await tx.executeRaw<{ row_image: unknown; row_bytes: unknown }>(`FETCH FORWARD ${FETCH_ROWS} FROM gbrain_recovery_rows`);
      if (!Array.isArray(batch) || batch.length > FETCH_ROWS) refuse('Unqualified native recovery cursor batch.');
      if (batch.length === 0) break;
      for (const row of batch) {
        const bytes = recoveryRowBytes(row.row_image, row.row_bytes, relation.columns.length);
        if (previous && Buffer.compare(previous, bytes) > 0) refuse('Native recovery row ordering changed.');
        const next = bytes.length + 1;
        if (budget.bytes + next > MAX_CAPTURE_BYTES) refuse('Native recovery capture exceeds its bounded archive size.');
        writeAll(fd, bytes); writeAll(fd, Buffer.from('\n'));
        hash.update(bytes); hash.update('\n');
        size += next; budget.bytes += next; count++; previous = bytes;
      }
    }
    if (count !== expectedRows || await countRows(tx, table) !== expectedRows) {
      refuse('Native recovery row inventory is incomplete.');
    }
    await tx.executeRaw('CLOSE gbrain_recovery_rows');
    fsyncSync(fd);
    return { encoding: 'native-text-array-v1', schema: relation.schema, table: relation.name, kind: relation.kind,
      path, rows: count.toString(), size, sha256: hash.digest('hex') };
  } finally {
    closeSync(fd);
    // On failure, the owning transaction must roll back. Do not mask the
    // original error by trying CLOSE on a possibly aborted transaction.
  }
}

/** Full snapshot, not sequence-watermark export. Old journal IDs and duplicate
 * rows are included even when only their outcome/state/timestamps changed.
 * Caller must hold the same RR/read-only transaction as catalog capture.
 * This low-level capture is NOT a qualified recovery package or quiescence proof.
 * Foreign storage requires its own consistency adapter and currently refuses. */
export async function captureNativeRowImages(tx: NativeSql, input: NativeRecoveryCatalog,
  directory: string): Promise<{ tables: RecoveryRowFile[]; sequences: RecoverySequenceImage[]; servingFenced: true }> {
  const catalog = parseNativeRecoveryCatalog(JSON.stringify(input));
  const root = checkedRecoveryStaging(directory);
  if (catalog.relations.some(row => row.kind === 'f')) refuse('Foreign recovery storage has no qualified snapshot adapter.');
  const state = await tx.executeRaw<{ isolation: unknown; read_only: unknown; snapshot: unknown;
    brain_id: unknown; schema: unknown; encoding: unknown }>(`SELECT
      current_setting('transaction_isolation') AS isolation,current_setting('transaction_read_only') AS read_only,
      txid_current_snapshot()::text AS snapshot,current_setting('server_encoding') AS encoding,
      (SELECT brain_id::text FROM public.persistence_brain WHERE singleton=1) AS brain_id,
      (SELECT value FROM public.config WHERE key='version') AS schema`);
  if (!Array.isArray(state) || state.length !== 1 || state[0].isolation !== 'repeatable read'
    || state[0].read_only !== 'on' || state[0].snapshot !== catalog.snapshot || state[0].brain_id !== catalog.brainId
    || state[0].schema !== catalog.schema || state[0].encoding !== 'UTF8') {
    refuse('Native row capture is not bound to the original read-only catalog snapshot.');
  }
  await tx.executeRaw("SET LOCAL TIME ZONE 'UTC'");
  await tx.executeRaw("SET LOCAL DateStyle = 'ISO, YMD'");
  await tx.executeRaw("SET LOCAL IntervalStyle = 'postgres'");
  await tx.executeRaw("SET LOCAL bytea_output = 'hex'");
  await tx.executeRaw('SET LOCAL extra_float_digits = 3');
  // Off refuses an RLS-filtered SELECT; it does not grant BYPASSRLS. A partial
  // role-visible table cannot masquerade as a complete recovery image.
  await tx.executeRaw('SET LOCAL row_security = off');
  const tables: RecoveryRowFile[] = [], sequences: RecoverySequenceImage[] = [], budget = { bytes: 0 };
  const relations = [...catalog.relations].sort((a, b) => Buffer.compare(Buffer.from(JSON.stringify([a.schema, a.name])),
    Buffer.from(JSON.stringify([b.schema, b.name]))));
  for (const relation of relations) {
    if (['r','p','m'].includes(relation.kind)) {
      tables.push(await captureTable(tx, relation, `rows-${String(tables.length).padStart(5, '0')}.jsonl`, root, budget));
    } else if (relation.kind === 'S') {
      // Sequences are not MVCC. The protected exporter must additionally prove
      // producer quiescence; two matching reads alone cannot establish it.
      const rows = await tx.executeRaw<{ last_value: unknown; is_called: unknown }>(
        `SELECT last_value::text AS last_value,is_called FROM ${qualified(relation)}`);
      if (!Array.isArray(rows) || rows.length !== 1 || typeof rows[0].is_called !== 'boolean'
        || typeof rows[0].last_value !== 'string' || rows[0].last_value.length > 20 || !/^-?(0|[1-9][0-9]*)$/.test(rows[0].last_value)
        || BigInt(rows[0].last_value) < -9_223_372_036_854_775_808n || BigInt(rows[0].last_value) > 9_223_372_036_854_775_807n) {
        refuse('Malformed native recovery sequence state.');
      }
      sequences.push({ schema: relation.schema, name: relation.name, lastValue: rows[0].last_value, isCalled: rows[0].is_called });
    }
  }
  return { tables, sequences, servingFenced: true };
}

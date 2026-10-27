/** Sensitive full native capture. No import, authority override or serving path. */
import { closeSync, fsyncSync, openSync, writeFileSync } from 'node:fs';
import type { BrainEngine } from '../engine.ts';
import { confinedPath } from '../agent-install/state.ts';
import { writeBackupArchive, type ArchiveInput, type ArchiveManifest } from '../backup/archive.ts';
import { captureNativeRecoveryCatalog, recoveryCatalogFingerprint, recoveryStorageCoverage } from './recovery-catalog.ts';
import { assertRecoveryIdentity, NativeRecoveryUnqualified, type RecoveryIdentity } from './recovery-inventory.ts';
import { captureNativeRowImages, checkedRecoveryStaging } from './recovery-rows.ts';

function writeMetadata(root: string, name: string, value: unknown): ArchiveInput {
  const file = confinedPath(root, name), fd = openSync(file, 'wx', 0o600);
  try { writeFileSync(fd, JSON.stringify(value) + '\n', 'utf8'); fsyncSync(fd); }
  finally { closeSync(fd); }
  return { path: name, file };
}

/** Protected callers must independently pin expected provenance. This initial
 * source primitive records those expectations but DOES NOT attest executing
 * artifact bytes, quiescence, external material or an authorized target.
 * Its archive is explicitly fenced; no caller may promote it by editing flags.
 * The separate native recovery package verifier/importer is still required. */
export interface NativeDumpReceipt { format: 'pg_dump-custom'; snapshot: string; size: number; sha256: string }
export async function createNativeRecoveryCapture(engine: BrainEngine, options: {
  directory: string;
  expected: Readonly<RecoveryIdentity>;
  /** PostgreSQL only: run the operator's native pg_dump --snapshot=<id> while
   * this read-only RR capture transaction holds the exported snapshot, so the
   * dump and the row images describe exactly the same committed state. */
  bindNativeDump?: (snapshot: string) => Promise<NativeDumpReceipt>;
}): Promise<{ archive: string; manifest: ArchiveManifest; servingFenced: true; nativeDump: NativeDumpReceipt | null }> {
  if (options.bindNativeDump && engine.kind !== 'postgres') {
    throw new NativeRecoveryUnqualified('Snapshot-bound native dumps require direct PostgreSQL.');
  }
  assertRecoveryIdentity(options.expected, options.expected);
  if (engine.kind !== options.expected.engine) throw new NativeRecoveryUnqualified('Recovery engine identity changed.');
  const root = checkedRecoveryStaging(options.directory);
  const capture = await engine.transactionDirect(async tx => {
    // This is first, before any snapshot-bearing read. This API must not run
    // inside an existing caller transaction; native state checks reject it if
    // its actual isolation/read-only/snapshot cannot match the capture.
    await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
    const catalog = await captureNativeRecoveryCatalog(tx);
    if (catalog.brainId !== options.expected.brainId || catalog.schema !== options.expected.schema
      || recoveryCatalogFingerprint(catalog) !== options.expected.schemaSha256) {
      throw new NativeRecoveryUnqualified('Recovery brain or independently expected schema changed.');
    }
    const storage = recoveryStorageCoverage(catalog, options.expected.engine);
    if (storage.missingEngineTables.length) throw new NativeRecoveryUnqualified('Recovery is missing source-owned engine storage.');
    const rows = await captureNativeRowImages(tx, catalog, root);
    const after = await captureNativeRecoveryCatalog(tx);
    if (after.snapshot !== catalog.snapshot || after.brainId !== catalog.brainId
      || recoveryCatalogFingerprint(after) !== recoveryCatalogFingerprint(catalog)) {
      throw new NativeRecoveryUnqualified('Native recovery catalog changed during capture.');
    }
    // This describes the actual consistent snapshot, not a no-gap or last-ACK
    // assertion. A BIGSERIAL allocated before this snapshot may commit later.
    const journal = await tx.executeRaw<{ first: unknown; last: unknown; count: unknown }>(
      `SELECT COALESCE(min(sequence),0)::text AS first,COALESCE(max(sequence),0)::text AS last,
        count(*)::text AS count FROM public.persistence_requests`);
    if (!Array.isArray(journal) || journal.length !== 1 || Object.values(journal[0]).some(value =>
      typeof value !== 'string' || !/^(0|[1-9][0-9]*)$/.test(value))) {
      throw new NativeRecoveryUnqualified('Malformed native journal snapshot boundary.');
    }
    let nativeDump: NativeDumpReceipt | null = null;
    if (options.bindNativeDump) {
      const [exported] = await tx.executeRaw<{ snapshot: unknown }>('SELECT pg_export_snapshot() AS snapshot');
      if (!exported || typeof exported.snapshot !== 'string' || !/^[0-9A-F]+-[0-9A-F]+-[0-9]+$/.test(exported.snapshot)) {
        throw new NativeRecoveryUnqualified('Malformed exported native snapshot.');
      }
      nativeDump = await options.bindNativeDump(exported.snapshot);
      if (nativeDump.snapshot !== exported.snapshot || nativeDump.format !== 'pg_dump-custom'
        || !Number.isSafeInteger(nativeDump.size) || nativeDump.size <= 0 || !/^[a-f0-9]{64}$/.test(nativeDump.sha256)) {
        throw new NativeRecoveryUnqualified('Native dump is not bound to the capture snapshot.');
      }
    }
    return { catalog, storage, ...rows, journal: journal[0], nativeDump };
  });
  const files: ArchiveInput[] = capture.tables.map(table => ({ path: table.path,
    file: confinedPath(root, table.path), expected: { size: table.size, sha256: table.sha256 } }));
  files.push(writeMetadata(root, 'catalog.json', capture.catalog));
  files.push(writeMetadata(root, 'sequences.json', capture.sequences));
  files.push(writeMetadata(root, 'capture.json', {
    format: 'gbrain-native-capture-v1', classification: 'sensitive-complete-database-row-images',
    servingFenced: true, qualification: 'unqualified-capture',
    producerExpectation: options.expected, snapshot: capture.catalog.snapshot,
    journalSnapshotOnly: capture.journal, tables: capture.tables, storage: capture.storage,
    nativeDump: capture.nativeDump,
    requiredUnprovenBoundaries: ['executing-artifact-binding', 'producer-quiescence', 'no-concurrent-ddl',
      'provider-and-external-asset-closure', 'pending-writer-family-closure', 'independent-target-before-image',
      'current-auth-and-revocation-overlay'],
  }));
  const archive = confinedPath(root, 'native-recovery.gbrain');
  const manifest = writeBackupArchive(archive, {
    kind: 'gbrain-native-capture', classification: 'sensitive-complete-database-row-images',
    serving_fenced: true, qualification: 'unqualified-capture',
    schema: options.expected.schema, brain_id: options.expected.brainId,
    schema_sha256: options.expected.schemaSha256,
  }, files);
  return { archive, manifest, servingFenced: true, nativeDump: capture.nativeDump };
}

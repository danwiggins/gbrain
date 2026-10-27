/** Explicit isolated native qualification. Never discovered as a generic unit suite. */
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { BrainEngine } from '../../src/core/engine.ts';
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { OperationContext } from '../../src/core/ops/contract.ts';
import { readBackupArchive } from '../../src/core/backup/archive.ts';
import { registerLocalWriter } from '../../src/core/persistence/identity.ts';
import { submissionAuthority } from '../../src/core/persistence/authority.ts';
import { admitWrite, claimNextWrite } from '../../src/core/persistence/journal.ts';
import { cancelWriteRequest } from '../../src/core/persistence/control.ts';
import { publishMutation } from '../../src/core/persistence/coordinator.ts';
import { sha256 } from '../../src/core/persistence/digest.ts';
import { recoveryTablesFor, NativeRecoveryUnqualified, type RecoveryIdentity } from '../../src/core/persistence/recovery-inventory.ts';
import { captureNativeRecoveryCatalog, recoveryCatalogFingerprint } from '../../src/core/persistence/recovery-catalog.ts';
import { createNativeRecoveryCapture } from '../../src/core/persistence/recovery-export.ts';
import { captureNativeRowImages, type RecoveryRowFile } from '../../src/core/persistence/recovery-rows.ts';

const sourceCommit = process.env.GBRAIN_TEST_RECOVERY_SOURCE_COMMIT;
if (process.platform !== 'linux' || process.env.HOME !== '/home/qualification' || process.env.GBRAIN_HOME !== '/tmp/brain'
  || process.env.DATABASE_URL || !sourceCommit || !/^[a-f0-9]{40}$/.test(sourceCommit)) {
  throw new Error('This fixture requires the reviewed isolated PGLite launcher and exact source commit.');
}
let engine: BrainEngine, expected: RecoveryIdentity;
const roots: string[] = [], sourceId = 'native-recovery-fixture', hostId = randomUUID();
const privateRoot = () => {
  const root = mkdtempSync(join(tmpdir(), 'gbrain-recovery-capture-')); chmodSync(root, 0o700); roots.push(root); return root;
};
const ctx = (): OperationContext => ({ engine, config: { engine: 'pglite' }, sourceId,
  remote: false, dryRun: false, logger: { info() {}, warn() {}, error() {} } });
async function admit(slug: string) {
  const [source] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  if (!source) throw new Error('Synthetic native source is missing.');
  const authority = await submissionAuthority(ctx(), 'put_page', sourceId, source.incarnation, slug);
  return admitWrite(engine, { principal: authority.principal, operation: 'put_page', requestId: randomUUID(),
    sourceId, sourceIncarnation: source.incarnation, slug, pageId: null, callerIntent: { content: 'Synthetic capture' },
    intent: { content: 'Synthetic capture' }, authority });
}
interface Capture {
  archive: string;
  root: string;
  tables: RecoveryRowFile[];
  columns: Map<string, string[]>;
}
async function capture(): Promise<Capture> {
  const root = privateRoot(), result = await createNativeRecoveryCapture(engine, { directory: root, expected });
  expect(result.servingFenced).toBe(true);
  expect(result.manifest.qualification).toBe('unqualified-capture');
  const metadata = JSON.parse(readFileSync(join(root, 'capture.json'), 'utf8'));
  if (metadata.qualification !== 'unqualified-capture' || metadata.servingFenced !== true || !Array.isArray(metadata.tables)) {
    throw new Error('Native capture qualification fence is missing.');
  }
  const catalog = JSON.parse(readFileSync(join(root, 'catalog.json'), 'utf8'));
  const columns = new Map<string, string[]>();
  for (const relation of catalog.relations) columns.set(`${relation.schema}.${relation.name}`, relation.columns.map((c: { name: string }) => c.name));
  return { archive: result.archive, root, tables: metadata.tables, columns };
}
function rows(captured: Capture, schema: string, table: string): Array<Array<string | null>> {
  const file = captured.tables.find(row => row.schema === schema && row.table === table);
  if (!file) throw new Error('Native row image is missing.');
  const raw = readFileSync(join(captured.root, file.path));
  expect(sha256(raw)).toBe(file.sha256);
  expect(raw.length).toBe(file.size);
  const result = raw.length ? raw.toString('utf8').trimEnd().split('\n').map(text => JSON.parse(text)) : [];
  expect(String(result.length)).toBe(file.rows);
  return result;
}
function request(captured: Capture, id: string) {
  const columns = captured.columns.get('public.persistence_requests');
  if (!columns) throw new Error('Native journal column inventory is missing.');
  const selected = rows(captured, 'public', 'persistence_requests').find(row => row[columns.indexOf('id')] === id);
  return selected ? Object.fromEntries(columns.map((key, index) => [key, selected[index]])) : null;
}

beforeAll(async () => {
  // Explicit operator-owned arrangement, not ordinary-principal authorization proof.
  engine = await createOperatorEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite' }); await engine.initSchema();
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
  await registerLocalWriter(engine, 'cli');
  await engine.executeRaw('CREATE SCHEMA recovery_codec');
  await engine.executeRaw(`CREATE TABLE recovery_codec.native_values (
    id bigserial PRIMARY KEY,wide bigint NOT NULL,exact numeric(30,8) NOT NULL,raw json NOT NULL,
    canonical jsonb NOT NULL,bytes bytea NOT NULL,moment timestamptz NOT NULL,empty text,missing text)`);
  await engine.executeRaw(`INSERT INTO recovery_codec.native_values(wide,exact,raw,canonical,bytes,moment,empty,missing)
    VALUES(9007199254740993,12345678901234567890.00000100,
      '{ "same":1, "same":2 }'::json,'{"nested":[1,null,true]}'::jsonb,
      decode('0001ff','hex'),'2026-10-27T01:02:03.123456Z'::timestamptz,'',NULL)`);
  expected = await engine.transactionDirect(async tx => {
    await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
    const catalog = await captureNativeRecoveryCatalog(tx);
    return { format: 'gbrain-native-row-recovery-v1', schema: '159', engine: 'pglite', brainId: catalog.brainId,
      producerSource: sourceCommit!, producerArtifactSha256: sha256(readFileSync(process.execPath)),
      schemaSha256: recoveryCatalogFingerprint(catalog) };
  });
}, 120_000);

afterAll(async () => {
  await engine?.disconnect();
  for (const root of roots) {
    if (!root.startsWith(join(tmpdir(), 'gbrain-recovery-capture-'))) throw new Error('Unexpected fixture cleanup root.');
    rmSync(root, { recursive: true, force: true });
  }
});

test('actual all-engine/provider capture preserves exact native text and private checksum framing', async () => {
  const captured = await capture();
  const engineTables = recoveryTablesFor('pglite');
  for (const table of engineTables) expect(captured.tables.some(row => row.schema === 'public' && row.table === table.table)).toBe(true);
  expect(captured.tables.length).toBe(engineTables.length + 1);
  const [image] = rows(captured, 'recovery_codec', 'native_values');
  expect(image).toEqual(['1', '9007199254740993', '12345678901234567890.00000100', '{ "same":1, "same":2 }',
    '{"nested": [1, null, true]}', '\\x0001ff', '2026-10-27 01:02:03.123456+00', '', null]);
  // Actual native type input/output, not JavaScript numeric/date reconstruction.
  await engine.transaction(async tx => {
    await tx.executeRaw("SET LOCAL TIME ZONE 'UTC'");
    const [roundtrip] = await tx.executeRaw<{ wide: string; exact: string; raw: string; bytes: string; moment: string }>(
      `SELECT (($1::text::jsonb)->>1)::bigint::text AS wide,(($1::text::jsonb)->>2)::numeric(30,8)::text AS exact,
       (($1::text::jsonb)->>3)::json::text AS raw,(($1::text::jsonb)->>5)::bytea::text AS bytes,
       (($1::text::jsonb)->>6)::timestamptz::text AS moment`, [JSON.stringify(image)]);
    expect(roundtrip).toEqual({ wide: image[1]!, exact: image[2]!, raw: image[3]!, bytes: image[5]!, moment: image[6]! });
  });
  const extracted = privateRoot(), manifest = readBackupArchive(captured.archive, extracted);
  expect(manifest.serving_fenced).toBe(true);
  expect(manifest.entries.length).toBe(captured.tables.length + 3);
  console.log('RECOVERY_CAPTURE_NATIVE ' + JSON.stringify({ engine: 'pglite', source: sourceCommit,
    engine_tables: engineTables.length, provider_tables: 1, codec_roundtrip: true,
    artifact_binding_qualified: false, quiescence_qualified: false, serving_fenced: true }));
}, 60_000);

test('real committed identities and old journal state changes remain visible without a max-ID filter', async () => {
  const accepted = await admit('original-commit'), claimed = await claimNextWrite(engine, hostId);
  if (!claimed || claimed.id !== accepted.id) throw new Error('Native fixture claim changed.');
  const committed = await publishMutation(engine, claimed, { observedRevision: null, apply: async tx => {
    await tx.putPage(claimed.slug, { type: 'note', title: 'Synthetic capture', compiled_truth: 'Synthetic capture',
      timeline: '', frontmatter: {} }, { sourceId }); return { status: 'created' };
  } }, hostId);
  expect(committed.state).toBe('committed');
  const pending = await admit('original-pending'), before = await capture();
  const old = request(before, pending.id), original = request(before, committed.id);
  expect(old?.state).toBe('queued'); expect(original?.request_id).toBe(accepted.request_id);
  expect(JSON.parse(original!.outcome!).revision).toBe(committed.outcome!.revision);
  await cancelWriteRequest(engine, { kind: pending.principal_kind, id: pending.principal_id }, pending.request_id);
  const after = await capture(), cancelled = request(after, pending.id);
  expect(cancelled?.state).toBe('cancelled');
  expect(cancelled?.id).toBe(pending.id); expect(cancelled?.request_id).toBe(pending.request_id);
  expect(cancelled?.sequence).toBe(old?.sequence); expect(request(after, committed.id)?.outcome).toBe(original?.outcome);
  // Deliberate operator-only corruption arrangement. It is not permission to
  // delete permanent receipt IDs: the unqualified capture must expose the loss.
  await engine.executeRaw('DELETE FROM persistence_requests WHERE id=$1::uuid', [pending.id]);
  const corrupt = await capture();
  expect(request(corrupt, pending.id)).toBeNull();
  expect(request(before, pending.id)?.request_id).toBe(pending.request_id);
  expect(request(corrupt, committed.id)?.request_id).toBe(accepted.request_id);
}, 60_000);

test('actual transaction identity and independent expected brain/schema refuse before publishing', async () => {
  await expect(captureNativeRecoveryCatalog(engine)).rejects.toBeInstanceOf(NativeRecoveryUnqualified);
  await expect(createNativeRecoveryCapture(engine, { directory: privateRoot(), expected: {
    ...expected, brainId: randomUUID() } })).rejects.toBeInstanceOf(NativeRecoveryUnqualified);
  await expect(createNativeRecoveryCapture(engine, { directory: privateRoot(), expected: {
    ...expected, schemaSha256: '0'.repeat(64) } })).rejects.toBeInstanceOf(NativeRecoveryUnqualified);
  const catalog = await engine.transaction(async tx => {
    await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'); return captureNativeRecoveryCatalog(tx);
  });
  await engine.executeRaw("INSERT INTO recovery_codec.native_values SELECT 2,wide,exact,raw,canonical,bytes,moment,empty,missing FROM recovery_codec.native_values WHERE id=1");
  await engine.transaction(async tx => {
    await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
    await expect(captureNativeRowImages(tx, catalog, privateRoot())).rejects.toBeInstanceOf(NativeRecoveryUnqualified);
  });
}, 60_000);

test('truncated or changed capture archives cannot extract as intact recovery evidence', async () => {
  const captured = await capture(), raw = readFileSync(captured.archive), directory = privateRoot();
  const truncated = join(directory, 'truncated.gbrain'); writeFileSync(truncated, raw.subarray(0, raw.length - 1), { mode: 0o600 });
  expect(() => readBackupArchive(truncated, privateRoot())).toThrow();
  const changed = Buffer.from(raw); changed[changed.length - 1] ^= 1;
  const tampered = join(directory, 'tampered.gbrain'); writeFileSync(tampered, changed, { mode: 0o600 });
  expect(() => readBackupArchive(tampered, privateRoot())).toThrow();
}, 60_000);

import { expect, test } from 'bun:test';
import { NativeRecoveryUnqualified } from '../src/core/persistence/recovery-inventory.ts';
import { parseNativeRecoveryCatalog, recoveryCatalogFingerprint, recoveryStorageCoverage,
  type NativeRecoveryCatalog, type RecoveryRelation } from '../src/core/persistence/recovery-catalog.ts';

// Parser fixtures contain no database, source content, tokens or live identity.
const relation = (schema: string, name: string, kind: RecoveryRelation['kind'] = 'r'): RecoveryRelation => ({
  schema, name, kind, owner: 'synthetic_owner', schemaOwner: 'synthetic_owner', extension: null,
  columns: [{ name: 'id', type: 'integer', notNull: true, identity: '', generated: '', default: null }],
  constraints: [], indexes: [], triggers: [], policies: [],
});
const catalog = (): NativeRecoveryCatalog => ({ schema: '159', brainId: '00000000-0000-4000-8000-000000000001',
  isolation: 'repeatable read', readOnly: 'on', snapshot: '17:19:', capturedAt: '2026-10-27T00:00:00.000Z',
  serverVersion: '170006', extensions: [], schemas: [], defaultAcls: [], routines: [], types: [], roles: [], memberships: [],
  relations: [relation('public', 'pages'), relation('storage', 'objects'), relation('public', 'pages_id_seq', 'S'),
    relation('provider', 'retained_projection', 'm'), relation('provider', 'external_rows', 'f')],
});
test('provider, materialized, foreign and sequence storage remains explicit rather than hidden behind engine counts', () => {
  const parsed = parseNativeRecoveryCatalog(JSON.stringify(catalog()));
  const scope = recoveryStorageCoverage(parsed, 'postgres');
  expect(scope.engineTables).toEqual([{ schema: 'public', table: 'pages' }]);
  expect(scope.otherTables.map(row => [row.schema, row.table])).toEqual([
    ['storage', 'objects'], ['provider', 'retained_projection'], ['provider', 'external_rows']]);
  expect(scope.foreignTables).toEqual([{ schema: 'provider', name: 'external_rows' }]);
  expect(scope.sequences).toEqual([{ schema: 'public', name: 'pages_id_seq' }]);
  expect(scope.missingEngineTables.length).toBe(79);
  const pglite = recoveryStorageCoverage(parsed, 'pglite');
  expect(pglite.missingEngineTables.length).toBe(78);
  expect(pglite.missingEngineTables).not.toContain('file_migration_ledger');
  expect(scope.servingFenced).toBe(true);
});
test('catalog cannot claim consistency outside a real read-only repeatable-read snapshot', () => {
  for (const changed of [{ isolation: 'read committed' }, { readOnly: 'off' }, { schema: '145' },
    { snapshot: '' }, { brainId: 'replacement-brain' }]) {
    expect(() => parseNativeRecoveryCatalog(JSON.stringify({ ...catalog(), ...changed }))).toThrow(NativeRecoveryUnqualified);
  }
});
test('duplicate relations or columns and malformed metadata fail closed without normalization', () => {
  const duplicate = catalog(); duplicate.relations.push(duplicate.relations[0]);
  expect(() => parseNativeRecoveryCatalog(JSON.stringify(duplicate))).toThrow(NativeRecoveryUnqualified);
  const duplicateColumn = catalog(); duplicateColumn.relations[0].columns.push(duplicateColumn.relations[0].columns[0]);
  expect(() => parseNativeRecoveryCatalog(JSON.stringify(duplicateColumn))).toThrow(NativeRecoveryUnqualified);
  for (const text of ['not-json', '[]', 'null', JSON.stringify({ ...catalog(), ignored: true })]) {
    expect(() => parseNativeRecoveryCatalog(text)).toThrow(NativeRecoveryUnqualified);
  }
});
test('structural changes alter the digest while snapshot/brain bindings remain separate checks', () => {
  const before = catalog(), fingerprint = recoveryCatalogFingerprint(before);
  expect(recoveryCatalogFingerprint({ ...before, capturedAt: 'different', snapshot: '19:19:',
    brainId: '00000000-0000-4000-8000-000000000002' })).toBe(fingerprint);
  const changed = catalog(); changed.relations[0].triggers.push('Synthetic changed native trigger definition');
  expect(recoveryCatalogFingerprint(changed)).not.toBe(fingerprint);
  expect(recoveryCatalogFingerprint({ ...before, types: [{ name: 'synthetic_enum', labels: ['changed'] }] })).not.toBe(fingerprint);
});

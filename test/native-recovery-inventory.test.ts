import { expect, test } from 'bun:test';
import { RECOVERY_CLASSES, RECOVERY_TABLES, NativeRecoveryUnqualified, assertRecoveryTableInventory, recoveryTablesFor,
  assertRecoveryIdentity, recoveryPosition, assertRecoveryInterval, type RecoveryIdentity } from '../src/core/persistence/recovery-inventory.ts';

const catalog = () => RECOVERY_TABLES.map(row => ({ schema: 'public', table: row.table }));
const identity: RecoveryIdentity = { format: 'gbrain-native-row-recovery-v1', schema: '159', engine: 'postgres',
  brainId: '00000000-0000-4000-8000-000000000001', producerSource: 'a'.repeat(40),
  producerArtifactSha256: 'b'.repeat(64), schemaSha256: 'c'.repeat(64) };

test('closed schema159 inventory includes active fact, maintenance, autopilot, identity and history families', () => {
  expect(RECOVERY_TABLES).toHaveLength(80);
  expect(new Set(RECOVERY_TABLES.map(row => row.table)).size).toBe(80);
  expect(RECOVERY_TABLES.map(row => row.table)).toEqual(expect.arrayContaining(['facts', 'takes', 'minion_jobs',
    'minion_attachments', 'persistence_requests', 'persistence_effects', 'op_checkpoints', 'oauth_grant_audit', 'fact_withdrawals']));
  expect(RECOVERY_CLASSES).toHaveLength(12);
  expect(Object.isFrozen(RECOVERY_TABLES)).toBe(true);
  expect(RECOVERY_TABLES.every(row => Object.isFrozen(row) && Object.isFrozen(row.classes) && row.classes.length > 0)).toBe(true);
  expect(() => assertRecoveryTableInventory('159', catalog(), 'postgres')).not.toThrow();
});
test('unknown active storage and missing tables cannot masquerade as empty classes', () => {
  const missing = catalog().slice(1), added = [...catalog(), { schema: 'public', table: 'new_provider_rows' }];
  const substituted = catalog(); substituted[0] = { schema: 'public', table: 'new_provider_rows' };
  for (const value of [missing, added, substituted, [...catalog().slice(1), catalog()[1]],
    catalog().map(row => ({ ...row, schema: 'private' })), catalog().map(row => ({ ...row, ignored: true }))]) {
    expect(() => assertRecoveryTableInventory('159', value, 'postgres')).toThrow(NativeRecoveryUnqualified);
  }
  expect(() => assertRecoveryTableInventory(159, catalog(), 'postgres')).toThrow(NativeRecoveryUnqualified);
  expect(() => assertRecoveryTableInventory('145', catalog(), 'postgres')).toThrow(NativeRecoveryUnqualified);
});
test('engine-conditional schema159 DDL is a closed source-cited absence, not a silent omission', () => {
  expect(recoveryTablesFor('postgres')).toEqual(RECOVERY_TABLES);
  const pglite = recoveryTablesFor('pglite').map(row => row.table);
  expect(pglite).toHaveLength(79);
  expect(RECOVERY_TABLES.map(row => row.table).filter(name => !pglite.includes(name))).toEqual(['file_migration_ledger']);
  const pgliteCatalog = pglite.map(table => ({ schema: 'public', table }));
  expect(() => assertRecoveryTableInventory('159', pgliteCatalog, 'pglite')).not.toThrow();
  // The PostgreSQL inventory still requires the ledger; PGLite cannot claim it silently either way.
  expect(() => assertRecoveryTableInventory('159', pgliteCatalog, 'postgres')).toThrow(NativeRecoveryUnqualified);
  expect(() => assertRecoveryTableInventory('159', catalog(), 'pglite')).toThrow(NativeRecoveryUnqualified);
  expect(() => assertRecoveryTableInventory('159', catalog(), 'sqlite' as never)).toThrow(NativeRecoveryUnqualified);
  expect(Object.isFrozen(recoveryTablesFor('pglite'))).toBe(true);
});
test('independently pinned producer and target identity cannot be rebound through package fields', () => {
  expect(() => assertRecoveryIdentity({ ...identity }, identity)).not.toThrow();
  for (const key of Object.keys(identity)) {
    expect(() => assertRecoveryIdentity({ ...identity, [key]: 'different' }, identity)).toThrow(NativeRecoveryUnqualified);
  }
  expect(() => assertRecoveryIdentity({ ...identity, producerSource: 'A'.repeat(40) }, identity)).toThrow(NativeRecoveryUnqualified);
  expect(() => assertRecoveryIdentity({ ...identity, override: true }, identity)).toThrow(NativeRecoveryUnqualified);
  try { assertRecoveryIdentity({ ...identity, brainId: 'changed' }, identity); }
  catch (error) { expect(error).toMatchObject({ code: 'recovery_unqualified', servingFenced: true }); }
});
test('native bigint bounds and intervals preserve positions beyond JavaScript safe integers', () => {
  expect(recoveryPosition('9007199254740993')).toBe(9_007_199_254_740_993n);
  expect(recoveryPosition('9223372036854775807')).toBe(9_223_372_036_854_775_807n);
  for (const value of [9_007_199_254_740_992, -1, null, '', '01', '+1', '1.0', ' 1', '9223372036854775808']) {
    expect(() => recoveryPosition(value)).toThrow(NativeRecoveryUnqualified);
  }
  expect(() => assertRecoveryInterval('17', '17', '9007199254740993')).not.toThrow();
  expect(() => assertRecoveryInterval('17', '18', '20')).toThrow(NativeRecoveryUnqualified);
  expect(() => assertRecoveryInterval('17', '17', '16')).toThrow(NativeRecoveryUnqualified);
});

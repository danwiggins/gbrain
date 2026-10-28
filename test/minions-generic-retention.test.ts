import { expect, test } from 'bun:test';
import type { BrainEngine } from '../src/core/engine.ts';
import { GENERIC_RETENTION_REFERENCES, verifyGenericRetentionCatalog } from '../src/core/minions/generic-retention.ts';
import { RETENTION_SWEEP_OP, parseRetentionSweepHeader, type RetentionSweepHeader } from '../src/core/minions/retention-sweep-contract.ts';
import { loadOpCheckpoint, recordCompleted, appendCompleted, appendCompletedOnce, clearOpCheckpoint } from '../src/core/op-checkpoint.ts';

const header: RetentionSweepHeader = { version: 1, cutoff: '2026-01-01T00:00:00.000Z', afterId: 0, upperId: 256, state: 'running' };
test('strict cursor accepts only its versioned canonical single-header envelope', () => {
  expect(parseRetentionSweepHeader([header])).toEqual(header);
  expect(parseRetentionSweepHeader(JSON.stringify([header]))).toEqual(header);
});
test.each([null, [], [null], [header, header], 'not-json', header,
  [{ ...header, version: 2 }], [{ ...header, extra: true }], [{ ...header, state: 'reset' }],
  [{ ...header, cutoff: '2026-01-01' }], [{ ...header, afterId: -1 }], [{ ...header, afterId: 0.5 }],
  [{ ...header, afterId: 257 }], [{ ...header, upperId: 2_147_483_648 }], [{ ...header, upperId: '256' }],
].map((value): [unknown] => [value]))('missing or malformed retention cursor %p cannot reset or resume a sweep', value => {
  expect(() => parseRetentionSweepHeader(value)).toThrow();
});

const catalog = () => GENERIC_RETENTION_REFERENCES.map(ref => ({ source_schema: 'public', source_table: ref.table,
  source_column: ref.column, delete_action: ref.action, source_columns: '1', target_columns: '1', target_column: 'id', target_schema: 'public' }));
test('the source-owned retention census is immutable at runtime', () => {
  expect(Object.isFrozen(GENERIC_RETENTION_REFERENCES)).toBe(true);
  expect(GENERIC_RETENTION_REFERENCES.every(Object.isFrozen)).toBe(true);
});
test.each(['missing', 'unknown', 'duplicate', 'composite', 'target', 'schema', 'count-type', 'action'])
  ('live catalog %s mismatch cannot acquire a new retention lifecycle', kind => {
    const rows: Array<Record<string, unknown>> = catalog();
    if (kind === 'missing') rows.pop();
    if (kind === 'unknown') rows[0].source_table = 'unreviewed_history';
    if (kind === 'duplicate') rows[rows.length - 1] = { ...rows[0] };
    if (kind === 'composite') rows[0].source_columns = '2';
    if (kind === 'target') rows[0].target_column = 'queue';
    if (kind === 'schema') rows[0].source_schema = 'unreviewed';
    if (kind === 'count-type') rows[0].source_columns = 1;
    if (kind === 'action') rows[0].delete_action = 'c';
    expect(() => verifyGenericRetentionCatalog(rows)).toThrow();
  });

test('every generic checkpoint API refuses reserved control even with empty keys before SQL', async () => {
  const noSql = new Proxy({} as BrainEngine, { get() { throw new Error('Reserved control must not reach generic SQL'); } });
  const key = { op: RETENTION_SWEEP_OP, fingerprint: 'anything' };
  for (const action of [() => loadOpCheckpoint(noSql, key), () => recordCompleted(noSql, key, []),
    () => appendCompleted(noSql, key, []), () => appendCompletedOnce(noSql, key, []), () => clearOpCheckpoint(noSql, key)]) {
    await expect(action()).rejects.toMatchObject({ code: 'permission_denied' });
  }
  expect(await appendCompleted(noSql, { op: 'ordinary-fixture', fingerprint: 'fixture' }, [])).toBe(true);
  expect(await appendCompletedOnce(noSql, { op: 'ordinary-fixture', fingerprint: 'fixture' }, [])).toBe(true);
});

import { expect, test } from 'bun:test';
import { NativeRecoveryUnqualified } from '../src/core/persistence/recovery-inventory.ts';
import { recoveryRowBytes, recoveryRowExpression, recoverySqlIdentifier } from '../src/core/persistence/recovery-rows.ts';

test('native column text preserves bigint, numeric scale, JSON duplicate keys, bytea and microseconds verbatim', () => {
  const values = ['9007199254740993', '12345678901234567890.00000100', '{ "same":1, "same":2 }',
    '\\x0001ff', '2026-10-27 01:02:03.123456+00', null, '', 'line\nsecond', '\u03bb'];
  const native = JSON.stringify(values);
  expect(recoveryRowBytes(native, Buffer.byteLength(native).toString(), values.length).toString()).toBe(native);
  expect(native).toContain('9007199254740993');
  expect(native).toContain('12345678901234567890.00000100');
  // The envelope is validated without reserializing any native column text.
  expect(recoveryRowBytes(native, String(Buffer.byteLength(native)), values.length).equals(Buffer.from(native))).toBe(true);
});

test('row capture refuses driver coercions, invalid UTF8, literal newlines and oversized rows', () => {
  const native = '["9007199254740993"]';
  for (const [value, bytes] of [[native, Buffer.byteLength(native)], [native, '1'], ['{ "id":1 }', '10'],
    ['["bad\nrow"]', '11'], ['["\ud800"]', '7'], [null, '0'], ['[]', '16777217'], ['[]', '02']]) {
    expect(() => recoveryRowBytes(value, bytes, 1)).toThrow(NativeRecoveryUnqualified);
  }
  for (const native of ['[9007199254740993]', '[true]', '[{}]', '[bad]', '["\\ud800"]', '[]']) {
    expect(() => recoveryRowBytes(native, String(Buffer.byteLength(native)), 1)).toThrow(NativeRecoveryUnqualified);
  }
});

test('only native column text conversion is generated, including null and zero-column rows', () => {
  const columns = ['id', 'raw_json', 'odd"column'].map(name => ({ name, type: 'text', notNull: false,
    identity: '', generated: '', default: null }));
  expect(recoveryRowExpression({ columns })).toBe('to_jsonb(ARRAY[r."id"::text,r."raw_json"::text,r."odd""column"::text]::text[])::text');
  expect(recoveryRowExpression({ columns: [] })).toBe("'[]'::text");
  expect(recoverySqlIdentifier('name"; SELECT 1; --')).toBe('"name""; SELECT 1; --"');
  for (const value of ['', null, 'bad\0name', 'a'.repeat(64)]) {
    expect(() => recoverySqlIdentifier(value)).toThrow(NativeRecoveryUnqualified);
  }
});

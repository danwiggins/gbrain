/** Parameter/preview contracts only; persistent authority is qualified separately. */
import { expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { operationsByName, type OperationContext } from '../src/core/operations.ts';
import { normalizeOptionalParams, validateParams } from '../src/mcp/validate-params.ts';

const preview: OperationContext = {
  engine: {} as OperationContext['engine'], config: { engine: 'pglite' },
  sourceId: 'tag-source', remote: true, dryRun: true,
  logger: { info() {}, warn() {}, error() {} },
};
for (const name of ['add_tag', 'remove_tag'] as const) {
  const op = operationsByName[name];
  test(`${name} declares optional source and conditional revision without force`, () => {
    expect(op.params.source_id.type).toBe('string');
    expect(op.params.source_id.required).not.toBe(true);
    expect(op.params.expected_revision.type).toBe('string');
    expect(op.params.expected_revision.required).not.toBe(true);
    expect(op.params.force).toBeUndefined();
    expect(op.params.request_id.required).toBe(true);
  });
  test(`${name} never normalizes explicit source/revision absence into semantic merging`, async () => {
    for (const key of ['source_id', 'expected_revision']) for (const value of [null, '', undefined, 7]) {
      const params = { slug: 'example', tag: 'fixture', request_id: randomUUID(), [key]: value };
      const normalized = normalizeOptionalParams(op, params);
      expect(Object.prototype.hasOwnProperty.call(normalized, key)).toBe(true);
      expect(normalized[key]).toBe(value);
      await expect(op.handler(preview, normalized)).rejects.toMatchObject({ code: 'invalid_params' });
    }
  });
  test(`${name} validates source/revision before dry-run and preserves actual omission`, async () => {
    const params = { slug: 'example', tag: 'fixture', request_id: randomUUID() };
    await expect(op.handler(preview, { ...params, source_id: 'foreign' })).rejects.toMatchObject({ code: 'permission_denied' });
    await expect(op.handler(preview, { ...params, source_id: '__all__' })).rejects.toMatchObject({ code: 'invalid_params' });
    await expect(op.handler(preview, { ...params, expected_revision: 'not-a-revision' })).rejects.toMatchObject({ code: 'invalid_params' });
    expect(await op.handler(preview, params)).toMatchObject({ dry_run: true, action: name });
    expect(await op.handler(preview, { ...params, source_id: 'tag-source', expected_revision: randomUUID() })).toMatchObject({ dry_run: true, action: name });
    expect(validateParams(op, { ...params, force: true })).toContain('not supported');
  });
}
test('other operations retain existing optional-absence normalization', () => {
  const params = normalizeOptionalParams(operationsByName.get_page, { slug: 'example', source_id: null });
  expect(params.source_id).toBeUndefined();
});

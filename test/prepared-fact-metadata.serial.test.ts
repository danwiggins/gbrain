import { afterAll, beforeAll, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import type { FrozenExtractedFact } from '../src/core/autopilot-service/extraction-contract.ts';
import { preparedNativeFact, appendPreparedFact } from '../src/core/facts/prepared-publication.ts';
import { parseFactsFence } from '../src/core/facts-fence.ts';
import { digest } from '../src/core/persistence/digest.ts';

let engine: PGLiteEngine;
let dimensions: number;
const sourceId = 'prepared-fact-metadata';
beforeAll(async () => {
  engine = new PGLiteEngine(); await engine.connect({}); await engine.initSchema();
  await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
  const [column] = await engine.executeRaw<{ type: string }>(`SELECT format_type(a.atttypid,a.atttypmod) AS type
    FROM pg_attribute a WHERE a.attrelid='facts'::regclass AND a.attname='embedding'`);
  const match = /\((\d+)\)$/.exec(column?.type ?? '');
  if (!match) throw new Error('Missing actual finite facts vector dimension');
  dimensions = Number(match[1]);
}, 60_000);
afterAll(async () => { await engine.disconnect(); });

function frozen(): FrozenExtractedFact {
  return { fact: 'Measured \u03bb event', kind: 'event', entity_slug: 'Original Entity', visibility: 'private',
    source: 'synthetic:prepared-fact', source_session: null, confidence: .8125, notability: 'high', context: 'Original context',
    valid_from: '2025-01-02T03:04:05.678Z', valid_until: '2028-04-05T06:07:08.901Z',
    expired_at: '2026-02-03T04:05:06.789Z', event_type: 'meeting',
    claim_metric: 'sample_count', claim_value: 12.75, claim_unit: 'cells', claim_period: 'daily', embedding: null };
}

test('prepared mapping and fence preserve original semantic metadata without changing frozen wire', () => {
  const original = frozen(); original.embedding = [.123456789, .75];
  const before = digest(original);
  const mapped = preparedNativeFact(original, 'people/entity', '2026-01-01T00:00:00.000Z');
  expect(digest(original)).toBe(before);
  expect(original.entity_slug).toBe('Original Entity');
  expect(mapped.entity_slug).toBe('people/entity');
  expect(mapped.embedding).toEqual(new Float32Array(original.embedding));
  expect(mapped.valid_from?.toISOString()).toBe(original.valid_from);
  const until = original.valid_until, expired = original.expired_at;
  if (typeof until !== 'string' || typeof expired !== 'string') throw new Error('The fixture must retain both original non-null timestamps');
  expect(mapped.valid_until?.toISOString()).toBe(until);
  expect(mapped.expired_at?.toISOString()).toBe(expired);
  expect(mapped).toMatchObject({ confidence: .8125, notability: 'high', context: 'Original context', event_type: 'meeting',
    claim_metric: 'sample_count', claim_value: 12.75, claim_unit: 'cells', claim_period: 'daily', source_session: null });
  const appended = appendPreparedFact('Original body', mapped);
  // The existing text fence has two-decimal confidence; the original wire and
  // actual native fact row above/below retain the full value independently.
  expect(parseFactsFence(appended.body).facts[0]).toMatchObject({ claim: original.fact, confidence: .81,
    notability: 'high', visibility: 'private', context: 'Original context', active: false,
    claimMetric: 'sample_count', claimValue: 12.75, claimUnit: 'cells', claimPeriod: 'daily' });
});

for (const withVector of [false, true]) for (const supersede of [false, true]) {
  test(`native single fact retains metadata vector=${withVector} supersede=${supersede}`, async () => {
    const original = frozen();
    original.fact += ` ${withVector}/${supersede}`;
    original.embedding = withVector ? Array.from({ length: dimensions }, (_, i) => i === 0 ? 1 : 0) : null;
    const fact = preparedNativeFact(original, 'people/entity', '2026-01-01T00:00:00.000Z');
    const prior = supersede ? await engine.insertFact({ fact: 'Original prior fact', source: 'synthetic:prior',
      entity_slug: 'people/entity', visibility: 'private', embedding: null }, { source_id: sourceId }) : null;
    const result = await engine.insertFact(fact, { source_id: sourceId, ...(prior ? { supersedeId: prior.id } : {}) });
    const [row] = await engine.executeRaw<Record<string, unknown>>('SELECT * FROM facts WHERE id=$1 AND source_id=$2', [result.id, sourceId]);
    expect(row).toMatchObject({ fact: original.fact, entity_slug: 'people/entity', kind: 'event', visibility: 'private',
      source: original.source, source_session: null, notability: 'high', context: 'Original context', event_type: 'meeting',
      claim_metric: 'sample_count', claim_value: 12.75, claim_unit: 'cells', claim_period: 'daily' });
    expect(Number(row.confidence)).toBeCloseTo(.8125, 5);
    const [stored] = await engine.executeRaw<Record<string, string>>(`SELECT
      extract(epoch from valid_from)::text AS valid_from,
      extract(epoch from valid_until)::text AS valid_until,
      extract(epoch from expired_at)::text AS expired_at FROM facts WHERE id=$1 AND source_id=$2`, [result.id, sourceId]);
    for (const key of ['valid_from', 'valid_until', 'expired_at'] as const) {
      const expected = original[key], decoded = row[key];
      if (typeof expected !== 'string' || (!(decoded instanceof Date) && typeof decoded !== 'string')) {
        throw new Error('Missing actual native fact timestamp');
      }
      // String(Date) omits milliseconds. Check both the decoded native value
      // and the independent database epoch, preserving original precision.
      expect((decoded instanceof Date ? decoded : new Date(decoded)).toISOString()).toBe(expected);
      expect(Math.round(Number(stored[key]) * 1000)).toBe(new Date(expected).getTime());
    }
    expect(row.embedding != null).toBe(withVector);
    if (prior) {
      const [old] = await engine.executeRaw<{ expired_at: unknown; superseded_by: number }>('SELECT expired_at,superseded_by FROM facts WHERE id=$1', [prior.id]);
      expect(old.expired_at).not.toBeNull(); expect(Number(old.superseded_by)).toBe(result.id);
    }
  });
}

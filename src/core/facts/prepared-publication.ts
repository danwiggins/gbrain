import type { BrainEngine, NewFact } from '../engine.ts';
import type { FrozenExtractedFact } from '../autopilot-service/extraction-contract.ts';
import { cosineSimilarity } from './classify.ts';
import { assertFactNotWithdrawn } from './single-prepare.ts';
import { digest } from '../persistence/digest.ts';
import { OperationError } from '../ops/contract.ts';
import { parseFactsFence, upsertFactRow } from '../facts-fence.ts';

/** No extraction, embedding or default-now work is performed here. */
export function preparedNativeFact(fact: FrozenExtractedFact, resolvedEntitySlug: string | null, admittedAt: string): NewFact {
  const date = (value: string): Date => {
    const result = new Date(value);
    if (!Number.isFinite(result.valueOf()) || result.toISOString() !== value) {
      throw new OperationError('extraction_integrity', 'The prepared fact contains an invalid original timestamp.');
    }
    return result;
  };
  return { ...fact, entity_slug: resolvedEntitySlug,
    embedding: fact.embedding == null ? null : new Float32Array(fact.embedding),
    valid_from: date(fact.valid_from ?? admittedAt),
    valid_until: fact.valid_until == null ? fact.valid_until : date(fact.valid_until),
    expired_at: fact.expired_at == null ? fact.expired_at : date(fact.expired_at) };
}

/** Existing extraction semantics: top five, cosine >= .95 means duplicate, never supersede. */
export async function preparedFactDuplicate(engine: BrainEngine, sourceId: string, fact: NewFact): Promise<number | null> {
  await assertFactNotWithdrawn(engine, sourceId, { fact: fact.fact, kind: fact.kind ?? 'fact',
    visibility: fact.visibility ?? 'private', entity_slug: fact.entity_slug ?? null });
  if (!fact.embedding || !fact.entity_slug) return null;
  const candidates = await engine.findCandidateDuplicates(sourceId, fact.entity_slug, fact.fact, { embedding: fact.embedding, k: 5 });
  let selected: number | null = null;
  let score = -1;
  for (const candidate of candidates) {
    // Private knowledge cannot suppress a world publication. Expired candidates
    // cannot make a new extraction look successfully published either.
    if (!candidate.embedding || candidate.visibility !== fact.visibility || candidate.expired_at
      || candidate.valid_until && new Date(candidate.valid_until).valueOf() <= Date.now()) continue;
    const next = cosineSimilarity(fact.embedding, candidate.embedding);
    if (next > score) { score = next; selected = candidate.id; }
  }
  return score >= .95 ? selected : null;
}

/** Render only the existing native fence fields; the retained fact keeps every field. */
export function appendPreparedFact(body: string, fact: NewFact): { body: string; rowNum: number } {
  if (parseFactsFence(body).warnings.length) {
    throw new OperationError('storage_error', 'The target facts fence is malformed; the original extraction remains pending.');
  }
  return upsertFactRow(body, { claim: fact.fact, kind: fact.kind ?? 'fact', confidence: fact.confidence ?? 1,
    visibility: fact.visibility ?? 'private', notability: fact.notability ?? 'medium',
    validFrom: fact.valid_from?.toISOString().slice(0, 10), validUntil: fact.valid_until?.toISOString().slice(0, 10),
    source: fact.source, context: fact.context ?? undefined, active: fact.expired_at == null,
    claimMetric: fact.claim_metric ?? undefined, claimValue: fact.claim_value ?? undefined,
    claimUnit: fact.claim_unit ?? undefined, claimPeriod: fact.claim_period ?? undefined });
}

/** A derived comparison digest; never a replacement for the original frozen fact. */
export function nativeFactDigest(fact: NewFact): string {
  return digest({ ...fact, embedding: fact.embedding == null ? null : Array.from(fact.embedding),
    valid_from: fact.valid_from?.toISOString(), valid_until: fact.valid_until?.toISOString() ?? null,
    expired_at: fact.expired_at?.toISOString() ?? null });
}

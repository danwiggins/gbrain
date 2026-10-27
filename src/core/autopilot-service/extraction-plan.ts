import type { BrainEngine } from '../engine.ts';
import type { ExtractFactsOutcome } from '../facts/extract.ts';
import { factsExtractionPayload } from '../facts/extract.ts';
import { OperationError } from '../ops/contract.ts';
import { digest, sha256, stableJson } from '../persistence/digest.ts';
import type { ExtractionPlan, ExtractionSnapshot, FrozenDiscoveryOutcome, FrozenExtractedFact } from './extraction-contract.ts';
import { RESERVED_EXTRACTION_PREFIX } from './extraction-contract.ts';
export { EXTRACTION_QUEUE, EXTRACTION_CHILD_QUEUE, RESERVED_EXTRACTION_PREFIX } from './extraction-contract.ts';
export const SNAPSHOT_FILE = `${RESERVED_EXTRACTION_PREFIX}snapshot.json`;
export const PLAN_FILE = `${RESERVED_EXTRACTION_PREFIX}plan.json`;
export const QUARANTINE_FILE = `${RESERVED_EXTRACTION_PREFIX}quarantined-result.json`;
export const REPLACEMENT_FILE = `${RESERVED_EXTRACTION_PREFIX}replacement.json`;
export const MAX_ARTIFACT_BYTES = 4 * 1024 * 1024;
export class ExtractionIntegrityError extends OperationError {
  constructor() { super('extraction_integrity', 'The original extraction artifact or reservation no longer matches its retained authority.'); }
}
const invalid = (): never => { throw new OperationError('invalid_params', 'Invalid finite extraction data.'); };
export function extractionScalar(value: unknown, max = 65536): string {
  if (typeof value !== 'string' || value.length > max) return invalid();
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c === 0) return invalid();
    if (c >= 0xd800 && c <= 0xdbff) {
      const next = value.charCodeAt(++i);
      if (!(next >= 0xdc00 && next <= 0xdfff)) return invalid();
    } else if (c >= 0xdc00 && c <= 0xdfff) return invalid();
  }
  return value;
}
const nullable = (value: unknown, max?: number): string | null => value == null ? null : extractionScalar(value, max);
const FAILURE_REASONS = new Set(['chat_unavailable', 'provider_error', 'refusal', 'content_filter',
  'non_terminal_stop', 'malformed_output', 'truncated_output']);

/** Project trusted parser output into bounded immutable values; discard Error/cause. */
export function freezeDiscoveryOutcome(raw: ExtractFactsOutcome, snapshot: ExtractionSnapshot): FrozenDiscoveryOutcome {
  if (!raw || typeof raw !== 'object') return invalid();
  if (raw.ok === false) {
    if (!FAILURE_REASONS.has(raw.reason)) return invalid();
    if (raw.failureKind !== undefined && (raw.reason !== 'provider_error' || !['budget_exhausted', 'deadline'].includes(raw.failureKind))) return invalid();
    return { ok: false, reason: raw.failureKind ?? raw.reason };
  }
  if (raw.ok !== true || !Array.isArray(raw.facts)) return invalid();
  if (raw.completion === 'skipped') {
    if (raw.facts.length || !['dream_generated', 'empty_input', 'sanitized_empty'].includes(raw.skipReason)) return invalid();
    return { ok: true, completion: 'skipped', skipReason: raw.skipReason, facts: [] };
  }
  if (raw.completion !== 'provider' || raw.facts.length > snapshot.recipe.maxFacts) return invalid();
  const facts = raw.facts.map(f => {
    if (!f || !['event', 'preference', 'commitment', 'belief', 'fact', 'idea'].includes(f.kind ?? '')
      || typeof f.confidence !== 'number' || !Number.isFinite(f.confidence) || f.confidence < 0 || f.confidence > 1
      || !snapshot.recipe.notability.includes(f.notability!) || f.source !== snapshot.recipe.provenance
      || f.source_session !== null || f.visibility !== undefined && f.visibility !== snapshot.recipe.visibility) return invalid();
    if (f.embedding != null && !Array.isArray(f.embedding)
      && !(f.embedding instanceof Float32Array && ArrayBuffer.isView(f.embedding))) return invalid();
    const embedding = f.embedding == null ? null : Array.from(f.embedding);
    if (embedding && (embedding.length < 1 || embedding.length > 8192 || embedding.some(v => typeof v !== 'number' || !Number.isFinite(v)))) return invalid();
    if (f.claim_value != null && (typeof f.claim_value !== 'number' || !Number.isFinite(f.claim_value))) return invalid();
    const iso = (d: Date): string => d instanceof Date && Number.isFinite(d.valueOf()) ? d.toISOString() : invalid();
    const result: FrozenExtractedFact = {
      fact: extractionScalar(f.fact, 16000), kind: f.kind, confidence: f.confidence, notability: f.notability,
      entity_slug: nullable(f.entity_slug, 1024), source: snapshot.recipe.provenance,
      source_session: null, visibility: snapshot.recipe.visibility, embedding,
      context: nullable(f.context), valid_from: f.valid_from === undefined ? undefined : iso(f.valid_from),
      valid_until: f.valid_until == null ? f.valid_until : iso(f.valid_until),
      expired_at: f.expired_at == null ? f.expired_at : iso(f.expired_at),
      claim_metric: nullable(f.claim_metric), claim_value: f.claim_value ?? null,
      claim_unit: nullable(f.claim_unit), claim_period: nullable(f.claim_period), event_type: nullable(f.event_type),
    };
    return result;
  });
  const responses = raw.responses ?? [];
  if (!Array.isArray(responses) || responses.length > 3 || snapshot.providerRequest.disposition !== 'provider') return invalid();
  const request = snapshot.providerRequest;
  const allowedFingerprints = new Set([request.maxTokens, request.truncationRetryMaxTokens].flatMap(tokens =>
    [digest(factsExtractionPayload(request, tokens)), digest(factsExtractionPayload(request, tokens, true))]));
  const frozenResponses = responses.map(r => {
    if (!r || typeof r !== 'object' || !['end', 'tool_calls', 'length', 'refusal', 'content_filter', 'other'].includes(r.stopReason)
      || r.requestedModel !== request.model
      || !allowedFingerprints.has(r.requestFingerprint) || ![request.maxTokens, request.truncationRetryMaxTokens].includes(r.maxTokens)) return invalid();
    const fingerprint = (value: unknown): string | null => value === null ? null
      : typeof value === 'string' && /^[0-9a-f]{64}$/.test(value) ? value : invalid();
    return { requestedModel: request.model, modelFingerprint: fingerprint(r.modelFingerprint),
      responseModelFingerprint: fingerprint(r.responseModelFingerprint), providerIdFingerprint: fingerprint(r.providerIdFingerprint),
      stopReason: r.stopReason, maxTokens: r.maxTokens, requestFingerprint: r.requestFingerprint };
  });
  if (frozenResponses.length && frozenResponses.at(-1)!.stopReason !== 'end') return invalid();
  return { ok: true, completion: 'provider', facts, responses: frozenResponses };
}

/** Custom UUIDv8 identity from the immutable original parent and plan body. */
function childId(parent: string, planBodyDigest: string, ordinal: number, version: 1 | 2): string {
  const hex = sha256(`autopilot-extraction-child-v${version}:${parent}:${planBodyDigest}:${ordinal}`).slice(0, 32).split('');
  hex[12] = '8'; hex[16] = ((parseInt(hex[16], 16) & 3) | 8).toString(16);
  const s = hex.join('');
  return `${s.slice(0, 8)}-${s.slice(8, 12)}-${s.slice(12, 16)}-${s.slice(16, 20)}-${s.slice(20)}`;
}
export function buildExtractionPlan(snapshot: ExtractionSnapshot, outcome: FrozenDiscoveryOutcome): ExtractionPlan {
  const body = { version: snapshot.version, snapshotDigest: digest(snapshot), outcome };
  const bodyDigest = digest(body);
  return { ...body, reservations: outcome.ok && outcome.completion === 'provider' ? outcome.facts.map((fact, ordinal) => ({
    ordinal, requestId: childId(snapshot.requestId, bodyDigest, ordinal, snapshot.version), factDigest: digest(fact),
  })) : [] };
}

/** The owning task is locked by callers; the unique native key is authoritative. */
export async function insertExtractionArtifact(tx: BrainEngine, jobId: number, filename: string, value: unknown): Promise<string> {
  const encoded = Buffer.from(stableJson(value));
  if (encoded.byteLength > MAX_ARTIFACT_BYTES) throw new OperationError('request_too_large',
    'The retained extraction artifact exceeds its 4194304-byte encoded budget. Original source content is retained.',
    'Use a separately qualified input segmentation or larger artifact policy; do not replace a retained request intent.');
  const hash = sha256(encoded);
  const previous = await tx.executeRaw<{ id: number }>('SELECT id FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2', [jobId, filename]);
  if (previous.length) throw new ExtractionIntegrityError();
  await tx.executeRaw(`INSERT INTO minion_attachments(job_id,filename,content_type,content,size_bytes,sha256)
    VALUES($1,$2,'application/json',$3,$4,$5)`, [jobId, filename, encoded, encoded.length, hash]);
  return hash;
}
export async function readExtractionArtifact<T>(tx: BrainEngine, jobId: number, filename: string, expectedDigest: string,
  encodedLimit = MAX_ARTIFACT_BYTES): Promise<T> {
  if (!Number.isSafeInteger(encodedLimit) || encodedLimit < 1 || encodedLimit > MAX_ARTIFACT_BYTES) {
    throw new TypeError('Invalid extraction artifact encoded limit.');
  }
  const rows = await tx.executeRaw<{ content: Uint8Array; sha256: string; size_bytes: number; storage_uri: string | null; content_type: string }>(
    `SELECT CASE WHEN octet_length(content)<=$3 THEN content ELSE NULL END AS content,
      sha256,size_bytes,storage_uri,content_type FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2`,
    [jobId, filename, encodedLimit]);
  const row = rows[0];
  if (rows.length !== 1 || row.storage_uri !== null || row.content_type !== 'application/json'
    || !(row.content instanceof Uint8Array) || Number(row.size_bytes) > encodedLimit) throw new ExtractionIntegrityError();
  const bytes = Buffer.from(row.content);
  if (bytes.length !== Number(row.size_bytes) || row.sha256 !== sha256(bytes) || row.sha256 !== expectedDigest) throw new ExtractionIntegrityError();
  try {
    const value = JSON.parse(bytes.toString('utf8')) as T;
    if (stableJson(value) !== bytes.toString('utf8')) throw new Error('noncanonical');
    return value;
  } catch { throw new ExtractionIntegrityError(); }
}

/**
 * Native publication contract for the protected conversation-facts backfill
 * (Track D5): operation `extract_facts`, intent kind `conversation_facts_v1`.
 *
 * ONE journaled request per conversation page snapshot, under the protected
 * cycle worker's own OAuth principal. Its publication, in the coordinator's
 * transaction and only while the page is still at the disclosed revision, not
 * private, and the facts kill switch is on, replaces this command's own prior
 * rows for the page (`cli:extract-conversation-facts*`: the native
 * delete-orphans-first replay rule) with the frozen segment facts plus the
 * page's terminal audit row, atomically. Nothing else is written: no page, no
 * fence, no other fact row.
 *
 * Admission exists only inside the code-owned admission scope opened by
 * `admitConversationFacts` (no operation handler, request body or remote
 * caller reaches it), and the preparer re-binds every request to its original
 * protected `autopilot-cycle` job, client and source before publication.
 */
import { AsyncLocalStorage } from 'node:async_hooks';
import type { BrainEngine, NewFact } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { OperationError, type AuthInfo, type OperationContext } from '../ops/contract.ts';
import { digest, requireUuid } from './digest.ts';
import type { PreparedMutation } from './coordinator.ts';
import { compileCanonicalFactRows } from './canonical-projections.ts';
import type { WriteRequest } from './model.ts';

export const CONVERSATION_FACTS_OPERATION = 'extract_facts';
export const CONVERSATION_FACTS_KIND = 'conversation_facts_v1';
/** Every row this command owns for a page starts with this source (segments, terminal, non-extractable). */
export const CONVERSATION_FACTS_SOURCE_PREFIX = 'cli:extract-conversation-facts';
/**
 * Published rows are numbered from this base, skipping every number the index
 * or a canonical fence of the page already holds. The fence allocator
 * (fence-write.ts) seeds below it, so a growing fence never enters the range.
 */
export const CONVERSATION_ROW_BASE = 1_000_000_000;

/** JSON-exact frozen fact row (dates as ISO strings, embedding as numbers). */
export interface FrozenConversationFact {
  fact: string; kind: string; entity_slug: string | null; context: string | null;
  valid_from: string | null; source: string; source_session: string | null;
  confidence: number; notability: 'high' | 'medium' | 'low'; embedding: number[] | null;
  claim_metric: string | null; claim_value: number | null; claim_unit: string | null; claim_period: string | null;
  row_num: number;
}
export interface ConversationFactsIntent {
  kind: typeof CONVERSATION_FACTS_KIND; version: 1;
  /** The protected job, its retained request and the plan ordinal of this page. */
  job: { jobId: number; requestId: string; ordinal: number };
  client_id: string; source_id: string; source_incarnation: string;
  slug: string; page_id: number; expected_revision: string; version_token: string;
  outcome: 'complete' | 'non_extractable';
  facts: FrozenConversationFact[];
  /** The terminal (complete) or non-extractable audit row, exactly as the native route writes it. */
  audit: FrozenConversationFact;
}

const fail = (): never => { throw new OperationError('extraction_integrity', 'The conversation-facts publication no longer matches its protected job.'); };
const admission = new AsyncLocalStorage<string>();

/** The digest the native journal binds to this exact intent (callerIntent = the intent). */
export function conversationFactsIntentDigest(intent: ConversationFactsIntent): string {
  return digest({ operation: CONVERSATION_FACTS_OPERATION, source_id: intent.source_id, slug: intent.slug,
    intent: intent as unknown as Record<string, unknown> });
}

/** journal.ts admission gate: only the code-owned scope below may admit this kind. */
export function assertConversationFactsAdmission(input: { principal: { kind: string; id: string }; sourceId: string;
  sourceIncarnation: string; slug: string; pageId?: number | null; callerIntent: Record<string, unknown>; intent: Record<string, unknown> }): void {
  const active = admission.getStore();
  const intent = input.intent as unknown as ConversationFactsIntent;
  if (!active || digest(input.intent) !== active || digest(input.callerIntent) !== active || input.principal.kind !== 'oauth_client'
    || intent.client_id !== input.principal.id || intent.source_id !== input.sourceId || intent.source_incarnation !== input.sourceIncarnation
    || intent.slug !== input.slug || intent.page_id !== input.pageId) {
    throw new OperationError('permission_denied', 'Conversation facts require their protected native admission scope.');
  }
}

const NOTABILITY = new Set(['high', 'medium', 'low']);
const str = (v: unknown): v is string => typeof v === 'string';
const strOrNull = (v: unknown) => v === null || typeof v === 'string';
const numOrNull = (v: unknown) => v === null || (typeof v === 'number' && Number.isFinite(v));
const FACT_KEYS = ['fact', 'kind', 'entity_slug', 'context', 'valid_from', 'source', 'source_session', 'confidence', 'notability',
  'embedding', 'claim_metric', 'claim_value', 'claim_unit', 'claim_period', 'row_num'].sort();
function validFact(f: unknown, slug: string): f is FrozenConversationFact {
  if (!f || typeof f !== 'object') return false;
  const r = f as Record<string, unknown>;
  if (Object.keys(r).sort().join(',') !== FACT_KEYS.join(',')) return false;
  return str(r.fact) && r.fact.length > 0 && str(r.kind) && strOrNull(r.entity_slug) && strOrNull(r.context)
    && (r.valid_from === null || (str(r.valid_from) && new Date(r.valid_from).toISOString() === r.valid_from))
    && str(r.source) && r.source.startsWith(CONVERSATION_FACTS_SOURCE_PREFIX) && strOrNull(r.source_session)
    && typeof r.confidence === 'number' && r.confidence >= 0 && r.confidence <= 1 && NOTABILITY.has(String(r.notability))
    && (r.embedding === null || (Array.isArray(r.embedding) && r.embedding.every(x => typeof x === 'number' && Number.isFinite(x))))
    && strOrNull(r.claim_metric) && numOrNull(r.claim_value) && strOrNull(r.claim_unit) && strOrNull(r.claim_period)
    && Number.isSafeInteger(r.row_num) && (r.row_num as number) >= 0 && slug.length > 0;
}
/** Strict shape; a malformed intent is an integrity failure, never a partial write. */
export function readConversationFactsIntent(value: unknown): ConversationFactsIntent {
  const i = value as ConversationFactsIntent;
  if (!i || i.kind !== CONVERSATION_FACTS_KIND || i.version !== 1 || !i.job || !Number.isSafeInteger(i.job.jobId) || i.job.jobId < 1
    || !Number.isSafeInteger(i.job.ordinal) || i.job.ordinal < 0 || !str(i.job.requestId) || !str(i.client_id) || !str(i.source_id)
    || !str(i.source_incarnation) || !str(i.slug) || !Number.isSafeInteger(i.page_id) || i.page_id < 1 || !str(i.expected_revision)
    || !str(i.version_token) || (i.outcome !== 'complete' && i.outcome !== 'non_extractable') || !Array.isArray(i.facts)) return fail();
  requireUuid(i.job.requestId); requireUuid(i.expected_revision); requireUuid(i.source_incarnation);
  if (i.outcome === 'non_extractable' && i.facts.length) return fail();
  const rows = [...i.facts, i.audit];
  if (!rows.every(f => validFact(f, i.slug))) return fail();
  if (new Set(rows.map(f => f.row_num)).size !== rows.length) return fail();
  return i;
}

/** The native NewFact row (insertFacts' page-scoped shape). */
export function nativeConversationFact(f: FrozenConversationFact, slug: string): NewFact & { row_num: number; source_markdown_slug: string } {
  return { fact: f.fact, kind: f.kind as NewFact['kind'], entity_slug: f.entity_slug, context: f.context,
    ...(f.valid_from ? { valid_from: new Date(f.valid_from) } : {}), source: f.source, source_session: f.source_session,
    confidence: f.confidence, notability: f.notability, embedding: f.embedding ? new Float32Array(f.embedding) : null,
    claim_metric: f.claim_metric, claim_value: f.claim_value, claim_unit: f.claim_unit, claim_period: f.claim_period,
    row_num: f.row_num, source_markdown_slug: slug };
}

/**
 * The private admission port: journals the exact frozen intent under the
 * worker's verified OAuth principal (no handler, no request body). Returns the
 * original row on an identical replay; a different intent under the same
 * request ID is an idempotency conflict (journal rule).
 */
export async function admitConversationFacts(raw: BrainEngine, auth: AuthInfo, requestId: string, intent: ConversationFactsIntent,
  config: GBrainConfig, waitMs = 5000): Promise<WriteRequest> {
  readConversationFactsIntent(intent);
  if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== intent.client_id || auth.sourceId !== intent.source_id) {
    throw new OperationError('permission_denied', 'The worker principal cannot publish these conversation facts.');
  }
  const { persistenceEngine } = await import('./deployment-runtime.ts');
  const engine = persistenceEngine(raw);
  const { submissionAuthority } = await import('./authority.ts');
  const { admitWrite } = await import('./journal.ts');
  const { assertPersistenceAccepting, waitForWrite } = await import('./service.ts');
  assertPersistenceAccepting(engine);
  const ctx = { engine, auth, remote: true, transport: 'http', sourceId: intent.source_id, config, dryRun: false,
    logger: { info() {}, warn() {}, error() {} } } as unknown as OperationContext;
  const authority = { ...await submissionAuthority(ctx, CONVERSATION_FACTS_OPERATION, intent.source_id, intent.source_incarnation, intent.slug),
    databaseOnlyReason: 'relational_state' as const };
  const body = intent as unknown as Record<string, unknown>;
  const row = await admission.run(digest(body), () => admitWrite(engine, { principal: { kind: 'oauth_client', id: intent.client_id },
    operation: CONVERSATION_FACTS_OPERATION, sourceId: intent.source_id, sourceIncarnation: intent.source_incarnation, slug: intent.slug,
    pageId: intent.page_id, requestId, callerIntent: body, intent: body, authority }));
  return waitForWrite(engine, row, config, waitMs);
}

interface JobRow { id: number; name: string; queue: string; submission_authority: Record<string, unknown> | null; }
/** The request is exactly what its protected job's frozen plan and segment records rebuild (job, client, source, page, revision, token, facts). */
async function assertJobBinding(db: BrainEngine, row: WriteRequest, intent: ConversationFactsIntent): Promise<void> {
  const [job] = await db.executeRaw<JobRow>('SELECT id,name,queue,submission_authority FROM minion_jobs WHERE id=$1', [intent.job.jobId]);
  const a = job?.submission_authority;
  if (!job || job.name !== 'autopilot-cycle' || !a || a.requestId !== intent.job.requestId || a.clientId !== row.principal_id
    || a.sourceId !== row.source_id || a.sourceIncarnation !== row.source_incarnation) return fail();
  const { rebuildCfbIntent } = await import('../autopilot-service/worker-phase-conversation-facts.ts');
  const rebuilt = await rebuildCfbIntent(db, { jobId: Number(job.id), requestId: String(a.requestId), task: job.name, queue: job.queue,
    clientId: String(a.clientId), sourceId: String(a.sourceId), sourceIncarnation: String(a.sourceIncarnation), inputDigest: String(a.inputDigest),
    policyDigest: '', generation: '', deadlineAtMs: null }, intent.job.ordinal);
  if (!rebuilt || conversationFactsIntentDigest(rebuilt) !== row.digest) return fail();
}

/** Coordinator preparer: validation outside the publication lock, then one DB-only atomic replace. */
export async function prepareConversationFactsMutation(engine: BrainEngine, row: WriteRequest, _config: GBrainConfig): Promise<PreparedMutation> {
  if (row.operation !== CONVERSATION_FACTS_OPERATION || row.principal_kind !== 'oauth_client' || !row.intent) return fail();
  const intent = readConversationFactsIntent(row.intent);
  if (row.digest !== conversationFactsIntentDigest(intent) || row.slug !== intent.slug || row.page_id !== intent.page_id
    || row.principal_id !== intent.client_id || row.source_id !== intent.source_id || row.source_incarnation !== intent.source_incarnation) return fail();
  const { snapshotVersionToken } = await import('../../commands/extract-conversation-facts.ts');
  const { readSummaryBody } = await import('../conversation-parser/body.ts');
  const { isFactsExtractionEnabled } = await import('../facts/extract.ts');
  const check = async (db: BrainEngine) => {
    await assertJobBinding(db, row, intent);
    if (!(await isFactsExtractionEnabled(db))) throw new OperationError('extraction_disabled', 'facts.extraction_enabled is off; the conversation facts stay unpublished.');
    const snapshot = await db.readPageSnapshot(intent.slug, { sourceId: intent.source_id });
    if (!snapshot || snapshot.page.id !== intent.page_id) throw new OperationError('page_identity_changed', 'The conversation page was deleted or recreated.');
    const v = (snapshot.page.frontmatter as Record<string, unknown> | null)?.visibility;
    if (typeof v === 'string' && v.trim().toLowerCase() === 'private') throw new OperationError('permission_denied', 'A private conversation page is never published from.');
    if (snapshot.revision === intent.expected_revision && snapshotVersionToken(snapshot.page, readSummaryBody(snapshot.page)) !== intent.version_token) return fail();
  };
  await check(engine);
  return { observedRevision: intent.expected_revision, noop: true, validate: check, apply: async tx => {
    // Own rows = this command's provenance AND not a row the page's CURRENT canonical fences project (both sections,
    // compiled exactly as publication compiles them, read under the coordinator's page CAS). A fence that cannot be
    // parsed losslessly refuses the publication (invalid_params): it proves nothing about which rows are canonical.
    const page = await tx.readPageSnapshot(intent.slug, { sourceId: intent.source_id });
    const canonical = compileCanonicalFactRows({ compiled_truth: page?.page.compiled_truth ?? '', timeline: page?.page.timeline ?? '' },
      intent.slug, intent.source_id);
    const canon = new Set(canonical.map(f => `${f.row_num}\u0000${f.fact}`));
    const candidates = await tx.executeRaw<{ id: number; row_num: number | null; fact: string }>(`SELECT id,row_num,fact FROM facts
      WHERE source_id=$1 AND source_markdown_slug=$2 AND source LIKE $3`, [intent.source_id, intent.slug, `${CONVERSATION_FACTS_SOURCE_PREFIX}%`]);
    const own = candidates.filter(r => r.row_num === null || !canon.has(`${Number(r.row_num)}\u0000${r.fact}`)).map(r => Number(r.id));
    if (own.length) await tx.executeRaw('DELETE FROM facts WHERE id=ANY($1::bigint[]) AND source_id=$2', [own, intent.source_id]);
    const n = own.length;
    // Collision-free positions from CONVERSATION_ROW_BASE: skip every row number the index or a canonical fence holds.
    const held = await tx.executeRaw<{ row_num: number }>(`SELECT row_num FROM facts WHERE source_id=$1 AND source_markdown_slug=$2
      AND row_num IS NOT NULL`, [intent.source_id, intent.slug]);
    const used = new Set([...held.map(r => Number(r.row_num)), ...canonical.map(f => f.row_num)]);
    let next = CONVERSATION_ROW_BASE; const positions: number[] = [];
    for (let i = 0; i < intent.facts.length + 1; i++) { while (used.has(next)) next++; positions.push(next); used.add(next); }
    const offset = CONVERSATION_ROW_BASE;
    const rows = [...intent.facts, intent.audit].map(f => nativeConversationFact({ ...f, row_num: positions[f.row_num] }, intent.slug));
    const inserted = await tx.insertFacts(rows, { source_id: intent.source_id }); // gbrain-allow-direct-insert: exact protected journaled conversation backfill (native per-page replace), coordinator publication transaction
    if (inserted.ids.length !== rows.length) throw new OperationError('storage_error', 'The conversation facts were not all indexed.');
    return { status: 'inserted', outcome: intent.outcome, version_token: intent.version_token, facts_inserted: intent.facts.length,
      fact_ids: inserted.ids, replaced: Number(n), row_base: offset, row_nums: positions, job_id: intent.job.jobId, ordinal: intent.job.ordinal };
  } };
}

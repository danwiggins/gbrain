import { sanitizeForJsonb } from '../batch-rows.ts';
import type { BrainEngine } from '../engine.ts';
import type { OperationContext } from '../ops/contract.ts';
import { OperationError } from '../ops/contract.ts';
import { requireWritablePage, validatePageSlug } from '../ops/context.ts';
import type { PageSnapshot } from '../page-state/types.ts';
import { assertPageRevision, PageRevisionConflictError } from '../page-state/types.ts';
import { parseMutationPrecondition, engineMutationPrecondition } from './preconditions.ts';
import type { PreparedMutation } from './coordinator.ts';
import type { SqlEngine, WriteAuthority, WriteRequest } from './model.ts';
import { digest, jsonBytes } from './digest.ts';
import { authorizePageVisibility } from './page-visibility.ts';
import { loadActivePackForWriteVocabulary, packDeclaresLinkType, undeclaredLinkTypeMessage, undeclaredLinkTypeSuggestion } from '../schema-pack/write-vocabulary.ts';

export const MANAGED_LINK_SOURCES = ['markdown', 'frontmatter', 'mentions', 'wikilink-resolved'];
// Two bounded edge states + immutable authority + fixed receipt/effect overhead.
export const DIRECT_LINK_TERMINAL_BYTES = 32_768;
const EDGE_BYTES = 8192;
interface EdgeState { context: string; link_type: string; link_source: string; origin_field: string | null; link_kind: string | null; }
interface EdgeRow extends EdgeState { origin_page_id: number | null; resolution_type: string | null; }
export function isDirectLinkMutation(operation: string): boolean { return operation === 'add_link' || operation === 'remove_link'; }

/** Pre-admission engine conflicts must retain their typed public operation envelope. */
class DirectLinkRevisionConflict extends OperationError {
  readonly expectedRevision: string | null;
  readonly currentRevision: string | null;
  constructor(conflict: PageRevisionConflictError) {
    super(conflict.code, conflict.message, 'Read the current outgoing page and reconcile the link intent before submitting a new request_id.');
    this.expectedRevision = conflict.expectedRevision;
    this.currentRevision = conflict.currentRevision;
    this.detail = JSON.stringify({ expected_revision: this.expectedRevision, current_revision: this.currentRevision });
  }
  override toJSON() {
    return { ...super.toJSON(), expected_revision: this.expectedRevision, current_revision: this.currentRevision };
  }
}
function assertDirectLinkRevision(snapshot: PageSnapshot, p: Record<string, unknown>): void {
  try { assertPageRevision(snapshot, engineMutationPrecondition(parseMutationPrecondition(p))); }
  catch (error) {
    if (error instanceof PageRevisionConflictError) throw new DirectLinkRevisionConflict(error);
    throw error;
  }
}

/** Shape only: a replay must not depend on today's vocabulary or live edge. */
export function validateDirectLinkParams(operation: string, p: Record<string, unknown>, requireRequestId = true): void {
  const precondition = parseMutationPrecondition(p);
  if (requireRequestId && !precondition.request_id) throw new OperationError('invalid_params', 'Direct links require a caller-generated request_id persisted before delivery; reuse it across retries.');
  if (!precondition.expected_revision) throw new OperationError('revision_required', 'Direct links require the revision of the outgoing page actually edited.');
  for (const endpoint of ['from', 'to']) {
    if (typeof p[endpoint] !== 'string') throw new OperationError('invalid_params', `A link requires a ${endpoint} page slug.`);
    validatePageSlug(p[endpoint] as string);
  }
  if (p.context !== undefined && typeof p.context !== 'string') throw new OperationError('invalid_params', 'Link context must be text.');
  if (p.link_type !== undefined && typeof p.link_type !== 'string') throw new OperationError('invalid_params', 'link_type must be text.');
  if (operation === 'remove_link' && (typeof p.link_source !== 'string' || typeof p.link_type !== 'string')) {
    throw new OperationError('invalid_params', 'Link removal requires explicit link_source and link_type (empty string for untyped). Wildcard removal is disabled.', 'Edit canonical origin page content for managed relationships.');
  }
  const provenance = p.link_source === undefined ? 'manual' : p.link_source;
  if (typeof provenance !== 'string' || provenance.length > 64 || !/^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/.test(provenance) || MANAGED_LINK_SOURCES.includes(provenance)) {
    throw new OperationError('invalid_params', 'Direct links require manual or custom kebab-case provenance. Managed relationships must be edited through their canonical origin page.');
  }
  if (jsonBytes({ from: p.from, to: p.to, context: p.context ?? '', link_type: p.link_type ?? '', link_source: provenance }) > EDGE_BYTES) {
    throw new OperationError('request_too_large', 'The direct-link state exceeds the 8192-byte retained-history limit.');
  }
}
export async function validateDirectLinkVocabulary(ctx: OperationContext, operation: string, p: Record<string, unknown>): Promise<void> {
  if (operation === 'add_link' && p.link_type) {
    const pack = await loadActivePackForWriteVocabulary(ctx);
    if (pack && !packDeclaresLinkType(pack, String(p.link_type))) throw new OperationError('invalid_params', undeclaredLinkTypeMessage(String(p.link_type), pack, operation), undeclaredLinkTypeSuggestion(pack));
  }
}
async function readEdge(engine: SqlEngine, sourceId: string, p: Record<string, unknown>): Promise<EdgeState | null> {
  const rows = await engine.executeRaw<EdgeRow>(`SELECT l.context,l.link_type,l.link_source,l.origin_field,l.link_kind,l.origin_page_id,l.resolution_type
    FROM links l JOIN pages f ON f.id=l.from_page_id JOIN pages t ON t.id=l.to_page_id
    WHERE f.source_id=$1 AND f.slug=$2 AND t.source_id=$1 AND t.slug=$3
      AND l.link_type=$4 AND l.link_source=$5 LIMIT 2`, [sourceId, p.from, p.to, p.link_type, p.link_source]);
  if (rows.length > 1 || rows.some(row => row.origin_page_id !== null || row.origin_field !== null || row.link_kind !== null || row.resolution_type !== null)) {
    throw new OperationError('invalid_params', 'This relationship has a canonical origin page. Direct removal/replacement cannot change origin-owned edges.', 'Edit the canonical origin page content instead.');
  }
  if (!rows.length) return null;
  const { origin_page_id: _origin, resolution_type: _resolution, ...state } = rows[0];
  if (jsonBytes(state) > EDGE_BYTES) throw new OperationError('request_too_large', 'Existing edge history exceeds the 8192-byte direct-link limit; no request was admitted.');
  return state;
}

/** Freeze exact identities and historical edge bytes before durable admission. */
export async function normalizeDirectLinkIntent(ctx: OperationContext, operation: string, p: Record<string, unknown>,
  snapshot: PageSnapshot | null, authority: WriteAuthority): Promise<NonNullable<WriteAuthority['directLinkTarget']>> {
  validateDirectLinkParams(operation, p, false);
  p.from = String(p.from).toLowerCase(); p.to = String(p.to).toLowerCase();
  p.link_type = p.link_type ?? ''; p.link_source = p.link_source ?? 'manual'; p.context = sanitizeForJsonb(String(p.context ?? ''));
  if (!snapshot || p.from !== snapshot.page.slug || snapshot.page.deleted_at) throw new OperationError('page_not_found', 'The outgoing link page is not active.');
  assertDirectLinkRevision(snapshot, p);
  await requireWritablePage(ctx, String(p.to), operation, 'to');
  await authorizePageVisibility(ctx.engine, authority, String(p.to));
  const target = await ctx.engine.readPageSnapshot(String(p.to), { sourceId: authority.sourceId });
  if (!target || target.page.deleted_at) throw new OperationError('page_not_found', 'The link target is not active in this source.');
  await validateDirectLinkVocabulary(ctx, operation, p);
  const before = await readEdge(ctx.engine, authority.sourceId, p);
  const after: EdgeState | null = operation === 'remove_link' ? null : {
    context: String(p.context), link_type: String(p.link_type), link_source: String(p.link_source),
    origin_field: null, link_kind: before?.link_kind ?? null,
  };
  if (jsonBytes(after) > EDGE_BYTES) throw new OperationError('request_too_large', 'The direct-link state exceeds the retained-history limit.');
  p.link_before = before; p.link_after = after; p.target_page_id = target.page.id;
  return { slug: target.page.slug, pageId: target.page.id, sourceId: authority.sourceId, sourceIncarnation: authority.sourceIncarnation };
}

/** SQL and the outgoing revision commit atomically with the immutable receipt. */
export async function prepareDirectLinkMutation(engine: BrainEngine, row: WriteRequest): Promise<PreparedMutation> {
  const p = row.intent;
  if (!p || !isDirectLinkMutation(row.operation)) throw new OperationError('storage_error', 'The direct-link request lost its retained intent.');
  validateDirectLinkParams(row.operation, p, false);
  const snapshot = await engine.readPageSnapshot(row.slug, { sourceId: row.source_id });
  if (!snapshot || snapshot.page.id !== row.page_id || snapshot.page.deleted_at) throw new OperationError('page_identity_changed', 'The outgoing page was removed or recreated.');
  assertDirectLinkRevision(snapshot, p);
  const target = row.authority.directLinkTarget;
  if (!target || target.sourceId !== row.source_id || target.sourceIncarnation !== row.source_incarnation || target.slug !== p.to || target.pageId !== p.target_page_id || row.slug !== p.from) throw new OperationError('storage_error', 'The direct-link endpoint identity is invalid.');
  const before = p.link_before as EdgeState | null;
  const after = p.link_after as EdgeState | null;
  if (jsonBytes(before) > EDGE_BYTES || jsonBytes(after) > EDGE_BYTES) throw new OperationError('storage_error', 'The retained direct-link history exceeds its bound.');
  const noop = digest(before) === digest(after);
  const validate = async (tx: BrainEngine) => {
    await authorizePageVisibility(tx, row.authority, target.slug);
    const live = await tx.readPageSnapshot(target.slug, { sourceId: row.source_id });
    if (!live || live.page.id !== target.pageId || live.page.deleted_at) throw new OperationError('page_identity_changed', 'The accepted link target was removed or recreated.');
    if (digest(await readEdge(tx, row.source_id, p)) !== digest(before)) throw new OperationError('revision_conflict', 'The relationship changed after its original intent was accepted.');
  };
  return { observedRevision: snapshot.revision, noop, additionalPageKeys: [{ sourceId: row.source_id, slug: target.slug }], validate,
    apply: async tx => {
      if (!noop) {
        const opts = { fromSourceId: row.source_id, toSourceId: row.source_id, originSourceId: row.source_id };
        if (row.operation === 'add_link') await tx.addLink(row.slug, target.slug, String(p.context), String(p.link_type), String(p.link_source), undefined, undefined, opts);
        else if (await tx.removeLink(row.slug, target.slug, String(p.link_type), String(p.link_source), opts) !== 1) throw new OperationError('revision_conflict', 'The accepted relationship changed.');
        if (digest(await readEdge(tx, row.source_id, p)) !== digest(after)) throw new OperationError('storage_error', 'The committed relationship did not match its retained intent.');
        await tx.executeRaw('UPDATE pages SET knowledge_revision=gen_random_uuid() WHERE id=$1 AND source_id=$2', [row.page_id, row.source_id]);
      }
      return { status: noop ? 'skipped' : 'ok', noop, from: row.slug, to: target.slug, source_id: row.source_id,
        ...(row.operation === 'remove_link' ? { removed: noop ? 0 : 1 } : {}),
        relationship: { from_page_id: row.page_id, to_page_id: target.pageId, source_incarnation: row.source_incarnation,
          previous_revision: snapshot.revision, before, after, digest: digest(after) } };
    } };
}

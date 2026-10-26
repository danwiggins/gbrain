/** Actual HTTP link cases; bootstrap is explicitly separate operator fixture work. */
import { expect } from 'bun:test';
import { join, resolve, sep } from 'node:path';
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import { withCoordinatedWrite } from '../../src/core/persistence/context.ts';
import type { EngineConfig } from '../../src/core/types.ts';
import type { BrainEngine } from '../../src/core/engine.ts';
import { randomUUID } from 'node:crypto';

const originFrom = 'qualification/origin-from';
const originTo = 'qualification/origin-to';
const originOwner = 'qualification/foreign-origin';
const originContext = 'Synthetic operator-owned relationship';
const protectedSource = 'origin-probe';
const syntheticDatabases = new Set([
  'postgresql://postgres:qualification-only@qualification-postgres:5432/gbrain_qualification_test',
  'postgresql://postgres:qualification-only@qualification-pooler:5432/gbrain_qualification_test',
]);
type Call = (token: string, name: string, args?: Record<string, unknown>) => Promise<any>;
export interface HttpLinkEvidence {
  committed: { request_id: string; operation: 'add_link' | 'remove_link'; principal: 'a' | 'b'; revision: string; before: unknown; after: unknown }[];
  refused_request_ids: string[];
  outgoing_slug: string;
  outgoing_revision: string;
  target_slug: string;
  target_revision: string;
}
function payload(result: any): any {
  expect(result.content?.[0]?.type).toBe('text');
  return JSON.parse(result.content[0].text);
}

/** Bootstrap an otherwise uncreatable legacy origin-owned edge, before HTTP starts.
 * This arranges isolated native data; it grants no ordinary principal authority.
 */
export async function seedSyntheticOriginOwnedLink(config: EngineConfig, home: string): Promise<void> {
  if (config.engine === 'pglite') {
    const root = resolve(join(home, '.gbrain')) + sep;
    if (!config.database_path || !resolve(config.database_path).startsWith(root)) throw new Error('Origin fixture requires its private synthetic datastore');
  } else if (config.engine !== 'postgres' || !config.database_url || !syntheticDatabases.has(config.database_url)) {
    throw new Error('Origin fixture accepts only the disposable HTTP qualification database');
  }
  const operator = await createOperatorEngine(config);
  await operator.connect(config);
  try {
    await operator.transaction(tx => withCoordinatedWrite(tx, ['default', 'neighboring'], async () => {
      for (const [sourceId, slug] of [['default', originFrom], ['default', originTo], ['neighboring', originOwner]]) {
        await tx.putPage(slug, { type: 'note', title: slug, compiled_truth: `Synthetic bootstrap page ${sourceId}/${slug}` }, { sourceId });
      }
      await tx.addLink(originFrom, originTo, originContext, '', protectedSource, originOwner, 'related', {
        fromSourceId: 'default', toSourceId: 'default', originSourceId: 'neighboring',
      });
    }));
  } finally { await operator.disconnect(); }
}

export async function qualifyAuthenticatedHttpLinks(call: Call, a: string, b: string): Promise<HttpLinkEvidence> {
  const successful = async (token: string, operation: string, args: Record<string, unknown>) => {
    const result = await call(token, operation, args);
    expect(result.isError).not.toBe(true);
    return payload(result);
  };
  const refused: string[] = [];
  const denied = async (token: string, operation: string, args: Record<string, unknown>, code: string) => {
    const result = await call(token, operation, args);
    const body = payload(result);
    if (result.isError !== true || body.error !== code) {
      console.error('HTTP_LINK_UNEXPECTED_ERROR', JSON.stringify({ operation, expected_error: code, actual_error: body.error,
        message: typeof body.message === 'string' ? body.message.slice(0, 500) : undefined }));
    }
    expect(result.isError).toBe(true);
    expect(body.error).toBe(code);
    if (typeof args.request_id === 'string') refused.push(args.request_id);
  };
  const from = 'qualification/link-from';
  const to = 'qualification/link-to';
  const outgoing = await successful(a, 'put_page', { slug: from, content: 'Outgoing page for authenticated manual relationship', request_id: randomUUID(), source_id: 'default' });
  const target = await successful(a, 'put_page', { slug: to, content: 'Target page for authenticated manual relationship', request_id: randomUUID(), source_id: 'default' });
  expect(outgoing.state).toBe('committed'); expect(target.state).toBe('committed');
  const add = { from, to, context: 'First authenticated edge context', link_type: '', link_source: 'manual', expected_revision: outgoing.revision, request_id: randomUUID() };
  const created = await successful(a, 'add_link', add);
  expect(created.state).toBe('committed'); expect(created.revision).not.toBe(outgoing.revision);
  expect(created.relationship).toMatchObject({ before: null, after: { context: add.context, link_source: 'manual', link_type: '' } });
  expect((await successful(a, 'get_page', { slug: from })).revision).toBe(created.revision);
  expect((await successful(a, 'get_page', { slug: to })).revision).toBe(target.revision);
  await denied(a, 'add_link', { ...add, context: 'Stale replacement must not publish', request_id: randomUUID() }, 'revision_conflict');
  const changedIntent = await call(a, 'add_link', { ...add, context: 'Changed same-key intent' });
  expect(changedIntent.isError).toBe(true); expect(payload(changedIntent).error).toBe('idempotency_conflict');
  expect((await successful(a, 'add_link', add)).revision).toBe(created.revision);
  const update = { ...add, context: 'Second authenticated edge context', expected_revision: created.revision, request_id: randomUUID() };
  const updated = await successful(b, 'add_link', update);
  expect(updated.state).toBe('committed'); expect(updated.revision).not.toBe(created.revision);
  expect(updated.relationship).toMatchObject({ before: { context: add.context }, after: { context: update.context } });
  const removal = { from, to, link_type: '', link_source: 'manual', expected_revision: updated.revision, request_id: randomUUID() };
  await denied(a, 'remove_link', { ...removal, expected_revision: created.revision, request_id: randomUUID() }, 'revision_conflict');
  expect((await successful(a, 'add_link', add)).revision).toBe(created.revision);
  const current = await successful(b, 'get_links', { slug: from });
  expect(current).toHaveLength(1); expect(current[0].context).toBe(update.context);
  const removed = await successful(b, 'remove_link', removal);
  expect(removed.state).toBe('committed'); expect(removed.removed).toBe(1);
  expect(removed.relationship).toMatchObject({ before: { context: update.context }, after: null });
  expect((await successful(b, 'remove_link', removal)).revision).toBe(removed.revision);
  expect((await successful(a, 'add_link', add)).revision).toBe(created.revision);
  expect(await successful(b, 'get_links', { slug: from })).toHaveLength(0);
  expect((await successful(b, 'get_page', { slug: from })).revision).toBe(removed.revision);
  expect((await successful(b, 'get_page', { slug: to })).revision).toBe(target.revision);
  const base = { from, to, expected_revision: removed.revision };
  // Missing keys and omitted edge selectors are rejected over actual HTTP.
  await denied(a, 'add_link', base, 'invalid_params');
  await denied(a, 'remove_link', { ...base, link_type: '', link_source: 'manual' }, 'invalid_params');
  await denied(a, 'remove_link', { ...base, request_id: randomUUID() }, 'invalid_params');
  await denied(a, 'remove_link', { ...base, link_source: 'manual', request_id: randomUUID() }, 'invalid_params');
  await denied(a, 'remove_link', { ...base, link_type: '', request_id: randomUUID() }, 'invalid_params');
  await denied(a, 'remove_link', { ...base, link_type: '', link_source: '*', request_id: randomUUID() }, 'invalid_params');
  for (const provenance of ['markdown', 'frontmatter', 'mentions', 'wikilink-resolved']) {
    for (const operation of ['add_link', 'remove_link']) {
      await denied(a, operation, { ...base, link_type: '', link_source: provenance, request_id: randomUUID() }, 'invalid_params');
    }
  }
  for (const operation of ['add_link', 'remove_link']) {
    await denied(a, operation, { ...base, to: 'qualification/neighbor', link_type: '', link_source: 'manual', request_id: randomUUID() }, 'page_not_found');
    await denied(b, operation, { ...base, to: 'qualification/neighbor', link_type: '', link_source: 'manual', request_id: randomUUID() }, 'permission_denied');
    await denied(b, operation, { ...base, source_id: 'neighboring', link_type: '', link_source: 'manual', request_id: randomUUID() }, 'permission_denied');
  }
  // The authorized edge remains visible; A's foreign origin identity is redacted, while B's federated grant resolves it.
  const originBefore = await successful(b, 'get_page', { slug: originOwner });
  const fromBefore = await successful(b, 'get_page', { slug: originFrom });
  const redactedReply = await call(a, 'get_links', { slug: originFrom });
  expect(redactedReply.isError).not.toBe(true);
  expect(JSON.stringify(redactedReply)).not.toContain(originOwner);
  expect(JSON.stringify(redactedReply)).not.toContain('neighboring');
  const redacted = payload(redactedReply);
  expect(redacted).toHaveLength(1);
  expect(redacted[0]).toMatchObject({ from_slug: originFrom, from_source_id: 'default', to_slug: originTo, to_source_id: 'default', link_source: protectedSource, context: originContext });
  expect(redacted[0].origin_slug ?? null).toBeNull();
  expect(redacted[0].origin_source_id ?? null).toBeNull();
  const redactedIncomingReply = await call(a, 'get_backlinks', { slug: originTo });
  expect(redactedIncomingReply.isError).not.toBe(true);
  expect(JSON.stringify(redactedIncomingReply)).not.toContain(originOwner);
  expect(JSON.stringify(redactedIncomingReply)).not.toContain('neighboring');
  const redactedIncoming = payload(redactedIncomingReply);
  expect(redactedIncoming).toHaveLength(1);
  expect(redactedIncoming[0]).toMatchObject({ from_slug: originFrom, from_source_id: 'default', to_slug: originTo, to_source_id: 'default', context: originContext });
  expect(redactedIncoming[0].origin_slug ?? null).toBeNull();
  expect(redactedIncoming[0].origin_source_id ?? null).toBeNull();
  const protectedBefore = await successful(b, 'get_links', { slug: originFrom });
  expect(protectedBefore).toHaveLength(1);
  expect(protectedBefore[0]).toMatchObject({ link_source: protectedSource, origin_slug: originOwner, origin_source_id: 'neighboring', context: originContext });
  const protectedIncoming = await successful(b, 'get_backlinks', { slug: originTo });
  expect(protectedIncoming).toHaveLength(1);
  expect(protectedIncoming[0]).toMatchObject({ origin_slug: originOwner, origin_source_id: 'neighboring', context: originContext });
  for (const token of [a, b]) for (const operation of ['add_link', 'remove_link']) {
    await denied(token, operation, { from: originFrom, to: originTo, link_type: '', link_source: protectedSource, expected_revision: fromBefore.revision, request_id: randomUUID() }, 'invalid_params');
  }
  expect(await successful(b, 'get_links', { slug: originFrom })).toEqual(protectedBefore);
  expect(await successful(a, 'get_links', { slug: originFrom })).toEqual(redacted);
  expect(await successful(a, 'get_backlinks', { slug: originTo })).toEqual(redactedIncoming);
  expect(await successful(b, 'get_backlinks', { slug: originTo })).toEqual(protectedIncoming);
  expect((await successful(b, 'get_page', { slug: originFrom })).revision).toBe(fromBefore.revision);
  expect((await successful(b, 'get_page', { slug: originOwner })).revision).toBe(originBefore.revision);
  expect((await successful(b, 'get_page', { slug: from })).revision).toBe(removed.revision);
  expect((await successful(b, 'get_page', { slug: to })).revision).toBe(target.revision);
  return {
    committed: [
      { request_id: add.request_id, operation: 'add_link', principal: 'a', revision: created.revision, before: null, after: created.relationship.after },
      { request_id: update.request_id, operation: 'add_link', principal: 'b', revision: updated.revision, before: updated.relationship.before, after: updated.relationship.after },
      { request_id: removal.request_id, operation: 'remove_link', principal: 'b', revision: removed.revision, before: removed.relationship.before, after: null },
    ],
    refused_request_ids: refused, outgoing_slug: from, outgoing_revision: removed.revision,
    target_slug: to, target_revision: target.revision,
  };
}

export async function auditRetainedHttpLinks(engine: BrainEngine, evidence: HttpLinkEvidence, principalA: string, principalB: string): Promise<void> {
  const rows = await engine.executeRaw<any>('SELECT request_id,principal_kind,principal_id,operation,source_id,slug,state,outcome FROM persistence_requests WHERE request_id=ANY($1::uuid[])', [evidence.committed.map(row => row.request_id)]);
  expect(rows).toHaveLength(3);
  for (const expected of evidence.committed) {
    const row = rows.find(row => row.request_id === expected.request_id);
    expect(row).toMatchObject({ principal_kind: 'oauth_client', principal_id: expected.principal === 'a' ? principalA : principalB,
      operation: expected.operation, source_id: 'default', slug: evidence.outgoing_slug, state: 'committed' });
    expect(row.outcome.revision).toBe(expected.revision);
    expect(row.outcome.relationship).toMatchObject({ before: expected.before, after: expected.after });
  }
  expect(await engine.executeRaw('SELECT request_id FROM persistence_requests WHERE request_id=ANY($1::uuid[])', [evidence.refused_request_ids])).toHaveLength(0);
  expect(await engine.getLinks(evidence.outgoing_slug, { sourceId: 'default' })).toHaveLength(0);
  expect((await engine.readPageSnapshot(evidence.outgoing_slug, { sourceId: 'default' }))!.revision).toBe(evidence.outgoing_revision);
  expect((await engine.readPageSnapshot(evidence.target_slug, { sourceId: 'default' }))!.revision).toBe(evidence.target_revision);
  const protectedEdges = await engine.getLinks(originFrom, { sourceIds: ['default', 'neighboring'] });
  expect(protectedEdges).toHaveLength(1);
  expect(protectedEdges[0]).toMatchObject({ origin_slug: originOwner, origin_source_id: 'neighboring', link_source: protectedSource, context: originContext });
}

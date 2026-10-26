/** Real native OAuth/MCP source-conditional tags; explicitly invoked qualification. */
import { expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { appendFileSync, closeSync, fsyncSync, mkdtempSync, openSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { PostgresEngine } from '../../src/core/postgres-engine.ts';
import { intentDigest } from '../../src/core/persistence/journal.ts';
import { operationsByName } from '../../src/core/operations.ts';
import { normalizeOptionalParams } from '../../src/mcp/validate-params.ts';
import { BASE, NativeFixture, backendConfig, fixtureEnv, runtime, type ContentClient } from '../schema/native-fixture.ts';

const BOOTSTRAP = 'synthetic-schema-qualification-admin-only-0123456789abcdef';
const SLUG = 'tag-qualification/shared';
type Call = { actor: string; operation: string; params: Record<string, unknown> };

test('actual OAuth tags bind source/revision, preserve original replay and reject rescope', async () => {
  const home = mkdtempSync(join(tmpdir(), 'source-bound-tags-http-'));
  const native = new NativeFixture(home, fixtureEnv(home));
  const { backend, database } = backendConfig();
  const calls: Call[] = [], refused: string[] = [], expected: { id: string; actor: string; source: string; operation: string; state: string; revision?: string }[] = [];
  const persist = (actor: string, operation: string, params: Record<string, unknown>) => {
    calls.push({ actor, operation, params });
    appendFileSync(native.journal, JSON.stringify({ actor, operation, params }) + '\n');
    const fd = openSync(native.journal, 'a'); try { fsyncSync(fd); } finally { closeSync(fd); }
  };
  const invoke = async (client: ContentClient, operation: string, params: Record<string, unknown>) => {
    persist(client.id, operation, params);
    let reply = await native.call(client, operation, params);
    if (reply.body.error === 'write_pending') {
      for (let index = 0; index < 100; index++) {
        await Bun.sleep(100);
        const status = await native.call(client, 'get_write_request', { request_id: params.request_id });
        if (['committed', 'conflict', 'failed', 'cancelled'].includes(status.body.state)) {
          // Recover the actual mutation envelope using identical original input.
          reply = await native.call(client, operation, params); break;
        }
      }
    }
    return reply;
  };
  const committed = async (client: ContentClient, source: string, operation: string, args: Record<string, unknown>) => {
    const params = { ...args, request_id: randomUUID() };
    const reply = await invoke(client, operation, params);
    expect(reply.result.isError).not.toBe(true); expect(reply.body.state).toBe('committed');
    expected.push({ id: params.request_id, actor: client.id, source, operation, state: 'committed', revision: reply.body.revision });
    return { body: reply.body, params };
  };
  const denied = async (client: ContentClient, operation: string, args: Record<string, unknown>, code: string) => {
    const params = { ...args, request_id: randomUUID() };
    const reply = await invoke(client, operation, params);
    expect(reply.result.isError).toBe(true); expect(reply.body.error).toBe(code); refused.push(params.request_id);
  };
  try {
    native.cli(['init', ...(backend === 'pglite' ? ['--pglite'] : ['--url', database!]), '--no-embedding', '--non-interactive']);
    expect(JSON.parse(native.cli(['sources', 'writer', 'activate', '--confirm-quiesced', '--json'])).enabled).toBe(true);
    native.cli(['sources', 'add', 'neighboring']);
    const credentials = ['tag-owner', 'tag-editor', 'tag-neighbor'].map(name => native.register(name));
    native.cli(['auth', 'rescope-client', credentials[0].id, '--federated-read', 'default,neighboring']);
    native.cli(['auth', 'rescope-client', credentials[2].id, '--source', 'neighboring', '--federated-read', 'neighboring']);
    await native.start();
    const [a, b, c] = await Promise.all(credentials.map(client => native.mint(client)));
    const who = await native.read(a, 'whoami');
    expect(who.source_id).toBe('default'); expect([...who.federated_read].sort()).toEqual(['default', 'neighboring']);
    const catalogResponse = await fetch(BASE + '/mcp', { method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream', Authorization: `Bearer ${a.token}` },
      body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/list', params: {} }) });
    expect(catalogResponse.status).toBe(200);
    const catalogText = (await catalogResponse.text()).trim();
    const catalog = JSON.parse(catalogText.startsWith('{') ? catalogText : catalogText.split('\n').filter(line => line.startsWith('data:')).at(-1)!.slice(5));
    for (const operation of ['add_tag', 'remove_tag']) {
      const schema = catalog.result.tools.find((tool: any) => tool.name === operation).inputSchema;
      expect(schema.properties.source_id.type).toBe('string');
      expect(schema.properties.expected_revision.type).toBe('string');
      expect(schema.properties.force).toBeUndefined();
      expect(schema.required).toContain('request_id');
    }

    const page = await committed(a, 'default', 'put_page', { slug: SLUG, content: 'Default source content', source_id: 'default' });
    const neighbor = await committed(c, 'neighboring', 'put_page', { slug: SLUG, content: 'Neighbor source content', source_id: 'neighboring' });
    expect((await native.read(a, 'get_page', { slug: SLUG, source_id: 'neighboring' })).compiled_truth).toContain('Neighbor source content');
    const tag = await committed(a, 'default', 'add_tag', { slug: SLUG, tag: 'conditional', source_id: 'default', expected_revision: page.body.revision });
    const removal = await committed(a, 'default', 'remove_tag', { slug: SLUG, tag: 'conditional', source_id: 'default', expected_revision: tag.body.revision });
    expect(removal.body.revision).not.toBe(tag.body.revision);
    expect((await invoke(a, 'add_tag', tag.params)).body.revision).toBe(tag.body.revision);
    const changed = await invoke(a, 'add_tag', { ...tag.params, expected_revision: removal.body.revision });
    expect(changed.result.isError).toBe(true); expect(changed.body.error).toBe('idempotency_conflict');
    const legacy = await committed(a, 'default', 'add_tag', { slug: SLUG, tag: 'legacy-omitted-source' });
    const changedLegacy = await invoke(a, 'add_tag', { ...legacy.params, source_id: 'default' });
    expect(changedLegacy.body.error).toBe('idempotency_conflict');
    for (const operation of ['add_tag', 'remove_tag']) {
      for (const dry_run of [false, true]) {
        for (const source_id of [null, '', 7, '__all__']) await denied(a, operation, { slug: SLUG, tag: 'refused', source_id, dry_run }, 'invalid_params');
        for (const expected_revision of [null, '', 'not-a-revision']) await denied(a, operation, { slug: SLUG, tag: 'refused', expected_revision, dry_run }, 'invalid_params');
        await denied(a, operation, { slug: SLUG, tag: 'refused', source_id: 'neighboring', dry_run }, 'permission_denied');
      }
      const slug = 'tag-qualification/stale-' + operation.replace('_', '-');
      const original = await committed(a, 'default', 'put_page', { slug, content: 'Original predecessor content', source_id: 'default' });
      const newer = await committed(b, 'default', 'put_page', { slug, content: 'Intervening content must survive', source_id: 'default', expected_revision: original.body.revision });
      const stale = { slug, tag: 'must-not-merge', source_id: 'default', expected_revision: original.body.revision, request_id: randomUUID() };
      const pair = { expected_revision: original.body.revision, current_revision: newer.body.revision };
      const result = await invoke(a, operation, stale);
      expect(result.result.isError).toBe(true); expect(result.body.error).toBe('revision_conflict');
      expect(result.body).toMatchObject(pair); expect(result.body.write_request.state).toBe('conflict');
      expect(result.body.write_request.outcome.revision_conflict).toEqual(pair);
      const status = await native.read(a, 'get_write_request', { request_id: stale.request_id });
      expect(status.state).toBe('conflict'); expect(status.outcome.revision_conflict).toEqual(pair);
      const replay = await invoke(a, operation, stale);
      expect(replay.body.write_request.outcome.revision_conflict).toEqual(pair);
      expected.push({ id: stale.request_id, actor: a.id, source: 'default', operation, state: 'conflict' });
      expect((await native.read(a, 'get_page', { slug, source_id: 'default' })).revision).toBe(newer.body.revision);
    }
    const chain = await committed(a, 'default', 'put_page', { slug: 'tag-qualification/chain', content: 'Conditioned chain', source_id: 'default' });
    const chainedTag = await committed(a, 'default', 'add_tag', { slug: 'tag-qualification/chain', tag: 'chain-tag', source_id: 'default', expected_revision: chain.body.revision });
    await committed(a, 'default', 'add_link', { from: 'tag-qualification/chain', to: SLUG, link_type: '', link_source: 'tag-qualification', source_id: 'default', expected_revision: chainedTag.body.revision });

    const login = await fetch(BASE + '/admin/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ token: BOOTSTRAP }) });
    expect(login.status).toBe(200); const cookie = login.headers.get('set-cookie')!.split(';')[0]; await login.text();
    const rescope = async (sourceId: string) => {
      const response = await fetch(BASE + '/admin/api/rescope-client', { method: 'POST', headers: { 'Content-Type': 'application/json', Cookie: cookie },
        body: JSON.stringify({ clientId: a.id, sourceId, federatedRead: ['default', 'neighboring'] }) });
      expect(response.status).toBe(200); await response.text();
    };
    // Real rescope after whoami: explicit old source rejects, never retargets.
    await rescope('neighboring');
    expect((await native.read(a, 'whoami')).source_id).toBe('neighboring');
    for (const operation of ['add_tag', 'remove_tag']) await denied(a, operation, { slug: SLUG, tag: 'wrong-source', source_id: 'default', expected_revision: legacy.body.revision }, 'permission_denied');
    const hiddenReplay = await invoke(a, 'add_tag', legacy.params);
    expect(hiddenReplay.body.error).toBe('permission_denied');
    const rescoped = await committed(a, 'neighboring', 'add_tag', { slug: SLUG, tag: 'neighbor-only', source_id: 'neighboring', expected_revision: neighbor.body.revision });
    await committed(a, 'neighboring', 'remove_tag', { slug: SLUG, tag: 'neighbor-only', source_id: 'neighboring', expected_revision: rescoped.body.revision });
    await rescope('default');
    expect((await invoke(a, 'add_tag', legacy.params)).body.revision).toBe(legacy.body.revision);
    await native.stop();
    const config = JSON.parse(readFileSync(join(home, '.gbrain/config.json'), 'utf8'));
    const engine = backend === 'pglite' ? new PGLiteEngine() : new PostgresEngine(); await engine.connect(config);
    try {
      const rows = await engine.executeRaw<any>('SELECT * FROM persistence_requests WHERE principal_kind=$1 AND principal_id=ANY($2::text[])', ['oauth_client', [a.id, b.id, c.id]]);
      expect(rows).toHaveLength(expected.length);
      for (const item of expected) {
        const row = rows.find(row => row.request_id === item.id)!;
        expect(row).toMatchObject({ principal_id: item.actor, source_id: item.source, operation: item.operation, state: item.state });
        const original = calls.find(call => call.params.request_id === item.id)!;
        // The journal binds dispatch-normalized input. Raw original wire is
        // retained separately above: e.g. add_link link_type:'' is an absent
        // optional string, whereas supplied tag source/revision never vanish.
        const callerIntent = { ...normalizeOptionalParams(operationsByName[item.operation], original.params) };
        delete callerIntent.request_id;
        const slug = String(callerIntent.slug ?? callerIntent.from);
        expect(row.digest).toBe(intentDigest({ operation: item.operation, sourceId: item.source, slug, callerIntent }));
        if (item.operation === 'add_tag' || item.operation === 'remove_tag') {
          expect(row.intent.source_id).toBe(original.params.source_id);
          expect(row.intent.expected_revision).toBe(original.params.expected_revision);
        }
        if (item.revision) expect(row.outcome.revision).toBe(item.revision);
        if (item.state === 'conflict') {
          expect(row.intent.expected_revision).toBe(original.params.expected_revision);
          expect(row.outcome.revision_conflict.expected_revision).toBe(original.params.expected_revision);
        }
      }
      expect(await engine.executeRaw('SELECT request_id FROM persistence_requests WHERE request_id=ANY($1::uuid[])', [refused])).toHaveLength(0);
      expect(await engine.getTags(SLUG, { sourceId: 'default' })).toEqual(['legacy-omitted-source']);
      expect(await engine.getTags(SLUG, { sourceId: 'neighboring' })).toEqual([]);
      expect((await engine.getPage(SLUG, { sourceId: 'neighboring' }))!.compiled_truth).toContain('Neighbor source content');
      console.log('SOURCE_BOUND_TAG_HTTP_QUALIFICATION', JSON.stringify({ backend, runtime, native_oauth: true, helper_injection: false,
        retained_receipts: rows.length, durable_conflicts: rows.filter(row => row.state === 'conflict').length,
        malformed_or_foreign_refusals: refused.length, explicit_source: true, predecessor_revision_chain: true,
        no_stale_semantic_refresh: true, identical_original_replay: true, actual_admin_rescope: true, production_gates_passed: [] }));
    } finally { await engine.disconnect(); }
  } finally { await native.stop(); rmSync(home, { recursive: true, force: true }); }
}, 300_000);

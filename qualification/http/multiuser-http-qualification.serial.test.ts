/** Actual native HTTP/OAuth qualification. Must run through the approved isolated qualification launchers. */
import { test, expect } from 'bun:test';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { operations } from '../../src/core/operations.ts';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { PostgresEngine } from '../../src/core/postgres-engine.ts';
import { keylessBrainEnv } from '../../test/helpers/provider-env.ts';

import { qualificationRuntime as runtime } from './native-runtime.ts';
import { qualificationDatabase } from './native-database.ts';
import { seedSyntheticOriginOwnedLink, qualifyAuthenticatedHttpLinks, auditRetainedHttpLinks } from './link-cases.ts';

const BASE = 'http://127.0.0.1:19871';
const BOOTSTRAP = 'synthetic-qualification-admin-only-0123456789abcdef';
const { backend: BACKEND, url: DATABASE } = qualificationDatabase;
const headers = { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' };
function rpcBody(text: string): any {
  const value = text.trim();
  if (value.startsWith('{')) return JSON.parse(value);
  const lines = value.split('\n').filter(line => line.startsWith('data:'));
  if (!lines.length) throw new Error(`Missing JSON-RPC payload: ${value.slice(0, 200)}`);
  return JSON.parse(lines.at(-1)!.slice(5));
}
function decoded(result: any): any {
  expect(result.content?.[0]?.type).toBe('text');
  return JSON.parse(result.content[0].text);
}

async function stopServer(server: ChildProcess): Promise<void> {
  if (server.exitCode !== null || server.signalCode !== null) return;
  const stopped = once(server, 'exit');
  const timeout = setTimeout(() => server.kill('SIGKILL'), 10_000);
  try { server.kill('SIGTERM'); await stopped; } finally { clearTimeout(timeout); }
}

test('native client_credentials HTTP contract, authorization, attribution and revocation', async () => {
  const home = mkdtempSync(join(tmpdir(), 'gbrain-native-http-qualification-'));
  const env = keylessBrainEnv(process.env, home, {
    DATABASE_URL: DATABASE, GBRAIN_DATABASE_URL: DATABASE, GBRAIN_REMOTE_CLIENT_SECRET: undefined,
    GBRAIN_DISABLE_DIRECT_POOL: BACKEND === 'pglite' ? undefined : '1',
    GBRAIN_DIRECT_DATABASE_URL: undefined,
    GBRAIN_MCP_FORCE_SURFACE: undefined, GBRAIN_ADMIN_BOOTSTRAP_TOKEN: BOOTSTRAP,
  });
  let server: ChildProcess | undefined;
  let logs = '';
  const clients: { id: string; secret: string }[] = [];
  const cli = (args: string[]) => {
    const child = spawnSync(runtime.executable, [...runtime.prefix, ...args], {
      cwd: process.cwd(), env, encoding: 'utf8', timeout: 90_000,
    });
    if (child.status !== 0) throw new Error(`Native CLI ${args[0]} failed: ${child.stderr.slice(-1800)}`);
    return child.stdout;
  };
  const rpc = async (token: string, method: string, params: any = {}) => {
    const response = await fetch(`${BASE}/mcp`, { method: 'POST',
      headers: { ...headers, Authorization: `Bearer ${token}` },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
    });
    expect(response.status).toBe(200);
    const body = rpcBody(await response.text());
    expect(body.error).toBeUndefined();
    return body.result;
  };
  const call = (token: string, name: string, args: any = {}) => rpc(token, 'tools/call', { name, arguments: args });
  const mint = async (client: { id: string; secret: string }, scope = 'read write') => {
    const response = await fetch(`${BASE}/token`, { method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ grant_type: 'client_credentials', client_id: client.id,
        client_secret: client.secret, scope }),
    });
    expect(response.status).toBe(200);
    const body: any = await response.json();
    expect(body.token_type.toLowerCase()).toBe('bearer');
    expect(body.scope.split(' ').sort()).toEqual(scope.split(' ').sort());
    return body.access_token as string;
  };
  try {
    cli(['init', ...(BACKEND === 'pglite' ? ['--pglite'] : ['--url', DATABASE!]), '--no-embedding', '--non-interactive']);
    const configured = JSON.parse(readFileSync(join(home, '.gbrain', 'config.json'), 'utf8'));
    expect(configured.engine).toBe(BACKEND === 'pglite' ? 'pglite' : 'postgres');
    if (BACKEND !== 'pglite') expect(configured.database_url).toBe(DATABASE);
    const activation = JSON.parse(cli(['sources', 'writer', 'activate', '--confirm-quiesced', '--json']));
    expect(activation.enabled).toBe(true);
    cli(['sources', 'add', 'neighboring']);
    await seedSyntheticOriginOwnedLink(configured, home);
    for (const name of ['content-a', 'content-b', 'operator-fixture', 'service-fixture']) {
      const output = cli(['auth', 'register-client', `qualification-${name}`,
        '--grant-types', 'client_credentials', '--scopes', name === 'operator-fixture' ? 'admin' : 'read write',
        '--source', name === 'operator-fixture' ? 'neighboring' : 'default',
        '--federated-read', name === 'content-b' ? 'default,neighboring' : name === 'operator-fixture' ? 'neighboring' : 'default',
        '--token-endpoint-auth-method', 'client_secret_post']);
      const id = output.match(/Client ID:\s+(\S+)/)?.[1];
      const secret = output.match(/Client Secret:\s+(\S+)/)?.[1];
      if (!id || !secret) throw new Error('Native CLI did not yield client credentials');
      clients.push({ id, secret });
      cli(['auth', 'rescope-client', id, '--surface', 'full', ...(name === 'service-fixture'
        ? ['--allowed-operations', 'whoami,put_page,get_write_request,list_write_requests'] : [])]);
    }
    server = spawn(runtime.executable, [...runtime.prefix, 'serve', '--http',
      '--bind', '127.0.0.1', '--port', '19871', '--public-url', BASE, '--surface', 'full'],
      { cwd: process.cwd(), env, stdio: ['ignore', 'pipe', 'pipe'] });
    server.stderr?.on('data', chunk => { logs = (logs + chunk.toString()).slice(-8000); });
    let ready = false;
    for (let i = 0; i < 120; i++) {
      if (server.exitCode !== null) throw new Error(`Server exited before readiness: ${logs}`);
      try { if ((await fetch(`${BASE}/health`)).ok) { ready = true; break; } } catch {}
      await Bun.sleep(250);
    }
    if (!ready) throw new Error(`Server readiness failed: ${logs}`);
    const health: any = await (await fetch(`${BASE}/health`)).json();
    expect(health.engine).toBe(BACKEND === 'pglite' ? 'pglite' : 'postgres');
    const [a, b, operator] = await Promise.all([mint(clients[0]), mint(clients[1]), mint(clients[2], 'admin')]);
    expect(clients[0].id).not.toBe(clients[1].id);
    const whoA = decoded(await call(a, 'whoami'));
    const whoB = decoded(await call(b, 'whoami'));
    expect(whoA.client_id).toBe(clients[0].id);
    expect(whoB.client_id).toBe(clients[1].id);
    expect(whoA.transport).toBe('oauth');
    expect(whoA.source_id).toBe('default');
    expect(whoA.federated_read).toEqual(['default']);
    const initialized = await rpc(a, 'initialize', { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 'qualification', version: '1' } });
    expect(initialized.protocolVersion).toBe('2025-03-26');
    console.log('NATIVE_INITIALIZE', JSON.stringify({ protocolVersion: initialized.protocolVersion, serverInfo: initialized.serverInfo }));
    console.log('NATIVE_WHOAMI', JSON.stringify({ transport: whoA.transport, scopes: whoA.scopes, source_id: whoA.source_id, federated_read: whoA.federated_read, allowed_operations: whoA.allowed_operations }));
    // The generated registry is the source for this negative scope matrix.
    const adminOps = operations.filter(op => op.scope === 'admin' && !op.localOnly);
    expect(adminOps.length).toBeGreaterThan(10);
    for (const op of adminOps) {
      const result = await call(a, op.name);
      expect(result.isError).toBe(true);
      expect(decoded(result).error).toBe('insufficient_scope');
    }
    const readToken = await mint(clients[0], 'read');
    const writeOps = operations.filter(op => op.scope === 'write' && !op.localOnly);
    for (const op of writeOps) {
      const denied = await call(readToken, op.name);
      expect(denied.isError).toBe(true);
      expect(decoded(denied).error).toBe('insufficient_scope');
    }
    expect((await call(readToken, 'whoami')).isError).not.toBe(true);
    const catalog = await rpc(a, 'tools/list');
    for (const op of adminOps) expect(catalog.tools.map((t: any) => t.name)).not.toContain(op.name);
    expect(catalog.tools.map((t: any) => t.name)).toContain('put_page');
    const control = await call(operator, 'get_stats');
    expect(control.isError).not.toBe(true);
    expect(decoded(control).page_count).toBeDefined();
    for (const token of [a, b]) {
      for (const path of ['/admin/api/api-keys', '/admin/api/register-client', '/admin/api/rescope-client', '/admin/api/update-client-ttl']) {
        const denied = await fetch(`${BASE}${path}`, { method: 'POST', headers: { ...headers, Authorization: `Bearer ${token}` }, body: '{}' });
        expect(denied.status).toBe(401);
      }
      const denial = await fetch(`${BASE}/admin/api/revoke-client`, { method: 'POST',
        headers: { ...headers, Authorization: `Bearer ${token}` }, body: JSON.stringify({ clientId: clients[2].id }) });
      expect(denial.status).toBe(401);
    }
    for (const path of ['/ingest', '/webhooks/github']) {
      const denial = await fetch(`${BASE}${path}`, { method: 'POST', headers: { ...headers, Authorization: `Bearer ${a}` }, body: '{}' });
      expect(denial.status).toBe(403);
      expect((await denial.json() as any).error).toBe('permission_denied');
    }
    const foreignCreate = await call(operator, 'put_page', { slug: 'qualification/neighbor', content: 'Neighboring source body', source_id: 'neighboring', request_id: randomUUID() });
    expect(foreignCreate.isError).not.toBe(true);
    expect(decoded(foreignCreate).state).toBe('committed');
    const hidden = await call(a, 'get_page', { slug: 'qualification/neighbor' });
    expect(hidden.isError).toBe(true);
    expect(decoded(hidden).error).toBe('page_not_found');
    const federated = await call(b, 'get_page', { slug: 'qualification/neighbor' });
    expect(federated.isError).not.toBe(true);
    expect(decoded(federated).source_id).toBe('neighboring');
    for (const token of [a, b]) {
      const denied = await call(token, 'put_page', { slug: 'qualification/neighbor', source_id: 'neighboring', content: 'Federated read cannot write', expected_revision: decoded(foreignCreate).revision, request_id: randomUUID() });
      expect(denied.isError).toBe(true);
      expect(decoded(denied).error).toBe('permission_denied');
    }
    const localOnlyOps = operations.filter(op => op.localOnly);
    for (const op of localOnlyOps) {
      const hidden = await call(operator, op.name);
      expect(hidden.isError).toBe(true);
      expect(decoded(hidden).error).toBe('unknown_operation');
    }
    const service = await mint(clients[3]);
    const serviceWho = decoded(await call(service, 'whoami'));
    expect(serviceWho.allowed_operations.sort()).toEqual(['get_write_request', 'list_write_requests', 'put_page', 'whoami']);
    expect(serviceWho.federated_read).toEqual(['default']);
    expect(serviceWho.source_id).toBe('default');
    expect(serviceWho.direct_write.prefixes).toBeNull();
    expect(serviceWho.scopes.sort()).toEqual(['read', 'write']);
    const serviceInitialized = await rpc(service, 'initialize', { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'atlas-service-writer', version: '1' } });
    expect(serviceInitialized.protocolVersion).toBe('2024-11-05');
    expect(serviceInitialized.serverInfo.name).toBe('gbrain');
    expect((await call(service, 'get_page', { slug: 'qualification/neighbor' })).isError).toBe(true);
    const create = { slug: 'qualification/shared', content: 'First shared body', request_id: randomUUID(), source_id: 'default' };
    const firstResult = await call(a, 'put_page', create);
    expect(firstResult.isError).not.toBe(true);
    const first = decoded(firstResult);
    console.log('NATIVE_CREATE', JSON.stringify({ state: first.state, revision: first.revision, request_id: first.request_id, source_id: first.source_id, persistence: first.persistence }));
    expect(first.state).toBe('committed');
    const sharedKeyByB = await call(b, 'put_page', { ...create, slug: 'qualification/b-same-key', content: 'Independent principal same request UUID' });
    expect(sharedKeyByB.isError).not.toBe(true);
    expect(decoded(sharedKeyByB).state).toBe('committed');
    const update = { ...create, content: 'Second shared body', expected_revision: first.revision, request_id: randomUUID() };
    const secondResult = await call(b, 'put_page', update);
    expect(secondResult.isError).not.toBe(true);
    const second = decoded(secondResult);
    expect(second.state).toBe('committed');
    expect(second.revision).not.toBe(first.revision);
    const staleInput = Object.freeze({ ...update, content: 'Stale lost update', request_id: randomUUID() });
    const staleIntentBytes = JSON.stringify(staleInput);
    const conflictPair = { expected_revision: first.revision, current_revision: second.revision };
    const assertStaleConflict = (result: any) => {
      expect(result.isError).toBe(true);
      const body = decoded(result);
      expect(body).toMatchObject({ error: 'revision_conflict', ...conflictPair,
        write_request: { request_id: staleInput.request_id, state: 'conflict',
          outcome: { revision_conflict: conflictPair } } });
    };
    assertStaleConflict(await call(a, 'put_page', staleInput));
    for (const replay of [false, true]) {
      // Retry only the frozen original body and UUID; never refresh its CAS.
      if (replay) assertStaleConflict(await call(a, 'put_page', staleInput));
      const statusResult = await call(a, 'get_write_request', { request_id: staleInput.request_id });
      expect(statusResult.isError).not.toBe(true);
      expect(decoded(statusResult)).toMatchObject({ request_id: staleInput.request_id, state: 'conflict',
        operation: 'put_page', source_id: 'default', slug: staleInput.slug,
        outcome: { revision_conflict: conflictPair } });
    }
    expect(JSON.stringify(staleInput)).toBe(staleIntentBytes);
    expect(decoded(await call(a, 'put_page', create)).revision).toBe(first.revision);
    const reused = await call(a, 'put_page', { ...create, content: 'Changed intent' });
    expect(reused.isError).toBe(true);
    for (const force of ['true', null, 1, {}]) {
      const invalid = await call(a, 'put_page', { slug: 'qualification/invalid-force', content: 'Invalid force must not persist', force, request_id: randomUUID() });
      expect(invalid.isError).toBe(true);
      expect(decoded(invalid).error).toBe('invalid_params');
    }
    for (const token of [a, b, operator]) {
      const forced = await call(token, 'put_page', { slug: 'qualification/forced', content: 'Must not persist', force: true, request_id: randomUUID() });
      expect(forced.isError).toBe(true);
      expect(decoded(forced).error).toBe('permission_denied');
    }
    const linkEvidence = await qualifyAuthenticatedHttpLinks(call, a, b);
    const foreign = await call(a, 'get_write_request', { request_id: update.request_id });
    expect(foreign.isError).toBe(true);
    expect(decoded(foreign).error).toBe('not_found');
    expect(decoded(await call(b, 'get_write_request', { request_id: create.request_id })).slug).toBe('qualification/b-same-key');
    expect(decoded(await call(a, 'get_write_request', { request_id: create.request_id })).state).toBe('committed');
    const versions = decoded(await call(b, 'get_versions', { slug: create.slug }));
    expect(versions.some((v: any) => v.compiled_truth === 'First shared body')).toBe(true);
    const login = await fetch(`${BASE}/admin/login`, { method: 'POST', headers, body: JSON.stringify({ token: BOOTSTRAP }) });
    expect(login.status).toBe(200);
    const cookie = login.headers.get('set-cookie')!.split(';')[0];
    const revokedAt = Date.now();
    const revoke = await fetch(`${BASE}/admin/api/revoke-client`, { method: 'POST',
      headers: { ...headers, Cookie: cookie }, body: JSON.stringify({ clientId: clients[0].id }) });
    expect(revoke.status).toBe(200);
    expect(await revoke.json()).toEqual({ revoked: true });
    for (const name of ['whoami', 'get_write_request', 'put_page']) {
      const res = await fetch(`${BASE}/mcp`, { method: 'POST', headers: { ...headers, Authorization: `Bearer ${a}` },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: create } }) });
      expect(res.status).toBe(401);
    }
    const revokedMint = await fetch(`${BASE}/token`, { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ grant_type: 'client_credentials', client_id: clients[0].id, client_secret: clients[0].secret, scope: 'read write' }) });
    expect(revokedMint.status).toBe(401);
    expect(Date.now() - revokedAt).toBeLessThan(60_000);
    expect(decoded(await call(b, 'get_write_request', { request_id: update.request_id })).state).toBe('committed');
    await stopServer(server); server = undefined;
    const config = JSON.parse(readFileSync(join(home, '.gbrain', 'config.json'), 'utf8'));
    const engine = BACKEND === 'pglite' ? new PGLiteEngine() : new PostgresEngine();
    await engine.connect(config);
    try {
      const rows = await engine.executeRaw<any>("SELECT request_id,principal_kind,principal_id,state,source_id,operation,slug,outcome->>'revision' AS revision FROM persistence_requests WHERE request_id=ANY($1::uuid[])", [[create.request_id, update.request_id]]);
      expect(rows).toHaveLength(3);
      expect(rows.find(row => row.request_id === create.request_id && row.principal_id === clients[0].id)).toMatchObject({ principal_kind: 'oauth_client', principal_id: clients[0].id, state: 'committed', source_id: 'default', operation: 'put_page', slug: create.slug, revision: first.revision });
      expect(rows.find(row => row.request_id === update.request_id)).toMatchObject({ principal_kind: 'oauth_client', principal_id: clients[1].id, state: 'committed', source_id: 'default', operation: 'put_page', slug: create.slug, revision: second.revision });
      expect((await engine.getPage(create.slug, { sourceId: 'default' }))!.compiled_truth).toBe('Second shared body');
      const storedConflicts = await engine.executeRaw<any>("SELECT state,outcome FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1 AND request_id=$2::uuid", [clients[0].id, staleInput.request_id]);
      expect(storedConflicts).toHaveLength(1);
      expect(storedConflicts[0]).toMatchObject({ state: 'conflict', outcome: { revision_conflict: conflictPair } });
      console.log('HTTP_DURABLE_CONFLICT_QUALIFICATION', JSON.stringify({ request_id: staleInput.request_id,
        ...conflictPair, state: 'conflict', own_receipt_lookup: true, same_key_replay: true, backend: BACKEND, runtime }));
      await auditRetainedHttpLinks(engine, linkEvidence, clients[0].id, clients[1].id);
      console.log('HTTP_LINK_QUALIFICATION', JSON.stringify({ native_oauth: true, operator_seed_fixture_only: true, committed_link_receipts: linkEvidence.committed.length, refused_request_ids: linkEvidence.refused_request_ids.length, same_key_replay_after_update_and_removal: true, origin_owned_edge_preserved: true, backend: BACKEND, runtime, production_gates_passed: [] }));
      console.log('HTTP_QUALIFICATION', JSON.stringify({ admin_scope_operations_denied: adminOps.map(op => op.name).sort(), read_token_write_operations_denied: writeOps.map(op => op.name).sort(), local_only_operations_denied: localOnlyOps.map(op => op.name).sort(), backend: BACKEND, runtime, native_oauth: true, helper_injection: false, retained_receipts_after_revocation: rows.length, production_gates_passed: [] }));
    } finally { await engine.disconnect(); }
  } finally {
    if (server) await stopServer(server);
    rmSync(home, { recursive: true, force: true });
  }
}, 300_000);

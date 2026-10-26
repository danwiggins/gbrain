/** Shared transport for explicitly invoked isolated qualification, never CI discovery. */
import assert from 'node:assert/strict';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { appendFileSync, closeSync, fsyncSync, openSync, readFileSync } from 'node:fs';
import { once } from 'node:events';
import { join } from 'node:path';
import { randomUUID, createHash } from 'node:crypto';
import { qualificationRuntime } from '../http/native-runtime.ts';
import { keylessBrainEnv } from '../../test/helpers/provider-env.ts';

export const BASE = 'http://127.0.0.1:19873';
const BOOTSTRAP = 'synthetic-schema-qualification-admin-only-0123456789abcdef';
export const runtime = qualificationRuntime;
export interface ContentClient { id: string; secret: string; token: string; }
export interface CommittedCall { actor: string; operation: string; slug: string; request_id: string; revision: string; digest: string; }

export function backendConfig(): { backend: string; database?: string } {
  const backend = process.env.GBRAIN_TEST_HTTP_BACKEND ?? 'pglite';
  const database = process.env.GBRAIN_TEST_HTTP_DATABASE_URL;
  assert(['pglite', 'postgres', 'pooler'].includes(backend), 'Invalid explicit qualification backend');
  if (backend === 'pglite') assert.equal(database, undefined, 'PGLite must not receive a database URL');
  else {
    const host = backend === 'pooler' ? 'qualification-pooler' : 'qualification-postgres';
    assert.equal(database, `postgresql://postgres:qualification-only@${host}:5432/gbrain_qualification_test`, 'Only the disposable private runner database is permitted');
  }
  return { backend, database };
}
export function fixtureEnv(home: string): Record<string, string> {
  const { backend, database } = backendConfig();
  return keylessBrainEnv(process.env, home, {
    DATABASE_URL: database, GBRAIN_DATABASE_URL: database,
    GBRAIN_DISABLE_DIRECT_POOL: backend === 'pglite' ? undefined : '1', GBRAIN_DIRECT_DATABASE_URL: undefined,
    GBRAIN_SCHEMA_PACK: undefined, GBRAIN_MCP_FORCE_SURFACE: undefined,
    GBRAIN_REMOTE_CLIENT_SECRET: undefined, GBRAIN_ADMIN_BOOTSTRAP_TOKEN: BOOTSTRAP,
  });
}
export class NativeFixture {
  readonly committed: CommittedCall[] = [];
  private server: ChildProcess | undefined;
  private logs = '';
  readonly journal: string;
  constructor(readonly home: string, readonly env: Record<string, string>) {
    assert.equal(runtime.kind, 'compiled', 'Select the retained /work/bin/gbrain artifact explicitly');
    this.journal = join(home, 'qualification-requests.ndjson');
    const fd = openSync(this.journal, 'wx', 0o600);
    try { fsyncSync(fd); } finally { closeSync(fd); }
    const dir = openSync(home, 'r');
    try { fsyncSync(dir); } finally { closeSync(dir); }
  }
  cli(args: string[]): string {
    const child = spawnSync(runtime.executable, [...runtime.prefix, ...args], {
      cwd: this.home, env: this.env, encoding: 'utf8', timeout: 90_000,
    });
    if (child.status !== 0) throw new Error(`Native CLI ${args.slice(0, 2).join(' ')} failed (${child.status}): ${child.stderr.slice(-2000)}`);
    return child.stdout;
  }
  async start(): Promise<void> {
    this.server = spawn(runtime.executable, [...runtime.prefix, 'serve', '--http', '--bind', '127.0.0.1',
      '--port', '19873', '--public-url', BASE, '--surface', 'full'],
    { cwd: this.home, env: this.env, stdio: ['ignore', 'pipe', 'pipe'] });
    this.server.stderr?.on('data', chunk => { this.logs = (this.logs + chunk.toString()).slice(-8000); });
    for (let index = 0; index < 120; index++) {
      if (this.server.exitCode !== null) throw new Error(`Native HTTP server exited: ${this.logs}`);
      let response: Response | undefined;
      try { response = await fetch(`${BASE}/health`, { signal: AbortSignal.timeout(2000) }); }
      catch { /* Readiness retries do not submit mutations. */ }
      if (response?.ok) {
        const health: any = await response.json();
        assert.equal(health.engine, backendConfig().backend === 'pglite' ? 'pglite' : 'postgres', 'Native HTTP backend differs from the selected fixture');
        return;
      }
      await Bun.sleep(250);
    }
    throw new Error(`Native HTTP readiness failed: ${this.logs}`);
  }
  async stop(): Promise<void> {
    const server = this.server;
    if (!server) return;
    this.server = undefined;
    if (server.exitCode !== null || server.signalCode !== null) return;
    const stopped = once(server, 'exit');
    const timer = setTimeout(() => server.kill('SIGKILL'), 10_000);
    try { server.kill('SIGTERM'); await stopped; } finally { clearTimeout(timer); }
  }
  register(name: string): { id: string; secret: string } {
    const output = this.cli(['auth', 'register-client', name, '--grant-types', 'client_credentials',
      '--scopes', 'read write', '--source', 'default', '--federated-read', 'default',
      '--token-endpoint-auth-method', 'client_secret_post']);
    const id = output.match(/Client ID:\s+(\S+)/)?.[1];
    const secret = output.match(/Client Secret:\s+(\S+)/)?.[1];
    assert(id && secret, 'Native registration did not return credentials');
    this.cli(['auth', 'rescope-client', id, '--surface', 'full']);
    return { id, secret };
  }
  async mint(client: { id: string; secret: string }): Promise<ContentClient> {
    const response = await fetch(`${BASE}/token`, {
      method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ grant_type: 'client_credentials', client_id: client.id,
        client_secret: client.secret, scope: 'read write' }), signal: AbortSignal.timeout(10_000),
    });
    assert.equal(response.status, 200, 'Native OAuth mint failed');
    const body: any = await response.json();
    assert.deepEqual(body.scope.split(' ').sort(), ['read', 'write']);
    assert.equal(body.token_type.toLowerCase(), 'bearer');
    return { ...client, token: body.access_token };
  }
  async call(client: ContentClient, name: string, args: Record<string, unknown> = {}): Promise<{ result: any; body: any }> {
    const response = await fetch(`${BASE}/mcp`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream', Authorization: `Bearer ${client.token}` },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } }),
      signal: AbortSignal.timeout(15_000),
    });
    assert.equal(response.status, 200, `Native ${name} HTTP status`);
    const text = (await response.text()).trim();
    const envelope = JSON.parse(text.startsWith('{') ? text : text.split('\n').filter(line => line.startsWith('data:')).at(-1)!.slice(5));
    assert.equal(envelope.error, undefined, `Native ${name} JSON-RPC envelope`);
    assert.equal(envelope.result.content?.[0]?.type, 'text');
    return { result: envelope.result, body: JSON.parse(envelope.result.content[0].text) };
  }
  async read(client: ContentClient, name: string, args: Record<string, unknown> = {}): Promise<any> {
    const reply = await this.call(client, name, args);
    assert.notEqual(reply.result.isError, true, `${name}: ${JSON.stringify(reply.body)}`);
    return reply.body;
  }
  async write(client: ContentClient, operation: string, args: Record<string, unknown>): Promise<any> {
    const params = { ...args, request_id: randomUUID() };
    // Persist original arguments and UUID before delivery; status polling never
    // constructs a replacement body or substitutes a fresh expected revision.
    appendFileSync(this.journal, JSON.stringify({ actor: client.id, operation, params }) + '\n');
    const fd = openSync(this.journal, 'a');
    try { fsyncSync(fd); } finally { closeSync(fd); }
    let reply = await this.call(client, operation, params);
    if (reply.result.isError && reply.body.error === 'write_pending') {
      const deadline = Date.now() + 10_000;
      for (let index = 0; index < 100 && Date.now() < deadline; index++) {
        await Bun.sleep(100);
        const status = await this.call(client, 'get_write_request', { request_id: params.request_id });
        if (!status.result.isError && status.body.state === 'committed') { reply = status; break; }
        if (!status.result.isError && ['failed', 'conflict', 'cancelled'].includes(status.body.state)) throw new Error(`${operation} terminated: ${JSON.stringify(status.body)}`);
      }
    }
    assert.notEqual(reply.result.isError, true, `${operation}: ${JSON.stringify(reply.body)}`);
    assert.equal(reply.body.state, 'committed');
    assert.equal(reply.body.request_id, params.request_id);
    assert.equal(typeof reply.body.revision, 'string');
    this.committed.push({ actor: client.id, operation, slug: String(args.slug ?? args.from), request_id: params.request_id,
      revision: reply.body.revision, digest: createHash('sha256').update(JSON.stringify(params)).digest('hex') });
    return { ...reply.body.outcome, ...reply.body };
  }
  async rejectWrite(client: ContentClient, operation: string, args: Record<string, unknown>, code: string): Promise<void> {
    const params = { ...args, request_id: randomUUID() };
    appendFileSync(this.journal, JSON.stringify({ actor: client.id, operation, params }) + '\n');
    const fd = openSync(this.journal, 'a');
    try { fsyncSync(fd); } finally { closeSync(fd); }
    const denied = await this.call(client, operation, params);
    assert.equal(denied.result.isError, true); assert.equal(denied.body.error, code);
  }
  async denySettings(client: ContentClient, pack: string): Promise<void> {
    for (const [operation, args] of [
      ['schema_apply_mutations', { pack, mutations: [{ op: 'add_type', name: 'qualification-forbidden', primitive: 'concept', path_prefixes: ['qualification-forbidden/'] }] }],
      ['reload_schema_pack', { pack }],
    ] as const) {
      const denied = await this.call(client, operation, args);
      assert.equal(denied.result.isError, true);
      assert.equal(denied.body.error, 'insufficient_scope');
    }
    const denied = await fetch(`${BASE}/admin/api/rescope-client`, { method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${client.token}` },
      body: JSON.stringify({ clientId: client.id, scope: 'admin' }), signal: AbortSignal.timeout(10_000) });
    assert.equal(denied.status, 401);
  }
  journalHash(): string { return createHash('sha256').update(readFileSync(this.journal)).digest('hex'); }
}

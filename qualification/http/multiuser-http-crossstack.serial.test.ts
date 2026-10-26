/** Real Python wrapper -> verified synthetic TLS -> native OAuth/MCP -> selected private backend. */
import { test, expect } from 'bun:test';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { PostgresEngine } from '../../src/core/postgres-engine.ts';
import { VERSION } from '../../src/version.ts';
import { keylessBrainEnv } from '../../test/helpers/provider-env.ts';

import { qualificationRuntime as runtime } from './native-runtime.ts';
import { qualificationDatabase } from './native-database.ts';

const PORT = 19872;
const { backend: BACKEND, url: DATABASE } = qualificationDatabase;
const BOOTSTRAP = 'synthetic-crossstack-admin-only-0123456789abcdef';

async function stopServer(server: ChildProcess): Promise<void> {
  if (server.exitCode !== null || server.signalCode !== null) return;
  const stopped = once(server, 'exit');
  const timeout = setTimeout(() => server.kill('SIGKILL'), 10_000);
  try { server.kill('SIGTERM'); await stopped; } finally { clearTimeout(timeout); }
}

test('actual Python conditional writer, OAuth transport, TLS and native durable receipts', async () => {
  if (!existsSync('/wrapper/ops/qualification/native_http_client.py')) {
    throw new Error('Required raw committed wrapper archive missing: run engine_sandbox.py --wrapper-archive <archive>');
  }
  const home = mkdtempSync(join(tmpdir(), 'gbrain-actual-crossstack-'));
  const env = keylessBrainEnv(process.env, home, {
    DATABASE_URL: DATABASE, GBRAIN_DATABASE_URL: DATABASE,
    GBRAIN_DISABLE_DIRECT_POOL: BACKEND === 'pglite' ? undefined : '1', GBRAIN_DIRECT_DATABASE_URL: undefined,
    GBRAIN_MCP_FORCE_SURFACE: undefined, GBRAIN_REMOTE_CLIENT_SECRET: undefined,
    GBRAIN_ADMIN_BOOTSTRAP_TOKEN: BOOTSTRAP,
  });
  const clients: { id: string; secret: string }[] = [];
  let server: ChildProcess | undefined;
  let log = '';
  const cli = (args: string[]) => {
    const child = spawnSync(runtime.executable, [...runtime.prefix, ...args], {
      cwd: process.cwd(), env, encoding: 'utf8', timeout: 90_000,
    });
    if (child.status !== 0) throw new Error(`Native CLI ${args[0]} failed: ${child.stderr.slice(-2000)}`);
    return child.stdout;
  };
  try {
    cli(['init', ...(BACKEND === 'pglite' ? ['--pglite'] : ['--url', DATABASE!]), '--no-embedding', '--non-interactive']);
    const configured = JSON.parse(readFileSync(join(home, '.gbrain', 'config.json'), 'utf8'));
    expect(configured.engine).toBe(qualificationDatabase.engine);
    if (BACKEND !== 'pglite') expect(configured.database_url).toBe(DATABASE);
    const activation = JSON.parse(cli(['sources', 'writer', 'activate', '--confirm-quiesced', '--json']));
    expect(activation.enabled).toBe(true);
    for (const name of ['service-a', 'service-b']) {
      const output = cli(['auth', 'register-client', `qualification-${name}`,
        '--grant-types', 'client_credentials', '--scopes', 'read write',
        '--source', 'default', '--federated-read', 'default',
        '--token-endpoint-auth-method', 'client_secret_post']);
      const id = output.match(/Client ID:\s+(\S+)/)?.[1];
      const secret = output.match(/Client Secret:\s+(\S+)/)?.[1];
      if (!id || !secret) throw new Error('Native registration did not yield credentials');
      clients.push({ id, secret });
      cli(['auth', 'rescope-client', id, '--surface', 'full', '--allowed-operations',
        'whoami,put_page,get_write_request,list_write_requests']);
    }
    server = spawn(runtime.executable, [...runtime.prefix, 'serve', '--http',
      '--bind', '127.0.0.1', '--port', String(PORT), '--public-url', `http://127.0.0.1:${PORT}`, '--surface', 'full'],
      { cwd: process.cwd(), env, stdio: ['ignore', 'pipe', 'pipe'] });
    server.stderr?.on('data', data => { log = (log + data.toString()).slice(-5000); });
    let ready = false;
    for (let i = 0; i < 120; i++) {
      if (server.exitCode !== null) throw new Error(`Native server exited before readiness: ${log}`);
      try { if ((await fetch(`http://127.0.0.1:${PORT}/health`)).ok) { ready = true; break; } } catch {}
      await Bun.sleep(250);
    }
    if (!ready) throw new Error(`Native server not ready: ${log}`);
    const health: any = await (await fetch(`http://127.0.0.1:${PORT}/health`)).json();
    expect(health.engine).toBe(qualificationDatabase.engine);
    const python = spawnSync('python3', ['/wrapper/ops/qualification/native_http_client.py'], {
      cwd: '/wrapper', env, input: JSON.stringify({ backend_port: PORT, clients,
        runtime_version: VERSION, admin_bootstrap: BOOTSTRAP }), encoding: 'utf8', timeout: 120_000,
    });
    if (python.status !== 0) throw new Error(`Actual Python/native integration failed (${python.status}): ${python.stderr.slice(-6000)}\n${python.stdout.slice(-2000)}`);
    const result = JSON.parse(python.stdout.trim().split('\n').at(-1)!);
    expect(result.crossstack).toBe('passed');
    expect(result.actual_python_transport).toBe(true);
    expect(result.actual_conditional_writer).toBe(true);
    expect(result.lost_ack_same_key_recovery).toBe(true);
    expect(result.revoked_identity_denied).toBe(true);
    await stopServer(server); server = undefined;
    const config = JSON.parse(readFileSync(join(home, '.gbrain', 'config.json'), 'utf8'));
    const engine = BACKEND === 'pglite' ? new PGLiteEngine() : new PostgresEngine();
    await engine.connect(config);
    try {
      const ids = Object.values(result.request_ids);
      const rows = await engine.executeRaw<any>("SELECT request_id,principal_kind,principal_id,state,source_id,outcome->>'revision' AS revision FROM persistence_requests WHERE request_id=ANY($1::uuid[])", [ids]);
      expect(rows).toHaveLength(3);
      for (const [name, id] of Object.entries(result.request_ids)) {
        const row = rows.find(row => row.request_id === id);
        expect(row).toMatchObject({ principal_kind: 'oauth_client', principal_id: clients[name === 'update' ? 1 : 0].id,
          state: 'committed', source_id: 'default', revision: result.revisions[name] });
      }
      expect((await engine.getPage('crossstack/shared', { sourceId: 'default' }))!.compiled_truth).toBe('Second body from distinct actual wrapper writer');
      expect((await engine.getVersions('crossstack/shared', { sourceId: 'default' })).some(version => version.compiled_truth === 'First body from actual wrapper writer')).toBe(true);
      console.log('CROSSSTACK_QUALIFICATION', JSON.stringify({ ...result, backend: BACKEND, runtime, receipts_retained_after_revocation: rows.length,
        storage: 'Selected native backend and POSIX SQLite/cache use qualification storage; no power-loss claim' }));
    } finally { await engine.disconnect(); }
  } finally {
    if (server) await stopServer(server);
    rmSync(home, { recursive: true, force: true });
  }
}, 300_000);

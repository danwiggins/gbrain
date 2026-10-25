import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import express from 'express';
import { rejectUncoordinatedHttpIngress } from '../src/core/persistence/http-ingress-policy.ts';

test('real HTTP route registrations fence both unreviewed ingress lanes before parsing and execution', () => {
  const source = readFileSync(new URL('../src/commands/serve-http.ts', import.meta.url), 'utf8');
  for (const path of ['/ingest', '/webhooks/github']) {
    const registration = source.slice(source.indexOf(`    '${path}',`));
    expect(registration.indexOf('rejectUncoordinatedHttpIngress,')).toBeGreaterThan(0);
    expect(registration.indexOf('rejectUncoordinatedHttpIngress,')).toBeLessThan(registration.indexOf('express.raw('));
  }
});

test('Express rejects raw writes before body parsing, credentials, providers or downstream queue handlers', async () => {
  // Exercise Express' actual middleware traversal without opening a network
  // socket, so qualification remains valid in the network-denied sandbox.
  const app = express();
  let advanced = false;
  app.post('/ingest', rejectUncoordinatedHttpIngress, () => { advanced = true; });
  let status = 0, payload: unknown;
  await new Promise<void>((resolve, reject) => {
    const req = { method: 'POST', url: '/ingest', headers: {}, socket: {}, on() {}, unpipe() {}, resume() {} };
    const res = { setHeader() {}, getHeader() {}, headersSent: false,
      status(code: number) { status = code; return this; },
      json(value: unknown) { payload = value; resolve(); return this; } };
    app.handle(req as never, res as never, reject);
  });
  expect(status).toBe(403); expect(payload).toMatchObject({ error: 'permission_denied' }); expect(advanced).toBe(false);
});

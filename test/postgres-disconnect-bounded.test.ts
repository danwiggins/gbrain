/**
 * #1972 — gbrain-owned hard bound on pool teardown.
 *
 * The bug: `pool.end()` against PgBouncer transaction-mode never drains, so
 * disconnect blocked until the CLI's 10s force-exit fired and truncated stdout.
 * postgres.js's own `{ timeout }` is internal (a stub ignores it; it's not a
 * guarantee we own), so `endPoolBounded` wraps every end in a Promise.race we
 * control. These tests assert the bound is real (resolves even when `.end()`
 * never settles) and that we still pass `{ timeout }` so a healthy drain is fast.
 */

import { describe, test, expect } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';
import { endPoolBounded, POOL_END_TIMEOUT_SECONDS } from '../src/core/db.ts';

describe('endPoolBounded', () => {
  test('resolves fast when .end() settles quickly, forwarding { timeout }', async () => {
    let calledWith: unknown;
    const pool = { end: async (opts?: { timeout?: number }) => { calledWith = opts; } };
    const t0 = Date.now();
    await endPoolBounded(pool);
    expect(Date.now() - t0).toBeLessThan(500);
    expect(calledWith).toEqual({ timeout: POOL_END_TIMEOUT_SECONDS });
  });

  test('resolves within the gbrain bound even when .end() NEVER settles', async () => {
    // This is the PgBouncer hang: .end() returns a promise that never resolves.
    // The bare `await pool.end()` would hang until the CLI's 10s force-exit.
    const pool = { end: () => new Promise<void>(() => { /* never resolves */ }) };
    const t0 = Date.now();
    await endPoolBounded(pool);
    const elapsed = Date.now() - t0;
    expect(elapsed).toBeGreaterThanOrEqual(POOL_END_TIMEOUT_SECONDS * 1000);
    expect(elapsed).toBeLessThan(5000); // well under the CLI's 10s force-exit deadline
  });

  test('never throws when .end() rejects (teardown must not propagate)', async () => {
    const pool = { end: async () => { throw new Error('pool boom'); } };
    await expect(endPoolBounded(pool)).resolves.toBeUndefined();
  });
});


// A bun:test process itself keeps the event loop alive. These one-shot children
// must finish their await and emit the marker without that accidental keepalive.
describe('endPoolBounded one-shot process aliveness', () => {
  for (const mode of ['resolve', 'reject', 'hang'] as const) {
    test(`completes ${mode} pool teardown before natural exit`, () => {
      const moduleUrl = pathToFileURL(resolve(import.meta.dir, '../src/core/db.ts')).href;
      const script = `
        import { endPoolBounded } from ${JSON.stringify(moduleUrl)};
        async function main() {
        const mode = ${JSON.stringify(mode)};
        const started = Date.now();
        await endPoolBounded({ end: () => mode === 'hang'
          ? new Promise(() => {})
          : mode === 'reject' ? Promise.reject(new Error('synthetic pool rejection')) : Promise.resolve() });
        console.log(JSON.stringify({ marker: 'POOL_END_COMPLETE', mode, elapsed_ms: Date.now() - started }));
        }
        // Match the native CLI entrypoint: main().then/catch, not top-level
        // await (Bun itself can keep a top-level module await alive).
        main().catch(error => { console.error(error); process.exitCode = 1; });
      `;
      const child = spawnSync(process.execPath, ['--eval', script], {
        cwd: import.meta.dir,
        env: { ...process.env, DATABASE_URL: '', GBRAIN_DATABASE_URL: '' },
        encoding: 'utf8', timeout: 8_000,
      });
      expect(child.error).toBeUndefined();
      expect(child.signal).toBeNull();
      expect(child.status).toBe(0);
      expect(child.stderr).toBe('');
      expect(child.stdout).toContain('POOL_END_COMPLETE');
      const result = JSON.parse(child.stdout.trim());
      expect(result.marker).toBe('POOL_END_COMPLETE');
      expect(result.mode).toBe(mode);
      if (mode === 'hang') expect(result.elapsed_ms).toBeGreaterThanOrEqual(POOL_END_TIMEOUT_SECONDS * 1000);
      expect(result.elapsed_ms).toBeLessThan(5_000);
    }, 10_000);
  }
});

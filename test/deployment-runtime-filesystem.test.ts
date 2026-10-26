import { afterAll, beforeAll, expect, test } from 'bun:test';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createEngine, createOperatorEngine } from '../src/core/engine-factory.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { claimWorktree } from '../src/core/persistence/ownership.ts';
import { assertManagedFilesystemWrite } from '../src/core/persistence/filesystem-guard.ts';
import { atomicWriteFileSync } from '../src/core/atomic-write.ts';
import { performSync } from '../src/commands/sync.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';

const home = mkdtempSync(join(tmpdir(), 'runtime-filesystem-'));
const root = join(home, 'canonical');
const db = join(home, 'database');
const body = '---\ntitle: Runtime sync example\n---\nOriginal committed canonical observation.\n';
let engine: BrainEngine;
let head: string;
beforeAll(async () => {
  mkdirSync(root); writeFileSync(join(root, 'example.md'), body);
  const git = (...args: string[]) => execFileSync('git', ['-C', root, ...args], { encoding: 'utf8' }).trim();
  git('init', '-q'); git('add', 'example.md');
  git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'synthetic fixture'); head = git('rev-parse', 'HEAD');
  const operator = await createOperatorEngine({ engine: 'pglite' });
  await operator.connect({ engine: 'pglite', database_path: db }); await operator.initSchema();
  await operator.executeRaw("UPDATE sources SET local_path=$1 WHERE id='default'", [root]);
  await claimWorktree(operator, 'default', root); await operator.disconnect();
  engine = await createEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite', database_path: db });
}, 120_000);
afterAll(async () => { if (engine) { await disposePersistenceConsumer(engine); await engine.disconnect(); } rmSync(home, { recursive: true, force: true }); });

test('runtime fences canonical files and datastore with activation false before any ordinary mutation', async () => {
  expect(await engine.executeRaw('SELECT enabled FROM persistence_brain')).toEqual([{ enabled: false }]);
  expect(() => assertManagedFilesystemWrite(join(root, 'example.md'))).toThrow('managed canonical');
  expect(() => assertManagedFilesystemWrite(db)).toThrow('managed canonical');
  expect(() => atomicWriteFileSync(join(root, 'example.md'), 'must not publish')).toThrow('managed canonical');
  expect(readFileSync(join(root, 'example.md'), 'utf8')).toBe(body);
  expect(existsSync(join(root, '.git', 'gbrain-managed.json'))).toBe(true);
});

test('normal performSync dispatch uses attributed managed publication despite activation false', async () => {
  const result = await performSync(engine, { sourceId: 'default', noPull: true, noEmbed: true });
  expect(result).toMatchObject({ status: 'first_sync', added: 1, filesImported: 1 });
  expect(readFileSync(join(root, 'example.md'), 'utf8')).toBe(body);
  expect((await engine.getPage('example', { sourceId: 'default' }))?.compiled_truth).toContain('Original committed');
  expect(await engine.executeRaw("SELECT last_commit FROM sources WHERE id='default'")).toEqual([{ last_commit: head }]);
  const receipts = await engine.executeRaw<{ state: string; principal_kind: string }>('SELECT state,principal_kind FROM persistence_requests');
  expect(receipts).toHaveLength(2);
  expect(receipts.every(row => row.state === 'committed' && row.principal_kind === 'local_cli')).toBe(true);
});

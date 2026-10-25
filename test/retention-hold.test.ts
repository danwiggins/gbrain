import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { runRetentionPurge } from '../src/core/retention-maintenance.ts';
import { runCycle } from '../src/core/cycle.ts';
import { assertPurgeParams } from '../src/core/persistence/purge-params.ts';
import { parseRetentionPolicy, retentionDecision, olderThanRetentionWindow, loadRetentionPolicy } from '../src/core/retention-policy.ts';
import { purgeExpiredSources } from '../src/core/destructive-guard.ts';
import { compactWriteReceipts } from '../src/core/persistence/journal.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';

const root = mkdtempSync(join(tmpdir(), 'retention-hold-'));
const db = join(root, 'brain');
let engine: PGLiteEngine;
const input = { type: 'note', title: 'Retention fixture', compiled_truth: 'retained body', timeline: '', frontmatter: {} };
beforeAll(async () => { engine = new PGLiteEngine(); await engine.connect({ database_path: db }); await engine.initSchema(); }, 120_000);
afterAll(async () => { await engine.disconnect(); rmSync(root, { recursive: true, force: true }); });

describe('operator retention policy', () => {
  test('default policy is hold, content config does not grant approval, malformed policy fails validation', async () => {
    expect(loadRetentionPolicy().state).toBe('hold');
    await engine.setConfig('retention.policy', JSON.stringify({ state: 'approved-window', hours: 0 }));
    expect((await runRetentionPurge(engine)).status).toBe('retention-held');
    for (const malformed of [null, {}, { version: 1, state: 'unknown' }, { version: 1, state: 'hold', hours: 0 },
      { version: 1, state: 'approved-window', classes: { pages: { hours: 72 } } }]) {
      expect(() => parseRetentionPolicy(malformed)).toThrow();
    }
    const approved = parseRetentionPolicy({ version: 1, state: 'approved-window',
      approval: { record: 'synthetic-only', approvedBy: 'fixture', approvedAt: '2026-10-25T00:00:00Z' },
      classes: { pages: { hours: 72, backupRecoveryDependency: 'synthetic recoverable backup' } } });
    const decision = retentionDecision(approved, 'pages');
    expect(olderThanRetentionWindow(72, decision)).toBe(false);
    expect(olderThanRetentionWindow(73, decision)).toBe(true);
    expect(retentionDecision(approved, 'sources').status).toBe('retention-held');
    for (const badWindow of [{ hours: 0, backupRecoveryDependency: 'b' }, { hours: -1, backupRecoveryDependency: 'b' },
      { hours: 1.5, backupRecoveryDependency: 'b' }, { hours: 72, backupRecoveryDependency: '' }]) {
      expect(() => parseRetentionPolicy({ ...approved, classes: { pages: badWindow } })).toThrow();
    }
  });

  test('actual 72/73h tombstones, retained versions and restore survive cycle plus restart', async () => {
    for (const age of [72, 73]) {
      const slug = `retention-${age}`;
      await engine.putPage(slug, input);
      await engine.createVersion(slug);
      await engine.softDeletePage(slug);
      await engine.executeRaw("UPDATE pages SET deleted_at=now()-($1::double precision*interval '1 hour') WHERE slug=$2", [age, slug]);
    }
    const report = await runCycle(engine, { brainDir: null, phases: ['purge', 'orphans'] });
    expect(report.phases.find(p => p.phase === 'purge')?.details.status).toBe('retention-held');
    expect(report.phases.find(p => p.phase === 'orphans')?.status).not.toBe('fail');
    await engine.disconnect();
    engine = new PGLiteEngine();
    await engine.connect({ database_path: db });
    expect((await runRetentionPurge(engine)).status).toBe('retention-held');
    for (const age of [72, 73]) {
      const slug = `retention-${age}`;
      const tombstone = await engine.getPage(slug, { includeDeleted: true });
      expect(tombstone?.deleted_at).toBeTruthy();
      expect(tombstone?.compiled_truth).toBe(input.compiled_truth);
      expect((await engine.getVersions(slug)).length).toBeGreaterThan(0);
      expect(await engine.restorePage(slug)).toBe(true);
      expect((await engine.getPage(slug))?.compiled_truth).toBe(input.compiled_truth);
    }
  }, 120_000);

  test('direct primitives and manual purge have no local/content/service bypass', async () => {
    for (const remote of [true, false, undefined]) expect(() => assertPurgeParams({ purge: true }, remote)).toThrow();
    expect(() => assertPurgeParams({ purge: 'true' }, false)).toThrow();
    await expect(engine.deletePage('retention-73')).rejects.toThrow();
    await expect(engine.deletePages(['retention-73'], { sourceId: 'default' })).rejects.toThrow();
    await expect(engine.purgeDeletedPages(0)).rejects.toThrow();
    await expect(purgeExpiredSources(engine)).rejects.toThrow();
    expect(await compactWriteReceipts(engine, 0)).toBe(0);
    expect(await new MinionQueue(engine).prune({ olderThan: new Date(Date.now() + 86400_000) })).toBe(0);
  });
});

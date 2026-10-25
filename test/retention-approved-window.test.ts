import { afterAll, beforeAll, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { loadRetentionPolicy, withAutomaticRetention } from '../src/core/retention-policy.ts';
import { runRetentionPurge } from '../src/core/retention-maintenance.ts';
const engine = new PGLiteEngine();
beforeAll(async () => { await engine.connect({}); await engine.initSchema(); }, 120_000);
afterAll(() => engine.disconnect());
test('synthetic mounted operator policy drives actual engine strict boundary; manual callers still denied', async () => {
  expect(loadRetentionPolicy().state).toBe('approved-window');
  await engine.putPage('approved-boundary', { type: 'note', title: 'Synthetic', compiled_truth: 'fixture', timeline: '', frontmatter: {} });
  await engine.createVersion('approved-boundary');
  await engine.softDeletePage('approved-boundary');
  await engine.transaction(async tx => {
    await tx.executeRaw("UPDATE pages SET deleted_at=now()-interval '72 hours' WHERE slug='approved-boundary'");
    const result = await withAutomaticRetention('pages', hours => tx.purgeDeletedPages(hours));
    expect(result).toMatchObject({ count: 0 });
    expect((await tx.getVersions('approved-boundary')).length).toBeGreaterThan(0);
    await tx.executeRaw("UPDATE pages SET deleted_at=now()-interval '73 hours' WHERE slug='approved-boundary'");
    const expired = await withAutomaticRetention('pages', hours => tx.purgeDeletedPages(hours));
    expect(expired).toMatchObject({ count: 1, slugs: ['approved-boundary'] });
  });
  expect(await engine.getPage('approved-boundary', { includeDeleted: true })).toBeNull();
  await expect(engine.purgeDeletedPages(0)).rejects.toThrow();
  const sweep = await runRetentionPurge(engine);
  expect(sweep.held_classes).toContain('recovery-artifacts');
});

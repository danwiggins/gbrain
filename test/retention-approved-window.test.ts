import { runCycle } from '../src/core/cycle.ts';
import { runJobs } from '../src/commands/jobs.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { defaultCloneDir } from '../src/core/sources-ops.ts';
import { currentRetentionDecision } from '../src/core/retention-policy.ts';
import { randomUUID } from 'node:crypto';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { submissionAuthority } from '../src/core/persistence/authority.ts';
import { admitWrite, compactWriteReceipts, getWriteRequestById } from '../src/core/persistence/journal.ts';
import { cancelWriteRequest } from '../src/core/persistence/control.ts';
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { loadRetentionPolicy, withAutomaticRetention } from '../src/core/retention-policy.ts';
import { runRetentionPurge } from '../src/core/retention-maintenance.ts';
import { initializeGenericRetentionSweep } from '../src/core/minions/retention-sweep.ts';
let engine: PGLiteEngine;
beforeAll(async () => {
  engine = new PGLiteEngine(); await engine.connect({}); await engine.initSchema();
  // Explicit protected installation arrangement for this disposable database;
  // ordinary maintenance must still refuse missing or corrupt control state.
  const initialized = await withAutomaticRetention('receipt-history', () => initializeGenericRetentionSweep(engine));
  if (!('header' in initialized)) throw new Error('Approved retention fixture initialization was held');
  expect(initialized.header).toMatchObject({ version: 1, afterId: 0, upperId: 0, state: 'running' });
}, 120_000);
afterAll(() => engine.disconnect());
test('synthetic mounted operator policy drives actual engine strict non-default 96h boundary; manual callers still denied', async () => {
  expect(loadRetentionPolicy().state).toBe('approved-window');
  await engine.putPage('approved-boundary', { type: 'note', title: 'Synthetic', compiled_truth: 'fixture', timeline: '', frontmatter: {} });
  await engine.createVersion('approved-boundary');
  await engine.softDeletePage('approved-boundary');
  await engine.transaction(async tx => {
    await tx.executeRaw("UPDATE pages SET deleted_at=now()-interval '96 hours' WHERE slug='approved-boundary'");
    const result = await withAutomaticRetention('pages', hours => tx.purgeDeletedPages(hours));
    expect(result).toMatchObject({ count: 0 });
    expect((await tx.getVersions('approved-boundary')).length).toBeGreaterThan(0);
    await tx.executeRaw("UPDATE pages SET deleted_at=now()-interval '97 hours' WHERE slug='approved-boundary'");
    const expired = await withAutomaticRetention('pages', hours => tx.purgeDeletedPages(hours));
    expect(expired).toMatchObject({ count: 1, slugs: ['approved-boundary'] });
  });
  expect(await engine.getPage('approved-boundary', { includeDeleted: true })).toBeNull();
  await expect(engine.purgeDeletedPages(0)).rejects.toThrow();
  await engine.executeRaw("INSERT INTO sources(id,name,archived,archived_at,archive_expires_at) VALUES('fixture-fresh','Fresh',true,now()-interval '73 hours',now()-interval '1 hour'),('fixture-expired','Expired',true,now()-interval '97 hours',now()-interval '1 hour')");
  const sweep = await runRetentionPurge(engine);
  expect((await engine.executeRaw("SELECT id FROM sources WHERE id='fixture-fresh'")).length).toBe(1);
  expect((await engine.executeRaw("SELECT id FROM sources WHERE id='fixture-expired'")).length).toBe(0);
  expect(sweep.held_classes).toContain('recovery-artifacts');
});

test('synthetic approved receipt history window compacts only expired intent and preserves permanent identity', async () => {
  await registerLocalWriter(engine, 'cli');
  const [source] = await engine.executeRaw<{ incarnation: string }>("SELECT incarnation FROM sources WHERE id='default'");
  const authority = await submissionAuthority({ engine, remote: false, sourceId: 'default', config: { engine: 'pglite' },
    dryRun: false, logger: { info() {}, warn() {}, error() {} } }, 'put_page', 'default', source.incarnation, 'receipt-fixture');
  const requestId = randomUUID();
  const row = await admitWrite(engine, { principal: authority.principal, operation: 'put_page', sourceId: 'default',
    sourceIncarnation: source.incarnation, slug: 'receipt-fixture', requestId, callerIntent: { content: 'synthetic' },
    intent: { content: 'synthetic' }, authority });
  await cancelWriteRequest(engine, authority.principal, requestId);
  await engine.executeRaw("UPDATE persistence_requests SET completed_at=now()-interval '95 hours' WHERE id=$1::uuid", [row.id]);
  expect(await compactWriteReceipts(engine, 0)).toBe(0);
  expect((await getWriteRequestById(engine, row.id))?.intent).not.toBeNull();
  await engine.executeRaw("UPDATE persistence_requests SET completed_at=now()-interval '97 hours' WHERE id=$1::uuid", [row.id]);
  expect(await compactWriteReceipts(engine, 0)).toBe(1);
  expect(await getWriteRequestById(engine, row.id)).toMatchObject({ request_id: requestId, state: 'cancelled', compacted: true, intent: null });
});

test('approved source/page expiry retains physical clone content when source-content is held', async () => {
  const source = 'approved-source-clone';
  const clone = defaultCloneDir(`${source}-github`);
  mkdirSync(clone, { recursive: true });
  const file = join(clone, 'raw-source.md'); writeFileSync(file, 'retained native source bytes');
  await engine.executeRaw(`INSERT INTO sources(id,name,local_path,config,archived,archived_at,archive_expires_at)
    VALUES($1,$1,$2,$3::text::jsonb,true,now()-interval '97 hours',now()-interval '1 hour')`,
    [source,clone,JSON.stringify({kind:'github',gh_managed:true})]);
  expect(currentRetentionDecision('source-content').status).toBe('retention-held');
  await runRetentionPurge(engine);
  expect(await engine.executeRaw('SELECT id FROM sources WHERE id=$1', [source])).toHaveLength(0);
  expect(readFileSync(file, 'utf8')).toBe('retained native source bytes');
});

test('approved receipt policy cannot be used as a manual job-history purge capability', async () => {
  await expect(new MinionQueue(engine).prune({ olderThan: new Date() })).rejects.toMatchObject({ code: 'retention_held' });
  await expect(runJobs(engine, ['prune', '--older-than', '1d'])).rejects.toMatchObject({ code: 'permission_denied' });
});

test('actual automatic job history expiry respects the approved window', async () => {
  const queue = new MinionQueue(engine);
  const fresh = await queue.add('retention-approved-fresh', {});
  const expired = await queue.add('retention-approved-expired', {});
  await engine.executeRaw("UPDATE minion_jobs SET status='completed',updated_at=now()-interval '95 hours' WHERE id=$1", [fresh.id]);
  await engine.executeRaw("UPDATE minion_jobs SET status='completed',updated_at=now()-interval '97 hours' WHERE id=$1", [expired.id]);
  const result = await runRetentionPurge(engine);
  expect(result.purged_jobs_count).toBe(1);
  expect(await queue.getJob(fresh.id)).not.toBeNull();
  expect(await queue.getJob(expired.id)).toBeNull();
});

test('partially approved purge reports real work and held classes honestly', async () => {
  await engine.putPage('partial-approved-purge', { type: 'note', title: 'Fixture', compiled_truth: 'fixture', timeline: '', frontmatter: {} });
  await engine.softDeletePage('partial-approved-purge');
  await engine.executeRaw("UPDATE pages SET deleted_at=now()-interval '97 hours' WHERE slug='partial-approved-purge'");
  const report = await runCycle(engine, { brainDir: null, phases: ['purge'] });
  expect(report.phases[0]).toMatchObject({ status: 'warn', details: { status: 'retention-held', purged_pages_count: 1 } });
});

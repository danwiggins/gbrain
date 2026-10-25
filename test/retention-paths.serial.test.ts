import { uninstallWorkspace } from '../src/core/bootstrap/uninstall.ts';
import { runBootstrap } from '../src/commands/bootstrap.ts';
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, utimesSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { registerBuiltinHandlers } from '../src/commands/jobs.ts';
import { gcCorpusArtifacts } from '../src/core/context/corpus-segments.ts';
import { gcStaleCheckpoints as gcBrainstorm } from '../src/core/brainstorm/checkpoint.ts';
import { gcStaleCheckpoints as gcSkillopt } from '../src/core/skillopt/checkpoint.ts';
import { writeSpool, removeSpool, pruneSpool } from '../src/core/connectors/spool.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import { pruneOldBatchRetryAuditFiles } from '../src/core/audit/batch-retry-audit.ts';
import { runManagedSourceLifecycle } from '../src/core/persistence/source-lifecycle.ts';
import { runPages } from '../src/commands/pages.ts';
import { pagesOperations } from '../src/core/ops/pages.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';

const engine = new PGLiteEngine();
const root = mkdtempSync(join(tmpdir(), 'retention-paths-'));
const previousHome = process.env.GBRAIN_HOME;
const handlers = new Map<string, (job: any) => Promise<any>>();
beforeAll(async () => {
  process.env.GBRAIN_HOME = root;
  await engine.connect({}); await engine.initSchema();
  await registerLocalWriter(engine, 'cli');
  await registerBuiltinHandlers({ register(name: string, handler: any) { handlers.set(name, handler); } } as any, engine, { quiet: true });
}, 120_000);
afterAll(async () => { await engine.disconnect(); process.env.GBRAIN_HOME = previousHome; rmSync(root, { recursive: true, force: true }); });
const input = { type: 'note', title: 'Fixture', compiled_truth: 'retained', timeline: '', frontmatter: {} };

test('actual registered queued purge and global maintenance hold even with a caller-provided zero TTL', async () => {
  await engine.putPage('queued-tombstone', input); await engine.createVersion('queued-tombstone'); await engine.softDeletePage('queued-tombstone');
  await engine.executeRaw("UPDATE pages SET deleted_at=now()-interval '73 hours' WHERE slug='queued-tombstone'");
  const direct = await handlers.get('purge')!({ data: { olderThanHours: 0, policy: 'approved-window' } });
  expect(direct.status).toBe('retention-held');
  const global = await handlers.get('autopilot-global-maintenance')!({ id: -1, data: { phases: ['purge', 'orphans'] } });
  expect(global.report.phases.find((p: any) => p.phase === 'purge').details.status).toBe('retention-held');
  expect((await engine.getVersions('queued-tombstone')).length).toBeGreaterThan(0);
  expect(await engine.restorePage('queued-tombstone')).toBe(true);
});

test('source archive, checkpoints, native conversation spool, corpus ledger and sidecars remain recoverable', async () => {
  await engine.executeRaw("INSERT INTO sources(id,name,archived,archived_at,archive_expires_at) VALUES('retained-source','Fixture',true,now()-interval '73 hours',now()-interval '1 hour')");
  await engine.putPage('source-content', input, { sourceId: 'retained-source' });
  await handlers.get('purge')!({ data: { scope: 'all' } });
  expect((await engine.executeRaw("SELECT id FROM sources WHERE id='retained-source'")).length).toBe(1);
  const corpus = join(root, 'corpus'); mkdirSync(corpus);
  for (const name of ['a.ledger.json', 'orphan.txt.ingested', 'old.tmp-123']) {
    const path = join(corpus, name); writeFileSync(path, 'retained bytes'); const old = new Date(0); utimesSync(path, old, old);
  }
  gcCorpusArtifacts(corpus, 1, ['.ingested']);
  expect(readFileSync(join(corpus, 'a.ledger.json'), 'utf8')).toBe('retained bytes');
  expect(existsSync(join(corpus, 'orphan.txt.ingested'))).toBe(true);
  expect(existsSync(join(corpus, 'old.tmp-123'))).toBe(true);
  const brainstorm = join(root, 'brainstorm'); mkdirSync(brainstorm); writeFileSync(join(brainstorm, 'run.json'), '{}');
  expect(gcBrainstorm(0)).toBe(0); expect(existsSync(join(brainstorm, 'run.json'))).toBe(true);
  const skills = join(root, 'skills'); const cpDir = join(skills, 'fixture', 'skillopt'); mkdirSync(cpDir, { recursive: true });
  writeFileSync(join(cpDir, 'checkpoint-run.json'), '{}'); expect(gcSkillopt(skills, 0)).toBe(0);
  const spool = writeSpool('chatgpt', [{ text: 'native source bytes' }], 'fixture');
  removeSpool(spool); expect(pruneSpool('chatgpt', 0)).toBe(0); expect(existsSync(spool)).toBe(true);
  expect(pruneOldBatchRetryAuditFiles(0).removed).toBe(0);
});

test('content-supplied terminal cleanup flags retain actual completed/dead job history', async () => {
  const queue = new MinionQueue(engine);
  for (const fail of [false, true]) {
    const job = await queue.add(`retention-terminal-${fail}`, {}, { remove_on_complete: true, remove_on_fail: true });
    const token = `fixture-${fail}`;
    const active = await queue.claim(token, 60_000, job.queue, [job.name]); expect(active?.id).toBe(job.id);
    if (fail) await queue.failJob(job.id, token, 'synthetic failure', 'dead');
    else await queue.completeJob(job.id, token, { retained: true });
    expect((await queue.getJob(job.id))?.status).toBe(fail ? 'dead' : 'completed');
    await expect(queue.removeJob(job.id)).rejects.toThrow();
  }
});

test('manual CLI, transport operation and direct lifecycle cannot grant purge authority', async () => {
  await expect(runPages(engine, ['purge-deleted', '--older-than', '0'])).rejects.toMatchObject({ code: 'permission_denied' });
  const purge = pagesOperations.find(op => op.name === 'purge_deleted_pages')!;
  await expect(purge.handler({ engine, remote: false } as any, { older_than_hours: 0 })).rejects.toMatchObject({ code: 'permission_denied' });
  await expect(runManagedSourceLifecycle(engine, { operation: 'remove', sourceId: 'retained-source', confirmDestructive: true })).rejects.toMatchObject({ code: 'permission_denied' });
});

test('whole-brain uninstall cannot bypass manual purge policy or tear down harness state first', async () => {
  const sentinel = join(root, 'manual-delete-sentinel'); writeFileSync(sentinel, 'retained');
  await expect(uninstallWorkspace(root, { deleteBrain: true, confirm: async () => true, gbrainHomeDir: root, homeExplicit: true }))
    .rejects.toMatchObject({ code: 'permission_denied' });
  let externalCalls = 0;
  const code = await runBootstrap(['uninstall', '--delete-brain', '--yes', '--workspace', root, '--home', root],
    { runner: (async () => { externalCalls++; throw new Error('must not tear down harness'); }) as any });
  expect(code).not.toBe(0); expect(externalCalls).toBe(0);
  expect(readFileSync(sentinel, 'utf8')).toBe('retained');
});

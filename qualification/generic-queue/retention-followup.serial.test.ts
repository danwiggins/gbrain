/** Actual synthetic SQL regressions for the reviewed retention follow-up. */
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { MinionQueue } from '../../src/core/minions/queue.ts';
import { currentRetentionDecision, withAutomaticRetention } from '../../src/core/retention-policy.ts';
import { initializeGenericRetentionSweep, runGenericRetentionSweep } from '../../src/core/minions/retention-sweep.ts';
import { RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT } from '../../src/core/minions/retention-sweep-contract.ts';
import { runJobs } from '../../src/commands/jobs.ts';
import { runCycle } from '../../src/core/cycle.ts';

let engine: PGLiteEngine;
let queue: MinionQueue;
beforeAll(async () => {
  expect(process.platform).toBe('linux');
  expect(process.getuid?.()).toBe(0);
  expect(currentRetentionDecision('receipt-history')).toMatchObject({ status: 'approved-window', hours: 96 });
  engine = new PGLiteEngine();
  await engine.connect({ database_url: '' });
  await engine.initSchema();
  queue = new MinionQueue(engine);
}, 60_000);
afterAll(async () => { await engine?.disconnect(); });
beforeEach(async () => {
  // Explicit operator-owned arrangement of this disposable synthetic database.
  await engine.executeRaw('TRUNCATE minion_jobs RESTART IDENTITY CASCADE');
  await engine.executeRaw('TRUNCATE op_checkpoints CASCADE');
});

async function terminal(ageHours = 30 * 24) {
  const [row] = await engine.executeRaw<{ id: number }>(`INSERT INTO minion_jobs(name,status,submission_authority,updated_at)
    VALUES('retention-followup','completed',$1::jsonb,statement_timestamp()-($2::double precision*interval '1 hour')) RETURNING id`,
  [{ version: 1, kind: 'application' }, ageHours]);
  return row.id;
}
async function population() {
  await engine.executeRaw(`INSERT INTO minion_jobs(name,status,submission_authority,updated_at)
    SELECT 'retention-followup','completed',$1::jsonb,statement_timestamp()-interval '30 days' FROM generate_series(1,257)`,
  [{ version: 1, kind: 'application' }]);
}
const initialize = () => withAutomaticRetention('receipt-history', () => initializeGenericRetentionSweep(engine));
const snapshot = () => engine.executeRaw('SELECT to_jsonb(j) AS row FROM minion_jobs j ORDER BY id');

test('a longer current operator window conservatively advances the original admitted range instead of wedging it', async () => {
  const expired = await terminal(100), protectedId = await terminal(48);
  const initial = await initialize();
  if (!('header' in initial)) throw new Error('Approved fixture initialization was held');
  const [prior] = await engine.executeRaw<{ cutoff: string }>(`SELECT to_char((statement_timestamp()-interval '24 hours') AT TIME ZONE 'UTC',
    'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS cutoff`);
  // Persisted operator-owned fixture state represents the earlier shorter
  // window. The actual protected loader remains the current96h policy.
  const admitted = { ...initial.header, cutoff: prior.cutoff };
  await engine.executeRaw('UPDATE op_checkpoints SET completed_keys=$1::text::jsonb WHERE op=$2 AND fingerprint=$3',
    [JSON.stringify([admitted]), RETENTION_SWEEP_OP, RETENTION_SWEEP_FINGERPRINT]);
  const result = await withAutomaticRetention('receipt-history', () => runGenericRetentionSweep(engine));
  if ('reason' in result) throw new Error('The current approved sweep was held');
  expect(result).toMatchObject({ status: 'completed', visited: 2, eligible: 1, deleted: 1, remaining: false });
  expect(result.cursor).toMatchObject({ cutoff: admitted.cutoff, upperId: protectedId, afterId: protectedId, state: 'observed-end' });
  expect(Date.parse(result.scope.cutoff)).toBeLessThan(Date.parse(admitted.cutoff));
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE id=$1', [expired])).toEqual([]);
  expect(await engine.executeRaw('SELECT id FROM minion_jobs WHERE id=$1', [protectedId])).toEqual([{ id: protectedId }]);
});

test('actual SQL DMY DateStyle cannot widen the original requested age cutoff', async () => {
  const older = await terminal(), protectedId = await terminal();
  await engine.executeRaw("UPDATE minion_jobs SET updated_at='2019-12-31T00:00:00Z' WHERE id=$1", [older]);
  await engine.executeRaw("UPDATE minion_jobs SET updated_at='2020-01-15T00:00:00Z' WHERE id=$1", [protectedId]);
  try {
    await engine.executeRaw("SET DateStyle TO 'SQL, DMY'");
    const result = await withAutomaticRetention('receipt-history', () => queue.pruneWithReport({ olderThan: new Date('2020-01-02T00:00:00.000Z') }));
    if ('reason' in result) throw new Error('Approved fixture pruning was held');
    expect(result).toMatchObject({ eligible: 1, deleted: 1, scope: { cutoff: '2020-01-02T00:00:00.000Z' } });
    expect(await engine.executeRaw('SELECT id FROM minion_jobs ORDER BY id')).toEqual([{ id: protectedId }]);
  } finally { await engine.executeRaw("SET DateStyle TO 'ISO, MDY'"); }
});

test('an actual READ ONLY transaction can preview eligible rows without acquiring target write locks', async () => {
  await terminal();
  const before = await snapshot();
  const result = await engine.transaction(async tx => {
    await tx.executeRaw('SET TRANSACTION READ ONLY');
    return new MinionQueue(tx).pruneWithReport({ olderThan: new Date(), dryRun: true });
  });
  expect(result).toMatchObject({ status: 'dry-run', eligible: 1, deleted: 0, remaining: false });
  expect(await snapshot()).toEqual(before);
});

test('a bounded257-row preview retains its dry-run mode and explicit remaining scope', async () => {
  await population();
  const before = await snapshot();
  const result = await queue.pruneWithReport({ olderThan: new Date(), dryRun: true });
  expect(result).toMatchObject({ status: 'dry-run', visited: 256, eligible: 256, deleted: 0, remaining: true,
    scope: { afterId: 0, throughId: 256 } });
  expect(await snapshot()).toEqual(before);
  expect(await engine.executeRaw('SELECT 1 FROM op_checkpoints WHERE op=$1', [RETENTION_SWEEP_OP])).toEqual([]);
});

test('the actual CLI preview reports its effective UTC cutoff and bounded ID range', async () => {
  await population();
  const before = await snapshot(), output: string[] = [], original = console.log;
  console.log = (...values: unknown[]) => { output.push(values.map(String).join(' ')); };
  try { await runJobs(engine, ['prune', '--older-than', '1d', '--dry-run']); }
  finally { console.log = original; }
  const text = output.join('\n');
  const cutoff = text.match(/effective cutoff (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z)/)?.[1];
  expect(cutoff).toBeDefined();
  if (!cutoff) throw new Error('The CLI omitted its effective cutoff');
  const [window] = await engine.executeRaw<{ correct: boolean }>(`SELECT $1::text::timestamptz<=statement_timestamp()-interval '96 hours'
    AND $1::text::timestamptz>statement_timestamp()-interval '97 hours' AS correct`, [cutoff]);
  expect(window.correct).toBe(true);
  expect(text).toMatch(/ID range \(0, 256\]/);
  expect(text).toContain('more ID scope yes');
  expect(text).toContain('Nothing deleted.');
  expect(await snapshot()).toEqual(before);
});

test('an incomplete actual maintenance cycle preserves both held-class and remaining-range summary signals', async () => {
  await population(); await initialize();
  const result = await runCycle(engine, { brainDir: null, phases: ['purge'] });
  const phase = result.phases[0];
  expect(phase).toMatchObject({ status: 'warn', details: { jobs_prune_incomplete: true, purged_jobs_count: 256 } });
  expect(phase.details.held_classes).toContain('recovery-artifacts');
  expect(phase.summary).toContain('retention-held');
  expect(phase.summary).toContain('range');
  expect(await engine.executeRaw('SELECT id FROM minion_jobs ORDER BY id')).toEqual([{ id: 257 }]);
});

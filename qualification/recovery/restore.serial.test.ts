/** Explicit isolated PGLite G5 restore/reconcile qualification. Never a generic unit suite. */
import { afterAll, expect, test } from 'bun:test';
import { readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { BrainEngine } from '../../src/core/engine.ts';
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import { sha256 } from '../../src/core/persistence/digest.ts';
import { createNativeRecoveryCapture } from '../../src/core/persistence/recovery-export.ts';
import { createNativePgliteDump, readNativeRecoveryEvidence, restoreNativePgliteDump } from '../../src/core/persistence/recovery-restore.ts';
import { NativeRecoveryUnqualified } from '../../src/core/persistence/recovery-inventory.ts';
import { expectedIdentity, privateRoot, runScenario, scenarioRoots, type ScenarioBackend } from './restore-scenario.ts';

const sourceCommit = process.env.GBRAIN_TEST_RECOVERY_SOURCE_COMMIT;
if (process.platform !== 'linux' || process.env.HOME !== '/home/qualification' || process.env.GBRAIN_HOME !== '/tmp/brain'
  || process.env.DATABASE_URL || !sourceCommit || !/^[a-f0-9]{40}$/.test(sourceCommit)) {
  throw new Error('This fixture requires the reviewed isolated PGLite launcher and exact source commit.');
}
const open: BrainEngine[] = [];
const pglite: ScenarioBackend = {
  kind: 'pglite',
  async checkpoint(engine, expected) {
    const capture = await createNativeRecoveryCapture(engine, { directory: privateRoot(), expected });
    const evidence = readNativeRecoveryEvidence(capture.archive, privateRoot());
    // Same single in-process writer, no statement between: the restore proof below
    // (exact equality with this capture) is what binds the dump to the capture.
    const dump = await createNativePgliteDump(engine, join(privateRoot(), 'native-pglite.tar'));
    return { evidence, archive: capture.archive, dump };
  },
  async lose(engine) { await engine.disconnect(); },
  async restore(dump) {
    const directory = restoreNativePgliteDump(dump.file, dump, join(privateRoot(), 'fenced-target'));
    const engine = await createOperatorEngine({ engine: 'pglite', database_path: directory });
    await engine.connect({ engine: 'pglite', database_path: directory });  // no initSchema/migration
    open.push(engine); return engine;
  },
  async close(engine) { await engine.disconnect(); },
};

afterAll(async () => {
  for (const engine of open) await engine.disconnect().catch(() => {});
  for (const root of scenarioRoots()) {
    if (!root.startsWith(join(tmpdir(), 'gbrain-recovery-restore-'))) throw new Error('Unexpected fixture cleanup root.');
    rmSync(root, { recursive: true, force: true });
  }
});

test('PGLite: post-cutover acknowledged writes survive a fenced native restore; older restore refuses', async () => {
  const source = await createOperatorEngine({ engine: 'pglite' });
  await source.connect({ engine: 'pglite' }); await source.initSchema();
  const expected = await expectedIdentity(source, sourceCommit!, sha256(readFileSync(process.execPath)));
  const report = await runScenario(source, pglite, expected);
  expect(report.decision).toBe('verified_fenced');
  console.log('RECOVERY_RESTORE_NATIVE ' + JSON.stringify({ engine: 'pglite', source: sourceCommit, ...report,
    native_dump: 'pglite-dumpDataDir', serving_activated: false, production_gates_passed: [] }));
}, 120_000);

test('PGLite: restore never overwrites an existing target or accepts a changed dump', async () => {
  const engine = await createOperatorEngine({ engine: 'pglite' });
  await engine.connect({ engine: 'pglite' }); await engine.initSchema();
  const dump = await createNativePgliteDump(engine, join(privateRoot(), 'native-pglite.tar'));
  await engine.disconnect();
  expect(() => restoreNativePgliteDump(dump.file, dump, privateRoot())).toThrow(NativeRecoveryUnqualified);
  expect(() => restoreNativePgliteDump(dump.file, { ...dump, sha256: '0'.repeat(64) }, join(privateRoot(), 't')))
    .toThrow(NativeRecoveryUnqualified);
}, 60_000);

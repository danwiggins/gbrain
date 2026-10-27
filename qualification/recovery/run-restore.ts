/** Fixed provider-free G5 restore/reconcile qualification, invoked only by an isolated launcher.
 * Lane 'pglite' needs no network. Lane 'postgres' needs only the launcher's internal
 * network with two disposable synthetic PostgreSQL clusters (source, fenced target). */
const [source, lane] = process.argv.slice(2);
if (!source || !/^[a-f0-9]{40}$/.test(source) || (lane !== 'pglite' && lane !== 'postgres') || process.env.HOME !== '/home/qualification'
  || process.env.GBRAIN_HOME !== '/tmp/brain' || process.env.DATABASE_URL) throw new Error('Isolated exact-source recovery fixture required.');
const stages = [
  ['whole-typecheck', ['node_modules/typescript/bin/tsc', '--noEmit']],
  ['fixture-typecheck', ['node_modules/typescript/bin/tsc', '--noEmit', '-p', 'qualification/recovery/tsconfig.json']],
  ['pure', ['test', '--timeout=60000', 'test/native-recovery-inventory.test.ts', 'test/native-recovery-catalog.test.ts',
    'test/native-recovery-rows.test.ts', 'test/native-recovery-restore.test.ts']],
  ...(lane === 'pglite'
    ? [['native-capture', ['test', '--timeout=60000', 'qualification/recovery/capture.serial.test.ts']],
       ['native-restore', ['test', '--timeout=120000', 'qualification/recovery/restore.serial.test.ts']]]
    : [['postgres-restore', ['test', '--timeout=180000', 'qualification/recovery/restore-postgres.serial.test.ts']]]),
] as const;
for (const [name, args] of stages) {
  console.log('RECOVERY_RESTORE_STAGE ' + JSON.stringify({ name, lane, source, argv: [process.execPath, ...args] }));
  const child = Bun.spawnSync([process.execPath, ...args], { stdout: 'inherit', stderr: 'inherit',
    env: { ...process.env, GBRAIN_TEST_RECOVERY_SOURCE_COMMIT: source } });
  console.log('RECOVERY_RESTORE_STAGE_RESULT ' + JSON.stringify({ name, exit_code: child.exitCode }));
  if (child.exitCode !== 0) process.exit(child.exitCode || 1);
}
export {};

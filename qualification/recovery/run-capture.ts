/** Fixed provider-free qualification sequence, invoked only by engine_sandbox. */
const source = process.argv[2];
if (!source || !/^[a-f0-9]{40}$/.test(source) || process.env.HOME !== '/home/qualification'
  || process.env.GBRAIN_HOME !== '/tmp/brain' || process.env.DATABASE_URL) throw new Error('Isolated exact-source recovery fixture required.');
const stages = [
  ['whole-typecheck', ['node_modules/typescript/bin/tsc', '--noEmit']],
  // A bare root-file tsc ignores tsconfig.json (bun-types, ambient decoder
  // declarations) and fails in unrelated src files; extend the repo config.
  ['fixture-typecheck', ['node_modules/typescript/bin/tsc', '--noEmit', '-p', 'qualification/recovery/tsconfig.json']],
  ['pure', ['test', '--timeout=60000', 'test/native-recovery-inventory.test.ts', 'test/native-recovery-catalog.test.ts', 'test/native-recovery-rows.test.ts']],
  ['native', ['test', '--timeout=60000', 'qualification/recovery/capture.serial.test.ts']],
] as const;
for (const [name, args] of stages) {
  console.log('RECOVERY_CAPTURE_STAGE ' + JSON.stringify({ name, source, argv: [process.execPath, ...args] }));
  const child = Bun.spawnSync([process.execPath, ...args], { stdout: 'inherit', stderr: 'inherit',
    env: { ...process.env, GBRAIN_TEST_RECOVERY_SOURCE_COMMIT: source } });
  console.log('RECOVERY_CAPTURE_STAGE_RESULT ' + JSON.stringify({ name, exit_code: child.exitCode }));
  if (child.exitCode !== 0) process.exit(child.exitCode || 1);
}
export {};

/** Explicit runtime selection for isolated qualification; never searches PATH. */
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync } from 'node:fs';

const selected = process.env.GBRAIN_TEST_HTTP_EXECUTABLE;
if (selected !== undefined && selected !== '/work/bin/gbrain') {
  throw new Error('Compiled HTTP qualification accepts only /work/bin/gbrain');
}
const executable = selected ?? process.execPath;
const file = lstatSync(executable);
if (!file.isFile() || file.isSymbolicLink()) throw new Error('Selected qualification executable is not a regular file');
export const qualificationRuntime = Object.freeze({
  executable,
  prefix: selected ? [] : ['--no-env-file', 'run', 'src/cli.ts'],
  kind: selected ? 'compiled' : 'bun-source',
  sha256: createHash('sha256').update(readFileSync(executable)).digest('hex'),
});

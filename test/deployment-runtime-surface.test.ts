import { expect, test } from 'bun:test';
import { readFileSync, readdirSync } from 'node:fs';
import { join, relative } from 'node:path';
import ts from 'typescript';
import { deploymentMethodDisposition } from '../src/core/persistence/deployment-runtime.ts';
import inventory from '../docs/implementation/deployment-engine-methods.json';
const root = join(import.meta.dir, '..');

test('the complete BrainEngine method surface has an explicit runtime disposition', () => {
  const source = ts.createSourceFile('engine.ts', readFileSync(join(root, 'src/core/engine.ts'), 'utf8'), ts.ScriptTarget.Latest, true);
  const contract = source.statements.find(node => ts.isInterfaceDeclaration(node) && node.name.text === 'BrainEngine') as ts.InterfaceDeclaration;
  const methods = contract.members.filter(ts.isMethodSignature).map(node => node.name.getText(source)).sort();
  expect(inventory.map(row => row.method).sort()).toEqual(methods);
  for (const row of inventory) expect(deploymentMethodDisposition(row.method), row.method).toBe(row.disposition);
  expect(deploymentMethodDisposition('futureUnreviewedWriter')).toBe('denied');
});

test('every direct concrete constructor is an inventoried operator or isolated fixture lifecycle', () => {
  function files(dir: string): string[] { return readdirSync(dir, { withFileTypes: true }).flatMap(entry => entry.isDirectory()
    ? files(join(dir, entry.name)) : entry.name.endsWith('.ts') ? [join(dir, entry.name)] : []); }
  const constructors = files(join(root, 'src')).filter(path => /new (?:PGLiteEngine|PostgresEngine)\s*\(/.test(readFileSync(path, 'utf8')))
    .map(path => relative(root, path).replaceAll('\\', '/')).sort();
  expect(constructors).toEqual([
    'src/commands/eval-chronicle.ts', 'src/core/backup/snapshot.ts', 'src/core/claw-test/seed-pglite.ts',
    'src/core/engine-factory.ts', 'src/core/ingestion/test-harness.ts', 'src/eval/longmemeval/harness.ts',
  ]);
});

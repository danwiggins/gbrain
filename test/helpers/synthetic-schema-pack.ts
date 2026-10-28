/**
 * A production-shaped lens pack for protected-cycle tests: it extends
 * gbrain-everything (page types, atom extraction) but declares ONLY
 * extract_atoms as a pack phase — the measured deployed pack shape, where
 * synthesize_concepts is a genuine pack skip. Installed through the pack
 * locator test seam; nothing is written under GBRAIN_HOME.
 */
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { __setPackLocatorForTests, _resetPackLocatorForTests } from '../../src/core/schema-pack/load-active.ts';
import { bundledPackPath } from '../../src/core/schema-pack/bundled-assets.ts';

export const ATOMS_ONLY_PACK = 'synthetic-atoms-only';

export function installSyntheticPacks(extra: Record<string, string[]> = {}): () => void {
  const dir = mkdtempSync(join(tmpdir(), 'gbrain-synthetic-pack-'));
  const paths = new Map<string, string>();
  for (const [name, phases] of Object.entries({ [ATOMS_ONLY_PACK]: ['extract_atoms'], ...extra })) {
    const path = join(dir, `${name}.yaml`);
    writeFileSync(path, `api_version: gbrain-schema-pack-v1\nname: ${name}\nversion: 1.0.0\n`
      + `description: synthetic test pack\nextends: gbrain-everything\npage_types: []\n`
      + `phases:${phases.length ? phases.map(p => `\n  - ${p}`).join('') : ' []'}\n`);
    paths.set(name, path);
  }
  __setPackLocatorForTests(name => paths.get(name) ?? bundledPackPath(name));
  return () => { _resetPackLocatorForTests(); rmSync(dir, { recursive: true, force: true }); };
}

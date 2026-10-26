import { describe, expect, test } from 'bun:test';
import { computeManifestSha8, parseSchemaPackManifest, type SchemaPackManifest } from '../src/core/schema-pack/manifest-v1.ts';
import { computeAliasClosureHash } from '../src/core/schema-pack/closure.ts';

function manifest(unicode: boolean): SchemaPackManifest {
  const names = unicode ? ['\u6e2c\u8a66', '\u03bb'] : ['concept-a', 'concept-b'];
  return {
    api_version: 'gbrain-schema-pack-v1', name: 'hash-vector', version: '1.2.3',
    description: unicode ? 'Unicode \u03bb \u6e2c\u8a66 \ud83e\uddec' : 'ASCII vector', gbrain_min_version: '0.38.0',
    extends: null, borrow_from: [],
    page_types: [
      { name: names[0], primitive: 'concept', path_prefixes: [unicode ? '\u8cc7\u6599/' : 'concepts/'],
        aliases: [names[1]], extractable: false, expert_routing: false },
      { name: names[1], primitive: 'concept', path_prefixes: [], aliases: [], extractable: false, expert_routing: false },
    ],
    link_types: [], frontmatter_links: [], takes_kinds: ['fact', 'take', 'bet', 'hunch'], enrichable_types: [], filing_rules: [],
  };
}

// Freeze the prior canonical JSON + WebCrypto byte contract independently of
// the production hash implementation. Golden values also pin the truncation.
function legacyCanonical(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return '[' + value.map(legacyCanonical).join(',') + ']';
  const object = value as Record<string, unknown>;
  return '{' + Object.keys(object).sort().map(key => JSON.stringify(key) + ':' + legacyCanonical(object[key])).join(',') + '}';
}
async function legacyDigest(canonical: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonical));
  return Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, '0')).join('');
}
function reverseKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(reverseKeys);
  if (!value || typeof value !== 'object') return value;
  const object = value as Record<string, unknown>;
  return Object.fromEntries(Object.keys(object).reverse().map(key => [key, reverseKeys(object[key])]));
}

for (const vector of [
  { label: 'ASCII', unicode: false, manifestHash: '4265a401', closureHash: '1c1bc97adee6a0ef',
    closureJSON: '{"concept-a":["concept-a","concept-b"],"concept-b":["concept-a","concept-b"]}' },
  { label: 'Unicode', unicode: true, manifestHash: '39f7565e', closureHash: '8f3eb9a8ac2e7974',
    closureJSON: '{"\u03bb":["\u03bb","\u6e2c\u8a66"],"\u6e2c\u8a66":["\u03bb","\u6e2c\u8a66"]}' },
]) {
  describe(`${vector.label} schema hash compatibility`, () => {
    test('fixture includes the complete parsed schema defaults', () => {
      const input = manifest(vector.unicode);
      expect(parseSchemaPackManifest(input)).toEqual(input);
    });
    test('manifest hash retains the Promise API, canonical UTF-8 bytes and first four digest bytes', async () => {
      const input = manifest(vector.unicode);
      const pending = computeManifestSha8(input);
      expect(pending).toBeInstanceOf(Promise);
      const actual = await pending;
      expect(actual).toBe(vector.manifestHash);
      expect(actual).toBe((await legacyDigest(legacyCanonical(input))).slice(0, 8));
    });
    test('closure hash retains the Promise API, sorted closure map and first eight digest bytes', async () => {
      const pending = computeAliasClosureHash(manifest(vector.unicode));
      expect(pending).toBeInstanceOf(Promise);
      const actual = await pending;
      expect(actual).toBe(vector.closureHash);
      expect(actual).toBe((await legacyDigest(vector.closureJSON)).slice(0, 16));
    });
    test('recursive object key order does not change either historical identity hash', async () => {
      const input = manifest(vector.unicode);
      const reordered = reverseKeys(input) as SchemaPackManifest;
      expect(legacyCanonical(reordered)).toBe(legacyCanonical(input));
      expect(await computeManifestSha8(reordered)).toBe(vector.manifestHash);
      expect(await computeAliasClosureHash(reordered)).toBe(vector.closureHash);
    });
  });
}


test('Unicode vector contains actual Greek, CJK and an astral code point at runtime', () => {
  const input = manifest(true);
  expect(input.page_types[0].name.codePointAt(0)).toBe(0x6e2c);
  expect(input.page_types[1].name.codePointAt(0)).toBe(0x03bb);
  expect(Array.from(input.description).at(-1)?.codePointAt(0)).toBe(0x1f9ec);
  expect(Buffer.byteLength(input.description, 'utf8')).toBeGreaterThan(input.description.length);
});

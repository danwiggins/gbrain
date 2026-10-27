import { expect, test } from 'bun:test';
import type { BrainEngine } from '../src/core/engine.ts';
import { withPrivateExtractionRead } from '../src/core/autopilot-service/private-input-context.ts';
import { resolveExcludePrivatePages } from '../src/core/search/private-visibility.ts';
import { decodeAutopilotOwnerFiles, isLoadedAutopilotOwnerFiles } from '../src/core/autopilot-service/owner-files.ts';
import { createProtectedExtractionReader } from '../src/core/autopilot-service/private-input.ts';

test('internal read scope belongs only to its exact engine and ends on rejection', async () => {
  const engine = { getConfig: async () => null } as unknown as BrainEngine;
  const other = { getConfig: async () => null } as unknown as BrainEngine;
  expect(await resolveExcludePrivatePages(engine, true)).toBe(true);
  await expect(withPrivateExtractionRead(engine, 'default', 'input/private', async () => {
    expect(await resolveExcludePrivatePages(engine, true, { sourceId: 'default', slug: 'input/private' })).toBe(false);
    expect(await resolveExcludePrivatePages(engine, true)).toBe(true);
    expect(await resolveExcludePrivatePages(other, true, { sourceId: 'default', slug: 'input/private' })).toBe(true);
    expect(await resolveExcludePrivatePages(engine, true, { sourceId: 'other', slug: 'input/private' })).toBe(true);
    expect(await resolveExcludePrivatePages(engine, true, { sourceId: 'default', slug: 'input/another' })).toBe(true);
    throw new Error('synthetic read failure');
  })).rejects.toThrow('synthetic read failure');
  expect(await resolveExcludePrivatePages(engine, true)).toBe(true);
});

test('decoded JSON is not a protected-file permit and cannot construct a private reader', () => {
  const policy = { version: 1, brainId: '97fffbce-3495-4c37-9251-b958c2d818c6', workerApprovals: [],
    serviceApprovals: [{ clientId: 'synthetic', sourceId: 'default', roles: ['worker'], tasks: [] }],
    extractionApprovals: [], ownerDomains: [], privateExtractionSources: [] };
  const files = decodeAutopilotOwnerFiles(JSON.stringify(policy), JSON.stringify({ version: 1,
    clients: [{ clientId: 'synthetic', clientSecret: 'synthetic-never-valid' }] }));
  expect(isLoadedAutopilotOwnerFiles(files)).toBe(false);
  expect(() => createProtectedExtractionReader({} as BrainEngine, files))
    .toThrow(expect.objectContaining({ code: 'permission_denied' }));
});

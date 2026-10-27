import { expect, test } from 'bun:test';
import { decodeAutopilotOwnerFiles } from '../src/core/autopilot-service/owner-files.ts';

const policy = () => ({ version: 1, brainId: '97fffbce-3495-4c37-9251-b958c2d818c6',
  workerApprovals: [],
  serviceApprovals: [{ clientId: 'synthetic-worker', sourceId: 'default', roles: ['worker'], tasks: [] }],
  extractionApprovals: [], ownerDomains: [], privateExtractionSources: [] });
const credentials = () => ({ version: 1, clients: [{ clientId: 'synthetic-worker', clientSecret: 'synthetic-never-valid-credential' }] });
const decode = (p: unknown = policy(), c: unknown = credentials()) => decodeAutopilotOwnerFiles(JSON.stringify(p), JSON.stringify(c));

test('owner binding excludes secrets and is stable across credential rotation', () => {
  const first = decode();
  const rotated = credentials(); rotated.clients[0].clientSecret = 'synthetic-rotated-never-valid';
  const second = decode(policy(), rotated);
  expect(first.bindingDigest).toBe(second.bindingDigest);
  expect(first.credentials[0].clientSecret).not.toBe(second.credentials[0].clientSecret);
  expect(Object.isFrozen(first.credentials)).toBe(true);
  expect(Object.isFrozen(first.credentials[0])).toBe(true);
  expect(JSON.stringify(first.policy)).not.toContain('synthetic-never-valid-credential');
});

test('owner files require exact fields and credential coverage; errors never echo input', () => {
  const bad = [
    [policy(), { version: 1, clients: [] }],
    [policy(), { version: 1, clients: [...credentials().clients, ...credentials().clients] }],
    [policy(), { version: 1, clients: [{ clientId: 'foreign', clientSecret: 'PRIVATE_CANARY' }] }],
    [{ ...policy(), brainId: 'wrong' }, credentials()],
    [{ ...policy(), environmentOverride: true }, credentials()],
    [{ ...policy(), serviceApprovals: [] }, credentials()],
    [{ ...policy(), privateExtractionSources: [{ clientId: 'foreign', sourceId: 'default', sourceIncarnation: policy().brainId }] }, credentials()],
    [policy(), { ...credentials(), secretPath: '/untrusted' }],
  ];
  for (const [p, c] of bad) {
    expect(() => decode(p, c)).toThrow(expect.objectContaining({ code: 'autopilot_owner_unavailable' }));
    try { decode(p, c); } catch (error) { expect(String(error)).not.toContain('PRIVATE_CANARY'); }
  }
});

test('malformed, oversized and non-object policy input is refused', () => {
  for (const value of ['null', '[]', '{PRIVATE_CANARY', ' '.repeat(65537)]) {
    expect(() => decodeAutopilotOwnerFiles(value, JSON.stringify(credentials())))
      .toThrow(expect.objectContaining({ code: 'autopilot_owner_unavailable' }));
  }
});

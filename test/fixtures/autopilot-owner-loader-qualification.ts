/** Explicit isolated qualification script, never included in the ordinary test glob. */
import assert from 'node:assert/strict';
import { chmodSync, existsSync, linkSync, lstatSync, readFileSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { userInfo } from 'node:os';
import { decodeAutopilotOwnerFiles, isLoadedAutopilotOwnerFiles, loadAutopilotOwnerFiles } from '../../src/core/autopilot-service/owner-files.ts';

// No filesystem mutation until the real reviewed rootless namespace is proven.
assert.equal(process.platform, 'linux');
assert.equal(process.getuid!(), 0);
assert.equal(process.env.HOME, '/home/qualification');
assert.equal(process.env.GBRAIN_HOME, '/tmp/brain');
assert.equal(userInfo().homedir, '/home/qualification');
const mapping = readFileSync('/proc/self/uid_map', 'utf8').trim().split(/\s+/).map(Number);
assert.equal(mapping.length, 3); assert.equal(mapping[0], 0); assert(mapping[1] > 0); assert.equal(mapping[2], 1);
for (const path of ['/mnt/c', '/etc/atlas', '/opt/atlas', '/root/.gbrain', '/home/floridastyle']) assert.equal(existsSync(path), false);
for (const key of ['DATABASE_URL', 'GBRAIN_DATABASE_URL', 'SSH_AUTH_SOCK', 'WSL_INTEROP']) assert.equal(process.env[key], undefined);
assert(lstatSync('/etc/gbrain').isDirectory());
assert.equal(lstatSync('/etc/gbrain').uid, 0);
const policyPath = '/etc/gbrain/autopilot-owner.json';
const credentialPath = '/etc/gbrain/autopilot-credentials.json';
const aliasPath = '/etc/gbrain/autopilot-test-alias.json';
for (const path of [policyPath, credentialPath, aliasPath]) assert.equal(existsSync(path), false);
const policy = JSON.stringify({ version: 1, brainId: '97fffbce-3495-4c37-9251-b958c2d818c6',
  workerApprovals: [], serviceApprovals: [{ clientId: 'synthetic-worker', sourceId: 'default',
    roles: ['worker'], tasks: [{ name: 'synthetic-task', requiresPublication: false, publicationOperations: [] }] }],
  extractionApprovals: [], ownerDomains: [], privateExtractionSources: [] });
const credentials = JSON.stringify({ version: 1,
  clients: [{ clientId: 'synthetic-worker', clientSecret: 'synthetic-never-valid-credential' }] });
// Validate fixture semantics separately, so an invalid policy is not confused
// with a native file-ownership failure. Decoding still grants no loader permit.
assert(!isLoadedAutopilotOwnerFiles(decodeAutopilotOwnerFiles(policy, credentials)));
const error = { code: 'autopilot_owner_unavailable' };
let cases = 0;
const absent = (path: string) => { try { unlinkSync(path); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; } };
const reset = () => {
  chmodSync('/etc/gbrain', 0o755);
  for (const path of [policyPath, credentialPath, aliasPath]) absent(path);
  writeFileSync(policyPath, policy, { flag: 'wx', mode: 0o644 });
  writeFileSync(credentialPath, credentials, { flag: 'wx', mode: 0o600 });
};
const rejects = (change: () => void) => { reset(); change(); assert.throws(loadAutopilotOwnerFiles, error); cases++; };
try {
  reset();
  const loaded = loadAutopilotOwnerFiles();
  assert(isLoadedAutopilotOwnerFiles(loaded)); assert(Object.isFrozen(loaded.policy));
  assert(!isLoadedAutopilotOwnerFiles(decodeAutopilotOwnerFiles(policy, credentials))); cases++;
  rejects(() => chmodSync(credentialPath, 0o644));
  rejects(() => chmodSync(credentialPath, 0o620));
  rejects(() => chmodSync(policyPath, 0o666));
  rejects(() => chmodSync('/etc/gbrain', 0o777));
  rejects(() => { absent(policyPath); symlinkSync(credentialPath, policyPath); });
  rejects(() => linkSync(credentialPath, aliasPath));
  rejects(() => writeFileSync(credentialPath, Buffer.from([0xc0, 0xaf])));
  rejects(() => writeFileSync(policyPath, ' '.repeat(65537)));
  rejects(() => absent(credentialPath));
  reset(); const reloaded = loadAutopilotOwnerFiles();
  assert(isLoadedAutopilotOwnerFiles(reloaded)); assert.equal(reloaded.bindingDigest, loaded.bindingDigest); cases++;
  console.log(JSON.stringify({ qualification: 'actual-protected-owner-files', cases, passed: cases,
    actualLoader: true, nativeNamespaceUid: 0, hostUid: mapping[1], productionRoleSeparationTested: false,
    databaseAccessed: false, providerCalled: false }));
} finally {
  chmodSync('/etc/gbrain', 0o755);
  for (const path of [policyPath, credentialPath, aliasPath]) absent(path);
}

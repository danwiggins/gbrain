/**
 * Executing-driver identity for the G5 recovery driver. The receipt binds the
 * running executable (sha256 of process.execPath) to the source it runs:
 * - bun-compiled: a toolchain MANIFEST.json whose build.artifact_sha256 IS
 *   the running executable (the compiled binary embeds its source);
 * - bun-source-archive: the manifest's source archive must be supplied, hash
 *   to source_archive_sha256, and match the executing source tree byte for
 *   byte (every archive file present and identical, no extra files);
 * - git-checkout: the repository whose toplevel IS the running source root,
 *   clean, or dirty only under --allow-dirty with the dirt recorded.
 * Anything else refuses.
 */
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { closeSync, existsSync, fstatSync, openSync, readdirSync, readFileSync, readSync, realpathSync, statSync } from 'node:fs';
import { isAbsolute, join, relative, resolve } from 'node:path';
import { hashFile } from '../backup/archive.ts';
import { sha256 } from './digest.ts';
import { refuse } from './recovery-fence.ts';

export interface DriverIdentity {
  executable: string; executable_sha256: string; executable_size: number;
  basis: 'toolchain-manifest' | 'git-checkout';
  runtime: 'bun-compiled' | 'bun-source-archive' | 'bun-git-checkout';
  source_root: string;
  source_commit: string; source_tree: string | null; source_tree_clean: boolean | null;
  source_archive_sha256: string | null; source_archive_verified_files: number | null;
  manifest: { path: string; sha256: string } | null;
  dirt: { porcelain: string[]; tracked_diff_sha256: string; untracked: Array<{ path: string; sha256: string | null }> } | null;
}
/** The source root this module is actually executing from. */
export const runningSourceRoot = (): string => resolve(import.meta.dir, '..', '..', '..');

// --- tar (ustar/pax, as written by stage_engine_source.py and bsdtar) -------
export function readTarFiles(file: string): Map<string, Buffer> {
  const fd = openSync(file, 'r'), size = fstatSync(fd).size, files = new Map<string, Buffer>();
  const read = (length: number, at: number) => { const b = Buffer.alloc(length); let n = 0; while (n < length) { const r = readSync(fd, b, n, length - n, at + n); if (r <= 0) refuse('source_archive_invalid', 'Truncated source archive.'); n += r; } return b; };
  let offset = 0, paxPath: string | null = null, longName: string | null = null;
  try {
    while (offset + 512 <= size) {
      const h = read(512, offset); offset += 512;
      if (h.every(b => b === 0)) break;
      const str = (a: number, b: number) => h.subarray(a, b).toString('utf8').split('\0')[0];
      const sum = h.reduce((n, byte, i) => n + (i >= 148 && i < 156 ? 32 : byte), 0);
      if (parseInt(str(148, 156).trim(), 8) !== sum) refuse('source_archive_invalid', 'Source archive header checksum mismatch.');
      const length = parseInt(str(124, 136).trim() || '0', 8), type = str(156, 157) || '0';
      if (!Number.isSafeInteger(length) || length < 0) refuse('source_archive_invalid', 'Invalid source archive entry size.');
      const body = read(length, offset); offset += Math.ceil(length / 512) * 512;
      const prefix = str(345, 500), name = longName ?? paxPath ?? (prefix ? prefix + '/' : '') + str(0, 100);
      if (type === 'x') {
        for (const record of body.toString('utf8').split('\n')) { const m = /^\d+ path=(.*)$/.exec(record); if (m) paxPath = m[1]; }
        continue;
      }
      if (type === 'g') continue;
      if (type === 'L') { longName = body.toString('utf8').replace(/\0+$/, ''); continue; }
      paxPath = null; longName = null;
      if (type === '5') continue;
      if (type !== '0') refuse('source_archive_invalid', `Unsupported source archive entry type ${type}: ${name}`);
      const clean = name.replace(/^\.\//, '');
      if (!clean || clean.startsWith('/') || clean.split('/').includes('..') || files.has(clean)) refuse('source_archive_invalid', 'Unsafe or duplicate archive path: ' + name);
      files.set(clean, body);
    }
  } finally { closeSync(fd); }
  return files;
}
const EXCLUDED_TOP = new Set(['node_modules', '.git']);
/** Every archive file must exist under root with identical bytes, and root may
 * hold no other regular file (node_modules and .git excepted). */
export function verifyExecutingSourceArchive(archive: string, expectedSha256: string, root: string): number {
  const actual = hashFile(archive);
  if (actual.sha256 !== expectedSha256) refuse('driver_source_archive_mismatch', 'The supplied source archive does not hash to the manifest digest.');
  const files = readTarFiles(archive);
  const present: string[] = [];
  const walk = (dir: string) => {
    for (const name of readdirSync(dir)) {
      const path = join(dir, name), rel = relative(root, path);
      if (dir === root && EXCLUDED_TOP.has(name)) continue;
      const st = statSync(path);
      if (st.isDirectory()) walk(path); else present.push(rel);
    }
  };
  walk(root);
  const extra = present.filter(p => !files.has(p)).sort();
  if (extra.length) refuse('driver_source_not_archive', 'The executing source tree holds files outside the archive.', extra.slice(0, 50));
  const changed: string[] = [];
  for (const [path, bytes] of files) {
    const file = join(root, path);
    if (!existsSync(file) || sha256(readFileSync(file)) !== createHash('sha256').update(bytes).digest('hex')) changed.push(path);
  }
  if (changed.length) refuse('driver_source_not_archive', 'The executing source differs from the archive.', changed.sort().slice(0, 50));
  return files.size;
}

// --- git checkout ----------------------------------------------------------
export function gitCheckoutIdentity(root: string): Pick<DriverIdentity, 'source_commit' | 'source_tree' | 'source_tree_clean' | 'dirt'> {
  const git = (args: string[], binary = false) => spawnSync('git', ['-C', root, ...args], { encoding: binary ? 'buffer' : 'utf8', stdio: ['ignore', 'pipe', 'pipe'], maxBuffer: 1 << 30 });
  if (!existsSync(root)) refuse('driver_identity_unknown', 'Executing driver source root does not exist; pass --driver-manifest.');
  const top = git(['rev-parse', '--show-toplevel']);
  if (top.status !== 0) refuse('driver_identity_unknown', 'Executing driver is not a git checkout; pass --driver-manifest <toolchain MANIFEST.json>.');
  if (realpathSync.native(String(top.stdout).trim()) !== realpathSync.native(root)) {
    refuse('driver_identity_wrong_repo', 'The enclosing git repository is not the executing source root.');
  }
  const head = git(['rev-parse', 'HEAD', 'HEAD^{tree}']), status = git(['status', '--porcelain', '--untracked-files=all']);
  const [commit, tree] = head.status === 0 ? String(head.stdout).trim().split('\n') : [];
  if (!commit || !/^[a-f0-9]{40}$/.test(commit) || !tree || !/^[a-f0-9]{40}$/.test(tree) || status.status !== 0) {
    refuse('driver_identity_unknown', 'Executing driver commit/tree is unreadable.');
  }
  const porcelain = String(status.stdout).split('\n').filter(Boolean);
  if (!porcelain.length) return { source_commit: commit, source_tree: tree, source_tree_clean: true, dirt: null };
  const diff = git(['diff', 'HEAD', '--binary'], true);
  const untracked = porcelain.filter(l => l.startsWith('?? ')).map(l => l.slice(3)).map(path => {
    const file = join(root, path); return { path, sha256: existsSync(file) && statSync(file).isFile() ? sha256(readFileSync(file)) : null };
  });
  return { source_commit: commit, source_tree: tree, source_tree_clean: false,
    dirt: { porcelain, tracked_diff_sha256: sha256(diff.stdout as Buffer), untracked } };
}

export function driverIdentity(options: { manifest?: string; sourceArchive?: string; root?: string } = {}): DriverIdentity {
  const executable = process.execPath, exe = hashFile(executable), root = realpathSync.native(options.root ?? runningSourceRoot());
  const base = { executable, executable_sha256: exe.sha256, executable_size: exe.size, source_root: root };
  if (options.manifest) {
    if (!isAbsolute(options.manifest)) refuse('driver_manifest_invalid', '--driver-manifest must be an absolute path.');
    const bytes = readFileSync(options.manifest);
    let manifest: { build?: Record<string, unknown>; gbrain?: Record<string, unknown> };
    try { manifest = JSON.parse(bytes.toString('utf8')); } catch { refuse('driver_manifest_invalid', 'Driver manifest is not JSON.'); }
    const build = manifest?.build, gbrain = manifest?.gbrain, runtime = build?.runtime;
    if (!build || (runtime !== 'bun-compiled' && runtime !== 'bun-source-archive') || typeof gbrain?.source_commit !== 'string'
      || !/^[a-f0-9]{40}$/.test(gbrain.source_commit) || typeof gbrain.source_archive_sha256 !== 'string'
      || !/^[a-f0-9]{64}$/.test(gbrain.source_archive_sha256)) refuse('driver_manifest_invalid', 'Driver manifest lacks build provenance.');
    if (build.artifact_sha256 !== exe.sha256) refuse('driver_artifact_mismatch', 'The executing binary is not the manifest artifact.');
    let verified: number | null = null;
    if (runtime === 'bun-source-archive') {
      if (!options.sourceArchive || !isAbsolute(options.sourceArchive)) refuse('driver_source_archive_required', 'bun-source-archive manifests need --source-archive <the staged archive executed>.');
      verified = verifyExecutingSourceArchive(options.sourceArchive, gbrain.source_archive_sha256, root);
    }
    return { ...base, basis: 'toolchain-manifest', runtime, source_commit: gbrain.source_commit, source_tree: null, source_tree_clean: null,
      source_archive_sha256: gbrain.source_archive_sha256, source_archive_verified_files: verified,
      manifest: { path: options.manifest, sha256: sha256(bytes) }, dirt: null };
  }
  if (options.sourceArchive) refuse('driver_manifest_invalid', '--source-archive requires a bun-source-archive --driver-manifest.');
  const git = gitCheckoutIdentity(root);
  const identity: DriverIdentity = { ...base, basis: 'git-checkout', runtime: 'bun-git-checkout', ...git,
    source_archive_sha256: null, source_archive_verified_files: null, manifest: null };
  return identity;  // the caller refuses a dirty tree unless --allow-dirty (after recording it)
}

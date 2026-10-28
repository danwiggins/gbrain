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
  /** git: read from the checkout. manifest-asserted: the toolchain/operator's word. */
  source_commit_basis: 'git' | 'manifest-asserted';
  /** git: HEAD^{tree}. archive-derived: git tree id recomputed from the verified archive bytes. */
  source_tree_basis: 'git' | 'archive-derived' | null;
  dependencies: { bun_lock_sha256: string | null; package_json_sha256: string | null; installed_tree: 'embedded-in-artifact' | 'unbound' };
  source_archive_sha256: string | null; source_archive_verified_files: number | null;
  manifest: { path: string; sha256: string } | null;
  dirt: { porcelain: string[]; tracked_diff_sha256: string; untracked: Array<{ path: string; sha256: string | null }> } | null;
}
/** The source root this module is actually executing from. */
export const runningSourceRoot = (): string => resolve(import.meta.dir, '..', '..', '..');
/** True only inside a `bun build --compile` executable (embedded /$bunfs source). */
export const runningCompiled = (): boolean => import.meta.path.startsWith('/$bunfs/') || /[\\/]~BUN[\\/]/.test(import.meta.path);

// --- tar (ustar/pax, as written by stage_engine_source.py and bsdtar) -------
export function readTarFiles(file: string, modes?: Map<string, number>): Map<string, Buffer> {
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
      files.set(clean, body); modes?.set(clean, parseInt(str(100, 108).trim() || '644', 8));
    }
  } finally { closeSync(fd); }
  return files;
}
/** Git tree id of a set of regular files (path -> bytes, mode), exactly as
 * `git write-tree` computes it: the archive's content identity in git terms. */
export function gitTreeId(files: Map<string, Buffer>, modes: Map<string, number>): string {
  type Dir = Map<string, Dir | { blob: string; mode: string }>;
  const root: Dir = new Map();
  const sha1 = (type: string, body: Buffer) => createHash('sha1').update(Buffer.concat([Buffer.from(`${type} ${body.length}\0`), body])).digest();
  for (const [path, bytes] of files) {
    const parts = path.split('/'); let dir = root;
    for (const part of parts.slice(0, -1)) { if (!dir.has(part)) dir.set(part, new Map()); dir = dir.get(part) as Dir; }
    dir.set(parts.at(-1)!, { blob: sha1('blob', bytes).toString('hex'), mode: (modes.get(path)! & 0o111) ? '100755' : '100644' });
  }
  const write = (dir: Dir): Buffer => {
    const entries = [...dir.entries()].map(([name, v]) => v instanceof Map ? { key: name + '/', name, mode: '40000', id: write(v) }
      : { key: name, name, mode: v.mode, id: Buffer.from(v.blob, 'hex') });
    entries.sort((a, b) => Buffer.compare(Buffer.from(a.key), Buffer.from(b.key)));
    return sha1('tree', Buffer.concat(entries.flatMap(e => [Buffer.from(`${e.mode} ${e.name}\0`), e.id])));
  };
  return write(root).toString('hex');
}
const EXCLUDED_TOP = new Set(['node_modules', '.git']);
/** Every archive file must exist under root with identical bytes, and root may
 * hold no other regular file (node_modules and .git excepted). */
export function verifyExecutingSourceArchive(archive: string, expectedSha256: string, root: string): { files: number; tree: string } {
  const actual = hashFile(archive);
  if (actual.sha256 !== expectedSha256) refuse('driver_source_archive_mismatch', 'The supplied source archive does not hash to the manifest digest.');
  const modes = new Map<string, number>();
  const files = readTarFiles(archive, modes);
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
  return { files: files.size, tree: gitTreeId(files, modes) };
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
  // Ignored files under src/ are still executable source: they count as dirt.
  const ignored = git(['ls-files', '--others', '--ignored', '--exclude-standard', '--', 'src']);
  if (ignored.status !== 0) refuse('driver_identity_unknown', 'Cannot list ignored source files.');
  const porcelain = [...String(status.stdout).split('\n').filter(Boolean),
    ...String(ignored.stdout).split('\n').filter(Boolean).map(path => '!! ' + path)];
  if (!porcelain.length) return { source_commit: commit, source_tree: tree, source_tree_clean: true, dirt: null };
  const diff = git(['diff', 'HEAD', '--binary'], true);
  const untracked = porcelain.filter(l => l.startsWith('?? ') || l.startsWith('!! ')).map(l => l.slice(3)).map(path => {
    const file = join(root, path); return { path, sha256: existsSync(file) && statSync(file).isFile() ? sha256(readFileSync(file)) : null };
  });
  return { source_commit: commit, source_tree: tree, source_tree_clean: false,
    dirt: { porcelain, tracked_diff_sha256: sha256(diff.stdout as Buffer), untracked } };
}

function dependencies(root: string, compiled: boolean): DriverIdentity['dependencies'] {
  const digestOf = (name: string) => existsSync(join(root, name)) ? hashFile(join(root, name)).sha256 : null;
  return compiled ? { bun_lock_sha256: null, package_json_sha256: null, installed_tree: 'embedded-in-artifact' }
    : { bun_lock_sha256: digestOf('bun.lock'), package_json_sha256: digestOf('package.json'), installed_tree: 'unbound' };
}
export function driverIdentity(options: { manifest?: string; sourceArchive?: string; root?: string } = {}): DriverIdentity {
  const executable = process.execPath, exe = hashFile(executable), compiled = runningCompiled();
  const root = compiled ? runningSourceRoot() : realpathSync.native(options.root ?? runningSourceRoot());
  const base = { executable, executable_sha256: exe.sha256, executable_size: exe.size, source_root: root, dependencies: dependencies(root, compiled) };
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
    // The runtime is proven by how this code is loaded, never taken from the manifest.
    if (runtime === 'bun-compiled' && !compiled) refuse('driver_not_compiled', 'A bun-compiled manifest was given, but this driver is not running from a compiled executable.');
    if (runtime === 'bun-source-archive' && compiled) refuse('driver_manifest_invalid', 'A compiled executable cannot use a bun-source-archive manifest.');
    let verified: { files: number; tree: string } | null = null;
    if (runtime === 'bun-source-archive') {
      if (!options.sourceArchive || !isAbsolute(options.sourceArchive)) refuse('driver_source_archive_required', 'bun-source-archive manifests need --source-archive <the staged archive executed>.');
      verified = verifyExecutingSourceArchive(options.sourceArchive, gbrain.source_archive_sha256, root);
      if (gbrain.source_tree !== undefined && gbrain.source_tree !== verified.tree) refuse('driver_source_archive_mismatch', 'The manifest source_tree is not the archive\'s git tree.');
    } else if (options.sourceArchive) refuse('driver_manifest_invalid', '--source-archive applies only to a bun-source-archive manifest.');
    return { ...base, basis: 'toolchain-manifest', runtime, source_commit: gbrain.source_commit, source_commit_basis: 'manifest-asserted',
      source_tree: verified?.tree ?? null, source_tree_basis: verified ? 'archive-derived' : null, source_tree_clean: null,
      source_archive_sha256: gbrain.source_archive_sha256, source_archive_verified_files: verified?.files ?? null,
      manifest: { path: options.manifest, sha256: sha256(bytes) }, dirt: null };
  }
  if (options.sourceArchive) refuse('driver_manifest_invalid', '--source-archive requires a bun-source-archive --driver-manifest.');
  if (compiled) refuse('driver_identity_unknown', 'A compiled driver needs --driver-manifest <toolchain MANIFEST.json>.');
  const git = gitCheckoutIdentity(root);
  return { ...base, basis: 'git-checkout', runtime: 'bun-git-checkout', ...git, source_commit_basis: 'git', source_tree_basis: 'git',
    source_archive_sha256: null, source_archive_verified_files: null, manifest: null };
  // the caller refuses a dirty tree unless --allow-dirty (after recording it)
}
/** The same driver must execute every step of one recovery chain. */
export function driverFingerprint(d: DriverIdentity | null | undefined): string {
  if (!d) refuse('driver_identity_unknown', 'A receipt in the chain has no driver identity.');
  return sha256(JSON.stringify([d.executable_sha256, d.basis, d.runtime, d.source_commit, d.source_tree, d.source_archive_sha256,
    d.dependencies?.bun_lock_sha256 ?? null, d.dirt ? [d.dirt.porcelain, d.dirt.tracked_diff_sha256, d.dirt.untracked] : null]));
}

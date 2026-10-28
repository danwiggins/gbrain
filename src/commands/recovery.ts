/**
 * `gbrain recovery` — fenced G5 native recovery operator driver.
 *
 * Engine-free dispatch: never opens the configured brain. Every subcommand
 * opens only the explicit --source / --fenced-target it names, writes one
 * JSON receipt into a new private --out directory, prints it to stdout, and
 * exits 0 (accepted) or 2 (refused). Nothing here activates serving.
 * Library: src/core/persistence/recovery-driver.ts.
 */
import { configuredBrain } from '../core/persistence/recovery-fence.ts';
import { assertFencedTarget, createEvidenceDir, driverIdentity, emptyReceipt, NOT_PRODUCTION_ACK, parseRecoveryLocator, RECOVERY_SUBCOMMANDS,
  RecoveryDriverRefusal, runRecoveryDriver, SEQUENCE_POLICIES, writeReceipt, type RecoveryReceipt, type RecoverySubcommand,
} from '../core/persistence/recovery-driver.ts';

export const RECOVERY_HELP = `Usage: gbrain recovery <subcommand> [flags]

Fenced same-schema159 native recovery driver (G5). Not a production gate:
every receipt records servingActivated: false and production_gates_passed: [].
Never point --fenced-target at a live brain; it refuses when the target is the
source, overlaps it, lies inside GBRAIN_HOME, or equals DATABASE_URL.

Subcommands (run in this order; each later step names the earlier --out dir):
  identify        Read-only: brain id + schema fingerprint to pin for capture
  capture         Fenced capture bundle (row images + native dump [+ roles])
  restore-verify  Restore the bundle into a FRESH fenced target (or verify a
                  pre-restored one) and run the exact comparator
  overlay-auth    Apply current revocations/config to the verified target only
  reconcile       Check surviving acknowledgements, then complete pending
                  requests under their original ids via the native consumer

Required on every subcommand:
  --engine pglite|postgres          No default
  --source <dir|postgres://...>     The source datastore (may be lost later).
                                    A PGLite source is copied, never opened.
  --fenced-target <dir|postgres://...>
  --out <new absolute dir>          Private evidence dir (never overwritten;
                                    every refusal writes its receipt here)
  ${NOT_PRODUCTION_ACK}
PostgreSQL URIs: one TCP host, explicit user and database; the only query
parameters accepted are sslmode and application_name. No PG* / DATABASE_URL
environment and no configured PostgreSQL brain in GBRAIN_HOME.
Driver identity (one of):
  (git checkout)                    Must be clean, or --allow-dirty (recorded)
  --driver-manifest <MANIFEST.json> Compiled toolchain artifact (bun-compiled), or
  --source-archive <archive.tar>    with a bun-source-archive manifest: the exact
                                    staged archive being executed

capture:         --expected-brain-id <uuid> --expected-schema-sha256 <hex>
                 --producer-source <commit> --producer-artifact-sha256 <hex>
restore-verify:  --capture <capture out dir> --capture-sha256 <its receipt_sha256>
                 --sequences strict|ahead-only   (owner choice; no default)
                 --target-state fresh|pre-restored
                 [--physical-clone]  (PostgreSQL pre-restored physical/PITR clone:
                                      requires a distinct cluster_name)
overlay-auth:    --prior <restore-verify out dir> --prior-sha256 <hex> --overlay <overlay.json>
reconcile:       --prior <overlay-auth out dir> --prior-sha256 <hex> --surviving <surviving.json>
                 [--max-wait-seconds N]   (default 30)

Exit: 0 accepted, 2 refused (receipt says why), 1 usage.

Examples:
  gbrain recovery identify --engine pglite --source /srv/brain.pglite \\
    --fenced-target /srv/fenced/t1 --out /srv/evidence/00-identify ${NOT_PRODUCTION_ACK}
  gbrain recovery restore-verify --engine pglite --source /srv/brain.pglite \\
    --fenced-target /srv/fenced/t1 --capture /srv/evidence/01-capture \\
    --capture-sha256 <hex> --sequences strict --target-state fresh \\
    --out /srv/evidence/02-verify ${NOT_PRODUCTION_ACK}
`;

const COMMON = ['engine', 'source', 'fenced-target', 'out', 'driver-manifest', 'source-archive'];
const BOOLEANS = new Set(['allow-dirty', 'physical-clone']);
const FLAGS: Record<RecoverySubcommand, string[]> = {
  identify: COMMON,
  capture: [...COMMON, 'expected-brain-id', 'expected-schema-sha256', 'producer-source', 'producer-artifact-sha256'],
  'restore-verify': [...COMMON, 'capture', 'capture-sha256', 'sequences', 'target-state'],
  'overlay-auth': [...COMMON, 'prior', 'prior-sha256', 'overlay'],
  reconcile: [...COMMON, 'prior', 'prior-sha256', 'surviving', 'max-wait-seconds'],
};
const REQUIRED: Record<RecoverySubcommand, string[]> = {
  identify: [], capture: ['expected-brain-id', 'expected-schema-sha256', 'producer-source', 'producer-artifact-sha256'],
  'restore-verify': ['capture', 'capture-sha256'], 'overlay-auth': ['prior', 'prior-sha256', 'overlay'],
  reconcile: ['prior', 'prior-sha256', 'surviving'],
};

function fail(code: string, message: string, details?: unknown): never { throw new RecoveryDriverRefusal(code, message, details); }
const asRefusal = (error: unknown) => error instanceof RecoveryDriverRefusal ? { code: error.code, message: error.message, details: error.details }
  : { code: 'error', message: String((error as Error)?.message ?? error).slice(0, 2000) };

/** Parse and run. `write` receives the receipt JSON (tests capture it). */
export async function runRecoveryCli(args: string[], write: (text: string) => void = t => process.stdout.write(t)): Promise<number> {
  const sub = args[0];
  if (!sub || sub === '--help' || sub === '-h' || args.includes('--help') || args.includes('-h')) {
    write(RECOVERY_HELP); return sub ? 0 : 1;
  }
  const subcommand = (RECOVERY_SUBCOMMANDS as readonly string[]).includes(sub) ? sub as RecoverySubcommand : null;
  const receipt: RecoveryReceipt = emptyReceipt(subcommand ?? 'unknown');
  const values: Record<string, string> = {}, flags = new Set<string>();
  let ack = false, parseError: unknown = null, dir: string | null = null;
  try {
    if (!subcommand) fail('unknown_subcommand', `Unknown recovery subcommand: ${sub}`);
    for (let i = 1; i < args.length; i++) {
      const arg = args[i];
      if (arg === NOT_PRODUCTION_ACK) { ack = true; continue; }
      if (arg === '--json') continue;
      const m = /^--([a-z0-9-]+)(?:=(.*))?$/.exec(arg);
      if (m && BOOLEANS.has(m[1]) && m[2] === undefined) {
        if ((m[1] === 'physical-clone') && subcommand !== 'restore-verify') fail('unknown_flag', `Unknown flag for recovery ${subcommand}: ${arg}`);
        flags.add(m[1]); continue;
      }
      if (!m || !FLAGS[subcommand].includes(m[1])) fail('unknown_flag', `Unknown flag for recovery ${subcommand}: ${arg}`);
      const value = m[2] ?? args[++i];
      if (value === undefined || value === '' || (m[2] === undefined && value.startsWith('--'))) fail('flag_value_required', `--${m[1]} requires a value.`);
      if (m[1] in values) fail('duplicate_flag', `--${m[1]} given twice.`);
      values[m[1]] = value;
    }
  } catch (error) { parseError = error; }
  // Any refusal from here on writes its receipt, once --out is a safe new dir.
  try {
    if (values.out) dir = createEvidenceDir(values.out, [values.source, values['fenced-target'], configuredBrain().databasePath]);
  } catch (error) { parseError ??= error; }
  try {
    if (parseError) throw parseError;
    receipt.driver = driverIdentity({ manifest: values['driver-manifest'], sourceArchive: values['source-archive'] });
    if (receipt.driver.source_tree_clean === false) {
      if (!flags.has('allow-dirty')) fail('driver_source_dirty', 'The executing checkout has uncommitted changes; commit them or pass --allow-dirty (recorded).', receipt.driver.dirt);
      receipt.unproven_boundaries.push('driver-source-uncommitted');
    }
    if (receipt.driver.runtime !== 'bun-compiled') receipt.unproven_boundaries.push('driver-not-compiled-manifest-bound');
    if (!ack) fail('acknowledgement_required', `Refusing without ${NOT_PRODUCTION_ACK}.`);
    const engine = values.engine;
    if (engine !== 'pglite' && engine !== 'postgres') fail('engine_required', '--engine pglite|postgres is required (no default).');
    for (const name of ['source', 'fenced-target', 'out', ...REQUIRED[subcommand!]]) {
      if (!values[name]) fail('flag_required', `--${name} is required for recovery ${subcommand}.`);
    }
    if (subcommand === 'restore-verify') {
      if (!values.sequences) fail('sequence_policy_required', '--sequences strict|ahead-only is required (owner decision; no default).');
      if (!(SEQUENCE_POLICIES as readonly string[]).includes(values.sequences)) fail('sequence_policy_invalid', '--sequences must be strict or ahead-only.');
      if (values['target-state'] !== 'fresh' && values['target-state'] !== 'pre-restored') {
        fail('target_state_required', '--target-state fresh|pre-restored is required.');
      }
      receipt.sequence_policy = values.sequences as RecoveryReceipt['sequence_policy'];
    }
    const source = parseRecoveryLocator(engine, values.source, 'source');
    const target = parseRecoveryLocator(engine, values['fenced-target'], 'target');
    receipt.source = { engine, key: source.key, locator: source.display };
    receipt.target = { engine, key: target.key, locator: target.display };
    const configured = assertFencedTarget(source, target);
    if (!dir) fail('out_invalid', '--out is required.');
    await runRecoveryDriver({ subcommand: subcommand!, engine, source, target, values, flags }, receipt, dir, configured);
  } catch (error) {
    receipt.status = 'refused';
    receipt.refusal = asRefusal(error);
  }
  let receiptSha: string | null = null;
  if (dir) { try { receiptSha = writeReceipt(dir, receipt); } catch { receipt.status = 'refused'; receipt.refusal ??= { code: 'receipt_write_failed', message: 'Could not write receipt.' }; } }
  write(JSON.stringify({ ...receipt, receipt_path: dir ? dir + '/receipt.json' : null, receipt_sha256: receiptSha }, null, 2) + '\n');
  return receipt.status !== 'refused' && receiptSha ? 0 : 2;
}

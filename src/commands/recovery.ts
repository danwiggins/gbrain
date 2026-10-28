/**
 * `gbrain recovery` — fenced G5 native recovery operator driver.
 *
 * Engine-free dispatch: never opens the configured brain. Every subcommand
 * opens only the explicit --source / --fenced-target it names, writes one
 * JSON receipt into a new private --out directory, prints it to stdout, and
 * exits 0 (accepted) or 2 (refused). Nothing here activates serving.
 * Library: src/core/persistence/recovery-driver.ts.
 */
import { G5_UNPROVEN_BOUNDARIES } from '../core/persistence/recovery-restore.ts';
import { driverIdentity, emptyReceipt, NOT_PRODUCTION_ACK, parseRecoveryLocator, RECOVERY_SUBCOMMANDS, RecoveryDriverRefusal,
  runRecoveryDriver, SEQUENCE_POLICIES, writeReceipt, type RecoveryReceipt, type RecoverySubcommand,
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
  --source <dir|postgres://...>     The source datastore (may be lost later)
  --fenced-target <dir|postgres://...>
  --out <new absolute dir>          Private evidence dir (never overwritten)
  ${NOT_PRODUCTION_ACK}
Optional everywhere:
  --driver-manifest <MANIFEST.json> Bind a compiled toolchain artifact
                                    (required when not run from a git checkout)

capture:         --expected-brain-id <uuid> --expected-schema-sha256 <hex>
                 --producer-source <commit> --producer-artifact-sha256 <hex>
restore-verify:  --capture <capture out dir>
                 --sequences strict|ahead-only   (owner choice; no default)
                 --target-state fresh|pre-restored
overlay-auth:    --prior <restore-verify out dir> --overlay <overlay.json>
reconcile:       --prior <overlay-auth out dir> --surviving <surviving.json>
                 [--max-wait-seconds N]   (default 30)

Exit: 0 accepted, 2 refused (receipt says why), 1 usage.

Examples:
  gbrain recovery identify --engine pglite --source /srv/brain.pglite \\
    --fenced-target /srv/fenced/t1 --out /srv/evidence/00-identify ${NOT_PRODUCTION_ACK}
  gbrain recovery restore-verify --engine pglite --source /srv/brain.pglite \\
    --fenced-target /srv/fenced/t1 --capture /srv/evidence/01-capture \\
    --sequences strict --target-state fresh --out /srv/evidence/02-verify ${NOT_PRODUCTION_ACK}
`;

const COMMON = ['engine', 'source', 'fenced-target', 'out', 'driver-manifest'];
const FLAGS: Record<RecoverySubcommand, string[]> = {
  identify: COMMON,
  capture: [...COMMON, 'expected-brain-id', 'expected-schema-sha256', 'producer-source', 'producer-artifact-sha256'],
  'restore-verify': [...COMMON, 'capture', 'sequences', 'target-state'],
  'overlay-auth': [...COMMON, 'prior', 'overlay'],
  reconcile: [...COMMON, 'prior', 'surviving', 'max-wait-seconds'],
};
const REQUIRED: Record<RecoverySubcommand, string[]> = {
  identify: [], capture: ['expected-brain-id', 'expected-schema-sha256', 'producer-source', 'producer-artifact-sha256'],
  'restore-verify': ['capture'], 'overlay-auth': ['prior', 'overlay'], reconcile: ['prior', 'surviving'],
};

function fail(code: string, message: string): never { throw new RecoveryDriverRefusal(code, message); }

/** Parse and run. `write` receives the receipt JSON (tests capture it). */
export async function runRecoveryCli(args: string[], write: (text: string) => void = t => process.stdout.write(t)): Promise<number> {
  const sub = args[0];
  if (!sub || sub === '--help' || sub === '-h' || args.includes('--help') || args.includes('-h')) {
    write(RECOVERY_HELP); return sub ? 0 : 1;
  }
  const subcommand = (RECOVERY_SUBCOMMANDS as readonly string[]).includes(sub) ? sub as RecoverySubcommand : null;
  const receipt: RecoveryReceipt = emptyReceipt(subcommand ?? 'unknown');
  let dir: string | null = null;
  try {
    if (!subcommand) fail('unknown_subcommand', `Unknown recovery subcommand: ${sub}`);
    const values: Record<string, string> = {};
    let ack = false;
    for (let i = 1; i < args.length; i++) {
      const arg = args[i];
      if (arg === NOT_PRODUCTION_ACK) { ack = true; continue; }
      if (arg === '--json') continue;
      const m = /^--([a-z0-9-]+)(?:=(.*))?$/.exec(arg);
      if (!m || !FLAGS[subcommand].includes(m[1])) fail('unknown_flag', `Unknown flag for recovery ${subcommand}: ${arg}`);
      const value = m[2] ?? args[++i];
      if (value === undefined || value === '' || (m[2] === undefined && value.startsWith('--'))) fail('flag_value_required', `--${m[1]} requires a value.`);
      if (m[1] in values) fail('duplicate_flag', `--${m[1]} given twice.`);
      values[m[1]] = value;
    }
    receipt.driver = driverIdentity(values['driver-manifest']);
    if (!ack) fail('acknowledgement_required', `Refusing without ${NOT_PRODUCTION_ACK}.`);
    const engine = values.engine;
    if (engine !== 'pglite' && engine !== 'postgres') fail('engine_required', '--engine pglite|postgres is required (no default).');
    for (const name of ['source', 'fenced-target', 'out', ...REQUIRED[subcommand]]) {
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
    const run = await runRecoveryDriver({ subcommand, engine, source, target, out: values.out, values }, receipt);
    dir = run.dir;
  } catch (error) {
    receipt.status = 'refused';
    receipt.refusal = error instanceof RecoveryDriverRefusal ? { code: error.code, message: error.message }
      : { code: 'error', message: String((error as Error)?.message ?? error).slice(0, 2000) };
  }
  receipt.unproven_boundaries = [...G5_UNPROVEN_BOUNDARIES,
    ...(receipt.driver?.basis === 'toolchain-manifest' ? [] : ['driver-not-compiled-manifest-bound']),
    ...(receipt.driver?.source_tree_clean === false ? ['driver-source-uncommitted'] : [])];
  let receiptSha: string | null = null;
  if (dir) { try { receiptSha = writeReceipt(dir, receipt); } catch { receipt.status = 'refused'; receipt.refusal ??= { code: 'receipt_write_failed', message: 'Could not write receipt.' }; } }
  write(JSON.stringify({ ...receipt, receipt_path: dir ? dir + '/receipt.json' : null, receipt_sha256: receiptSha }, null, 2) + '\n');
  return receipt.status !== 'refused' && receiptSha ? 0 : 2;
}

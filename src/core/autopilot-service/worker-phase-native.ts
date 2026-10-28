/**
 * Native publication under the protected worker's own OAuth principal, shared
 * by the Track D4 takes adapters (consolidate's `takes_add`). Same discipline as
 * the D1 atoms publisher: a reserved request ID, the native dispatcher with
 * `remote: true`, and the journal row (`persistence_requests`) as the only
 * answer. A receipt whose operation, source, incarnation, slug or intent digest
 * differs from the frozen intent is an integrity failure, never a success.
 * (Follow-up: fold worker-phase-atoms.ts's private copy onto this module.)
 */
import type { BrainEngine } from '../engine.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { deploymentRuntime } from '../persistence/deployment-runtime.ts';
import { intentDigest } from '../persistence/journal.ts';
import { parseMutationPrecondition } from '../persistence/preconditions.ts';
import { dispatchToolCall } from '../../mcp/dispatch.ts';
import type { WorkerExecutionBinding } from './worker-extraction-permit.ts';
import { PhaseIntegrityError } from './worker-phase-contract.ts';
import type { AtomsDeps } from './worker-phase-atoms.ts';

/** One frozen native mutation: operation + exact params (request_id and source_id included). */
export interface NativeIntent { operation: string; slug: string; params: Record<string, unknown>; }
export interface NativeReceipt { state: string; operation: string; source_id: string; source_incarnation: string; slug: string;
  digest: string; outcome: Record<string, unknown> | null; }

/** The digest the native journal binds to this exact intent (submitPageMutation's normalization). */
export function nativeIntentDigest(sourceId: string, intent: NativeIntent): string {
  const callerIntent: Record<string, unknown> = { ...intent.params, ...parseMutationPrecondition(intent.params) };
  delete callerIntent.request_id;
  return intentDigest({ operation: intent.operation, sourceId, slug: intent.slug.toLowerCase(), callerIntent });
}
export async function nativeReceipt(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>,
  requestId: string): Promise<NativeReceipt | null> {
  const [row] = await db.executeRaw<NativeReceipt>(`SELECT state,operation,source_id,source_incarnation,slug,digest,outcome
    FROM persistence_requests WHERE principal_kind='oauth_client' AND principal_id=$1 AND request_id=$2::uuid`, [b.clientId, requestId]);
  return row ?? null;
}
const TERMINAL = new Set(['committed', 'failed', 'conflict', 'cancelled']);
export type NativeState = 'committed' | 'pending' | 'failed' | 'absent';
/** committed only when the native receipt is exactly this frozen intent. */
export function nativeReceiptState(row: NativeReceipt | null, b: Readonly<WorkerExecutionBinding>, intent: NativeIntent): NativeState {
  if (!row) return 'absent';
  if (row.operation !== intent.operation || row.source_id !== b.sourceId || row.source_incarnation !== b.sourceIncarnation
    || row.slug !== intent.slug.toLowerCase() || row.digest !== nativeIntentDigest(b.sourceId, intent)) throw new PhaseIntegrityError();
  if (row.state === 'committed') return 'committed';
  return TERMINAL.has(row.state) ? 'failed' : 'pending';
}

/** Real OAuth verification of the worker's own bearer (prepared outside every transaction). */
export async function nativeWorkerAuth(raw: BrainEngine, deps: AtomsDeps, b: Readonly<WorkerExecutionBinding>): Promise<AuthInfo> {
  await deps.credential.prepare(b.clientId);
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(raw), transaction: fn => raw.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const auth = await oauth.verifyAccessToken(deps.credential.current(b.clientId)) as unknown as AuthInfo;
  if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== b.clientId || auth.sourceId !== b.sourceId
    || !auth.scopes.includes('write')) throw new OperationError('permission_denied', 'The worker principal cannot publish.');
  return auth;
}

/** Native dispatch under the worker's principal; the journal row is the only answer (absent = refused before admission). */
export async function publishNative(raw: BrainEngine, auth: AuthInfo, b: Readonly<WorkerExecutionBinding>,
  intent: NativeIntent): Promise<{ state: Exclude<NativeState, 'absent'>; receipt: NativeReceipt | null }> {
  const prior = await nativeReceipt(raw, b, String(intent.params.request_id));
  const priorState = nativeReceiptState(prior, b, intent);
  if (priorState === 'committed' || priorState === 'failed') return { state: priorState, receipt: prior };
  await dispatchToolCall(deploymentRuntime(raw), intent.operation, intent.params, {
    remote: true, transport: 'http', auth, sourceId: b.sourceId, config: { engine: raw.kind },
    logger: { info() {}, warn() {}, error() {} },
  });
  const row = await nativeReceipt(raw, b, String(intent.params.request_id));
  const state = nativeReceiptState(row, b, intent);
  return { state: state === 'absent' ? 'failed' : state, receipt: row };
}

const uuidOf = (hex: string) => `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
/** Deterministic request ID from the job's retained request and a frozen item key: stable across replays, unique per job. */
export function reservedRequestId(digestHex: string): string { return uuidOf(digestHex); }

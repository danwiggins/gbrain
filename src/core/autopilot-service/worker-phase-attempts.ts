/**
 * Shared provider-attempt discipline for the Track D4b takes adapters
 * (worker-phase-grade.ts, worker-phase-calibration.ts). Same rules as D4's
 * propose_takes, generalized to a frozen list of call SLOTS:
 *
 *  - The attempt marker, the cross-job unresolved-attempt counter and the
 *    SETTLED estimate commit in one fenced transaction immediately before the
 *    first call. The estimate is an upper bound: per slot, one token per UTF-8
 *    input byte (the slot's frozen maximum prompt bytes) plus the slot's full
 *    output cap, priced for the slot's own model.
 *  - Calls run under a per-attempt invocation guard (the gateway then sends
 *    every SDK request with `maxRetries: 0`). The guard admits a chat call only
 *    into an unused slot with exactly that model and output cap, and only while
 *    the summed slot costs stay within the settled estimate. A third retry, a
 *    fallback or unpriced model, or a different cap is refused before it is made.
 *  - Callers render each prompt themselves and refuse it (no call) when it
 *    exceeds its slot's byte bound (`assertSlotBytes`).
 *  - An attempt resolves (estimate reconciled to measured actual, counter
 *    decremented) only when every request it made returned measured usage. A
 *    request without usage (timeout, connection error) keeps the settled
 *    estimate charged and the attempt UNRESOLVED; the counter then blocks a
 *    repeat on identical content in every later job.
 */
import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { costForUsage } from '../budget/budget-tracker.ts';
import { recordSpend } from '../spend-log.ts';
import type { AIInvocationGuard } from '../ai/invocation-guard.ts';
import type { WorkerExecutionBinding } from './worker-extraction-permit.ts';

export type PricingOverrides = Parameters<typeof costForUsage>[4];
/** One admissible provider request: exact model and output cap, with its prompt's byte bound. */
export interface AttemptSlot { model: string; maxOutputTokens: number; maxInputBytes: number; }
/** What the guard observed: requests admitted, and whether any settled without measured usage. */
export interface AttemptLedger { attempts: number; unknownUsage: boolean; }
export const newLedger = (): AttemptLedger => ({ attempts: 0, unknownUsage: false });

/** A prompt the settled estimate does not cover: refused before any request is made. */
export class SlotRefusedError extends OperationError {
  constructor() { super('budget_exhausted', 'This provider request exceeds the attempt budget settled before the call.'); }
}

/** Exactly what String.prototype.trim removes (ECMAScript WhiteSpace + LineTerminator). */
const JS_TRIM_CHARS = '\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff';
/**
 * SQL twin of isPrivatePage (worker-phase-atoms.ts): a page is private when its
 * frontmatter `visibility`, trimmed as JavaScript trims and lower-cased, is
 * `private`. The shared search fragment compares the raw value exactly, so
 * ` Private ` passes it; the protected takes adapters use this one.
 * `pageAlias` is a code-provided literal.
 */
export function normalizedPrivateFilter(pageAlias: string): string {
  return `lower(btrim(COALESCE(${pageAlias}.frontmatter->>'visibility','world'),'${JS_TRIM_CHARS}')) <> 'private'`;
}

export async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>): Promise<void> {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
}
export async function refreshGateway(raw: BrainEngine): Promise<void> {
  const { refreshGatewayEnvFromFilePlane, reconfigureGatewayWithEngine } = await import('../ai/gateway.ts');
  refreshGatewayEnvFromFilePlane();
  await reconfigureGatewayWithEngine(raw);
}
/** The phase's USD cap from the file-plane config, exactly as BaseCyclePhase resolves it. */
export function filePlaneBudget(config: unknown, key: string, fallback: number): number {
  const raw = (config as Record<string, unknown> | null | undefined)?.[key];
  const parsed = typeof raw === 'number' ? raw : typeof raw === 'string' ? Number.parseFloat(raw) : NaN;
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

/** Per-request framing (role markers, message envelope) on top of the prompt's own bytes, in tokens. */
export const FRAMING_MARGIN_TOKENS = 32;
export const slotCost = (slot: AttemptSlot, overrides: PricingOverrides) =>
  costForUsage(slot.model, slot.maxInputBytes + FRAMING_MARGIN_TOKENS, slot.maxOutputTokens, 'chat', overrides);
/** Sum of every slot's upper-bound cost, or null when any slot's model is unpriced. */
export function settledEstimate(slots: readonly AttemptSlot[], overrides: PricingOverrides): number | null {
  let total = 0;
  for (const slot of slots) {
    const cost = slotCost(slot, overrides);
    if (cost === null || !Number.isFinite(cost)) return null;
    total += cost;
  }
  return total;
}
export function assertSlotBytes(prompt: string, slot: AttemptSlot): void {
  if (Buffer.byteLength(prompt) > slot.maxInputBytes) throw new SlotRefusedError();
}

export function slotAttemptGuard(slots: readonly AttemptSlot[], estimateUsd: number, overrides: PricingOverrides,
  ledger: AttemptLedger = newLedger()): AIInvocationGuard {
  const used = new Set<number>(); let admitted = 0;
  return async call => {
    const index = call.kind !== 'chat' ? -1
      : slots.findIndex((s, i) => !used.has(i) && s.model === call.model && s.maxOutputTokens === call.maxOutputTokens);
    const cost = index < 0 ? null : slotCost(slots[index], overrides);
    if (cost === null || !Number.isFinite(cost) || admitted + cost > estimateUsd + 1e-12) throw new SlotRefusedError();
    used.add(index); admitted += cost; ledger.attempts++;
    return { async settle(usage) { if (usage === null) ledger.unknownUsage = true; } };
  };
}

/** Cross-job counter rows (extract_atoms_transcript_state, reserved file_path prefix, never tombstoned). */
export async function unresolvedAttempts(tx: Pick<BrainEngine, 'executeRaw'>, sourceId: string, filePath: string, hash16: string): Promise<number> {
  const [row] = await tx.executeRaw<{ fail_count: number | string }>(`SELECT fail_count FROM extract_atoms_transcript_state
    WHERE source_id=$1 AND file_path=$2 AND content_hash=$3`, [sourceId, filePath, hash16]);
  return Number(row?.fail_count ?? 0);
}
export async function adjustAttempts(tx: BrainEngine, sourceId: string, filePath: string, hash16: string, delta: 1 | -1): Promise<void> {
  const key = [sourceId, filePath, hash16];
  if (delta === 1) {
    await tx.executeRaw(`INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
      VALUES($1,$2,$3,1,FALSE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET
        fail_count=extract_atoms_transcript_state.fail_count+1,updated_at=now()`, key);
    return;
  }
  await tx.executeRaw('UPDATE extract_atoms_transcript_state SET fail_count=fail_count-1,updated_at=now() WHERE source_id=$1 AND file_path=$2 AND content_hash=$3', key);
  await tx.executeRaw('DELETE FROM extract_atoms_transcript_state WHERE source_id=$1 AND file_path=$2 AND content_hash=$3 AND fail_count<=0', key);
}
/** Signed spend row under the worker principal (settled estimate, then the reconciliation delta). */
export const settleSpend = (tx: BrainEngine, b: Readonly<WorkerExecutionBinding>, usd: number, model: string, operation: string) =>
  usd === 0 ? Promise.resolve()
    : recordSpend(tx, { clientId: b.clientId, tokenName: null, operation, spendCents: Math.round(usd * 1_000_000) / 10_000, model });

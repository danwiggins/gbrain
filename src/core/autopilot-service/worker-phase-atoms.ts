/**
 * Protected `extract_atoms` phase adapter: bounded page discovery, a plan frozen
 * before any provider call, budget-capped extraction under the job's own
 * principal, atom pages published ONLY as native `put_page` requests with
 * reserved request IDs, and a durable stale/zero-yield checkpoint.
 *
 * Order per job (all owner code; handlers see only the controlled context):
 *  1. Genuine skips: a pack that does not declare extract_atoms; nothing to do.
 *     A checkout-backed default source is `unmigrated_checkout` (its transcript
 *     corpus needs filesystem discovery that is not migrated here).
 *  2. Plan (insert-once, before provider work): discovered items, their content
 *     hashes, frozen run settings and reserved request IDs.
 *  3. Per item, a fresh live-permit proof precedes every NEW paid call. The
 *     provider result is frozen as an item record (prepared atom Markdown bound
 *     to its reserved IDs) before any publication. A replay never re-asks the
 *     provider for a recorded item; it re-submits the identical intent, which
 *     the native journal answers with the original receipt.
 *  4. Zero-yield and repeatedly malformed items are checkpointed by content hash
 *     in extract_atoms_transcript_state under a reserved page key (a source-page
 *     frontmatter stamp would be a canonical edit).
 * Pending native receipts park the job without an attempt. `visibility: private`
 * pages are never sent to the provider: this adapter holds no private-input
 * permit (unlike protected extraction's privateExtractionSources), and the atom
 * pages it publishes are not private. Not migrated here (follow-up):
 * atom-provenance graph edges and the extract receipt page.
 */
import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { digest } from '../persistence/digest.ts';
import { deploymentRuntime } from '../persistence/deployment-runtime.ts';
import { intentDigest } from '../persistence/journal.ts';
import { parseMutationPrecondition } from '../persistence/preconditions.ts';
import { dispatchToolCall } from '../../mcp/dispatch.ts';
import { chat, isAvailable, withBudgetTracker } from '../ai/gateway.ts';
import { createGlobalLlmHaltTracker } from '../ai/errors.ts';
import { BudgetExhausted } from '../budget/budget-tracker.ts';
import { recordSpend } from '../spend-log.ts';
import { truncateUtf8 } from '../text-safe.ts';
import { upsertExtractRollup } from '../extract/rollup-writer.ts';
import { assertAtomImportBinding, discoverExtractablePages, EXTRACT_PROMPT, MAX_DETERMINISTIC_FAILURES, parseAtomsOutcome,
  protectedPageCheckpointKey, renderAtomMarkdown, resolvePageAtomSlug, resolvePageDiscoveryLimit } from '../cycle/extract-atoms.ts';
import { createExtractAtomsBudgetTracker, resolveExtractAtomsSettings, type ExtractAtomsSettings } from '../cycle/extract-atoms-settings.ts';
import { assertWorkerExecutionPhase, prepareWorkerExecutionPhase, readWorkerExecutionBinding,
  type WorkerExecutionBinding, type WorkerExecutionPermit } from './worker-extraction-permit.ts';
import { WorkerTaskParkedError } from './worker-task-parked.ts';
import { artifactFile, assertHeader, jobHeader, outcomeFile, phaseHeader, PhaseIntegrityError, readPhaseArtifact,
  writePhaseArtifact, type PhaseHeader } from './worker-phase-contract.ts';
import type { PhaseRunResult } from './worker-phase-facts.ts';

/** Reserved publications per item; the prompt asks for 1-3 atoms. Extra atoms are counted, not published. */
export const ITEM_ATOM_LIMIT = 8;
const DEADLINE_MARGIN_MS = 60_000;

export interface AtomsCredential { prepare(clientId: string): Promise<unknown>; current(clientId: string): string; }
export interface AtomsDeps { config: GBrainConfig; credential: AtomsCredential; }

interface PlanItem { ordinal: number; slug: string; contentHash: string; requestIds: string[]; }
interface AtomsPlan extends Omit<PhaseHeader, 'generation'> {
  extractedAt: string; settings: ExtractAtomsSettings; limit: number; discovered: number; items: PlanItem[];
}
interface PreparedPage { requestId: string; slug: string; expectedRevision: string | null; content: string; }
type ItemState = 'prepared' | 'zero_yield' | 'malformed' | 'tombstoned' | 'superseded' | 'binding_conflict';
interface ItemRecord extends Omit<PhaseHeader, 'generation'> {
  ordinal: number; slug: string; contentHash: string; state: ItemState; failCount: number; dropped: number; pages: PreparedPage[];
}
export interface AtomsOutcome extends PhaseHeader {
  disposition: 'complete' | 'backlog' | 'not_in_active_pack' | 'unmigrated_checkout' | 'provider_unavailable';
  planned: number; recorded: number; published: number; failedPublications: number;
  budgetExhausted: boolean; providerFailures: number; spendUsd: number;
}

const PLAN = 'plan';
const itemFile = (ordinal: number) => artifactFile('extract_atoms', `item-${ordinal}`);
const uuidOf = (hex: string) => `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
/** Deterministic from the job's retained request and the frozen item: stable across replays, unique per job. */
const reserve = (b: Readonly<WorkerExecutionBinding>, slug: string, contentHash: string, ordinal: number) =>
  Array.from({ length: ITEM_ATOM_LIMIT }, (_, k) => uuidOf(digest({ v: 1, job: b.requestId, phase: 'extract_atoms', slug, contentHash, ordinal, k })));

const putPageParams = (sourceId: string, page: PreparedPage): Record<string, unknown> => ({
  slug: page.slug, content: page.content, source_id: sourceId, request_id: page.requestId,
  ...(page.expectedRevision ? { expected_revision: page.expectedRevision } : {}),
});
/** The digest the native journal binds to this exact intent (same normalization as page submission). */
function expectedIntentDigest(sourceId: string, page: PreparedPage): string {
  const params = putPageParams(sourceId, page);
  const callerIntent: Record<string, unknown> = { ...params, ...parseMutationPrecondition(params) };
  delete callerIntent.request_id;
  return intentDigest({ operation: 'put_page', sourceId, slug: page.slug.toLowerCase(), callerIntent });
}
interface Receipt { state: string; operation: string; source_id: string; source_incarnation: string; slug: string; digest: string; }
async function receipt(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>, requestId: string): Promise<Receipt | null> {
  const [row] = await db.executeRaw<Receipt>(`SELECT state,operation,source_id,source_incarnation,slug,digest FROM persistence_requests
    WHERE principal_kind='oauth_client' AND principal_id=$1 AND request_id=$2::uuid`, [b.clientId, requestId]);
  return row ?? null;
}
const TERMINAL = new Set(['committed', 'failed', 'conflict', 'cancelled']);
/** committed only when the native receipt is exactly this frozen intent. */
function receiptState(row: Receipt | null, b: Readonly<WorkerExecutionBinding>, page: PreparedPage): 'committed' | 'pending' | 'failed' | 'absent' {
  if (!row) return 'absent';
  if (row.operation !== 'put_page' || row.source_id !== b.sourceId || row.source_incarnation !== b.sourceIncarnation
    || row.slug !== page.slug.toLowerCase() || row.digest !== expectedIntentDigest(b.sourceId, page)) throw new PhaseIntegrityError();
  if (row.state === 'committed') return 'committed';
  return TERMINAL.has(row.state) ? 'failed' : 'pending';
}

async function liveSource(db: Pick<BrainEngine, 'executeRaw'>, b: Readonly<WorkerExecutionBinding>) {
  const [source] = await db.executeRaw<{ incarnation: string; archived: boolean; local_path: string | null }>(
    'SELECT incarnation,archived,local_path FROM sources WHERE id=$1', [b.sourceId]);
  if (!source || source.archived || source.incarnation !== b.sourceIncarnation) {
    throw new OperationError('permission_denied', 'The original cycle source is no longer available.');
  }
  return source;
}
async function packDeclares(engine: BrainEngine): Promise<boolean> {
  const { packDeclaresPhase } = await import('../cycle.ts');
  return packDeclaresPhase(engine, 'extract_atoms');
}
const discover = (db: BrainEngine, sourceId: string, limit: number) =>
  discoverExtractablePages(db, sourceId, undefined, limit, { strict: true, protectedCheckpoints: true, excludePrivate: true });

/** Durable per-content checkpoint row (zero-yield = tombstoned now; malformed = counted, tombstoned at the bound). */
async function checkpoint(tx: BrainEngine, sourceId: string, slug: string, contentHash: string, kind: 'zero_yield' | 'malformed'): Promise<number> {
  const rows = await tx.executeRaw<{ fail_count: number | string; tombstoned: boolean }>(kind === 'zero_yield'
    ? `INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
        VALUES($1,$2,$3,0,TRUE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET tombstoned=TRUE,updated_at=now()
        RETURNING fail_count,tombstoned`
    : `INSERT INTO extract_atoms_transcript_state(source_id,file_path,content_hash,fail_count,tombstoned,updated_at)
        VALUES($1,$2,$3,1,FALSE,now()) ON CONFLICT(source_id,file_path,content_hash) DO UPDATE SET
          fail_count=extract_atoms_transcript_state.fail_count+1,
          tombstoned=extract_atoms_transcript_state.tombstoned OR extract_atoms_transcript_state.fail_count+1>=$4,updated_at=now()
        RETURNING fail_count,tombstoned`,
  kind === 'zero_yield' ? [sourceId, protectedPageCheckpointKey(slug), contentHash.slice(0, 16)]
    : [sourceId, protectedPageCheckpointKey(slug), contentHash.slice(0, 16), MAX_DETERMINISTIC_FAILURES]);
  return Number(rows[0]?.fail_count ?? 0);
}
async function checkpointed(db: Pick<BrainEngine, 'executeRaw'>, sourceId: string, slug: string, contentHash: string): Promise<boolean> {
  const rows = await db.executeRaw(`SELECT 1 FROM extract_atoms_transcript_state WHERE source_id=$1 AND file_path=$2 AND content_hash=$3 AND tombstoned`,
    [sourceId, protectedPageCheckpointKey(slug), contentHash.slice(0, 16)]);
  return rows.length > 0;
}

async function workerAuth(raw: BrainEngine, deps: AtomsDeps, b: Readonly<WorkerExecutionBinding>): Promise<AuthInfo> {
  await deps.credential.prepare(b.clientId); // outside every transaction
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(raw), transaction: fn => raw.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const auth = await oauth.verifyAccessToken(deps.credential.current(b.clientId)) as unknown as AuthInfo;
  if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== b.clientId || auth.sourceId !== b.sourceId
    || !auth.scopes.includes('write')) throw new OperationError('permission_denied', 'The worker principal cannot publish atom pages.');
  return auth;
}
/** Native put_page under the worker's own OAuth principal; the journal row is the only answer. */
async function publish(raw: BrainEngine, auth: AuthInfo, b: Readonly<WorkerExecutionBinding>, page: PreparedPage) {
  const prior = receiptState(await receipt(raw, b, page.requestId), b, page);
  if (prior === 'committed' || prior === 'failed') return prior;
  await dispatchToolCall(deploymentRuntime(raw), 'put_page', putPageParams(b.sourceId, page), {
    remote: true, transport: 'http', auth, sourceId: b.sourceId, config: { engine: raw.kind },
    logger: { info() {}, warn() {}, error() {} },
  });
  const state = receiptState(await receipt(raw, b, page.requestId), b, page);
  // No journal row: refused before admission (grant, slug fence, deployment policy).
  return state === 'absent' ? 'failed' : state;
}

async function refreshGateway(raw: BrainEngine): Promise<void> {
  const { refreshGatewayEnvFromFilePlane, reconfigureGatewayWithEngine } = await import('../ai/gateway.ts');
  refreshGatewayEnvFromFilePlane();
  await reconfigureGatewayWithEngine(raw);
}

export async function runProtectedExtractAtoms(raw: BrainEngine, permit: WorkerExecutionPermit, deps: AtomsDeps,
  heartbeat: () => Promise<void>, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<PhaseRunResult> {
  const b = readWorkerExecutionBinding(raw, permit);
  const source = await liveSource(raw, b);
  let phase = await prepareWorkerExecutionPhase(raw, permit);
  const counts = { planned: 0, recorded: 0, published: 0, failedPublications: 0, budgetExhausted: false, providerFailures: 0, spendUsd: 0 };
  const finish = async (disposition: AtomsOutcome['disposition']): Promise<PhaseRunResult> => {
    const outcome: AtomsOutcome = { ...phaseHeader('extract_atoms', b), disposition, ...counts };
    await raw.transaction(async tx => {
      await assertWorkerExecutionPhase(tx, phase);
      await writePhaseArtifact(tx, b.jobId, outcomeFile('extract_atoms', b.generation), outcome);
    });
    return { state: 'ran', disposition };
  };
  if (b.sourceId === 'default' && source.local_path) return finish('unmigrated_checkout');
  if (!await packDeclares(raw)) return finish('not_in_active_pack');

  let plan = await readPhaseArtifact<AtomsPlan>(raw, b.jobId, artifactFile('extract_atoms', PLAN));
  if (plan) assertHeader(plan, jobHeader('extract_atoms', b));
  else {
    const settings = await resolveExtractAtomsSettings(raw);
    const limit = await resolvePageDiscoveryLimit(raw);
    const seen = new Set<string>();
    const pages = (await discover(raw, b.sourceId, limit)).filter(p => !seen.has(p.contentHash) && !!seen.add(p.contentHash));
    if (!pages.length) return finish('complete');
    await refreshGateway(raw);
    if (!isAvailable('chat', settings.model)) return finish('provider_unavailable');
    const [{ now }] = await raw.executeRaw<{ now: Date | string }>('SELECT clock_timestamp() AS now');
    const frozen: AtomsPlan = { ...jobHeader('extract_atoms', b), extractedAt: new Date(now).toISOString(), settings, limit,
      discovered: pages.length, items: pages.map((p, ordinal) => ({ ordinal, slug: p.slug, contentHash: p.contentHash,
        requestIds: reserve(b, p.slug, p.contentHash, ordinal) })) };
    await raw.transaction(async tx => {
      await assertWorkerExecutionPhase(tx, phase);
      await writePhaseArtifact(tx, b.jobId, artifactFile('extract_atoms', PLAN), frozen);
    });
    plan = frozen;
  }
  counts.planned = plan.items.length;
  const settings = plan.settings;
  const tracker = await createExtractAtomsBudgetTracker(raw, settings);
  const halt = createGlobalLlmHaltTracker();
  const stopAt = b.deadlineAtMs === null ? Infinity : b.deadlineAtMs - DEADLINE_MARGIN_MS;
  let auth: AuthInfo | undefined; let pending = false; let providerReady = false; let halted = false;
  let unsettled = 0; // items whose recorded state leaves the content discoverable (retryable)
  // Every provider spend of this run settles to the principal, however the run ends.
  try {
    for (const item of plan.items) {
      signal?.throwIfAborted();
      if (shutdownSignal?.aborted) return { state: 'parked', reason: 'worker_shutdown' };
      let record = await readPhaseArtifact<ItemRecord>(raw, b.jobId, itemFile(item.ordinal));
      if (record) assertHeader(record, { ...jobHeader('extract_atoms', b), ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash });
      else {
        if (halted || counts.budgetExhausted || tracker.totalSpent >= settings.budgetCap || Date.now() >= stopAt) continue;
        const snapshot = await raw.readPageSnapshot(item.slug, { sourceId: b.sourceId });
        const base = { ...jobHeader('extract_atoms', b), ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash, failCount: 0, dropped: 0, pages: [] as PreparedPage[] };
        let next: ItemRecord;
        let promptContent = '';
        let parsed: ReturnType<typeof parseAtomsOutcome> | undefined;
        if (!snapshot || snapshot.page.content_hash !== item.contentHash) next = { ...base, state: 'superseded' };
        else {
          if (!providerReady) { await refreshGateway(raw); providerReady = true; }
          // A fresh live-permit proof precedes every NEW paid provider attempt.
          phase = await prepareWorkerExecutionPhase(raw, permit);
          promptContent = truncateUtf8(snapshot.page.compiled_truth, settings.maxInputChars);
          try {
            const result = await withBudgetTracker(tracker, () => chat({ model: settings.model, system: EXTRACT_PROMPT,
              messages: [{ role: 'user', content: `Source: ${item.slug}\n\n---\n\n${promptContent}` }], maxTokens: settings.maxOutputTokens,
              abortSignal: signal }));
            halt.reset();
            parsed = parseAtomsOutcome(result.text);
          } catch (error) {
            if (error instanceof BudgetExhausted) { counts.budgetExhausted = true; continue; }
            if ((error as { name?: string })?.name === 'AbortError') throw error;
            counts.providerFailures++;
            if (halt.observe(error) !== 'continue') halted = true;
            continue; // transient/provider failure: retryable, never counted against the content
          }
          if (settings.pacingMs > 0) await Bun.sleep(settings.pacingMs);
          if (!parsed.ok) next = { ...base, state: 'malformed' };
          else if (!parsed.atoms.length) next = { ...base, state: 'zero_yield' };
          else {
            const pages: PreparedPage[] = []; let dropped = 0; let conflict = false;
            for (const atom of parsed.atoms) {
              const slug = await resolvePageAtomSlug(raw, atom.title, item.slug, b.sourceId);
              if (pages.length >= ITEM_ATOM_LIMIT || pages.some(p => p.slug === slug)) { dropped++; continue; }
              try { await assertAtomImportBinding(raw, slug, b.sourceId, item.slug); } catch { conflict = true; break; }
              const existing = await raw.readPageSnapshot(slug, { sourceId: b.sourceId });
              pages.push({ requestId: item.requestIds[pages.length], slug, expectedRevision: existing?.revision ?? null,
                content: renderAtomMarkdown(atom, { kind: 'page', slug: item.slug }, promptContent, item.contentHash.slice(0, 16), plan.extractedAt) });
            }
            next = conflict ? { ...base, state: 'binding_conflict' } : { ...base, state: 'prepared', dropped, pages };
          }
        }
        const frozenItem = next;
        record = await raw.transaction(async tx => {
          await assertWorkerExecutionPhase(tx, phase);
          let state = frozenItem.state; let failCount = 0;
          if (state === 'zero_yield') await checkpoint(tx, b.sourceId, item.slug, item.contentHash, 'zero_yield');
          if (state === 'malformed') {
            failCount = await checkpoint(tx, b.sourceId, item.slug, item.contentHash, 'malformed');
            if (failCount >= MAX_DETERMINISTIC_FAILURES) state = 'tombstoned';
          }
          const value: ItemRecord = { ...frozenItem, state, failCount };
          await writePhaseArtifact(tx, b.jobId, itemFile(item.ordinal), value);
          return value;
        });
      }
      await heartbeat();
      counts.recorded++;
      if (record.state === 'malformed' || record.state === 'superseded' || record.state === 'binding_conflict') unsettled++;
      for (const page of record.pages) {
        auth ??= await workerAuth(raw, deps, b);
        const state = await publish(raw, auth, b, page);
        if (state === 'committed') counts.published++;
        else if (state === 'failed') counts.failedPublications++;
        else pending = true;
      }
    }
  } finally {
    counts.spendUsd = tracker.totalSpent;
    if (tracker.totalSpent > 0) {
      await recordSpend(raw, { clientId: b.clientId, tokenName: null, operation: 'extract_atoms', spendCents: Math.ceil(tracker.totalSpent * 100) });
    }
  }
  if (pending) return { state: 'parked', reason: 'native_receipts_pending' };
  await upsertExtractRollup(raw, { kind: 'atoms', source_id: b.sourceId, cost_delta: tracker.totalSpent,
    round_completed_delta: counts.providerFailures === 0 ? 1 : 0, halt_delta: counts.providerFailures > 0 ? 1 : 0 });
  const complete = counts.recorded === counts.planned && unsettled === 0 && counts.failedPublications === 0 && !counts.budgetExhausted
    && counts.providerFailures === 0 && plan.discovered < plan.limit;
  return finish(complete ? 'complete' : 'backlog');
}

/**
 * Read-only completion proof. A recorded plan with no outcome yet parks while
 * any frozen publication is still pending. `complete` requires every frozen
 * atom page to hold its exact committed native receipt, every zero-yield or
 * tombstoned item to hold its checkpoint, and discovery to find no remaining
 * work now. A pack skip is re-checked against the current pack.
 */
export async function verifyProtectedExtractAtoms(tx: BrainEngine, b: Readonly<WorkerExecutionBinding>): Promise<boolean> {
  const plan = await readPhaseArtifact<AtomsPlan>(tx, b.jobId, artifactFile('extract_atoms', PLAN));
  if (plan) assertHeader(plan, jobHeader('extract_atoms', b));
  const records: ItemRecord[] = [];
  for (const item of plan?.items ?? []) {
    const record = await readPhaseArtifact<ItemRecord>(tx, b.jobId, itemFile(item.ordinal));
    if (!record) continue;
    assertHeader(record, { ...jobHeader('extract_atoms', b), ordinal: item.ordinal, slug: item.slug, contentHash: item.contentHash });
    if (record.pages.some((page, k) => page.requestId !== item.requestIds[k])) throw new PhaseIntegrityError();
    records.push(record);
  }
  const states = [];
  for (const record of records) for (const page of record.pages) states.push(receiptState(await receipt(tx, b, page.requestId), b, page));
  if (states.includes('pending')) throw new WorkerTaskParkedError('native_receipts_pending');
  const outcome = await readPhaseArtifact<AtomsOutcome>(tx, b.jobId, outcomeFile('extract_atoms', b.generation));
  if (!outcome) return false;
  assertHeader(outcome, phaseHeader('extract_atoms', b));
  if (outcome.disposition === 'not_in_active_pack') return !await packDeclares(tx);
  if (outcome.disposition !== 'complete') return false;
  if (plan && records.length !== plan.items.length) return false;
  if (states.some(state => state !== 'committed')) return false;
  for (const record of records) {
    if ((record.state === 'zero_yield' || record.state === 'tombstoned') && !await checkpointed(tx, b.sourceId, record.slug, record.contentHash)) return false;
  }
  return (await discover(tx, b.sourceId, 1)).length === 0;
}

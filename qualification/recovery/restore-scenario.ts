/** Synthetic post-cutover G5 scenario shared by the PGLite and PostgreSQL fixtures.
 * Operator-owned arrangement only: no production data, credentials or network. */
import { expect } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { chmodSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { BrainEngine } from '../../src/core/engine.ts';
import type { OperationContext } from '../../src/core/ops/contract.ts';
import { registerLocalWriter } from '../../src/core/persistence/identity.ts';
import { submissionAuthority } from '../../src/core/persistence/authority.ts';
import { admitWrite, claimNextWrite } from '../../src/core/persistence/journal.ts';
import { publishMutation } from '../../src/core/persistence/coordinator.ts';
import { PersistenceConsumer } from '../../src/core/persistence/consumer.ts';
import type { WriteRequest } from '../../src/core/persistence/model.ts';
import { digest } from '../../src/core/persistence/digest.ts';
import { captureNativeRecoveryCatalog, recoveryCatalogFingerprint } from '../../src/core/persistence/recovery-catalog.ts';
import { createNativeRecoveryCapture } from '../../src/core/persistence/recovery-export.ts';
import { recoveryRowExpression } from '../../src/core/persistence/recovery-rows.ts';
import type { RecoveryIdentity } from '../../src/core/persistence/recovery-inventory.ts';
import { applyCurrentAuthOverlay, assertOverlayOnlyDelta, compareNativeRecoveryEvidence, evidenceRowImages,
  nativeRecoveryDecision, readNativeRecoveryEvidence, reconcileRecoveredJournal, verifyRestoredNativeTarget,
  type AcknowledgedRequest, type CurrentAuthOverlay, type NativeRecoveryEvidence, type SurvivingRecoveryEvidence,
} from '../../src/core/persistence/recovery-restore.ts';

export const N_POST_CAPTURE = 5;
const roots: string[] = [];
export function privateRoot(): string {
  const root = mkdtempSync(join(tmpdir(), 'gbrain-recovery-restore-')); chmodSync(root, 0o700); roots.push(root); return root;
}
export function scenarioRoots(): readonly string[] { return roots; }

export interface Checkpoint { evidence: NativeRecoveryEvidence; archive: string; dump: { file: string; size: number; sha256: string } }
export interface ScenarioBackend {
  kind: 'pglite' | 'postgres';
  checkpoint(engine: BrainEngine, expected: RecoveryIdentity, name: string): Promise<Checkpoint>;
  lose(engine: BrainEngine): Promise<void>;
  restore(dump: Checkpoint['dump'], name: string): Promise<BrainEngine>;
  close(engine: BrainEngine): Promise<void>;
}

const SOURCE_A = 'recovery-source-a', SOURCE_B = 'recovery-source-b';
const ctx = (engine: BrainEngine, sourceId: string): OperationContext => ({ engine, config: { engine: engine.kind }, sourceId,
  remote: false, dryRun: false, logger: { info() {}, warn() {}, error() {} } });
async function admit(engine: BrainEngine, sourceId: string, slug: string): Promise<WriteRequest> {
  const [source] = await engine.executeRaw<{ incarnation: string }>('SELECT incarnation FROM sources WHERE id=$1', [sourceId]);
  const authority = await submissionAuthority(ctx(engine, sourceId), 'put_page', sourceId, source.incarnation, slug);
  return admitWrite(engine, { principal: authority.principal, operation: 'put_page', requestId: randomUUID(),
    sourceId, sourceIncarnation: source.incarnation, slug, pageId: null, callerIntent: { content: 'Synthetic ' + slug },
    intent: { content: 'Synthetic ' + slug }, authority });
}
const prepared = (row: WriteRequest) => ({ observedRevision: null, apply: async (tx: BrainEngine) => {
  await tx.putPage(row.slug, { type: 'note', title: row.slug, compiled_truth: 'Synthetic ' + row.slug, timeline: '', frontmatter: {} },
    { sourceId: row.source_id });
  return { status: 'created' };
} });
async function commit(engine: BrainEngine, hostId: string, expectedId: string): Promise<AcknowledgedRequest> {
  const claimed = await claimNextWrite(engine, hostId);
  if (!claimed || claimed.id !== expectedId) throw new Error('Synthetic FIFO claim changed.');
  const done = await publishMutation(engine, claimed, prepared(claimed), hostId);
  expect(done.state).toBe('committed');
  // The caller-retained acknowledgement: original identity plus outcome digest.
  return { id: done.id, principalKind: done.principal_kind, principalId: done.principal_id, requestId: done.request_id,
    sequence: String(done.sequence), state: 'committed', outcomeSha256: digest(done.outcome) };
}
/** The same native text image the capture writes, read live (a retained cursor observation). */
async function liveRowImage(engine: BrainEngine, table: string, where: string, params: unknown[]): Promise<string> {
  return engine.transaction(async tx => {
    const catalog = await (async () => {
      const [{ columns }] = await tx.executeRaw<{ columns: unknown }>(`SELECT COALESCE(jsonb_agg(jsonb_build_object('name',a.attname)
        ORDER BY a.attnum),'[]'::jsonb)::text AS columns FROM pg_attribute a WHERE a.attrelid=('public.'||$1)::regclass
        AND a.attnum>0 AND NOT a.attisdropped`, [table]);
      return JSON.parse(columns as string) as Array<{ name: string }>;
    })();
    for (const sql of ["SET LOCAL TIME ZONE 'UTC'", "SET LOCAL DateStyle = 'ISO, YMD'", "SET LOCAL IntervalStyle = 'postgres'",
      "SET LOCAL bytea_output = 'hex'", 'SET LOCAL extra_float_digits = 3']) await tx.executeRaw(sql);
    const relation = { columns: catalog.map(c => ({ ...c, type: 'text', notNull: false, identity: '', generated: '', default: null })) };
    const rows = await tx.executeRaw<{ image: string }>(`SELECT ${recoveryRowExpression(relation)} AS image FROM ONLY public.${table} AS r WHERE ${where}`, params);
    if (rows.length !== 1) throw new Error('Retained row image must select exactly one row.');
    return rows[0].image;
  });
}

export async function expectedIdentity(engine: BrainEngine, producerSource: string, artifactSha256: string): Promise<RecoveryIdentity> {
  return engine.transactionDirect(async tx => {
    await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
    const catalog = await captureNativeRecoveryCatalog(tx);
    return { format: 'gbrain-native-row-recovery-v1', schema: '159', engine: engine.kind, brainId: catalog.brainId,
      producerSource, producerArtifactSha256: artifactSha256, schemaSha256: recoveryCatalogFingerprint(catalog) };
  });
}

export interface Arranged { hostId: string; straddle: WriteRequest; revokedTokenId: string; revokedClientId: string; revokedWriterId: string }
/** Baseline before capture point C0, including one request still queued at C0. */
export async function arrangeSource(engine: BrainEngine): Promise<Arranged> {
  const hostId = randomUUID();
  for (const id of [SOURCE_A, SOURCE_B]) await engine.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [id]);
  await registerLocalWriter(engine, 'cli');
  const stdio = await registerLocalWriter(engine, 'stdio');
  const [token] = await engine.executeRaw<{ id: string }>(`INSERT INTO access_tokens(name,token_hash,scopes)
    VALUES('synthetic-recovery-token','synthetic-hash-'||gen_random_uuid()::text,ARRAY['read']) RETURNING id::text AS id`);
  await engine.executeRaw(`INSERT INTO access_tokens(name,token_hash,scopes) VALUES('synthetic-kept-token','synthetic-kept-'||gen_random_uuid()::text,ARRAY['read'])`);
  const clientId = 'synthetic-recovery-client';
  await engine.executeRaw(`INSERT INTO oauth_clients(client_id,client_name) VALUES($1,'Synthetic recovery client')`, [clientId]);
  await engine.executeRaw(`INSERT INTO oauth_tokens(token_hash,token_type,client_id,expires_at) VALUES('synthetic-session-'||gen_random_uuid()::text,'access',$1,4102444800)`, [clientId]);
  await engine.executeRaw(`INSERT INTO op_checkpoints(op,fingerprint,completed_keys) VALUES('sync','recovery-fixture','["a"]'::jsonb)`);
  const baseline = await admit(engine, SOURCE_A, 'baseline-before-capture');
  await commit(engine, hostId, baseline.id);
  const straddle = await admit(engine, SOURCE_A, 'queued-at-capture-committed-after');
  return { hostId, straddle, revokedTokenId: token.id, revokedClientId: clientId, revokedWriterId: stdio.id };
}

export interface PostCutover { acknowledged: AcknowledgedRequest[]; pendingIds: string[]; runningId: string; cursorImage: string }
/** Accepted, acknowledged writes after C0, an advanced cursor, and pending families. */
export async function postCaptureWrites(engine: BrainEngine, arranged: Arranged): Promise<PostCutover> {
  const acknowledged = [await commit(engine, arranged.hostId, arranged.straddle.id)];
  for (let i = 0; i < N_POST_CAPTURE - 1; i++) {
    const row = await admit(engine, SOURCE_A, `post-capture-${i}`);
    acknowledged.push(await commit(engine, arranged.hostId, row.id));
  }
  await engine.executeRaw(`UPDATE op_checkpoints SET completed_keys='["a","b","c"]'::jsonb,updated_at=now()
    WHERE op='sync' AND fingerprint='recovery-fixture'`);
  const cursorImage = await liveRowImage(engine, 'op_checkpoints', "op='sync' AND fingerprint='recovery-fixture'", []);
  // A claim held by the lost host: running, unpublished, short lease, own root.
  const running = await admit(engine, SOURCE_B, 'claimed-by-lost-host');
  const claim = await claimNextWrite(engine, arranged.hostId, 1);
  if (!claim || claim.id !== running.id || claim.state !== 'running') throw new Error('Synthetic stale claim missing.');
  const pendingIds = [(await admit(engine, SOURCE_A, 'pending-0')).id, (await admit(engine, SOURCE_A, 'pending-1')).id];
  return { acknowledged, pendingIds, runningId: running.id, cursorImage };
}

/** Independent current auth plane: revocations that happen after the final dump. */
export function currentOverlay(arranged: Arranged): CurrentAuthOverlay {
  const revokedAt = '2026-10-27T12:00:00.000000Z';
  return { format: 'gbrain-current-auth-overlay-v1', epoch: '7', capturedAt: '2026-10-27T12:05:00Z',
    accessTokens: [{ id: arranged.revokedTokenId, revokedAt }, { id: randomUUID(), revokedAt }],
    oauthClients: [{ clientId: arranged.revokedClientId, revokedAt }], localWriters: [{ id: arranged.revokedWriterId, revokedAt }],
    config: [{ key: 'recovery.fixture_policy', value: 'current' }] };
}

async function captureOf(engine: BrainEngine, expected: RecoveryIdentity) {
  const capture = await createNativeRecoveryCapture(engine, { directory: privateRoot(), expected });
  return readNativeRecoveryEvidence(capture.archive, privateRoot());
}

/** The complete positive + negative G5 rehearsal on one backend. */
export async function runScenario(source: BrainEngine, backend: ScenarioBackend, expected: RecoveryIdentity) {
  const arranged = await arrangeSource(source);
  const c0 = await backend.checkpoint(source, expected, 'c0');
  const post = await postCaptureWrites(source, arranged);
  // Producer quiescence point (single in-process writer in this fixture).
  const c1 = await backend.checkpoint(source, expected, 'c1');
  const overlay = currentOverlay(arranged);
  await applyCurrentAuthOverlay(source, overlay);  // the live plane moves on after the final dump
  await backend.lose(source);
  const surviving: SurvivingRecoveryEvidence = { acknowledged: post.acknowledged,
    rowImages: [{ schema: 'public', table: 'op_checkpoints', image: post.cursorImage }] };

  // Positive: fresh fenced target from the final native dump.
  const target = await backend.restore(c1.dump, 't1');
  const verified = await verifyRestoredNativeTarget(target, c1.evidence,
    { captureDirectory: privateRoot(), evidenceDirectory: privateRoot(), expected });
  expect(verified.comparison.equal).toBe(true);
  expect(verified.comparison.rolesEqual && verified.comparison.membershipsEqual).toBe(true);
  const reconciliation = reconcileRecoveredJournal(verified.evidence, surviving);
  expect(reconciliation.refusals).toEqual([]);
  expect(reconciliation.acknowledgedPresent).toBe(N_POST_CAPTURE);
  expect(reconciliation.rowImagesPresent).toBe(1);
  expect(reconciliation.pending.map(p => [p.id, p.decision])).toEqual([[post.runningId, 'native_expired_claim_release'],
    [post.pendingIds[0], 'retained_queued_native_fifo'], [post.pendingIds[1], 'retained_queued_native_fifo']]);
  const overlayResult = await applyCurrentAuthOverlay(target, overlay);
  expect(overlayResult.accessTokensRevoked).toEqual([arranged.revokedTokenId]);
  expect(overlayResult.accessTokensAbsent.length).toBe(1);
  expect(overlayResult.oauthClientsRevoked).toEqual([arranged.revokedClientId]);
  expect(overlayResult.oauthTokensDeleted).toBe(1);
  expect(overlayResult.localWritersRevoked).toEqual([arranged.revokedWriterId]);
  const afterOverlay = await captureOf(target, expected);
  const overlayDelta = compareNativeRecoveryEvidence(verified.evidence, afterOverlay);
  assertOverlayOnlyDelta(overlayDelta);
  expect(overlayDelta.changedTables).toEqual(['public.access_tokens', 'public.config', 'public.oauth_clients',
    'public.oauth_tokens', 'public.persistence_local_writers']);
  // Reapplying the overlay is idempotent: an earlier revocation time is never replaced.
  await applyCurrentAuthOverlay(target, { ...overlay, accessTokens: [{ id: arranged.revokedTokenId, revokedAt: '2026-10-28T00:00:00Z' }] });
  const reapplied = compareNativeRecoveryEvidence(afterOverlay, await captureOf(target, expected));
  expect(reapplied.equal).toBe(true);
  const decision = nativeRecoveryDecision({ restore: verified.comparison, reconciliation, overlay: overlayResult, overlayDelta });
  expect(decision.status).toBe('verified_fenced');
  expect(decision.servingActivated).toBe(false);
  expect(decision.production_gates_passed).toEqual([]);

  // Simulated operator activation: the EXISTING native consumer completes pending
  // requests under their original identities. No resubmission, no new IDs.
  const requestsBefore = evidenceRowImages(afterOverlay, 'public', 'persistence_requests').length;
  for (let round = 0; round < 12; round++) {
    const consumer = new PersistenceConsumer(target, { engine: target.kind } as never, async (_e, row) => prepared(row),
      { hostId: randomUUID(), concurrency: 1, onError: () => {} });
    await consumer.tick(); await consumer.stop();
    const [{ open }] = await target.executeRaw<{ open: string }>(
      `SELECT count(*)::text AS open FROM persistence_requests WHERE state NOT IN ('committed','conflict','failed','cancelled')`);
    if (open === '0') break;
  }
  const completed = await captureOf(target, expected);
  const journal = reconcileRecoveredJournal(completed, surviving);
  expect(journal.refusals).toEqual([]);
  expect(journal.pending).toEqual([]);
  expect(evidenceRowImages(completed, 'public', 'persistence_requests').length).toBe(requestsBefore);
  const originals = new Map(reconciliation.pending.map(p => [p.id, p]));
  const rows = await target.executeRaw<{ id: string; request_id: string; sequence: string; state: string }>(
    `SELECT id::text,request_id::text,sequence::text,state FROM persistence_requests WHERE id = ANY($1::uuid[])`, [[...originals.keys()]]);
  expect(rows.length).toBe(3);
  for (const row of rows) {
    expect(row.state).toBe('committed');
    expect(row.request_id).toBe(originals.get(row.id)!.requestId);
    expect(row.sequence).toBe(originals.get(row.id)!.sequence);
  }
  await backend.close(target);

  // Negative: an OLDER same-159 dump restores exactly but cannot reconcile newer
  // acknowledgements/cursor. It must refuse, never fabricate or resubmit them.
  const older = await backend.restore(c0.dump, 't0');
  const olderVerified = await verifyRestoredNativeTarget(older, c0.evidence,
    { captureDirectory: privateRoot(), evidenceDirectory: privateRoot(), expected });
  const olderJournal = reconcileRecoveredJournal(olderVerified.evidence, surviving);
  expect(olderJournal.status).toBe('refused');
  expect(olderJournal.refusals.filter(r => r.code === 'acknowledged_request_missing').length).toBe(N_POST_CAPTURE - 1);
  expect(olderJournal.refusals.filter(r => r.code === 'acknowledged_but_restored_nonterminal').map(r => r.id)).toEqual([arranged.straddle.id]);
  expect(olderJournal.refusals.filter(r => r.code === 'acknowledged_row_image_missing').map(r => r.table)).toEqual(['public.op_checkpoints']);
  expect(nativeRecoveryDecision({ restore: olderVerified.comparison, reconciliation: olderJournal, overlay: null, overlayDelta: null }).status).toBe('refused');
  // Negative: the older dump verified against the NEWER capture is not exact.
  expect(compareNativeRecoveryEvidence(c1.evidence, olderVerified.evidence).equal).toBe(false);
  // Negative: one changed row in a restored target is detected and names its table.
  await older.executeRaw(`UPDATE op_checkpoints SET completed_keys='[]'::jsonb WHERE op='sync'`);
  let refusal: unknown;
  try { await verifyRestoredNativeTarget(older, c0.evidence, { captureDirectory: privateRoot(), evidenceDirectory: privateRoot(), expected }); }
  catch (error) { refusal = error; }
  expect((refusal as { details?: { mismatches: string[] } })?.details?.mismatches)
    .toEqual(['table_changed:public.op_checkpoints:rows=1->1:missing=1:extra=1']);
  await backend.close(older);
  return { tables: verified.comparison.tables, rows: verified.comparison.rows, sequences: verified.comparison.sequences,
    acknowledged: N_POST_CAPTURE, pending: reconciliation.pending.length, decision: decision.status };
}

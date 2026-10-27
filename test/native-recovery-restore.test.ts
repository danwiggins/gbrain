import { afterAll, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { digest } from '../src/core/persistence/digest.ts';
import { NativeRecoveryUnqualified } from '../src/core/persistence/recovery-inventory.ts';
import type { NativeRecoveryCatalog, RecoveryRelation } from '../src/core/persistence/recovery-catalog.ts';
import { assertOverlayOnlyDelta, compareNativeRecoveryEvidence, nativeRecoveryDecision, parseCurrentAuthOverlay,
  reconcileRecoveredJournal, restoreNativePgliteDump, type CurrentAuthOverlay, type NativeRecoveryEvidence,
} from '../src/core/persistence/recovery-restore.ts';

// Synthetic evidence only: no database, source content, tokens or live identity.
const roots: string[] = [];
afterAll(() => { for (const root of roots) rmSync(root, { recursive: true, force: true }); });
const BRAIN = '00000000-0000-4000-8000-000000000001';
const REQUEST_COLUMNS = ['id', 'principal_kind', 'principal_id', 'request_id', 'sequence', 'state', 'outcome', 'recovery'];
const relation = (name: string, columns: string[]): RecoveryRelation => ({ schema: 'public', name, kind: 'r', owner: 'o', schemaOwner: 'o',
  extension: null, constraints: [], indexes: [], triggers: [], policies: [],
  columns: columns.map(c => ({ name: c, type: 'text', notNull: false, identity: '', generated: '', default: null })) });
const uuid = (n: number) => `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
const outcome = (n: number) => `{"revision": "${uuid(900 + n)}", "status": "created"}`;
type Row = Array<string | null>;
function evidence(tables: Record<string, Row[]>, patch: Partial<NativeRecoveryCatalog> = {},
  sequences = [{ schema: 'public', name: 's', lastValue: '7', isCalled: true }]): NativeRecoveryEvidence {
  const root = mkdtempSync(join(tmpdir(), 'gbrain-restore-pure-')); chmodSync(root, 0o700); roots.push(root);
  const files = Object.entries(tables).sort().map(([table, rows], index) => {
    const body = rows.map(r => JSON.stringify(r)).sort().map(l => l + '\n').join('');
    const path = `rows-${String(index).padStart(5, '0')}.jsonl`;
    writeFileSync(join(root, path), body, { mode: 0o600 });
    return { encoding: 'native-text-array-v1' as const, schema: 'public', table, kind: 'r' as const, path, rows: String(rows.length),
      size: Buffer.byteLength(body), sha256: createHash('sha256').update(body).digest('hex') };
  });
  const catalog: NativeRecoveryCatalog = { schema: '159', brainId: BRAIN, isolation: 'repeatable read', readOnly: 'on', snapshot: '1:1:',
    capturedAt: 'x', serverVersion: '170006', extensions: [], schemas: [], defaultAcls: [], routines: [], types: [], roles: [{ name: 'r' }],
    memberships: [], relations: [relation('persistence_requests', REQUEST_COLUMNS), relation('op_checkpoints', ['op', 'keys']),
      relation('access_tokens', ['id']), relation('pages', ['id'])], ...patch };
  return { root, manifest: { format_version: 1, entries: [] }, capture: {}, catalog, sequences, tables: files,
    journal: { first: '1', last: '4', count: String(tables.persistence_requests?.length ?? 0) } };
}
const request = (n: number, state: string, extra: Partial<Record<'recovery' | 'outcome' | 'request_id' | 'sequence', string | null>> = {}): Row =>
  [uuid(n), 'local_cli', 'writer', extra.request_id ?? uuid(100 + n), extra.sequence ?? String(n), state,
    'outcome' in extra ? extra.outcome! : (state === 'committed' ? outcome(n) : null), extra.recovery ?? null];
const ack = (n: number) => ({ id: uuid(n), principalKind: 'local_cli', principalId: 'writer', requestId: uuid(100 + n), sequence: String(n),
  state: 'committed' as const, outcomeSha256: digest(JSON.parse(outcome(n))) });
const base = () => ({ persistence_requests: [request(1, 'committed'), request(2, 'committed'), request(3, 'queued'),
  request(4, 'running'), request(5, 'recovering'), request(6, 'running', { recovery: '{}' })],
  op_checkpoints: [['sync', '["a","b"]']], access_tokens: [['t1']], pages: [['p1']] });

test('exact comparison: identical captures are equal; every changed dimension is named', () => {
  expect(compareNativeRecoveryEvidence(evidence(base()), evidence(base()))).toMatchObject({ equal: true, mismatches: [], changedTables: [],
    tables: 4, rows: '9', rolesEqual: true, membershipsEqual: true });
  const changed = base(); changed.pages = [['p2']];
  const c = compareNativeRecoveryEvidence(evidence(base()), evidence(changed));
  expect(c.mismatches).toEqual(['table_changed:public.pages:rows=1->1:missing=1:extra=1']);
  expect(c.changedTables).toEqual(['public.pages']);
  const { pages: _drop, ...missing } = base();
  expect(compareNativeRecoveryEvidence(evidence(base()), evidence(missing)).mismatches).toEqual(['table_missing:public.pages']);
  expect(compareNativeRecoveryEvidence(evidence(missing), evidence(base())).mismatches).toEqual(['table_extra:public.pages']);
  expect(compareNativeRecoveryEvidence(evidence(base()), evidence(base(), {}, [{ schema: 'public', name: 's', lastValue: '8', isCalled: true }])).mismatches)
    .toEqual(['sequence_changed:public.s:7/true->8/true']);
  const roles = compareNativeRecoveryEvidence(evidence(base()), evidence(base(), { roles: [{ name: 'other' }] }));
  expect(roles.mismatches).toEqual(['roles']); expect(roles.rolesEqual).toBe(false);
  expect(compareNativeRecoveryEvidence(evidence(base()), evidence(base(), { brainId: uuid(77) })).mismatches).toEqual(['brain_id']);
  expect(compareNativeRecoveryEvidence(evidence(base()), evidence(base(), { routines: [{ name: 'changed' }] })).mismatches).toEqual(['catalog_fingerprint']);
});

test('journal reconciliation: acknowledged history present; pending families get existing native outcomes', () => {
  const result = reconcileRecoveredJournal(evidence(base()), { acknowledged: [ack(1), ack(2)],
    rowImages: [{ schema: 'public', table: 'op_checkpoints', image: '["sync","[\\"a\\",\\"b\\"]"]' }] });
  expect(result).toMatchObject({ status: 'reconciled', refusals: [], acknowledgedPresent: 2, rowImagesPresent: 1, terminalUnacknowledged: 0, servingFenced: true });
  expect(result.pending.map(p => [p.sequence, p.decision])).toEqual([['3', 'retained_queued_native_fifo'],
    ['4', 'native_expired_claim_release'], ['5', 'native_publication_recovery'], ['6', 'native_publication_recovery']]);
  expect(reconcileRecoveredJournal(evidence(base()), { acknowledged: [ack(1)], rowImages: [] }).terminalUnacknowledged).toBe(1);
});

test('journal reconciliation refuses lost, changed or newer-than-restore acknowledgements; never repairs them', () => {
  const cases: Array<[Record<string, Row[]>, unknown, string]> = [];
  const lost = base(); lost.persistence_requests = lost.persistence_requests.slice(1);
  cases.push([lost, ack(1), 'acknowledged_request_missing']);
  const renamed = base(); renamed.persistence_requests[0] = request(1, 'committed', { request_id: uuid(555) });
  cases.push([renamed, ack(1), 'acknowledged_identity_changed']);
  const resequenced = base(); resequenced.persistence_requests[0] = request(1, 'committed', { sequence: '99' });
  cases.push([resequenced, ack(1), 'acknowledged_identity_changed']);
  cases.push([base(), { ...ack(3), outcomeSha256: digest({}) }, 'acknowledged_but_restored_nonterminal']);
  cases.push([base(), { ...ack(1), outcomeSha256: digest({ revision: 'different' }) }, 'acknowledged_outcome_changed']);
  const failed = base(); failed.persistence_requests[0] = request(1, 'failed', { outcome: outcome(1) });
  cases.push([failed, ack(1), 'acknowledged_outcome_changed']);
  for (const [tables, acknowledged, code] of cases) {
    const result = reconcileRecoveredJournal(evidence(tables), { acknowledged: [acknowledged as never], rowImages: [] });
    expect(result.status).toBe('refused'); expect(result.refusals.map(r => r.code)).toEqual([code]);
  }
  expect(reconcileRecoveredJournal(evidence(base()), { acknowledged: [ack(1), ack(1)], rowImages: [] }).refusals)
    .toEqual([{ code: 'duplicate_acknowledgement', id: uuid(1) }]);
  // Older159 / newer cursor: the retained newer cursor image is absent from the restore.
  expect(reconcileRecoveredJournal(evidence(base()), { acknowledged: [],
    rowImages: [{ schema: 'public', table: 'op_checkpoints', image: '["sync","[\\"a\\",\\"b\\",\\"c\\"]"]' }] }).refusals)
    .toEqual([{ code: 'acknowledged_row_image_missing', table: 'public.op_checkpoints' }]);
  for (const bad of [{ ...ack(1), id: 'x' }, { ...ack(1), state: 'queued' }, { ...ack(1), sequence: '-1' }, { ...ack(1), outcomeSha256: 'z' }]) {
    expect(() => reconcileRecoveredJournal(evidence(base()), { acknowledged: [bad as never], rowImages: [] })).toThrow(NativeRecoveryUnqualified);
  }
  expect(() => reconcileRecoveredJournal(evidence(base()), { acknowledged: [] } as never)).toThrow(NativeRecoveryUnqualified);
});

const overlay = (): CurrentAuthOverlay => ({ format: 'gbrain-current-auth-overlay-v1', epoch: '3', capturedAt: '2026-10-27T00:00:00Z',
  accessTokens: [{ id: uuid(1), revokedAt: '2026-10-27T00:00:00.123456Z' }], oauthClients: [{ clientId: 'c', revokedAt: '2026-10-27T00:00:00Z' }],
  localWriters: [], config: [{ key: 'policy', value: 'v' }] });
test('current-auth overlay is closed: explicit UTC instants, UUIDs, no schema/embedding identity, no duplicates', () => {
  expect(parseCurrentAuthOverlay(overlay())).toEqual(overlay());
  for (const bad of [{ ...overlay(), extra: true }, { ...overlay(), epoch: '0' }, { ...overlay(), capturedAt: '2026-10-27 00:00' },
    { ...overlay(), accessTokens: [{ id: 'not-uuid', revokedAt: '2026-10-27T00:00:00Z' }] },
    { ...overlay(), accessTokens: [overlay().accessTokens[0], overlay().accessTokens[0]] },
    { ...overlay(), localWriters: [{ id: uuid(2), revokedAt: '2026-10-27T00:00:00Z' }, { id: uuid(2), revokedAt: '2026-10-27T00:00:00Z' }] },
    { ...overlay(), config: [{ key: 'version', value: '145' }] }, { ...overlay(), config: [{ key: 'embedding_model', value: 'x' }] },
    { ...overlay(), oauthClients: [{ clientId: '', revokedAt: '2026-10-27T00:00:00Z' }] }, { ...overlay(), format: 'v0' }, null]) {
    expect(() => parseCurrentAuthOverlay(bad)).toThrow(NativeRecoveryUnqualified);
  }
});

test('overlay delta may touch only auth/config tables; the decision is always fenced and gate-free', () => {
  const before = evidence(base()), auth = base(); auth.access_tokens = [['t1-revoked']];
  const authDelta = compareNativeRecoveryEvidence(before, evidence(auth));
  expect(() => assertOverlayOnlyDelta(authDelta)).not.toThrow();
  const page = base(); page.pages = [['changed']];
  expect(() => assertOverlayOnlyDelta(compareNativeRecoveryEvidence(before, evidence(page)))).toThrow(NativeRecoveryUnqualified);
  expect(() => assertOverlayOnlyDelta(compareNativeRecoveryEvidence(before, evidence(base(), {}, [])))).toThrow(NativeRecoveryUnqualified);
  const restore = compareNativeRecoveryEvidence(before, evidence(base()));
  const reconciliation = reconcileRecoveredJournal(before, { acknowledged: [ack(1)], rowImages: [] });
  const ok = nativeRecoveryDecision({ restore, reconciliation, overlay: { epoch: '3' }, overlayDelta: authDelta });
  expect(ok).toMatchObject({ status: 'verified_fenced', reasons: [], servingFenced: true, servingActivated: false, production_gates_passed: [] });
  expect(ok.unprovenBoundaries).toContain('pitr-restore');
  expect(nativeRecoveryDecision({ restore, reconciliation, overlay: null, overlayDelta: null }).reasons).toEqual(['current_auth_overlay_not_applied']);
  const refused = nativeRecoveryDecision({ restore: compareNativeRecoveryEvidence(before, evidence(page)),
    reconciliation: reconcileRecoveredJournal(before, { acknowledged: [ack(9)], rowImages: [] }), overlay: { epoch: '3' },
    overlayDelta: compareNativeRecoveryEvidence(before, evidence(page)) });
  expect(refused.status).toBe('refused');
  expect(refused.reasons).toEqual(['restore_not_exact', 'journal_unreconciled', 'overlay_delta_outside_auth_tables']);
  expect(refused.production_gates_passed).toEqual([]);
});

test('native restore target must be new and absent; dump identity is checked first', () => {
  const root = mkdtempSync(join(tmpdir(), 'gbrain-restore-pure-')); roots.push(root);
  const file = join(root, 'dump.tar'); writeFileSync(file, 'synthetic');
  const identity = { size: 9, sha256: createHash('sha256').update('synthetic').digest('hex') };
  expect(() => restoreNativePgliteDump(file, { ...identity, size: 10 }, join(root, 'new'))).toThrow(NativeRecoveryUnqualified);
  expect(() => restoreNativePgliteDump(file, identity, root)).toThrow(NativeRecoveryUnqualified);
  expect(() => restoreNativePgliteDump(file, identity, 'relative/target')).toThrow(NativeRecoveryUnqualified);
  expect(() => restoreNativePgliteDump(file, identity, join(root, 'missing-parent', 'target'))).toThrow(NativeRecoveryUnqualified);
});

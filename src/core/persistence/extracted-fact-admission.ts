import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { OperationError } from '../ops/contract.ts';
import { resolveEntitySlugWithSource } from '../entities/resolve.ts';
import type { ExtractionPlan, ExtractionSnapshot } from '../autopilot-service/extraction-contract.ts';
import { EXTRACTION_CHILD_QUEUE, EXTRACTION_QUEUE } from '../autopilot-service/extraction-contract.ts';
import { buildExtractionPlan, ExtractionIntegrityError, PLAN_FILE, SNAPSHOT_FILE, readExtractionArtifact, insertExtractionArtifact } from '../autopilot-service/extraction-plan.ts';
import { digest, requireUuid, sha256 } from './digest.ts';
import { PREPARED_FACT_FILE, PREPARED_FACT_OPERATION, installPreparedFactOwner, assertPreparedFactBrain,
  withPreparedFactAdmission, withPreparedFactVisibility, withPreparedFactReceiptVisibility, type PreparedFactRefs, type PreparedFactIntent,
  type PreparedFactOwner, type PreparedFactAdapter, type PreparedFactAuthority, type FactSourceDependency } from './extracted-fact-contract.ts';
import { admitWriteInTransaction, getWriteRequest, receiptFor, intentDigest } from './journal.ts';
import { getWorktreeBinding } from './ownership.ts';
import { authorizeStoredRequest } from './authority.ts';
import { authorizePageVisibility } from './page-visibility.ts';
import { startPersistenceConsumer } from './service.ts';
import type { WriteRequest } from './model.ts';

interface Job {
  id: number; name: string; queue: string; parent_job_id: number | null; status: string;
  data: Record<string, unknown>; submission_authority: Record<string, unknown>;
  result: { planDigest?: string; integrityFailure?: boolean } | null;
}
const fail = (): never => { throw new ExtractionIntegrityError(); };
const sha = (value: unknown): value is string => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);

export function immutablePreparedFactRefs(input: PreparedFactRefs): PreparedFactRefs {
  const keys = ['parentJobId', 'childJobId', 'requestId', 'ordinal', 'planDigest', 'snapshotDigest', 'factDigest'];
  if (!input || typeof input !== 'object') return fail();
  const fields = Object.getOwnPropertyDescriptors(input);
  if (Reflect.ownKeys(input).length !== keys.length || keys.some(key => !fields[key] || !('value' in fields[key]))) return fail();
  const refs = Object.fromEntries(keys.map(key => [key, fields[key].value])) as unknown as PreparedFactRefs;
  if (!Number.isSafeInteger(refs.parentJobId) || refs.parentJobId < 1
    || !Number.isSafeInteger(refs.childJobId) || refs.childJobId < 1 || refs.parentJobId === refs.childJobId
    || !Number.isSafeInteger(refs.ordinal) || refs.ordinal < 0 || refs.ordinal >= 25
    || !sha(refs.planDigest) || !sha(refs.snapshotDigest) || !sha(refs.factDigest)
    || typeof refs.requestId !== 'string' || requireUuid(refs.requestId) !== refs.requestId) return fail();
  return Object.freeze(refs);
}

/** Integrity proof only, including empty/skipped/failed plans. It is NOT an
 * execution, completion, eligibility or recovery-acknowledgment authorization. */
export async function readOriginalExtractionPlan(tx: BrainEngine, parentId: number, planDigest: string, snapshotDigest: string) {
  if (!Number.isSafeInteger(parentId) || parentId < 1 || !sha(planDigest) || !sha(snapshotDigest)) return fail();
  const [parent] = await tx.executeRaw<Job>('SELECT * FROM minion_jobs WHERE id=$1', [parentId]);
  if (!parent || parent.result?.integrityFailure || parent.result?.planDigest !== planDigest || parent.queue !== EXTRACTION_QUEUE) return fail();
  const authority = parent.submission_authority;
  if (!authority || authority.version !== 1 || authority.kind !== 'autopilot_extraction' || authority.snapshotDigest !== snapshotDigest
    || authority.requestDigest !== digest(parent.data)) return fail();
  const snapshot = await readExtractionArtifact<ExtractionSnapshot>(tx, parentId, SNAPSHOT_FILE, snapshotDigest);
  if (!snapshot || snapshot.clientId !== authority.clientId || snapshot.sourceId !== authority.sourceId
    || snapshot.sourceIncarnation !== authority.sourceIncarnation || snapshot.requestId !== authority.requestId
    || snapshot.requestId !== parent.data.requestId || snapshot.slug !== parent.data.slug
    || snapshot.task !== parent.data.task || snapshot.task !== parent.name
    || typeof snapshot.prompt !== 'string' || snapshot.promptSha256 !== sha256(snapshot.prompt)) return fail();
  const plan = await readExtractionArtifact<ExtractionPlan>(tx, parentId, PLAN_FILE, planDigest);
  if (!plan || plan.snapshotDigest !== snapshotDigest || !plan.outcome || !Array.isArray(plan.reservations)
    || plan.reservations.length > 25) return fail();
  if (plan.outcome.ok === true) {
    if (!Array.isArray(plan.outcome.facts) || plan.outcome.facts.length > 25) return fail();
    if (plan.outcome.completion === 'provider') {
      if (plan.outcome.facts.length !== plan.reservations.length) return fail();
    } else if (plan.outcome.completion !== 'skipped' || plan.outcome.facts.length || plan.reservations.length) return fail();
  } else if (plan.outcome.ok !== false || plan.reservations.length) return fail();
  if (digest(buildExtractionPlan(snapshot, plan.outcome)) !== planDigest) return fail();
  const roster = await tx.executeRaw<Job>('SELECT * FROM minion_jobs WHERE queue=$1 AND parent_job_id=$2 ORDER BY id LIMIT 26', [EXTRACTION_CHILD_QUEUE, parentId]);
  if (roster.length !== plan.reservations.length) return fail();
  for (let i = 0; i < roster.length; i++) {
    const reservation = plan.reservations[i];
    const expected = { version: 1, kind: 'autopilot_extraction_child', clientId: snapshot.clientId,
      sourceId: snapshot.sourceId, sourceIncarnation: snapshot.sourceIncarnation,
      parentId, planDigest, ...reservation };
    if (roster[i].result?.integrityFailure || digest(roster[i].submission_authority) !== digest(expected)
      || digest(roster[i].data) !== digest(reservation)) return fail();
  }
  return { parent, snapshot, plan, roster };
}

/** Read-only concrete child proof; never adopts a UUID-only match. */
export async function readOriginalPreparedFact(tx: BrainEngine, refs: PreparedFactRefs) {
  const original = await readOriginalExtractionPlan(tx, refs.parentJobId, refs.planDigest, refs.snapshotDigest);
  const { plan, roster } = original;
  if (!plan.outcome.ok || plan.outcome.completion !== 'provider') return fail();
  const reservation = plan.reservations[refs.ordinal];
  const fact = plan.outcome.facts[refs.ordinal];
  if (!reservation || Number(roster[refs.ordinal]?.id) !== refs.childJobId || reservation.ordinal !== refs.ordinal
    || reservation.requestId !== refs.requestId || reservation.factDigest !== refs.factDigest || digest(fact) !== refs.factDigest) return fail();
  return { ...original, child: roster[refs.ordinal], fact };
}

/** Exact-one immutable wire artifact; missing is meaningful and never reconstructed here. */
export async function readPreparedFactIntent(tx: BrainEngine, refs: PreparedFactRefs): Promise<PreparedFactIntent | null> {
  const rows = await tx.executeRaw<{ sha256: string }>('SELECT sha256 FROM minion_attachments WHERE job_id=$1 AND filename=$2 LIMIT 2', [refs.childJobId, PREPARED_FACT_FILE]);
  if (!rows.length) return null;
  if (rows.length !== 1 || !sha(rows[0].sha256)) return fail();
  const intent = await readExtractionArtifact<PreparedFactIntent>(tx, refs.childJobId, PREPARED_FACT_FILE, rows[0].sha256);
  const original = await readOriginalPreparedFact(tx, refs);
  if (!intent || intent.version !== 1 || intent.kind !== 'prepared_fact_v1' || digest(intent.refs) !== digest(refs)
    || intent.client_id !== original.snapshot.clientId || intent.source_id !== original.snapshot.sourceId
    || intent.source_incarnation !== original.snapshot.sourceIncarnation || digest(intent.fact) !== refs.factDigest
    || !sha(intent.factoryBindingDigest) || typeof intent.slug !== 'string' || typeof intent.expected_revision !== 'string'
    || typeof intent.admittedAt !== 'string' || typeof intent.fence !== 'boolean'
    || !Number.isSafeInteger(intent.page_id) || intent.page_id < 1
    || intent.resolvedEntitySlug !== null && typeof intent.resolvedEntitySlug !== 'string') return fail();
  requireUuid(intent.expected_revision);
  return intent;
}

function nativeIntent(intent: PreparedFactIntent): Record<string, unknown> { return { ...intent }; }
function assertNativeRow(row: WriteRequest, intent: PreparedFactIntent, brainId: string): PreparedFactAuthority {
  const retained = row.authority.preparedFact;
  if (!retained || retained.brainId !== brainId || retained.intentDigest !== digest(intent)
    || retained.bindingDigest !== intent.factoryBindingDigest || digest(retained.refs) !== digest(intent.refs)
    || digest(retained.sourceDependency) !== digest(intent.sourceDependency)
    || row.operation !== PREPARED_FACT_OPERATION || row.principal_kind !== 'oauth_client' || row.principal_id !== intent.client_id
    || row.request_id !== intent.refs.requestId
    || row.source_id !== intent.source_id || row.source_incarnation !== intent.source_incarnation
    || row.slug !== intent.slug || row.page_id !== intent.page_id
    || row.digest !== intentDigest({ operation: PREPARED_FACT_OPERATION, sourceId: intent.source_id, slug: intent.slug, callerIntent: nativeIntent(intent) })
    || row.intent !== null && digest(row.intent) !== digest(intent)) return fail();
  return retained;
}

/** Pure canonical proof for a caller's existing transaction. No authentication,
 * preparation, registration, token refresh or nested transaction occurs here. */
export async function readVerifiedPreparedFactRequest(tx: BrainEngine, refs: PreparedFactRefs, brainId: string): Promise<{ intent: PreparedFactIntent; row: WriteRequest } | null> {
  const original = await readOriginalPreparedFact(tx, refs);
  const intent = await readPreparedFactIntent(tx, refs);
  const row = await getWriteRequest(tx, { kind: 'oauth_client', id: original.snapshot.clientId }, refs.requestId);
  if (!intent && !row) return null;
  if (!intent || !row) return fail();
  assertNativeRow(row, intent, brainId);
  return { intent, row };
}

/** Typed private owner port; neither a worker body nor a bearer enters the wire. */
export async function createPreparedFactAdapter(engine: BrainEngine, config: GBrainConfig, owner: PreparedFactOwner): Promise<PreparedFactAdapter> {
  const installed = await installPreparedFactOwner(engine, owner);
  const existing = async (tx: BrainEngine, refs: PreparedFactRefs, phase: 'admit' | 'status') => {
    await assertPreparedFactBrain(tx, installed);
    const retained = await readVerifiedPreparedFactRequest(tx, refs, installed.brainId);
    if (!retained) {
      if (phase === 'status') {
        const verified = await installed.owner.guard(tx, refs, 'status', { intent: null, intentDigest: null });
        if (verified.statusOnly !== true || verified.bindingDigest !== installed.owner.bindingDigest) return fail();
      }
      return null;
    }
    const { intent, row } = retained;
    const { verifyPreparedFactPermit } = await import('./extracted-fact-prepare.ts');
    // An exact native row is a replay/status action, never fresh publication
    // against today's input revision. Later sibling facts may already exist.
    const verified = await verifyPreparedFactPermit(tx, installed, intent, 'status');
    await withPreparedFactReceiptVisibility(tx, row, intent, verified, () => authorizeStoredRequest(tx, row));
    return row;
  };
  return Object.freeze({
    async status(supplied: PreparedFactRefs) {
      const refs = immutablePreparedFactRefs(supplied);
      const row = await engine.transaction(tx => existing(tx, refs, 'status'));
      return row ? receiptFor(row) : null;
    },
    async admit(supplied: PreparedFactRefs) {
      const refs = immutablePreparedFactRefs(supplied);
      const row = await engine.transaction(async tx => {
        await tx.executeRaw("SELECT set_config('synchronous_commit','on',true),set_config('lock_timeout','1s',true),set_config('statement_timeout','5s',true)");
        const original = await readOriginalPreparedFact(tx, refs);
        await tx.executeRaw('SELECT id FROM sources WHERE id=$1 FOR SHARE', [original.snapshot.sourceId]);
        const replay = await existing(tx, refs, 'admit');
        if (replay) return replay;
        const readPermit = await installed.owner.guard(tx, refs, 'status', { intent: null, intentDigest: null });
        if (readPermit.statusOnly !== true || readPermit.bindingDigest !== installed.owner.bindingDigest) return fail();
        const dependency: FactSourceDependency = { sourceId: original.snapshot.sourceId,
          sourceIncarnation: original.snapshot.sourceIncarnation, slug: original.snapshot.slug,
          pageId: original.snapshot.pageId, revision: original.snapshot.revision };
        const predecessors: WriteRequest[] = [];
        for (let i = 0; i < refs.ordinal; i++) {
          const reservation = original.plan.reservations[i];
          const previous = await getWriteRequest(tx, { kind: 'oauth_client', id: original.snapshot.clientId }, reservation.requestId);
          if (!previous || previous.state !== 'committed') {
            throw new OperationError('write_pending', 'The exact original extraction predecessor has not committed.');
          }
          const previousRefs = { ...refs, childJobId: Number(original.roster[i].id), ordinal: i,
            requestId: reservation.requestId, factDigest: reservation.factDigest };
          const previousIntent = await readPreparedFactIntent(tx, previousRefs);
          if (!previousIntent) return fail();
          assertNativeRow(previous, previousIntent, installed.brainId); predecessors.push(previous);
          if (previous.slug === dependency.slug && previous.page_id === dependency.pageId) {
            if (typeof previous.outcome?.revision !== 'string') return fail();
            dependency.revision = previous.outcome.revision;
            if (dependency.revision !== original.snapshot.revision) {
              dependency.predecessorRequestId = previous.request_id; dependency.predecessorIntentDigest = previous.digest;
            }
          }
        }
        const resolution = original.fact.entity_slug
          ? await resolveEntitySlugWithSource(tx, original.snapshot.sourceId, original.fact.entity_slug) : null;
        const resolvedEntitySlug = resolution?.source === 'fallback_slugify' ? null : resolution?.slug ?? null;
        const slug = resolvedEntitySlug ?? original.snapshot.slug;
        const target = await tx.readPageSnapshot(slug, { sourceId: original.snapshot.sourceId, includeDeleted: true });
        if (!target || target.page.deleted_at || target.sourceIncarnation !== original.snapshot.sourceIncarnation) {
          throw new OperationError('page_not_found', 'The prepared extraction target is unavailable.');
        }
        let expectedRevision = slug === dependency.slug ? dependency.revision : target.revision;
        for (const previous of predecessors) if (previous.slug === slug) {
          if (previous.page_id !== target.page.id || typeof previous.outcome?.revision !== 'string') return fail();
          expectedRevision = previous.outcome.revision;
        }
        const [source] = await tx.executeRaw<{ local_path: string | null }>('SELECT local_path FROM sources WHERE id=$1', [original.snapshot.sourceId]);
        const configured = !/^(false|0|off|no)$/i.test(await tx.getConfig('sync.write_through') ?? 'true');
        const binding = await getWorktreeBinding(tx, original.snapshot.sourceId);
        const root = source?.local_path || (original.snapshot.sourceId === 'default' ? await tx.getConfig('sync.repo_path') : null);
        if (resolvedEntitySlug && configured && root && !binding) throw new OperationError('owner_unavailable', 'The prepared fact requires its existing canonical source owner.');
        const fence = !!(resolvedEntitySlug && configured && binding);
        const intent: PreparedFactIntent = { kind: 'prepared_fact_v1', version: 1, refs,
          client_id: original.snapshot.clientId, source_id: original.snapshot.sourceId, source_incarnation: original.snapshot.sourceIncarnation,
          slug, page_id: target.page.id, expected_revision: expectedRevision, fence, sourceDependency: dependency,
          factoryBindingDigest: installed.owner.bindingDigest, fact: original.fact, resolvedEntitySlug, admittedAt: new Date().toISOString() };
        const { verifyPreparedFactPermit, verifyPreparedFactDependency } = await import('./extracted-fact-prepare.ts');
        const verified = await verifyPreparedFactPermit(tx, installed, intent, 'admit');
        // S/A precede canonical J locks. Recheck after J: a concurrent winner's
        // original wire is replayed rather than replacing its first timestamp/CAS.
        await tx.executeRaw('SELECT id FROM minion_jobs WHERE id=ANY($1::integer[]) ORDER BY id FOR UPDATE', [[refs.parentJobId, refs.childJobId]]);
        const winner = await existing(tx, refs, 'admit');
        if (winner) return winner;
        await verifyPreparedFactDependency(tx, intent);
        const marker: PreparedFactAuthority = { version: 1, brainId: installed.brainId, bindingDigest: installed.owner.bindingDigest,
          refs, sourceDependency: dependency, intentDigest: digest(intent) };
        const authority = { ...verified.authority, preparedFact: marker,
          ...(!fence ? { databaseOnlyReason: !resolvedEntitySlug ? 'relational_state' as const
            : !configured ? 'disabled_by_config' as const : 'no_repo_configured' as const } : {}) };
        const admitted = await withPreparedFactVisibility(tx, marker, intent, verified, async () => {
          await authorizePageVisibility(tx, authority, slug);
          return withPreparedFactAdmission(marker, () => admitWriteInTransaction(tx, { principal: authority.principal, operation: PREPARED_FACT_OPERATION,
            sourceId: intent.source_id, sourceIncarnation: intent.source_incarnation, slug, pageId: target.page.id,
            requestId: refs.requestId, callerIntent: nativeIntent(intent), intent: nativeIntent(intent), authority,
            worktreeId: fence ? binding?.worktree_id : null, topologyGeneration: fence ? binding?.topology_generation : null }));
        });
        await insertExtractionArtifact(tx, refs.childJobId, PREPARED_FACT_FILE, intent);
        return admitted;
      });
      if (row.state === 'queued' || row.state === 'running') startPersistenceConsumer(engine, config);
      return receiptFor(row);
    },
  });
}

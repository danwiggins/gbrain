import type { BrainEngine } from '../engine.ts';
import type { GBrainConfig } from '../config.ts';
import { ensureAutopilotFactBootstrap } from '../autopilot-service/runtime-bootstrap.ts';
import { ExtractionIntegrityError } from '../autopilot-service/extraction-plan.ts';
import { OperationError } from '../ops/contract.ts';
import { assertPageRevision } from '../page-state/types.ts';
import { serializePageToMarkdown } from '../markdown.ts';
import { preparedNativeFact, preparedFactDuplicate, appendPreparedFact } from '../facts/prepared-publication.ts';
import { assertPreparedFactBrain, preparedFactOwner, requirePreparedFactPublication, withPreparedFactVisibility,
  type InstalledFactOwner, type PreparedFactIntent, type PreparedFactPhase } from './extracted-fact-contract.ts';
import { readOriginalPreparedFact, readPreparedFactIntent } from './extracted-fact-admission.ts';
import { authorizeStoredRequest } from './authority.ts';
import { digest } from './digest.ts';
import { getWriteRequest, intentDigest } from './journal.ts';
import { preparePageMutation } from './page-prepare.ts';
import type { PreparedMutation } from './coordinator.ts';
import type { WriteRequest } from './model.ts';

export async function verifyPreparedFactPermit(tx: BrainEngine, installed: InstalledFactOwner,
  intent: PreparedFactIntent, phase: PreparedFactPhase) {
  await assertPreparedFactBrain(tx, installed);
  if (intent.factoryBindingDigest !== installed.owner.bindingDigest) throw new ExtractionIntegrityError();
  const verified = requirePreparedFactPublication(await installed.owner.guard(tx, intent.refs, phase, { intentDigest: digest(intent), intent }));
  const a = verified.authority;
  if (verified.bindingDigest !== intent.factoryBindingDigest || typeof verified.privatePagesAllowed !== 'boolean'
    || digest(verified.sourceDependency) !== digest(intent.sourceDependency)
    || a.principal.kind !== 'oauth_client' || a.principal.id !== intent.client_id || a.remote !== true
    || a.sourceId !== intent.source_id || a.sourceIncarnation !== intent.source_incarnation) throw new ExtractionIntegrityError();
  if (!verified.privatePagesAllowed) {
    const privatePages = await tx.executeRaw(`SELECT 1 FROM pages WHERE source_id=$1 AND slug=ANY($2::text[])
      AND frontmatter->>'visibility'='private' LIMIT 1`, [intent.source_id, [intent.slug, intent.sourceDependency.slug]]);
    if (privatePages.length) throw new OperationError('permission_denied', 'The protected extraction permission excludes private input or publication targets.');
  }
  return verified;
}

/** Original input CAS may move only through this parent's exact committed fact transform. */
export async function verifyPreparedFactDependency(tx: BrainEngine, intent: PreparedFactIntent): Promise<void> {
  const original = await readOriginalPreparedFact(tx, intent.refs);
  const dependency = intent.sourceDependency;
  const snapshot = original.snapshot;
  if (!dependency || dependency.sourceId !== snapshot.sourceId || dependency.sourceIncarnation !== snapshot.sourceIncarnation
    || dependency.slug !== snapshot.slug || dependency.pageId !== snapshot.pageId) throw new ExtractionIntegrityError();
  if (dependency.revision === snapshot.revision) {
    if (dependency.predecessorRequestId !== undefined || dependency.predecessorIntentDigest !== undefined) throw new ExtractionIntegrityError();
  } else {
    const ordinal = original.plan.reservations.findIndex(r => r.requestId === dependency.predecessorRequestId);
    if (ordinal < 0 || ordinal >= intent.refs.ordinal) throw new ExtractionIntegrityError();
    const previous = await getWriteRequest(tx, { kind: 'oauth_client', id: intent.client_id }, dependency.predecessorRequestId!);
    const refs = previous?.authority.preparedFact?.refs;
    if (!previous || previous.state !== 'committed' || previous.operation !== 'extract_facts'
      || previous.source_id !== dependency.sourceId || previous.source_incarnation !== dependency.sourceIncarnation
      || previous.page_id !== dependency.pageId || previous.slug !== dependency.slug || previous.outcome?.revision !== dependency.revision
      || previous.digest !== dependency.predecessorIntentDigest || !refs || refs.parentJobId !== intent.refs.parentJobId
      || refs.planDigest !== intent.refs.planDigest || refs.ordinal !== ordinal) throw new ExtractionIntegrityError();
    const previousIntent = await readPreparedFactIntent(tx, refs);
    if (!previousIntent || previous.digest !== intentDigest({ operation: 'extract_facts', sourceId: previous.source_id,
      slug: previous.slug, callerIntent: previousIntent as unknown as Record<string, unknown> })) throw new ExtractionIntegrityError();
  }
  const current = await tx.readPageSnapshot(dependency.slug, { sourceId: dependency.sourceId, includeDeleted: true });
  if (!current || current.page.id !== dependency.pageId || current.sourceIncarnation !== dependency.sourceIncarnation) {
    throw new OperationError('source_changed', 'The original extraction input identity changed.');
  }
  assertPageRevision(current, { expectedRevision: dependency.revision });
}

/** Static private family: bootstrap/provider authentication is outside publication TX. */
export async function prepareExtractedFactMutation(engine: BrainEngine, row: WriteRequest, config: GBrainConfig): Promise<PreparedMutation> {
  if (row.operation !== 'extract_facts' || row.principal_kind !== 'oauth_client' || !row.authority.preparedFact) throw new ExtractionIntegrityError();
  await ensureAutopilotFactBootstrap(engine, config, row.principal_id);
  const installed = preparedFactOwner(engine);
  const marker = row.authority.preparedFact;
  if (row.operation !== 'extract_facts' || !marker || marker.brainId !== installed.brainId) throw new ExtractionIntegrityError();
  const intent = await readPreparedFactIntent(engine, marker.refs);
  if (!intent || digest(intent) !== marker.intentDigest || digest(row.intent) !== digest(intent)
    || row.digest !== intentDigest({ operation: row.operation, sourceId: row.source_id, slug: row.slug,
      callerIntent: intent as unknown as Record<string, unknown> })
    || row.request_id !== intent.refs.requestId || row.slug !== intent.slug || row.page_id !== intent.page_id || row.principal_id !== intent.client_id
    || row.principal_kind !== 'oauth_client' || row.source_id !== intent.source_id || row.source_incarnation !== intent.source_incarnation) {
    throw new ExtractionIntegrityError();
  }
  await engine.transaction(async tx => {
    await tx.executeRaw('SELECT id FROM sources WHERE id=$1 FOR SHARE', [row.source_id]);
    const verified = await verifyPreparedFactPermit(tx, installed, intent, 'apply');
    await withPreparedFactVisibility(tx, marker, intent, verified, () => authorizeStoredRequest(tx, row, true));
    await verifyPreparedFactDependency(tx, intent);
  });
  const snapshot = await engine.readPageSnapshot(intent.slug, { sourceId: intent.source_id, includeDeleted: true });
  if (!snapshot || snapshot.page.id !== intent.page_id || snapshot.sourceIncarnation !== intent.source_incarnation) throw new ExtractionIntegrityError();
  assertPageRevision(snapshot, { expectedRevision: intent.expected_revision });
  const fact = preparedNativeFact(intent.fact, intent.resolvedEntitySlug, intent.admittedAt);
  const duplicate = await preparedFactDuplicate(engine, intent.source_id, fact);
  let page: PreparedMutation | undefined;
  let rowNum: number | undefined;
  if (duplicate === null && intent.fence) {
    if (intent.resolvedEntitySlug !== intent.slug || !row.worktree_id) throw new ExtractionIntegrityError();
    const appended = appendPreparedFact(snapshot.page.compiled_truth, fact); rowNum = appended.rowNum;
    page = await preparePageMutation(engine, row, config, {
      content: serializePageToMarkdown({ ...snapshot.page, compiled_truth: appended.body }, snapshot.tags), expectedRevision: intent.expected_revision });
    if (page.noop || !page.file || page.observedRevision !== intent.expected_revision) {
      throw new OperationError('storage_error', 'The canonical fact append did not prepare its original exact target.');
    }
  }
  return { observedRevision: intent.expected_revision, file: page?.file,
    // No canonical change means no projection/embedding work, even when the
    // same transaction legitimately inserts a DB-only extracted fact.
    noop: !page, additionalPageKeys: [{ sourceId: intent.source_id, slug: intent.sourceDependency.slug }],
    withPublicationContext: async (tx, run) => {
      const verified = await verifyPreparedFactPermit(tx, installed, intent, 'apply');
      return withPreparedFactVisibility(tx, marker, intent, verified, run);
    },
    validate: async tx => {
      const fresh = await verifyPreparedFactPermit(tx, installed, intent, 'apply');
      await withPreparedFactVisibility(tx, marker, intent, fresh, () => authorizeStoredRequest(tx, row, true));
      await verifyPreparedFactDependency(tx, intent);
      if (await preparedFactDuplicate(tx, intent.source_id, fact) !== duplicate) {
        throw new OperationError('revision_conflict', 'The prepared fact duplicate decision changed before publication.');
      }
      await page?.validate?.(tx);
    },
    apply: async tx => {
      await page?.apply(tx);
      let id = duplicate;
      if (id === null) {
        if (rowNum === undefined) {
          id = (await tx.insertFact(fact, { source_id: intent.source_id })).id; // gbrain-allow-direct-insert: exact protected journaled extraction, same native publication transaction
        } else {
          const result = await tx.insertFacts([{ ...fact, row_num: rowNum, source_markdown_slug: intent.slug }], { source_id: intent.source_id }); // gbrain-allow-direct-insert: exact canonical prepared fence plus full immutable metadata in native publication transaction
          if (result.ids.length !== 1) throw new OperationError('storage_error', 'The prepared canonical fact was not indexed.');
          id = result.ids[0];
        }
      }
      return { status: duplicate === null ? 'inserted' : 'duplicate', fact_id: id, fact_digest: intent.refs.factDigest,
        prepared_intent_digest: marker.intentDigest, parent_job_id: intent.refs.parentJobId, child_job_id: intent.refs.childJobId,
        ordinal: intent.refs.ordinal, source_dependency: intent.sourceDependency };
    } };
}

import { randomUUID } from 'node:crypto';
import type { BrainEngine } from '../engine.ts';
import { describeFactsExtractionRequest, extractFactsFromTurnWithOutcome, factsExtractionRoutingDescriptor, isFactsExtractionEnabled } from '../facts/extract.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { slugUnderBoundPrefixes, validatePageSlug } from '../ops/context.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { lockPageKeys } from '../page-state/guards.ts';
import { assertPageRevision, PageRevisionConflictError } from '../page-state/types.ts';
import { deploymentRuntime } from '../persistence/deployment-runtime.ts';
import { digest, jsonBytes, requireUuid, sha256 } from '../persistence/digest.ts';
import { dispatchToolCall } from '../../mcp/dispatch.ts';
import { BudgetExhausted } from '../budget/budget-tracker.ts';
import { hashToken } from '../utils.ts';
import { deny, lockService, serviceVerifier, type VerifiedService } from './authority.ts';
import type { Lease } from './contracts.ts';
import { MAX_EXTRACTION_ATTEMPTS, type ExtractionApproval, type ExtractionAuthority, type ExtractionPlan,
  type ExtractionProducer, type ExtractionProvider, type ExtractionReplacementInput, type ExtractionSnapshot,
  type ExtractionStart, type ExtractionStatus, type FrozenDiscoveryOutcome, type RealtimeRecoveryProducer } from './extraction-contract.ts';
import { buildExtractionPlan, EXTRACTION_CHILD_QUEUE, EXTRACTION_QUEUE, ExtractionIntegrityError,
  extractionScalar, freezeDiscoveryOutcome, insertExtractionArtifact, MAX_ARTIFACT_BYTES, PLAN_FILE, QUARANTINE_FILE, readExtractionArtifact, SNAPSHOT_FILE } from './extraction-plan.ts';
import { captureExactRealtimeRecoveryOrigin, captureRealtimeRecoveryOrigin, REALTIME_RECOVERY_TASK, RealtimeOriginChangedError,
  realtimeRecoveryOriginResolved, validateRealtimeRecoveryOrigin } from './extraction-realtime-origin.ts';
import type { OwnerDomainConfig } from './extraction-origin-owner.ts';
import { advanceIndexedOwner, assertIndexedOwner, failedReplacementPlan, IndexedOwnerRefusal, ownerDomainConfig, reserveIndexedParent } from './extraction-owner-index.ts';
import { originalReplacementInput } from './extraction-retry-contract.ts';
import { isProtectedExtractionReader, type ProtectedExtractionReader } from './private-input.ts';
interface Row {
  id: number; name: string; status: string; submission_authority: ExtractionAuthority;
  data: ExtractionStart; claim_generation: string | number; lock_token: string | null;
  lock_until: Date | string | null;
  replacementRequestId?: string;
  result: { planDigest?: string; quarantineDigest?: string; integrityFailure?: boolean; claimDigest?: string; providerClaim?: string } | null;
}
/** Metadata-only recognition for unrelated worker coexistence; not artifact or publication readiness. */
export function assertExtractionTaskHeader(row: Pick<Row, 'name' | 'data' | 'submission_authority'>,
  a: ExtractionApproval, incarnation: string, discoveryVersion: 1 | 2): void {
  const auth = row.submission_authority;
  if (!auth || !row.data || typeof row.data !== 'object' || Array.isArray(row.data)
    || Object.keys(row.data).sort().join(',') !== 'requestId,slug,task'
    || typeof row.data.slug !== 'string' || typeof row.data.requestId !== 'string'
    || auth.clientId !== a.clientId || auth.sourceId !== a.sourceId
    || auth.version !== 1 || auth.kind !== 'autopilot_extraction' || auth.sourceIncarnation !== incarnation
    || (auth.discoveryVersion ?? 1) !== discoveryVersion
    || auth.approvalDigest !== digest(a) || row.name !== a.task || row.data.task !== a.task
    || auth.requestDigest !== digest(row.data) || auth.requestId !== row.data.requestId
    || a.inputPrefixes !== null && !slugUnderBoundPrefixes(a.inputPrefixes, row.data.slug)) return deny('The original extraction authority no longer applies.');
  requireUuid(row.data.requestId);
  validatePageSlug(row.data.slug);
  if (typeof auth.snapshotDigest !== 'string' || !/^[0-9a-f]{64}$/.test(auth.snapshotDigest)) throw new ExtractionIntegrityError();
}
class QuarantineOriginFailure extends ExtractionIntegrityError {
  constructor(readonly artifact: Record<string, unknown>, readonly claimDigest: string) { super(); }
}
function quarantinedResult(snap: ExtractionSnapshot, outcome: FrozenDiscoveryOutcome, lease: Lease, condition: string): Record<string, unknown> {
  const references = { version: 1, condition, snapshotDigest: digest(snap),
    originDigest: snap.version === 2 ? digest(snap.origin) : null, claimDigest: digest(lease),
    outcomeDigest: digest(outcome), encodedOutcomeBytes: jsonBytes(outcome) };
  const full = { ...references, retention: 'full-sanitized-outcome', outcome };
  return jsonBytes(full) <= MAX_ARTIFACT_BYTES ? full
    : { ...references, retention: 'digest-only-capacity-refusal', reason: 'artifact_capacity', fullOutcomeRetained: false };
}
function disabledClaim(): never {
  throw new OperationError('extraction_disabled', 'Automatic extraction is disabled; no work was claimed.',
    'Use bounded polling backoff and retry after the operator re-enables extraction. Existing intent and lease are unchanged.');
}
const invalid = (): never => { throw new OperationError('invalid_params', 'Invalid original extraction request.'); };
function originalInput(raw: ExtractionStart): ExtractionStart {
  try {
    if (!raw || typeof raw !== 'object') return invalid();
    const keys = Reflect.ownKeys(raw);
    if (keys.length !== 3 || keys.some(k => typeof k !== 'string') || keys.sort().join(',') !== 'requestId,slug,task') return invalid();
    const values = Object.getOwnPropertyDescriptors(raw);
    for (const v of Object.values(values)) if (!v.enumerable || !('value' in v) || typeof v.value !== 'string') return invalid();
    const requestId = requireUuid(extractionScalar(values.requestId.value, 36));
    const slug = extractionScalar(values.slug.value, 255);
    validatePageSlug(slug);
    if (slug !== slug.toLowerCase()) return invalid();
    return { requestId, slug, task: extractionScalar(values.task.value, 80) };
  } catch (error) { if (error instanceof OperationError) throw error; return invalid(); }
}
function originalLease(raw: Lease): Lease {
  try {
    if (!raw || typeof raw !== 'object') return invalid();
    const keys = Reflect.ownKeys(raw);
    if (keys.length !== 3 || keys.some(k => typeof k !== 'string') || keys.sort().join(',') !== 'generation,jobId,token') return invalid();
    const fields = Object.getOwnPropertyDescriptors(raw);
    if (Object.values(fields).some(v => !v.enumerable || !('value' in v))) return invalid();
    const jobId: unknown = fields.jobId.value;
    const generation: unknown = fields.generation.value;
    if (typeof jobId !== 'number' || !Number.isSafeInteger(jobId) || jobId <= 0
      || typeof generation !== 'string' || !/^[1-9][0-9]{0,18}$/.test(generation)) return invalid();
    return { jobId, generation, token: requireUuid(extractionScalar(fields.token.value, 36)) };
  } catch (error) { if (error instanceof OperationError) throw error; return invalid(); }
}
function validateApproval(a: ExtractionApproval): void {
  if (!a || Object.keys(a).sort().join(',') !== 'clientId,inputPrefixes,recipe,roles,sourceId,task'
    || !a.recipe || Object.keys(a.recipe).sort().join(',') !== 'junkFilter,maxFacts,maxTokens,model,notability,promptAppendix,provenance,version,visibility') return invalid();
  const p = a.recipe;
  if (a.inputPrefixes !== null && (!Array.isArray(a.inputPrefixes) || !a.inputPrefixes.length
      || a.inputPrefixes.some(v => typeof v !== 'string' || !v.endsWith('/') || v.includes('..')))
    || p.version !== 1 || !p.model || !p.provenance || !['private', 'world'].includes(p.visibility)
    || !Number.isSafeInteger(p.maxFacts) || p.maxFacts < 1 || p.maxFacts > 25
    || !Number.isSafeInteger(p.maxTokens) || p.maxTokens < 1 || p.maxTokens > 64000
    || !p.notability.length || p.notability.some(n => !['high', 'medium', 'low'].includes(n))
    || typeof p.junkFilter !== 'boolean' || p.promptAppendix !== null && typeof p.promptAppendix !== 'string') return invalid();
  extractionScalar(p.model, 255); extractionScalar(p.provenance, 255);
  if (p.promptAppendix !== null) extractionScalar(p.promptAppendix);
}
function view(row: Row, plan?: ExtractionPlan, lease?: Lease): ExtractionStatus {
  const a = row.submission_authority;
  const result: ExtractionStatus = { id: Number(row.id), requestId: a.requestId, sourceId: a.sourceId,
    state: row.status, snapshotDigest: a.snapshotDigest, ...(lease ? { lease } : {}),
    ...(row.replacementRequestId ? { replacementRequestId: row.replacementRequestId } : {}) };
  if (row.result?.integrityFailure) return { ...result, disposition: 'integrity-failure',
    ...(typeof row.result.quarantineDigest === 'string' && /^[0-9a-f]{64}$/.test(row.result.quarantineDigest)
      ? { quarantineDigest: row.result.quarantineDigest } : {}) };
  if (!plan) return result;
  result.planDigest = digest(plan);
  result.reservations = plan.reservations;
  const o = plan.outcome;
  if (!o.ok) {
    result.disposition = ['source_changed', 'artifact_capacity', 'origin_resolved'].includes(o.reason) ? 'discovery-refused' : 'provider-failure';
    result.failureReason = o.reason;
  }
  else if (o.completion === 'skipped') { result.disposition = 'skipped'; result.skipReason = o.skipReason; result.factCount = 0; }
  else { result.disposition = o.facts.length ? 'facts-prepared' : 'provider-empty'; result.factCount = o.facts.length; }
  return result;
}

/** No public registry entry, daemon activation, schema change or publication API. */
interface ExtractionProducerOptions {
  enabled?: boolean; approvals: readonly ExtractionApproval[]; provider?: ExtractionProvider; leaseMs?: number;
  /** Protected deployment domain configuration, never discovery request data. */
  ownerDomains?: readonly OwnerDomainConfig[];
  /** Opaque server-owned reader created only from verified protected owner files. */
  privateReader?: ProtectedExtractionReader;
}
export function createExtractionProducer(engine: BrainEngine, options: ExtractionProducerOptions): ExtractionProducer {
  return createProducer(engine, options, 1);
}
/** Actual native failure selection, never caller-supplied origin metadata. */
export function createRealtimeRecoveryProducer(engine: BrainEngine, options: ExtractionProducerOptions): RealtimeRecoveryProducer {
  return createProducer(engine, options, 2);
}
function createProducer(engine: BrainEngine, options: ExtractionProducerOptions, discoveryVersion: 1): ExtractionProducer;
function createProducer(engine: BrainEngine, options: ExtractionProducerOptions, discoveryVersion: 2): RealtimeRecoveryProducer;
function createProducer(engine: BrainEngine, options: ExtractionProducerOptions, discoveryVersion: 1 | 2): ExtractionProducer | RealtimeRecoveryProducer {
  const approvals = structuredClone(options.approvals);
  approvals.forEach(validateApproval);
  if (options.privateReader && !isProtectedExtractionReader(options.privateReader)) return invalid();
  if (discoveryVersion === 2 && approvals.some(a => a.task !== REALTIME_RECOVERY_TASK || a.recipe.provenance !== 'mcp:put_page' || a.recipe.visibility !== 'private')) return invalid();
  const domains = (options.ownerDomains ?? []).map(ownerDomainConfig);
  if (new Set(domains.map(d => d.sourceId)).size !== domains.length) return invalid();
  const domainFor = (snapshot: ExtractionSnapshot) => {
    const domain = domains.find(d => d.sourceId === snapshot.sourceId && d.sourceIncarnation === snapshot.sourceIncarnation);
    if (!domain) throw new OperationError('ownership_domain_unqualified', 'This native recovery source has no protected indexed ownership domain.');
    return domain;
  };
  const indexed = async (tx: BrainEngine, row: Row, snapshot: ExtractionSnapshot, allowHistorical = false) => {
    if (snapshot.version !== 2) return;
    if (!row.submission_authority.ownership) throw new OperationError('ownership_domain_unqualified',
      'This retained unindexed recovery intent requires explicit protected reconciliation; its bytes were not upgraded.');
    const proof = await assertIndexedOwner(tx, snapshot, { id: Number(row.id), authority: row.submission_authority }, domainFor(snapshot), { allowHistorical });
    row.replacementRequestId = proof.point.nextRequestId; // response hint only, never persisted authority
    return proof;
  };
  const baseApprovals = approvals.map(a => ({ clientId: a.clientId, sourceId: a.sourceId, roles: a.roles,
    tasks: [{ name: a.task, requiresPublication: false, publicationOperations: [] }] }));
  const verify = serviceVerifier(engine, baseApprovals);
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine),
    transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const readEngine = deploymentRuntime(engine);
  const enabled = options.enabled === true;
  const providerMode = options.provider ? 'owner-injected-v1' as const : 'native-extractor-v1' as const;
  const leaseMs = options.leaseMs ?? 30000;
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1000 || leaseMs > 300000) return invalid();
  const authenticated = async (bearer: string, role: 'scheduler' | 'worker' | 'read') => {
    if (!enabled) return deny('The extraction producer is not activated.');
    if (role === 'read') {
      if (typeof bearer !== 'string' || !bearer || bearer.length > 8192) return deny('A service credential is required.');
      let auth: AuthInfo;
      try { auth = await oauth.verifyAccessToken(bearer) as unknown as AuthInfo; }
      catch { return deny('The service credential is invalid or revoked.'); }
      const index = approvals.findIndex(p => p.clientId === auth.principal?.id && p.sourceId === auth.sourceId);
      if (index < 0 || auth.principal?.kind !== 'oauth_client' || !auth.scopes.includes('read')
        || auth.fenceProjectionDegraded || auth.grantProjectionDegraded) return deny('The service grant excludes extraction status.');
      return { a: approvals[index], v: { clientId: approvals[index].clientId, sourceId: approvals[index].sourceId,
        tokenHash: hashToken(bearer), approval: baseApprovals[index] } satisfies VerifiedService };
    }
    const v = await verify(bearer, role);
    const a = approvals.find(p => p.clientId === v.clientId && p.sourceId === v.sourceId)!;
    return { v, a };
  };
  const report = async (tx: BrainEngine, row: Row, plan?: ExtractionPlan, lease?: Lease): Promise<ExtractionStatus> => ({
    ...view(row, plan, lease), ...(discoveryVersion === 2 && !await isFactsExtractionEnabled(tx) ? { publicationBlocked: 'extraction_disabled' as const } : {}),
  });
  const live = async (tx: BrainEngine, v: VerifiedService, readOnly = false, needsPageRead = false) => {
    let incarnation: string;
    if (readOnly) {
      const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [v.sourceId]);
      if (!source || source.archived) return deny('The service source is not active.');
      incarnation = source.incarnation;
    } else incarnation = await lockService(tx, v, undefined, []);
    const [grant] = await tx.executeRaw<{ scope: string | null; allowed_operations: string[] | null; deleted_at: unknown; source_id: string }>(
      'SELECT scope,allowed_operations,deleted_at,source_id FROM oauth_clients WHERE client_id=$1', [v.clientId]);
    const [token] = await tx.executeRaw<{ scopes: string[] | null }>(`SELECT scopes FROM oauth_tokens
      WHERE token_hash=$1 AND client_id=$2 AND token_type='access' AND expires_at>EXTRACT(EPOCH FROM clock_timestamp())`, [v.tokenHash, v.clientId]);
    if (!grant || grant.deleted_at != null || grant.source_id !== v.sourceId || typeof grant.scope !== 'string'
      || !grant.scope.split(/\s+/).includes('read') || !token?.scopes?.includes('read')
      || needsPageRead && grant.allowed_operations !== null && (!grant.allowed_operations.includes('get_page')
        || discoveryVersion === 2 && !grant.allowed_operations.includes('extract_facts'))) deny('The current service grant excludes the required read or extraction permission.');
    return incarnation;
  };
  const retained = async (tx: BrainEngine, v: VerifiedService, a: ExtractionApproval, id: number, readOnly = false, needsPageRead = false): Promise<Row> => {
    if (!Number.isSafeInteger(id) || id <= 0) return invalid();
    const incarnation = await live(tx, v, readOnly, needsPageRead);
    const [row] = await tx.executeRaw<Row>(`SELECT * FROM minion_jobs WHERE id=$1 AND queue=$2
      AND submission_authority->>'clientId'=$3 AND submission_authority->>'sourceId'=$4${readOnly ? '' : ' FOR UPDATE'}`,
      [id, EXTRACTION_QUEUE, v.clientId, v.sourceId]);
    if (!row) return deny('The extraction task is not accessible.');
    assertExtractionTaskHeader(row, a, incarnation, discoveryVersion);
    return row;
  };
  const snapshotFor = async (tx: BrainEngine, row: Row): Promise<ExtractionSnapshot> => {
    const a = row.submission_authority;
    const snap = await readExtractionArtifact<ExtractionSnapshot>(tx, Number(row.id), SNAPSHOT_FILE, a.snapshotDigest);
    if (snap.version !== discoveryVersion || snap.requestId !== a.requestId || snap.clientId !== a.clientId || snap.sourceId !== a.sourceId
      || snap.sourceIncarnation !== a.sourceIncarnation || snap.slug !== row.data.slug || snap.task !== row.data.task
      || snap.promptSha256 !== sha256(snap.prompt)) throw new ExtractionIntegrityError();
    if (snap.version === 2) {
      validateRealtimeRecoveryOrigin(snap);
      if (digest(snap.origin) !== a.originDigest || a.originFailureId !== undefined && a.originFailureId !== snap.origin.failure.id
        || a.originAttempt !== undefined && (!Number.isInteger(a.originAttempt) || a.originAttempt < 1 || a.originAttempt > MAX_EXTRACTION_ATTEMPTS)
        || snap.origin.policy.eligibilityInput !== undefined && (a.originFailureId === undefined || a.originAttempt === undefined)) throw new ExtractionIntegrityError();
    }
    return snap;
  };
  const planFor = async (tx: BrainEngine, row: Row, snap: ExtractionSnapshot): Promise<ExtractionPlan | undefined> => {
    if (row.result?.integrityFailure) throw new ExtractionIntegrityError();
    if (!row.result?.planDigest) {
      const unexpected = await tx.executeRaw('SELECT 1 FROM minion_attachments WHERE job_id=$1 AND filename=$2', [row.id, PLAN_FILE]);
      if (unexpected.length || ['completed', 'waiting-children', 'failed'].includes(row.status)) throw new ExtractionIntegrityError();
      return undefined;
    }
    const plan = await readExtractionArtifact<ExtractionPlan>(tx, Number(row.id), PLAN_FILE, row.result.planDigest);
    if (plan.snapshotDigest !== row.submission_authority.snapshotDigest || digest(buildExtractionPlan(snap, plan.outcome)) !== digest(plan)) throw new ExtractionIntegrityError();
    const children = await tx.executeRaw<{ submission_authority: Record<string, unknown> }>(`SELECT submission_authority FROM minion_jobs
      WHERE queue=$1 AND parent_job_id=$2 ORDER BY id`, [EXTRACTION_CHILD_QUEUE, row.id]);
    if (children.length !== plan.reservations.length || children.some((c, i) => digest(c.submission_authority) !== digest({
      version: 1, kind: 'autopilot_extraction_child', clientId: row.submission_authority.clientId,
      sourceId: row.submission_authority.sourceId, sourceIncarnation: row.submission_authority.sourceIncarnation,
      parentId: Number(row.id), planDigest: row.result!.planDigest, ...plan.reservations[i],
    }))) throw new ExtractionIntegrityError();
    return plan;
  };
  const currentLease = async (tx: BrainEngine, row: Row, lease: Lease) => {
    if (row.status !== 'active' || row.lock_token !== lease.token || String(row.claim_generation) !== lease.generation) return deny('The extraction lease is no longer current.');
    const [clock] = await tx.executeRaw<{ live: boolean }>('SELECT lock_until>clock_timestamp() AS live FROM minion_jobs WHERE id=$1', [row.id]);
    if (!clock?.live) return deny('The extraction lease expired.');
  };
  const sourceUnchanged = async (tx: BrainEngine, snapshot: ExtractionSnapshot) => {
    await lockPageKeys(tx, [{ sourceId: snapshot.sourceId, slug: snapshot.slug }]);
    const current = await tx.readPageSnapshot(snapshot.slug, { sourceId: snapshot.sourceId });
    assertPageRevision(current, { expectedRevision: snapshot.revision });
    if (!current || current.page.id !== snapshot.pageId || current.sourceIncarnation !== snapshot.sourceIncarnation) return deny('The extraction source identity changed.');
  };
  const nativeRead = async (bearer: string, a: ExtractionApproval, slug: string): Promise<Record<string, unknown>> => {
    if (a.inputPrefixes !== null && !slugUnderBoundPrefixes(a.inputPrefixes, slug)) return deny('The input page is outside the protected extraction prefix.');
    if (options.privateReader) return options.privateReader.read(bearer, a, slug);
    const auth = await oauth.verifyAccessToken(bearer) as unknown as AuthInfo;
    const result = await dispatchToolCall(readEngine, 'get_page', { slug, source_id: a.sourceId, fuzzy: false }, {
      remote: true, transport: 'http', auth, sourceId: a.sourceId, config: { engine: engine.kind },
      logger: { info() {}, warn() {}, error() {} },
    });
    if (result.isError || result.content.length !== 1) return deny('The input page is not readable under the current native service grant.');
    let page: Record<string, unknown>;
    try {
      const parsed: unknown = JSON.parse(result.content[0].text);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return deny('The native input projection is malformed.');
      page = parsed as Record<string, unknown>;
    } catch { return deny('The native input projection is malformed.'); }
    if (page.slug !== slug || page.source_id !== a.sourceId || !Number.isSafeInteger(page.id)
      || typeof page.compiled_truth !== 'string' || typeof page.revision !== 'string') return deny('The native input projection is not exact.');
    requireUuid(page.revision);
    return page;
  };
  // One actual request builder for new starts and explicit NEW replacement
  // intents. Same-key replay never calls this or reads a newer page.
  const snapshotFromPage = (page: Record<string, unknown>, prompt: string, input: ExtractionStart,
    a: ExtractionApproval, v: VerifiedService, incarnation: string): ExtractionSnapshot => {
    if (options.privateReader && page.source_incarnation !== incarnation) return deny('The protected input source identity changed.');
    const dreamGenerated = (page.frontmatter as Record<string, unknown> | null)?.dream_generated === true;
    const providerRequest = describeFactsExtractionRequest({ turnText: prompt, isDreamGenerated: dreamGenerated,
      source: a.recipe.provenance, maxFactsPerTurn: a.recipe.maxFacts,
      notabilityAdmission: { allowed: a.recipe.notability, invalid: 'drop' } }, a.recipe);
    return { version: 1, requestId: input.requestId, clientId: v.clientId, sourceId: v.sourceId,
      sourceIncarnation: incarnation, task: input.task, slug: input.slug, pageId: Number(page.id),
      revision: String(page.revision), prompt, promptSha256: sha256(prompt), dreamGenerated,
      projection: page, recipe: a.recipe, capturedAt: new Date().toISOString(), providerMode, providerRequest,
      providerRouting: providerRequest.disposition === 'provider' ? factsExtractionRoutingDescriptor() : null };
  };
  const provider: ExtractionProvider = options.provider ?? (async (snap, signal) => {
    const described = describeFactsExtractionRequest({ turnText: snap.prompt, isDreamGenerated: snap.dreamGenerated,
      source: snap.recipe.provenance, maxFactsPerTurn: snap.recipe.maxFacts,
      notabilityAdmission: { allowed: snap.recipe.notability, invalid: 'drop' } }, snap.recipe);
    const routing = described.disposition === 'provider' ? factsExtractionRoutingDescriptor() : null;
    if (snap.providerMode !== providerMode || digest(described) !== digest(snap.providerRequest)
      || digest(routing) !== digest(snap.providerRouting)) throw new OperationError('recipe_changed', 'The original extractor request or non-secret routing identity changed.');
    const config = new Map<string, string | null>([
      ['facts.extraction_max_tokens', String(snap.recipe.maxTokens)], ['facts.extraction_prompt_appendix', snap.recipe.promptAppendix],
      ['facts.extraction_junk_filter', String(snap.recipe.junkFilter)],
    ]);
    // Deliberate config sandbox: only these three current extractor reads are
    // visible; every other getConfig key is null, never mutable live config.
    // The model is supplied explicitly. Any new policy key requires a retained
    // recipe/protocol change and native parity test. Workers receive no engine.
    const policyRead = new Proxy(readEngine, { get(target, key) {
      return key === 'getConfig' ? async (name: string) => config.get(name) ?? null : Reflect.get(target, key);
    } });
    return extractFactsFromTurnWithOutcome({ turnText: snap.prompt, isDreamGenerated: snap.dreamGenerated,
      source: snap.recipe.provenance, model: snap.recipe.model,
      maxFactsPerTurn: snap.recipe.maxFacts, notabilityAdmission: { allowed: snap.recipe.notability, invalid: 'drop' },
      engine: policyRead, abortSignal: signal });
  });
  const latch = async (tx: BrainEngine, row: Row) => {
    const retained: Record<string, string | boolean> = { integrityFailure: true };
    // Keep original recovery references, including empty plans with no child
    // pointer. A retained hash never authorizes replay past this latched fault.
    for (const key of ['planDigest', 'quarantineDigest', 'claimDigest', 'providerClaim'] as const) {
      const value = row.result?.[key];
      if (typeof value === 'string' && /^[0-9a-f]{64}$/.test(value)) retained[key] = value;
    }
    await tx.executeRaw(`UPDATE minion_jobs SET status='failed',error_text='extraction_integrity',
      result=$2::text::jsonb,lock_token=NULL,lock_until=NULL,updated_at=clock_timestamp() WHERE id=$1`,
      [row.id, JSON.stringify(retained)]);
  };
  const checked = async <T>(v: VerifiedService, a: ExtractionApproval, jobId: number, fn: (tx: BrainEngine, row: Row, snap: ExtractionSnapshot) => Promise<T>, needsPageRead = false): Promise<T> => {
    const result = await engine.transaction(async tx => {
      await tx.executeRaw("SELECT set_config('synchronous_commit','on',true)");
      const row = await retained(tx, v, a, jobId, false, needsPageRead);
      await tx.executeRaw('SAVEPOINT extraction_checked');
      try {
        const value = await fn(tx, row, await snapshotFor(tx, row));
        await tx.executeRaw('RELEASE SAVEPOINT extraction_checked');
        return value;
      } catch (error) {
        if (!(error instanceof ExtractionIntegrityError)) throw error;
        // Roll back any partial artifact/child insertion before committing the
        // integrity latch. The original snapshot remains outside this savepoint.
        await tx.executeRaw('ROLLBACK TO SAVEPOINT extraction_checked');
        if (error instanceof QuarantineOriginFailure) {
          const quarantineDigest = await insertExtractionArtifact(tx, Number(row.id), QUARANTINE_FILE, error.artifact);
          row.result = { ...row.result, quarantineDigest, claimDigest: error.claimDigest };
        }
        await latch(tx, row);
        return error;
      }
    });
    if (result instanceof ExtractionIntegrityError) {
      // The internal carrier contains private output only until durable custody.
      // Never expose that carrier (or its enumerable artifact) to a caller/logger.
      throw result instanceof QuarantineOriginFailure ? new ExtractionIntegrityError() : result;
    }
    return result;
  };
  const findOriginal = async (db: BrainEngine, v: VerifiedService, requestId: string) => {
    const rows = await db.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE idempotency_key=$1 LIMIT 2',
      [`${EXTRACTION_QUEUE}:${v.clientId}:${requestId}`]);
    if (rows.length > 1) throw new ExtractionIntegrityError();
    return rows[0] ? Number(rows[0].id) : undefined;
  };
  const replacementReplay = async (tx: BrainEngine, row: Row, snap: ExtractionSnapshot, wire: Readonly<ExtractionReplacementInput>) => {
    const retainedMethod = row.submission_authority.replacement;
    // A UUID lookup is only a candidate. Exact original METHOD+wire and its
    // authenticated private chain are mandatory before returning any state.
    if (!retainedMethod || retainedMethod.version !== 1 || retainedMethod.method !== 'replace-failed-v1'
      || retainedMethod.previousRequestId !== wire.previousRequestId || retainedMethod.inputDigest !== digest(wire)
      || row.data.requestId !== wire.newRequestId) throw new OperationError('idempotency_conflict',
      'This request UUID does not acknowledge this exact original replacement method and predecessor.');
    const proof = await indexed(tx, row, snap, true);
    if (!proof?.point.replacement || digest(proof.point.replacement) !== digest(retainedMethod)) throw new ExtractionIntegrityError();
    return report(tx, row, await planFor(tx, row, snap));
  };
  async function replaceFailed(bearer: string, supplied: ExtractionReplacementInput): Promise<ExtractionStatus> {
    if (arguments.length !== 2 || discoveryVersion !== 2) return invalid();
    const wire = originalReplacementInput(supplied);
    const { v, a } = await authenticated(bearer, 'scheduler');
    const winner = await findOriginal(engine, v, wire.newRequestId);
    // Exact replay reads no page (sibling start/same-key replays pass false too).
    if (winner !== undefined) return checked(v, a, winner, (tx, row, snap) => replacementReplay(tx, row, snap, wire), false);
    const previousId = await findOriginal(engine, v, wire.previousRequestId);
    if (previousId === undefined) return deny('The previous extraction is not accessible.');
    // Preflight locks S/A/same-client J only, then releases ALL locks before the
    // native read. No engine-bound dispatch nested inside a held transaction.
    const prepared = await engine.transaction(async tx => {
      const row = await retained(tx, v, a, previousId, false, true);
      const snap = await snapshotFor(tx, row); const proof = await indexed(tx, row, snap);
      if (!proof || snap.version !== 2) throw new ExtractionIntegrityError();
      await failedReplacementPlan(tx, row, snap);
      if (!await isFactsExtractionEnabled(tx)) throw new OperationError('extraction_disabled', 'Automatic extraction is disabled; no replacement was prepared.');
      return { snapshot: snap, attempt: proof.point.attempt };
    });
    const currentAttempt = prepared.attempt;
    if (currentAttempt === 5) throw new OperationError('replacement_attempts_exhausted',
      'This exact native event has reached its five retained attempts; changing request UUID cannot reset it.');
    const nextAttempt = ({ 1: 2, 2: 3, 3: 4, 4: 5 } as const)[currentAttempt];
    const page = await nativeRead(bearer, a, prepared.snapshot.slug);
    const prompt = extractionScalar(page.compiled_truth, 1024 * 1024);
    return engine.transaction(async tx => {
      await tx.executeRaw("SELECT set_config('synchronous_commit','on',true)");
      const incarnation = await live(tx, v, false, true);
      // Resolve a concurrent same-key winner before P/E or any old J. Exact
      // method replay locks only the new winner and reads old links unlocked.
      const currentWinner = await findOriginal(tx, v, wire.newRequestId);
      if (currentWinner !== undefined) {
        const row = await retained(tx, v, a, currentWinner);
        return replacementReplay(tx, row, await snapshotFor(tx, row), wire);
      }
      const row = await retained(tx, v, a, previousId, false, true);
      const previous = await snapshotFor(tx, row);
      if (digest(previous) !== digest(prepared.snapshot)) throw new ExtractionIntegrityError();
      const input: ExtractionStart = { requestId: wire.newRequestId, task: previous.task, slug: previous.slug };
      let snap = snapshotFromPage(page, prompt, input, a, v, incarnation);
      await sourceUnchanged(tx, snap); // P: NEW explicit snapshot CAS, never a same-key refresh
      snap = { ...snap, version: 2, origin: await captureExactRealtimeRecoveryOrigin(tx, snap, previous) }; // exact E
      const authority: ExtractionAuthority = { version: 1, kind: 'autopilot_extraction', clientId: v.clientId,
        sourceId: v.sourceId, sourceIncarnation: incarnation, requestId: input.requestId, requestDigest: digest(input),
        snapshotDigest: digest(snap), approvalDigest: digest(a), discoveryVersion: 2,
        originDigest: digest(snap.origin), originFailureId: snap.origin.failure.id, originAttempt: nextAttempt };
      const parent = await advanceIndexedOwner(tx, row, previous, snap, input, authority, wire, domainFor(snap), v);
      return report(tx, parent);
    });
  }
  const api: ExtractionProducer = {
    async start(bearer: string, supplied: ExtractionStart) {
      const { v, a } = await authenticated(bearer, 'scheduler');
      const input = originalInput(supplied);
      if (input.task !== a.task || a.inputPrefixes !== null && !slugUnderBoundPrefixes(a.inputPrefixes, input.slug)) return deny('The requested extraction exceeds its protected recipe.');
      const key = `${EXTRACTION_QUEUE}:${v.clientId}:${input.requestId}`;
      // Existing intent is resolved before any fresh page read. A restart must
      // not replace its original prompt with a later native page projection.
      const existing = await engine.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE idempotency_key=$1', [key]);
      if (existing.length) return checked(v, a, existing[0].id, async (tx, row, snap) => {
        if (row.submission_authority.replacement) throw new OperationError('idempotency_conflict', 'This UUID belongs to an explicit replacement; replay its original two-UUID method.');
        if (digest(input) !== row.submission_authority.requestDigest) throw new OperationError('idempotency_conflict', 'This extraction identity already names different original input.');
        await indexed(tx, row, snap, true);
        return report(tx, row, await planFor(tx, row, snap));
      });
      const page = await nativeRead(bearer, a, input.slug);
      const prompt = extractionScalar(page.compiled_truth, 1024 * 1024);
      const result = await engine.transaction(async tx => {
        await tx.executeRaw("SELECT set_config('synchronous_commit','on',true)");
        const incarnation = await live(tx, v, false, true);
        const [winner] = await tx.executeRaw<{ id: number }>('SELECT id FROM minion_jobs WHERE idempotency_key=$1', [key]);
        if (winner) {
          const row = await retained(tx, v, a, winner.id);
          if (row.submission_authority.replacement) throw new OperationError('idempotency_conflict', 'This UUID belongs to an explicit replacement; replay its original two-UUID method.');
          if (digest(input) !== row.submission_authority.requestDigest) throw new OperationError('idempotency_conflict', 'This extraction identity already names different original input.');
          try {
            const snap = await snapshotFor(tx, row); await indexed(tx, row, snap, true);
            return report(tx, row, await planFor(tx, row, snap));
          }
          catch (error) {
            if (!(error instanceof ExtractionIntegrityError)) throw error;
            await latch(tx, row); return error;
          }
        }
        if (discoveryVersion === 2 && !await isFactsExtractionEnabled(tx)) throw new OperationError('extraction_disabled', 'Automatic extraction is currently disabled; no recovery origin was captured.');
        let snapshot = snapshotFromPage(page, prompt, input, a, v, incarnation);
        await sourceUnchanged(tx, snapshot);
        if (discoveryVersion === 2) {
          snapshot = { ...snapshot, version: 2, origin: await captureRealtimeRecoveryOrigin(tx, snapshot) };
        }
        const authority: ExtractionAuthority = { version: 1, kind: 'autopilot_extraction', clientId: v.clientId,
          sourceId: v.sourceId, sourceIncarnation: incarnation, requestId: input.requestId, requestDigest: digest(input),
          snapshotDigest: digest(snapshot), approvalDigest: digest(a),
          ...(snapshot.version === 2 ? { discoveryVersion: 2, originDigest: digest(snapshot.origin),
            originFailureId: snapshot.origin.failure.id, originAttempt: 1 } : {}) };
        if (snapshot.version === 2) {
          const parent = await reserveIndexedParent(tx, snapshot, input, authority, domainFor(snapshot), v);
          return report(tx, parent);
        }
        const inserted = await tx.executeRaw<Row>(`INSERT INTO minion_jobs(name,queue,data,submission_authority,idempotency_key)
          VALUES($1,$2,$3::text::jsonb,$4::text::jsonb,$5) ON CONFLICT(idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING *`,
          [a.task, EXTRACTION_QUEUE, JSON.stringify(input), JSON.stringify(authority), key]);
        if (!inserted.length) throw new OperationError('idempotency_conflict', 'A concurrent original extraction won this key; replay the same request.');
        await insertExtractionArtifact(tx, Number(inserted[0].id), SNAPSHOT_FILE, snapshot);
        return report(tx, inserted[0]);
      });
      if (result instanceof ExtractionIntegrityError) throw result;
      return result;
    },
    async claim(bearer: string) {
      const { v, a } = await authenticated(bearer, 'worker');
      if (discoveryVersion === 2) {
        await live(engine, v, true);
        if (!await isFactsExtractionEnabled(engine)) return disabledClaim();
      }
      const candidate = await engine.executeRaw<{ id: number }>(`SELECT id FROM minion_jobs WHERE queue=$1
        AND submission_authority->>'clientId'=$2 AND submission_authority->>'sourceId'=$3
        AND COALESCE(submission_authority->>'discoveryVersion','1')=$4
        AND (status='waiting' OR status='active' AND lock_until<=clock_timestamp()) ORDER BY id LIMIT 1`,
        [EXTRACTION_QUEUE, v.clientId, v.sourceId, String(discoveryVersion)]);
      if (!candidate.length) return null;
      return checked(v, a, candidate[0].id, async (tx, row, snap) => {
        await indexed(tx, row, snap);
        await planFor(tx, row, snap);
        if (discoveryVersion === 2 && !await isFactsExtractionEnabled(tx)) return disabledClaim();
        const [eligible] = await tx.executeRaw<{ yes: boolean }>("SELECT status='waiting' OR status='active' AND lock_until<=clock_timestamp() AS yes FROM minion_jobs WHERE id=$1", [row.id]);
        if (!eligible?.yes) return null;
        const [claimed] = await tx.executeRaw<Row>(`UPDATE minion_jobs SET status='active',claim_generation=claim_generation+1,
          lock_token=$2,lock_until=clock_timestamp()+($3::integer * interval '1 millisecond'),
          result=NULL,attempts_started=attempts_started+1,started_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$1 RETURNING *`, [row.id, randomUUID(), leaseMs]);
        return view(claimed, undefined, { jobId: Number(claimed.id), generation: String(claimed.claim_generation), token: claimed.lock_token! });
      });
    },
    async renew(bearer: string, lease: Lease) {
      const { v, a } = await authenticated(bearer, 'worker');
      lease = originalLease(lease);
      return checked(v, a, lease.jobId, async (tx, row, snap) => {
        await indexed(tx, row, snap);
        await currentLease(tx, row, lease); await planFor(tx, row, snap);
        await tx.executeRaw("UPDATE minion_jobs SET lock_until=clock_timestamp()+($2::integer * interval '1 millisecond'),updated_at=clock_timestamp() WHERE id=$1", [row.id, leaseMs]);
        return report(tx, row, undefined, lease);
      });
    },
    async discover(bearer: string, lease: Lease, signal?: AbortSignal) {
      const { v, a } = await authenticated(bearer, 'worker');
      lease = originalLease(lease);
      const original = await checked(v, a, lease.jobId, async (tx, row, snap) => {
        await indexed(tx, row, snap);
        const plan = await planFor(tx, row, snap);
        if (plan) return { done: await report(tx, row, plan), snap };
        await currentLease(tx, row, lease);
        if (discoveryVersion === 2 && !await isFactsExtractionEnabled(tx)) return { done: await report(tx, row), snap };
        if (row.result?.providerClaim === digest(lease)) return { done: await report(tx, row), snap };
        let sourceChanged = false;
        try { await sourceUnchanged(tx, snap); }
        catch (error) {
          if (!(error instanceof PageRevisionConflictError)) throw error;
          sourceChanged = true;
        }
        const originResolved = snap.version === 2 && await realtimeRecoveryOriginResolved(tx, snap);
        if (snap.version === 2) await indexed(tx, row, snap);
        await tx.executeRaw('UPDATE minion_jobs SET result=$2::text::jsonb,updated_at=clock_timestamp() WHERE id=$1',
          [row.id, JSON.stringify({ providerClaim: digest(lease) })]);
        return { snap, sourceChanged, originResolved };
      }, true);
      if (original.done) return original.done;
      let sourceChanged = original.sourceChanged;
      let visible: Record<string, unknown> | undefined;
      if (!sourceChanged && !original.originResolved && !(original.snap.version === 2 && !original.snap.origin.policy.eligibility.ok)) {
        try { visible = await nativeRead(bearer, a, original.snap.slug); }
        catch (error) {
          // Distinguish an input removed/changed during the read from lost read
          // authorization. This recheck itself still requires live authority.
          sourceChanged = await checked(v, a, lease.jobId, async (tx, row, snap) => {
            await currentLease(tx, row, lease);
            try { await sourceUnchanged(tx, snap); return false; }
            catch (changed) { if (changed instanceof PageRevisionConflictError) return true; throw changed; }
          }, true);
          if (!sourceChanged) throw error;
        }
      }
      let outcome: FrozenDiscoveryOutcome;
      let providerInvoked = false;
      try {
        if (original.originResolved) outcome = { ok: false, reason: 'origin_resolved' };
        else if (original.snap.version === 2 && !original.snap.origin.policy.eligibility.ok) outcome = {
          ok: true, completion: 'skipped', skipReason: `eligibility_failed:${original.snap.origin.policy.eligibility.reason}`, facts: [] };
        else if (sourceChanged || visible!.revision !== original.snap.revision || sha256(String(visible!.compiled_truth)) !== original.snap.promptSha256) {
          outcome = { ok: false, reason: 'source_changed' };
        }
        else if (original.snap.providerMode !== providerMode) outcome = { ok: false, reason: 'recipe_changed' };
        else if (signal?.aborted) outcome = { ok: false, reason: 'aborted' };
        else { providerInvoked = true; outcome = freezeDiscoveryOutcome(await provider(structuredClone(original.snap), signal), original.snap); }
      } catch (error) {
        outcome = { ok: false, reason: error instanceof BudgetExhausted ? 'budget_exhausted'
          : error instanceof OperationError && error.code === 'recipe_changed' ? 'recipe_changed'
          : error instanceof OperationError && error.code === 'invalid_params' ? 'malformed_output'
          : error instanceof Error && error.name === 'TimeoutError' ? 'deadline'
          : signal?.aborted || error instanceof Error && error.name === 'AbortError' ? 'aborted' : 'provider_error' };
      }
      let plan = buildExtractionPlan(original.snap, outcome);
      // A deterministic encoded-capacity refusal is retained once, rather than
      // losing the provider result and paying for it again on each lease cycle.
      if (jsonBytes(plan) > MAX_ARTIFACT_BYTES) plan = buildExtractionPlan(original.snap, { ok: false, reason: 'artifact_capacity' });
      return checked(v, a, lease.jobId, async (tx, row, snap) => {
        const prior = await planFor(tx, row, snap);
        if (prior) return report(tx, row, prior);
        await currentLease(tx, row, lease);
        try { await sourceUnchanged(tx, snap); }
        catch (error) {
          // Only an actual original-revision mismatch is terminal here. Live
          // authorization and database failures propagate without a false ack.
          if (!(error instanceof PageRevisionConflictError)) throw error;
          plan = buildExtractionPlan(snap, { ok: false, reason: 'source_changed' });
        }
        if (row.result?.providerClaim !== digest(lease)) throw new ExtractionIntegrityError();
        if (snap.version === 2) {
          try {
            if (await realtimeRecoveryOriginResolved(tx, snap)) plan = buildExtractionPlan(snap, { ok: false, reason: 'origin_resolved' });
            await indexed(tx, row, snap);
          } catch (error) {
            if (!(error instanceof RealtimeOriginChangedError || error instanceof IndexedOwnerRefusal) || !providerInvoked) throw error;
            throw new QuarantineOriginFailure(quarantinedResult(original.snap, outcome, lease, error.condition), digest(lease));
          }
        }
        const planDigest = await insertExtractionArtifact(tx, Number(row.id), PLAN_FILE, plan);
        for (const reservation of plan.reservations) {
          const childAuthority = { version: 1, kind: 'autopilot_extraction_child', clientId: v.clientId,
            sourceId: v.sourceId, sourceIncarnation: snap.sourceIncarnation, parentId: Number(row.id), planDigest, ...reservation };
          const collisions = await tx.executeRaw('SELECT 1 FROM persistence_requests WHERE principal_kind=$1 AND principal_id=$2 AND request_id=$3::uuid', ['oauth_client', v.clientId, reservation.requestId]);
          if (collisions.length) throw new ExtractionIntegrityError();
          await tx.executeRaw(`INSERT INTO minion_jobs(name,queue,status,parent_job_id,data,submission_authority,idempotency_key)
            VALUES('extraction-child',$1,'paused',$2,$3::text::jsonb,$4::text::jsonb,$5)`,
            [EXTRACTION_CHILD_QUEUE, row.id, JSON.stringify(reservation), JSON.stringify(childAuthority), `${EXTRACTION_CHILD_QUEUE}:${v.clientId}:${reservation.requestId}`]);
        }
        const state = !plan.outcome.ok ? 'failed' : plan.reservations.length ? 'waiting-children' : 'completed';
        const [frozen] = await tx.executeRaw<Row>(`UPDATE minion_jobs SET status=$2,result=$3::text::jsonb,
          lock_token=NULL,lock_until=NULL,attempts_made=attempts_made+1,
          finished_at=CASE WHEN $2 IN ('failed','completed') THEN clock_timestamp() ELSE NULL END,updated_at=clock_timestamp() WHERE id=$1 RETURNING *`,
          [row.id, state, JSON.stringify({ planDigest, claimDigest: digest(lease) })]);
        return report(tx, frozen, plan);
      }, true);
    },
    async status(bearer: string, requestId: string) {
      const { v, a } = await authenticated(bearer, 'read');
      return engine.transaction(async tx => {
        await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'); await tx.executeRaw('SELECT 1');
        await live(tx, v, true);
        const [found] = await tx.executeRaw<{ id: number }>(`SELECT id FROM minion_jobs WHERE queue=$1 AND idempotency_key=$2
          AND submission_authority->>'clientId'=$3 AND submission_authority->>'sourceId'=$4`,
          [EXTRACTION_QUEUE, `${EXTRACTION_QUEUE}:${v.clientId}:${requireUuid(requestId)}`, v.clientId, v.sourceId]);
        if (!found) return null;
        const row = await retained(tx, v, a, found.id, true);
        // Current read authority is established above. Reporting a retained
        // fault neither reads a damaged artifact nor attempts to repair it.
        if (row.result?.integrityFailure) return report(tx, row);
        const snap = await snapshotFor(tx, row);
        if (snap.version === 2 && !row.submission_authority.ownership) return {
          ...await report(tx, row, await planFor(tx, row, snap)), publicationBlocked: 'ownership_domain_unqualified' as const,
        };
        await indexed(tx, row, snap, true); // historical observation only; never repairs or revives a tip
        return report(tx, row, await planFor(tx, row, snap));
      });
    },
  };
  return discoveryVersion === 2 ? Object.freeze({ ...api, replaceFailed }) : Object.freeze(api);
}

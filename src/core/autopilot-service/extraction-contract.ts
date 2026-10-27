import type { ExtractedFact, ExtractFactsOutcome, ExtractFailureReason, FactNotability, FactsRequestDescriptor,
  FactsRoutingDescriptor, FactsResponseMetadata } from '../facts/extract.ts';
import type { Lease } from './contracts.ts';
import type { RealtimeRecoveryOrigin } from './extraction-realtime-origin.ts';
export const EXTRACTION_QUEUE = 'autopilot-extraction-v1';
export const EXTRACTION_CHILD_QUEUE = 'autopilot-extraction-children-v1';
/** Reserved private control domain; never a generic job/publication operation. */
export const EXTRACTION_OWNER_QUEUE = 'autopilot-extraction-origin-owners-v1';
export const EXTRACTION_OWNER_KIND = 'autopilot_extraction_origin_owner';
export const EXTRACTION_OWNER_EVENT_KEY_PREFIX = `${EXTRACTION_OWNER_QUEUE}:event:`;
export const EXTRACTION_OWNER_DOMAIN_KEY_PREFIX = `${EXTRACTION_OWNER_QUEUE}:domain:`;
export const RESERVED_EXTRACTION_PREFIX = '.gbrain-autopilot-extraction-v1.';
export const MAX_EXTRACTION_ATTEMPTS = 5;
export type ExtractionAttempt = 1 | 2 | 3 | 4 | 5;
export interface ExtractionReplacementInput { previousRequestId: string; newRequestId: string; }
export interface ExtractionReplacementAuthority {
  version: 1;
  method: 'replace-failed-v1';
  previousJobId: number;
  previousRequestId: string;
  inputDigest: string;
  linkDigest: string;
}
export interface ExtractionReplacementRef { previousJobId: number; linkDigest: string; }
/** Immutable private control lineage, not a completion/receipt ledger. */
export interface ExtractionReplacementLink {
  version: 1;
  protocol: 'native-recovery-origin-owner-v1';
  sourceId: string;
  sourceIncarnation: string;
  deploymentEpoch: string;
  indexId: number;
  indexKey: string;
  eventId: number;
  eventRecordDigest: string;
  clientId: string;
  rootJobId: number;
  rootRequestId: string;
  previousJobId: number;
  previousRequestId: string;
  previousSnapshotDigest: string;
  previousOriginDigest: string;
  previousPlanDigest: string;
  nextJobId: number;
  nextRequestId: string;
  nextSnapshotDigest: string;
  nextOriginDigest: string;
  attempt: ExtractionAttempt;
  previousLinkDigest: string | null;
  inputDigest: string;
  input: ExtractionReplacementInput;
  failureReason: Exclude<Extract<FrozenDiscoveryOutcome, { ok: false }>['reason'], 'origin_resolved'>;
}

/** Protected deployment configuration, never caller-supplied discovery authority. */
export interface ExtractionRecipe {
  version: 1;
  model: string;
  maxFacts: number;
  maxTokens: number;
  promptAppendix: string | null;
  junkFilter: boolean;
  notability: readonly FactNotability[];
  visibility: 'private' | 'world';
  provenance: string;
}
export interface ExtractionApproval {
  clientId: string;
  sourceId: string;
  roles: readonly ('scheduler' | 'worker')[];
  task: string;
  /** null permits any slug in this protected source, still subject to native grants and visibility. */
  inputPrefixes: readonly string[] | null;
  recipe: ExtractionRecipe;
}
export interface ExtractionStart {
  requestId: string;
  task: string;
  slug: string;
}
/** Server-owned control pointers; never a start parameter or a publication permit. */
export interface ExtractionOwnerBinding {
  version: 1;
  protocol: 'native-recovery-origin-owner-v1';
  deploymentEpoch: string;
  gateId: number;
  gateProofDigest: string;
  indexId: number;
  indexKey: string;
  presenceDigest: string;
  rootJobId: number;
  rootRequestId: string;
  attempt: ExtractionAttempt;
}
export interface ExtractionAuthority {
  version: 1;
  kind: 'autopilot_extraction';
  clientId: string;
  sourceId: string;
  sourceIncarnation: string;
  requestId: string;
  requestDigest: string;
  snapshotDigest: string;
  approvalDigest: string;
  discoveryVersion?: 2;
  originDigest?: string;
  originFailureId?: number;
  originAttempt?: ExtractionAttempt;
  ownership?: ExtractionOwnerBinding;
  replacement?: ExtractionReplacementAuthority;
}
/** Only the authenticated get_page projection enters a provider prompt. */
interface ExtractionSnapshotData {
  requestId: string;
  clientId: string;
  sourceId: string;
  sourceIncarnation: string;
  task: string;
  slug: string;
  pageId: number;
  revision: string;
  prompt: string;
  promptSha256: string;
  dreamGenerated: boolean;
  projection: Record<string, unknown>;
  providerRequest: FactsRequestDescriptor;
  providerRouting: FactsRoutingDescriptor | null;
  providerMode: 'native-extractor-v1' | 'owner-injected-v1';
  recipe: ExtractionRecipe;
  capturedAt: string;
}
export type ExtractionSnapshot = ExtractionSnapshotData & (
  | { version: 1; origin?: never }
  | { version: 2; origin: RealtimeRecoveryOrigin }
);
export interface ExtractionReservation {
  requestId: string;
  ordinal: number;
  factDigest: string;
}
/** Preserve semantic fields and exact float values; never serialize an Error/cause. */
export type FrozenExtractedFact = Omit<ExtractedFact, 'embedding' | 'valid_from' | 'valid_until' | 'expired_at'> & {
  embedding?: number[] | null;
  valid_from?: string;
  valid_until?: string | null;
  expired_at?: string | null;
};
export type FrozenDiscoveryOutcome =
  | { ok: true; completion: 'provider'; facts: FrozenExtractedFact[]; responses: FactsResponseMetadata[] }
  | { ok: true; completion: 'skipped'; skipReason: 'dream_generated' | 'empty_input' | 'sanitized_empty' | `eligibility_failed:${string}`; facts: [] }
  | { ok: false; reason: ExtractFailureReason | 'budget_exhausted' | 'deadline' | 'aborted' | 'recipe_changed' | 'source_changed' | 'artifact_capacity' | 'origin_resolved' };
export interface ExtractionPlan {
  version: 1 | 2;
  snapshotDigest: string;
  outcome: FrozenDiscoveryOutcome;
  reservations: ExtractionReservation[];
}
export interface ExtractionStatus {
  id: number;
  requestId: string;
  sourceId: string;
  state: string;
  snapshotDigest: string;
  planDigest?: string;
  /** Private quarantine pointer, not a claim the full output is recoverable. */
  quarantineDigest?: string;
  disposition?: 'facts-prepared' | 'provider-empty' | 'skipped' | 'provider-failure' | 'discovery-refused' | 'integrity-failure';
  skipReason?: string;
  failureReason?: string;
  factCount?: number;
  reservations?: readonly ExtractionReservation[];
  publicationBlocked?: 'extraction_disabled' | 'ownership_domain_unqualified';
  /** Historical observation only; never execution/publication authority. */
  replacementRequestId?: string;
  lease?: Lease;
}
/** Fixed owner-injected test/provider seam; it receives no engine or credentials. */
export type ExtractionProvider = (snapshot: Readonly<ExtractionSnapshot>, signal?: AbortSignal) => Promise<ExtractFactsOutcome>;
export interface ExtractionProducer {
  start(bearer: string, input: ExtractionStart): Promise<ExtractionStatus>;
  claim(bearer: string): Promise<ExtractionStatus | null>;
  renew(bearer: string, lease: Lease): Promise<ExtractionStatus>;
  discover(bearer: string, lease: Lease, signal?: AbortSignal): Promise<ExtractionStatus>;
  status(bearer: string, requestId: string): Promise<ExtractionStatus | null>;
}
/** New method is exposed only by the recovery-v2 factory after full wiring. */
export interface RealtimeRecoveryProducer extends ExtractionProducer {
  replaceFailed(bearer: string, input: ExtractionReplacementInput): Promise<ExtractionStatus>;
}

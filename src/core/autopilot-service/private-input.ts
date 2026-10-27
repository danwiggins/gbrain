/** Finite server-owned input projection. The ordinary remote get_page path is unchanged. */
import type { BrainEngine } from '../engine.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { deploymentRuntime, isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { dispatchToolCall } from '../../mcp/dispatch.ts';
import { digest, requireUuid } from '../persistence/digest.ts';
import type { ExtractionApproval } from './extraction-contract.ts';
import { isLoadedAutopilotOwnerFiles, type AutopilotOwnerFiles } from './owner-files.ts';
import { withPrivateExtractionRead } from './private-input-context.ts';

export interface ProtectedExtractionReader {
  read(bearer: string, approval: ExtractionApproval, slug: string): Promise<Record<string, unknown>>;
}
const readers = new WeakSet<object>();
export function isProtectedExtractionReader(value: ProtectedExtractionReader): boolean { return readers.has(value); }
function deny(): never {
  throw new OperationError('permission_denied', 'The protected extraction input is not readable under this service grant.');
}
export function createProtectedExtractionReader(engine: BrainEngine, files: AutopilotOwnerFiles): ProtectedExtractionReader {
  if (isDeploymentRuntime(engine) || !isLoadedAutopilotOwnerFiles(files)) return deny();
  const readEngine = deploymentRuntime(engine);
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine),
    transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const reader = Object.freeze({
    async read(bearer: string, approval: ExtractionApproval, slug: string): Promise<Record<string, unknown>> {
      if (!files.policy.extractionApprovals.some(a => digest(a) === digest(approval))) return deny();
      const auth = await oauth.verifyAccessToken(bearer) as unknown as AuthInfo;
      if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== approval.clientId
        || auth.sourceId !== approval.sourceId || auth.fenceProjectionDegraded || auth.grantProjectionDegraded
        || !auth.scopes.includes('read') || !auth.scopes.includes('write')
        || auth.allowedOperations != null && !auth.allowedOperations.includes('extract_facts')) return deny();
      const [brain] = await engine.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
      const [source] = await engine.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [approval.sourceId]);
      if (brain?.brain_id !== files.policy.brainId || !source || source.archived
        || !files.policy.ownerDomains.some(d => d.sourceId === approval.sourceId && d.sourceIncarnation === source.incarnation)) return deny();
      const privateAllowed = files.policy.privateExtractionSources.some(p => p.clientId === approval.clientId
        && p.sourceId === approval.sourceId && p.sourceIncarnation === source.incarnation);
      const read = () => dispatchToolCall(readEngine, 'get_page', { slug, source_id: approval.sourceId, fuzzy: false }, {
        remote: true, transport: 'http', auth, sourceId: approval.sourceId, config: { engine: engine.kind },
        logger: { info() {}, warn() {}, error() {} },
      });
      // Native dispatch still applies actual token scopes, operation/tool/source
      // grants. Only its private-page filter is relaxed for this exact internal
      // invocation on this engine. There is no global config/environment change.
      const result = await (privateAllowed ? withPrivateExtractionRead(readEngine, approval.sourceId, slug, read) : read());
      if (result.isError || result.content.length !== 1) return deny();
      let page: unknown;
      try { page = JSON.parse(result.content[0].text); } catch { return deny(); }
      if (!page || typeof page !== 'object' || Array.isArray(page)) return deny();
      const data = page as Record<string, unknown>;
      if (data.slug !== slug || data.source_id !== approval.sourceId || !Number.isSafeInteger(data.id)
        || typeof data.compiled_truth !== 'string' || typeof data.revision !== 'string') return deny();
      requireUuid(data.revision);
      // Internal only: producer binds this observation to the source it locks
      // when retaining the snapshot. A source recreation during read is refused.
      return { ...data, source_incarnation: source.incarnation };
    },
  });
  readers.add(reader);
  return reader;
}

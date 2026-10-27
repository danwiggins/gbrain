/** Private factory preparation. Returned state must never be passed to a handler. */
import type { BrainEngine } from '../engine.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { loadAutopilotOwnerFiles } from './owner-files.ts';
import { createRuntimeCredentials } from './runtime-credentials.ts';
import { createAutopilotControlService } from './queue-control.ts';
import { createExtractionProducer, createRealtimeRecoveryProducer } from './extraction-producer.ts';
import { ownerDomainConfig } from './extraction-owner-index.ts';
import { readQualifiedOwnerDomain } from './extraction-origin-owner.ts';
import { REALTIME_RECOVERY_TASK } from './extraction-realtime-origin.ts';
import { createProtectedExtractionReader } from './private-input.ts';

function denied(): never {
  throw new OperationError('autopilot_owner_unqualified', 'The protected autopilot owner does not match this brain, source or current service grant.');
}
export async function prepareProtectedOwner(engine: BrainEngine) {
  if (isDeploymentRuntime(engine)) return denied();
  const files = loadAutopilotOwnerFiles();
  const policy = files.policy;
  const domains = policy.ownerDomains.map(ownerDomainConfig);
  if (new Set(domains.map(d => d.sourceId)).size !== domains.length) return denied();
  const sourceForClient = new Map<string, string>();
  for (const a of [...policy.workerApprovals, ...policy.serviceApprovals, ...policy.extractionApprovals]) {
    const prior = sourceForClient.get(a.clientId);
    if (prior !== undefined && prior !== a.sourceId) return denied();
    if (!domains.some(d => d.sourceId === a.sourceId)) return denied();
    sourceForClient.set(a.clientId, a.sourceId);
  }
  for (const a of policy.workerApprovals) {
    if (!domains.some(d => d.sourceId === a.sourceId && d.sourceIncarnation === a.sourceIncarnation)) return denied();
  }
  for (const a of policy.privateExtractionSources) {
    if (!domains.some(d => d.sourceId === a.sourceId && d.sourceIncarnation === a.sourceIncarnation)) return denied();
  }
  // Validate native service recipes before any token mint. Worker approvals are
  // also validated by their finite control constructor before a ready handshake.
  const control = createAutopilotControlService(engine, { enabled: true, approvals: policy.serviceApprovals });
  const privateReader = createProtectedExtractionReader(engine, files);
  const discovery = createExtractionProducer(engine, { enabled: true,
    approvals: policy.extractionApprovals.filter(a => a.task !== REALTIME_RECOVERY_TASK), privateReader });
  const recovery = createRealtimeRecoveryProducer(engine, { enabled: true, ownerDomains: domains,
    approvals: policy.extractionApprovals.filter(a => a.task === REALTIME_RECOVERY_TASK), privateReader });
  await engine.transaction(async tx => {
    await tx.executeRaw('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY');
    const [brain] = await tx.executeRaw<{ brain_id: string }>('SELECT brain_id FROM persistence_brain WHERE singleton=1');
    if (brain?.brain_id !== policy.brainId) return denied();
    for (const domain of domains) {
      const [source] = await tx.executeRaw<{ incarnation: string; archived: boolean }>('SELECT incarnation,archived FROM sources WHERE id=$1', [domain.sourceId]);
      if (!source || source.archived || source.incarnation !== domain.sourceIncarnation) return denied();
      // Historical initializer proof is revalidated, never recreated on restart.
      await readQualifiedOwnerDomain(tx, domain);
    }
  });
  const credentials = createRuntimeCredentials(engine, files.credentials);
  try {
    const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine),
      transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
    for (const [clientId, sourceId] of sourceForClient) {
      await credentials.prepare(clientId);
      const auth = await oauth.verifyAccessToken(credentials.current(clientId)) as unknown as AuthInfo;
      if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== clientId || auth.sourceId !== sourceId) return denied();
    }
  } catch (error) { credentials.close(); throw error; }
  return Object.freeze({ files, domains: Object.freeze(domains), credentials, control, discovery, recovery });
}
export type ProtectedOwnerRuntime = Awaited<ReturnType<typeof prepareProtectedOwner>>;

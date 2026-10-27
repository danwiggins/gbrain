/** Private factory helper. Neither credentials nor this object reach job handlers. */
import type { BrainEngine } from '../engine.ts';
import { GBrainOAuthProvider } from '../oauth-provider.ts';
import { OperationError, type AuthInfo } from '../ops/contract.ts';
import { sqlQueryForEngine } from '../sql-query.ts';
import { isDeploymentRuntime } from '../persistence/deployment-runtime.ts';
import type { ServiceCredential } from './owner-files.ts';

function unavailable(): never {
  throw new OperationError('autopilot_credential_unavailable', 'The protected unattended service credential is unavailable.');
}
/** Refresh happens explicitly before work, never during status or a publication transaction. */
export function createRuntimeCredentials(engine: BrainEngine, supplied: readonly ServiceCredential[]) {
  if (isDeploymentRuntime(engine)) return unavailable();
  const credentials = new Map<string, string>();
  for (const entry of supplied) {
    if (!entry.clientId || !entry.clientSecret || credentials.has(entry.clientId)) return unavailable();
    credentials.set(entry.clientId, entry.clientSecret);
  }
  const oauth = new GBrainOAuthProvider({ sql: sqlQueryForEngine(engine),
    transaction: fn => engine.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const tokens = new Map<string, { token: string; expiresAt: number }>();
  const pending = new Map<string, Promise<void>>();
  let closed = false;
  const verify = async (clientId: string, token: string) => {
    const auth = await oauth.verifyAccessToken(token) as unknown as AuthInfo;
    if (auth.principal?.kind !== 'oauth_client' || auth.principal.id !== clientId
      || auth.fenceProjectionDegraded || auth.grantProjectionDegraded
      || !auth.scopes.includes('read') || !auth.scopes.includes('write')) return unavailable();
  };
  const prepareOne = async (clientId: string) => {
    const secret = credentials.get(clientId);
    if (!secret) return unavailable();
    const prior = tokens.get(clientId);
    if (prior && performance.now() < prior.expiresAt) {
      // A verification failure before the known expiry is not permission to
      // mint around a revocation, narrowed grant or unavailable auth backend.
      try { await verify(clientId, prior.token); return; }
      catch { return unavailable(); }
    }
    try {
      const began = performance.now();
      const issued = await oauth.exchangeClientCredentials(clientId, secret, 'read write');
      if (!Number.isSafeInteger(issued.expires_in) || issued.expires_in! <= 0) return unavailable();
      await verify(clientId, issued.access_token);
      if (closed) return unavailable();
      tokens.set(clientId, { token: issued.access_token, expiresAt: began + issued.expires_in! * 1000 });
    } catch { return unavailable(); }
  };
  return Object.freeze({
    async prepare(clientId: string): Promise<void> {
      if (closed) return unavailable();
      const existing = pending.get(clientId);
      if (existing) return existing;
      const work = prepareOne(clientId);
      pending.set(clientId, work);
      try { await work; } finally { pending.delete(clientId); }
    },
    /** No mint, refresh, SQL or cached authorization claim; the consumer must reverify. */
    current(clientId: string): string {
      const token = tokens.get(clientId);
      if (closed || !token) return unavailable();
      return token.token;
    },
    close(): void { closed = true; tokens.clear(); credentials.clear(); },
  });
}

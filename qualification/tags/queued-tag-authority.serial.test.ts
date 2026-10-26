/** Native factory + genuine OAuth grants; deterministic queue-to-publication checks. */
import { expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createEngine, createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { EngineConfig } from '../../src/core/types.ts';
import type { AuthInfo, OperationContext } from '../../src/core/ops/contract.ts';
import { GBrainOAuthProvider } from '../../src/core/oauth-provider.ts';
import { sqlQueryForEngine } from '../../src/core/sql-query.ts';
import { persistenceEngine } from '../../src/core/persistence/deployment-runtime.ts';
import { submitPageMutation } from '../../src/core/persistence/page-mutations.ts';
import { disposePersistenceConsumer, registerMutationPreparer } from '../../src/core/persistence/service.ts';
import { prepareSemanticPageMutation } from '../../src/core/persistence/semantic-pages.ts';
import { getWriteRequest, intentDigest } from '../../src/core/persistence/journal.ts';
import { ownRequestAccessible } from '../../src/core/persistence/authority.ts';
import { qualificationDatabase } from '../http/native-database.ts';

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}
const sourceA = 'tag-queue-a', sourceB = 'tag-queue-b', slug = 'tag-queue/shared';

test('accepted conditional tags preserve input and recheck current persisted OAuth grants before publication', async () => {
  const home = mkdtempSync(join(tmpdir(), 'native-tag-queue-'));
  const { backend, url: database, engine: kind } = qualificationDatabase;
  const config: EngineConfig = { engine: kind, ...(kind === 'pglite' ? { database_path: join(home, 'database') } : { database_url: database, poolSize: 3 }) };
  // Separate explicit operator bootstrap arranges pages/grants in only this
  // private database; it is not evidence of ordinary caller write authority.
  const operator = await createOperatorEngine(config); await operator.connect(config);
  try {
    await operator.initSchema();
    for (const sourceId of [sourceA, sourceB]) {
      await operator.executeRaw('INSERT INTO sources(id,name) VALUES($1,$1)', [sourceId]);
      await operator.putPage(slug, { type: 'note', title: 'Queue fixture', compiled_truth: `Stable ${sourceId}` }, { sourceId });
      await operator.addTag(slug, 'retained', { sourceId });
    }
  } finally { await operator.disconnect(); }
  const engine = await createEngine(config); await engine.connect(config);
  const internal = persistenceEngine(engine);
  const provider = new GBrainOAuthProvider({ sql: sqlQueryForEngine(internal),
    transaction: fn => internal.transaction(tx => fn(sqlQueryForEngine(tx))) });
  const gates = new Map<string, { entered: ReturnType<typeof deferred>; release: ReturnType<typeof deferred> }>();
  for (const operation of ['add_tag', 'remove_tag']) registerMutationPreparer(operation, async (active, row, cfg) => {
    const gate = gates.get(row.request_id);
    if (gate) { gate.entered.resolve(); await gate.release.promise; }
    return prepareSemanticPageMutation(active, row, cfg);
  });
  let checked = 0;
  try {
    for (const operation of ['add_tag', 'remove_tag']) for (const narrowing of ['source', 'prefix', 'revoke']) {
      const client = await provider.registerClientManual(`native-tag-${operation}-${narrowing}`, ['client_credentials'], 'read write', [], sourceA, [sourceA, sourceB], 'client_secret_post');
      expect(typeof client.clientSecret).toBe('string');
      const token = await provider.exchangeClientCredentials(client.clientId, client.clientSecret!, 'read write');
      // Identity and source come from the native verifier, not caller labels.
      const auth = await provider.verifyAccessToken(token.access_token) as unknown as AuthInfo;
      expect(auth.principal).toEqual({ kind: 'oauth_client', id: client.clientId }); expect(auth.sourceId).toBe(sourceA);
      const ctx: OperationContext = { engine, config: { engine: kind, embedding_disabled: true }, auth,
        sourceId: auth.sourceId, remote: true, transport: 'oauth', dryRun: false,
        logger: { info() {}, warn() {}, error() {} } };
      const beforeA = (await engine.readPageSnapshot(slug, { sourceId: sourceA }))!;
      const beforeB = (await engine.readPageSnapshot(slug, { sourceId: sourceB }))!;
      const params = { slug, tag: operation === 'add_tag' ? 'must-not-appear' : 'retained',
        source_id: sourceA, expected_revision: beforeA.revision, request_id: randomUUID() };
      const gate = { entered: deferred(), release: deferred() }; gates.set(params.request_id, gate);
      await expect(submitPageMutation(ctx, { operation, params, waitMs: 0 })).rejects.toMatchObject({ code: 'write_pending' });
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([gate.entered.promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('Native tag did not reach controlled preparation boundary')), 10_000); })]);
      } finally { clearTimeout(timer); }
      const accepted = (await getWriteRequest(internal, auth.principal!, params.request_id))!;
      expect(accepted.state).toBe('running'); expect(accepted.source_id).toBe(sourceA);
      expect(accepted.intent!.expected_revision).toBe(beforeA.revision);
      if (narrowing === 'source') await provider.rescopeClient(client.clientId, { sourceId: sourceB, federatedRead: [sourceA, sourceB] });
      else if (narrowing === 'prefix') await provider.rescopeClient(client.clientId, { boundSlugPrefixes: ['outside/'] });
      else await provider.revokeClient(client.clientId);
      gate.release.resolve();
      let terminal = accepted;
      for (let poll = 0; poll < 200; poll++) {
        terminal = (await getWriteRequest(internal, auth.principal!, params.request_id))!;
        if (terminal.state === 'failed') break;
        await Bun.sleep(25);
      }
      expect(terminal.state).toBe('failed'); expect(terminal.error_code).toBe('permission_denied');
      expect(terminal.source_id).toBe(sourceA); expect(terminal.source_incarnation).toBe(accepted.source_incarnation);
      expect(terminal.intent!.expected_revision).toBe(beforeA.revision);
      const callerIntent: Record<string, unknown> = { ...params }; delete callerIntent.request_id;
      expect(terminal.digest).toBe(intentDigest({ operation, sourceId: sourceA, slug, callerIntent }));
      expect(await ownRequestAccessible(ctx, terminal)).toBe(false);
      expect((await engine.readPageSnapshot(slug, { sourceId: sourceA }))!.revision).toBe(beforeA.revision);
      expect((await engine.readPageSnapshot(slug, { sourceId: sourceB }))!.revision).toBe(beforeB.revision);
      expect(await engine.getTags(slug, { sourceId: sourceA })).toEqual(['retained']);
      expect(await engine.getTags(slug, { sourceId: sourceB })).toEqual(['retained']);
      gates.delete(params.request_id); checked++;
    }
    console.log('SOURCE_BOUND_TAG_QUEUE_QUALIFICATION', JSON.stringify({ backend, actual_native_oauth_provider: true,
      actual_persisted_grants: true, factory_runtime: true, operator_seed_fixture_only: true,
      queued_denials: checked, original_source_revision_and_uuid_retained: true,
      publication_rechecks_current_grant: true, source_prefix_and_revocation: true, production_gates_passed: [] }));
  } finally {
    for (const gate of gates.values()) gate.release.resolve();
    await disposePersistenceConsumer(engine); await engine.disconnect(); rmSync(home, { recursive: true, force: true });
  }
}, 180_000);

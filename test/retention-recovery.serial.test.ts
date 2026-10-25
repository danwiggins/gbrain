import { readJournalLimits } from '../src/core/persistence/limits.ts';
import { submitPageMutation } from '../src/core/persistence/page-mutations.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { afterAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { tmpdir } from 'node:os';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { registerLocalWriter } from '../src/core/persistence/identity.ts';
import { claimWorktree, getWorktreeBinding, worktreeManifest } from '../src/core/persistence/ownership.ts';
import { topologyCanonicalStamp, topologyPrincipal, withTopologyLocks } from '../src/core/persistence/topology-locks.ts';
import { recordTopologyChange } from '../src/core/persistence/topology-receipts.ts';
import { finishTopologyClone, recoverSourceTopologies } from '../src/core/persistence/topology-recovery.ts';
import { isPhysicalRootMetadata, preparePhysicalRootReplacement } from '../src/core/persistence/physical-root.ts';
import { topologyDirectoryBytes, flushTopologyDirectory } from '../src/core/persistence/topology-filesystem.ts';
import { readWriterDiagnostics } from '../src/core/persistence/diagnostics.ts';
import { runManagedSourceLifecycle } from '../src/core/persistence/source-lifecycle.ts';
import type { TopologyCloneRecovery } from '../src/core/persistence/topology-clone-model.ts';

const home = mkdtempSync(join(tmpdir(), 'retention-old-clone-'));
const priorHome = process.env.GBRAIN_HOME;
const database = join(home, 'datastore');
let engine = new PGLiteEngine();
afterAll(async () => { await disposePersistenceConsumer(engine); await engine.disconnect(); if (priorHome === undefined) delete process.env.GBRAIN_HOME; else process.env.GBRAIN_HOME = priorHome; rmSync(home, { recursive: true, force: true }); });

test('pre-patch committed clone recovery retains its aside, releases the writer fence and conserves charged capacity after restart', async () => {
  process.env.GBRAIN_HOME = home;
  await engine.connect({ database_path: database }); await engine.initSchema();
  await registerLocalWriter(engine, 'cli');
  const source = 'pre-patch-clone'; const root = join(home, 'canonical'); mkdirSync(root);
  const before = 'original recoverable checkout bytes'; writeFileSync(join(root, 'example.md'), before);
  await engine.executeRaw('INSERT INTO sources(id,name,local_path) VALUES($1,$1,$2)', [source, root]);
  const binding = await claimWorktree(engine, source, root);
  await engine.executeRaw('UPDATE persistence_brain SET enabled=true WHERE singleton=1');
  const principal = await topologyPrincipal(engine);
  const stage = join(home, `.gbrain-clone-canonical-${randomUUID()}`); const aside = `${root}.gbrain-old-${randomUUID()}`;
  cpSync(root, stage, { recursive: true, filter: path => !isPhysicalRootMetadata(basename(path)) });
  writeFileSync(join(stage, 'example.md'), 'committed replacement checkout bytes');
  const manifest = worktreeManifest(stage); const beforeHash = worktreeManifest(root).digest;
  const limits=await readJournalLimits(engine);
  // Real clone admission reserves the full smaller cap, not just measured fixture bytes.
  const reserved = Math.min(limits.brainRecoveryBytes,limits.worktreeRecoveryBytes);
  const requestId = randomUUID();
  const record: TopologyCloneRecovery = { version: 1, kind: 'clone', phase: 'prepared', operation: 'reclone',
    sourceId: source, incarnation: binding.source_incarnation, worktreeId: binding.worktree_id,
    ownerHostId: binding.owner_host_id!, ownerEpoch: String(binding.owner_epoch), target: root, stage, aside,
    beforeHash, afterHash: manifest.digest, manifest, canonicalStamp: await topologyCanonicalStamp(engine, binding.worktree_id),
    checkpoint: null, sourceRemoteUrl: null, input: { operation: 'reclone', sourceId: source }, cloneBudget: 65_536 };
  let changeId = '';
  await withTopologyLocks(engine, source, async () => {
    await engine.transaction(async tx => {
      await tx.executeRaw("UPDATE persistence_worktrees SET state='recovering' WHERE id=$1::uuid", [binding.worktree_id]);
      const row = await recordTopologyChange(tx, { principal, requestId, intent: record.input, operation: 'reclone', sourceId: source,
        incarnation: binding.source_incarnation, worktrees: [binding.worktree_id] }, { cloned: true }, record as unknown as Record<string, unknown>, reserved);
      changeId = row.id;
      await preparePhysicalRootReplacement(tx, stage, root, { worktreeId: binding.worktree_id, hostId: binding.owner_host_id!, coordinationPath: binding.coordination_path! });
    });
    renameSync(root, aside); renameSync(stage, root); flushTopologyDirectory(home);
    // Fixture reproduces the old artifact's durable committed-before-cleanup boundary.
    await engine.executeRaw("UPDATE persistence_topology_changes SET state='committed' WHERE id=$1::uuid", [changeId]);
    await engine.executeRaw('UPDATE persistence_worktrees SET manifest=$2::text::jsonb WHERE id=$1::uuid',
      [binding.worktree_id, JSON.stringify({ ...manifest, canonical_stamp: record.canonicalStamp })]);
  });
  await engine.disconnect(); engine = new PGLiteEngine(); await engine.connect({ database_path: database });
  const done = await withTopologyLocks(engine, source, () => finishTopologyClone(engine, changeId));
  expect(done.state).toBe('committed'); expect(done.recovery).toBeNull();
  const retainedBytes=Number(done.recovery_bytes);
  expect(retainedBytes).toBeGreaterThan(await topologyDirectoryBytes(aside));
  expect(retainedBytes).toBeLessThan(reserved);
  expect(done.outcome).toMatchObject({ cleanup_status: 'retention-held', retained_artifact: { path: aside, hash: beforeHash, reserved_recovery_bytes: retainedBytes } });
  expect(readFileSync(join(aside, 'example.md'), 'utf8')).toBe(before); expect(existsSync(stage)).toBe(false);
  expect((await getWorktreeBinding(engine, source))?.state).toBe('active');
  const counters = await engine.executeRaw<{key:string;recovery_bytes:string;outstanding_count:string;intent_bytes:string}>(
    'SELECT key,recovery_bytes::text,outstanding_count::text,intent_bytes::text FROM persistence_counters ORDER BY key');
  for (const counter of counters) {
    expect(counter.outstanding_count).toBe('0'); expect(counter.intent_bytes).toBe('0');
    if (counter.key === 'brain' || counter.key.startsWith('worktree:')) expect(Number(counter.recovery_bytes)).toBe(retainedBytes);
  }
  expect((await readWriterDiagnostics(engine)).retained_artifacts).toMatchObject({ count: 1, reserved_bytes: String(retainedBytes), active_writer_fence_released: true });
  expect((await withTopologyLocks(engine, source, () => finishTopologyClone(engine, changeId))).outcome).toEqual(done.outcome);
  expect(await recoverSourceTopologies(engine)).toBe(0);
  expect(await engine.executeRaw('SELECT key,recovery_bytes::text,outstanding_count::text,intent_bytes::text FROM persistence_counters ORDER BY key')).toEqual(counters);
  // A real coordinated filesystem page write must reserve fresh recovery bytes and finish.
  const written=await submitPageMutation({engine,remote:false,sourceId:source,config:{engine:'pglite'},dryRun:false,
    logger:{info(){},warn(){},error(){}}},{operation:'put_page',params:{slug:'post-recovery',
      content:'---\ntitle: After recovery\ntype: note\n---\n\nFresh coordinated write',expected_revision:null,request_id:randomUUID()},waitMs:10_000});
  expect(written).toMatchObject({state:'committed'});
  expect(readFileSync(join(root,'post-recovery.md'),'utf8')).toContain('Fresh coordinated write');
  expect(await runManagedSourceLifecycle(engine, { operation: 'archive', sourceId: source })).toMatchObject({ state: 'committed' });
  expect(readFileSync(join(aside, 'example.md'), 'utf8')).toBe(before);
}, 120_000);

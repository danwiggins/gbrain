/** Actual candidate PGLite + native dispatch; no OAuth, provider or fake engine. */
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PGLiteEngine } from '../src/core/pglite-engine.ts';
import { dispatchToolCall } from '../src/mcp/dispatch.ts';
import { runPersistenceAdministration } from '../src/core/persistence/administration.ts';
import { registerLocalWriter, withVerifiedLocalRegistration, type LocalRegistration } from '../src/core/persistence/identity.ts';
import { disposePersistenceConsumer } from '../src/core/persistence/service.ts';
import { withEnv } from './helpers/with-env.ts';

let engine: PGLiteEngine;
let directory: string;
let canonical: string;
let registration: LocalRegistration;
let config: { engine: 'pglite'; database_path: string };
const sourceId = 'default';
const logger = { info() {}, warn() {}, error() {} };
const markdown = (marker: string) => `---\ntitle: Contract qualification\ntype: note\n---\n\n${marker}\n`;
const isolated = <T>(run: () => Promise<T>) => withEnv({
  GBRAIN_HOME: directory, GBRAIN_BRAIN_ID: 'host', GBRAIN_SOURCE: undefined,
  DATABASE_URL: undefined, GBRAIN_DATABASE_URL: undefined,
}, run);

beforeAll(async () => {
  directory = mkdtempSync(join(tmpdir(), 'gbrain-candidate-contract-'));
  canonical = join(directory, 'canonical');
  mkdirSync(canonical);
  config = { engine: 'pglite', database_path: join(directory, 'database') };
  engine = new PGLiteEngine();
  await isolated(async () => {
    await engine.connect(config);
    await engine.initSchema();
    await engine.setConfig('sync.repo_path', canonical);
    await runPersistenceAdministration(engine, 'writer_claim', { source_id: sourceId, path: canonical });
    const activated = await runPersistenceAdministration(engine, 'writer_activate', { confirm_quiesced: true });
    expect(activated.enabled).toBe(true);
    registration = await registerLocalWriter(engine, 'cli');
    const [brain] = await engine.executeRaw<{ enabled: boolean }>('SELECT enabled FROM persistence_brain WHERE singleton=1');
    expect(brain.enabled).toBe(true);
  });
}, 120_000);

afterAll(async () => {
  if (engine) await isolated(async () => {
    try { await disposePersistenceConsumer(engine); } finally { await engine.disconnect(); }
  });
  if (directory) rmSync(directory, { recursive: true, force: true });
});

function qualification(name: string, run: () => Promise<void>) {
  test(name, () => isolated(run), 120_000);
}

async function native(operation: string, arguments_: Record<string, unknown>) {
  const response = await withVerifiedLocalRegistration(engine, registration, () =>
    dispatchToolCall(engine, operation, arguments_, { remote: false, config, sourceId, logger }));
  const first = response.content[0] as { type: string; text: string };
  expect(first.type).toBe('text');
  const body = JSON.parse(first.text);
  return { response, body };
}

async function journal(requestId: string) {
  const rows = await engine.executeRaw<{
    request_id: string; operation: string; source_id: string; slug: string;
    state: string; revision: string | null; error_code: string | null;
  }>(`SELECT request_id::text,operation,source_id,slug,state,outcome->>'revision' AS revision,error_code
      FROM persistence_requests WHERE principal_kind='local_cli' AND principal_id=$1 AND request_id=$2::uuid`,
  [registration.id, requestId]);
  expect(rows).toHaveLength(1);
  return rows[0];
}

async function evidence(slug: string) {
  const snapshot = await engine.readPageSnapshot(slug, { sourceId });
  const path = join(canonical, `${slug}.md`);
  return {
    page: snapshot ? { id: snapshot.page.id, revision: snapshot.revision, content: snapshot.page.compiled_truth } : null,
    versions: snapshot ? await engine.executeRaw<{ revision: string; content: string }>(
      'SELECT knowledge_revision::text AS revision,compiled_truth AS content FROM page_versions WHERE page_id=$1 ORDER BY id',
      [snapshot.page.id]) : [],
    file: existsSync(path) ? readFileSync(path, 'utf8') : null,
  };
}

async function committed(params: Record<string, unknown>, marker: string) {
  const result = await native('put_page', params);
  expect(result.response.isError).not.toBe(true);
  expect(result.body).toMatchObject({ state: 'committed', request_id: params.request_id, retry_after_ms: null });
  expect(result.body.revision).toMatch(/^[a-f0-9-]{36}$/);
  const actual = await evidence(String(params.slug));
  expect(actual.page?.content.trim()).toBe(marker);
  expect(actual.page?.revision).toBe(result.body.revision);
  expect(actual.file).toContain(marker);
  expect(await journal(String(params.request_id))).toMatchObject({
    operation: 'put_page', source_id: sourceId, slug: params.slug,
    state: 'committed', revision: result.body.revision,
  });
  const status = await native('get_write_request', { request_id: params.request_id });
  expect(status.response.isError).not.toBe(true);
  expect(status.body).toMatchObject({ state: 'committed', request_id: params.request_id, revision: result.body.revision });
  return { result, actual };
}

qualification('actual create and caller-revision update publish content, journal and prior-version history', async () => {
  const slug = 'qualification/create-cas';
  expect(await evidence(slug)).toEqual({ page: null, versions: [], file: null });
  const first = await committed({ slug, source_id: sourceId, content: markdown('create-marker'), request_id: randomUUID() }, 'create-marker');
  expect(first.actual.versions).toHaveLength(0);
  const next = await committed({ slug, source_id: sourceId, content: markdown('cas-marker'), request_id: randomUUID(),
    expected_revision: first.result.body.revision }, 'cas-marker');
  expect(next.actual.page?.revision).not.toBe(first.actual.page?.revision);
  expect(next.actual.versions).toEqual([{ revision: first.actual.page!.revision, content: first.actual.page!.content }]);
});

qualification('create collision and stale caller revision leave the actual page, file and history unchanged', async () => {
  const slug = 'qualification/refused-cas';
  const first = await committed({ slug, source_id: sourceId, content: markdown('initial-marker'), request_id: randomUUID() }, 'initial-marker');
  const latest = await committed({ slug, source_id: sourceId, content: markdown('latest-marker'), request_id: randomUUID(),
    expected_revision: first.result.body.revision }, 'latest-marker');
  for (const precondition of [{}, { expected_revision: first.result.body.revision }]) {
    const request_id = randomUUID();
    const rejected = await native('put_page', { slug, source_id: sourceId, content: markdown('must-not-publish'), request_id, ...precondition });
    expect(rejected.response.isError).toBe(true);
    expect(['revision_required', 'revision_conflict']).toContain(rejected.body.error);
    expect(rejected.body.write_request).toMatchObject({ request_id, state: 'conflict' });
    expect(await journal(request_id)).toMatchObject({ state: 'conflict', revision: null });
    expect(await evidence(slug)).toEqual(latest.actual);
  }
});

qualification('same-key exact replay returns the original revision without another publication or version', async () => {
  const params = { slug: 'qualification/replay', source_id: sourceId, content: markdown('replay-marker'), request_id: randomUUID() };
  const first = await committed(params, 'replay-marker');
  const originalJournal = await journal(params.request_id);
  for (let attempt = 0; attempt < 2; attempt++) {
    const replay = await native('put_page', params);
    expect(replay.response.isError).not.toBe(true);
    expect(replay.body).toMatchObject({ state: 'committed', request_id: params.request_id, revision: first.result.body.revision });
    expect(await evidence(params.slug)).toEqual(first.actual);
    expect(await journal(params.request_id)).toEqual(originalJournal);
  }
});

qualification('same principal/key with different body or precondition cannot adopt or alter a real committed write', async () => {
  const params = { slug: 'qualification/input-binding', source_id: sourceId, content: markdown('original-intent-marker'), request_id: randomUUID() };
  const first = await committed(params, 'original-intent-marker');
  const originalJournal = await journal(params.request_id);
  for (const different of [{ ...params, content: markdown('different-intent-marker') }, { ...params, expected_revision: randomUUID() }]) {
    const rejected = await native('put_page', different);
    expect(rejected.response.isError).toBe(true);
    expect(rejected.body.error).toBe('idempotency_conflict');
    expect(await evidence(params.slug)).toEqual(first.actual);
    expect(await journal(params.request_id)).toEqual(originalJournal);
  }
});

qualification('two in-flight submissions from one edited revision have exactly one real winner', async () => {
  const slug = 'qualification/concurrent-cas';
  const first = await committed({ slug, source_id: sourceId, content: markdown('before-race'), request_id: randomUUID() }, 'before-race');
  const candidates = ['race-a', 'race-b'].map(marker => ({ marker, params: {
    slug, source_id: sourceId, content: markdown(marker), request_id: randomUUID(), expected_revision: first.result.body.revision,
  } }));
  // Both calls are in flight in this actual PGLite driver's one-process schedule.
  // This does not model independent PostgreSQL sessions or a pooler.
  const results = await Promise.all(candidates.map(async candidate => ({ ...candidate, ...await native('put_page', candidate.params) })));
  const winners = results.filter(result => !result.response.isError && result.body.state === 'committed');
  const losers = results.filter(result => result.response.isError && result.body.error === 'revision_conflict');
  expect(winners).toHaveLength(1);
  expect(losers).toHaveLength(1);
  const actual = await evidence(slug);
  expect(actual.page?.content.trim()).toBe(winners[0].marker);
  expect(actual.page?.revision).toBe(winners[0].body.revision);
  expect(actual.file).toContain(winners[0].marker);
  expect(actual.file).not.toContain(losers[0].marker);
  expect(actual.versions).toEqual([{ revision: first.actual.page!.revision, content: first.actual.page!.content }]);
  expect(await journal(winners[0].params.request_id)).toMatchObject({ state: 'committed', revision: actual.page!.revision });
  expect(await journal(losers[0].params.request_id)).toMatchObject({ state: 'conflict', revision: null });
});

qualification('discarded committed acknowledgment survives graceful disk close/reopen and original-key replay', async () => {
  const params = { slug: 'qualification/lost-ack-reopen', source_id: sourceId, content: markdown('durable-original-marker'), request_id: randomUUID() };
  expect(await evidence(params.slug)).toEqual({ page: null, versions: [], file: null });
  let observedCommit = false;
  async function loseResponseAfterActualCommit() {
    await committed(params, 'durable-original-marker');
    observedCommit = true;
    throw new Error('fixture discards the acknowledgment after observed real publication');
  }
  await expect(loseResponseAfterActualCommit()).rejects.toThrow('fixture discards the acknowledgment');
  expect(observedCommit).toBe(true);
  const before = await evidence(params.slug);
  const originalJournal = await journal(params.request_id);
  await disposePersistenceConsumer(engine);
  await engine.disconnect();
  await engine.connect(config);
  const status = await native('get_write_request', { request_id: params.request_id });
  expect(status.response.isError).not.toBe(true);
  expect(status.body).toMatchObject({ state: 'committed', request_id: params.request_id, revision: before.page!.revision });
  const replay = await native('put_page', params);
  expect(replay.response.isError).not.toBe(true);
  expect(replay.body).toMatchObject({ state: 'committed', request_id: params.request_id, revision: before.page!.revision });
  expect(await evidence(params.slug)).toEqual(before);
  expect(await journal(params.request_id)).toEqual(originalJournal);
});

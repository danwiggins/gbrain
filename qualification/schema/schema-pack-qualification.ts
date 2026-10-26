/** Explicit private-pack coverage runner. Invoke only through engine_sandbox.py. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { copyFileSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { loadPackFromFile } from '../../src/core/schema-pack/loader.ts';
import { PACK_PRIMITIVES, type PackPageType } from '../../src/core/schema-pack/manifest-v1.ts';
import { validatePageSlug } from '../../src/core/ops/context.ts';
import { createEngine } from '../../src/core/engine-factory.ts';
import { NativeFixture, backendConfig, fixtureEnv, runtime } from './native-fixture.ts';

interface Selection { fixture: string; sha256: string; declaredCount: number; }
function selection(argv: string[]): Selection {
  const values = new Map<string, string>();
  for (let index = 0; index < argv.length; index += 2) {
    const key = argv[index], value = argv[index + 1];
    assert(['--fixture', '--fixture-sha256', '--expected-declared-types'].includes(key) && value && !values.has(key), 'Required arguments: --fixture /wrapper/.../pack.yaml --fixture-sha256 <sha256> --expected-declared-types <count>');
    values.set(key, value);
  }
  const fixture = values.get('--fixture');
  const sha256 = values.get('--fixture-sha256');
  const count = values.get('--expected-declared-types');
  assert(fixture && /^\/wrapper\/config\/schema-packs\/[a-z0-9][a-z0-9-]*\/pack\.yaml$/.test(fixture), 'Select a tracked pack explicitly from the read-only /wrapper archive');
  assert.equal(realpathSync(fixture), fixture, 'Fixture path must be regular and contained in /wrapper');
  assert(lstatSync(fixture).isFile() && !lstatSync(fixture).isSymbolicLink());
  assert(sha256 && /^[a-f0-9]{64}$/.test(sha256), 'A raw committed fixture SHA256 is required');
  assert(count && /^[1-9][0-9]*$/.test(count) && Number(count) <= 256, 'An expected declared-type count is required');
  return { fixture, sha256, declaredCount: Number(count) };
}
function sha256(path: string): string { return createHash('sha256').update(readFileSync(path)).digest('hex'); }
interface CoverageCase { spec: PackPageType; slug: string; owner: number; declared: boolean; content: string; marker: string; title: string; }

export async function qualifySelectedPack(argv: string[]): Promise<void> {
  let phase = 'select committed wrapper fixture';
  let home: string | undefined;
  let native: NativeFixture | undefined;
  try {
    const selected = selection(argv);
    assert.equal(sha256(selected.fixture), selected.sha256, 'Fixture bytes differ from the selected raw committed pack');
    assert.equal(runtime.kind, 'compiled', 'The retained compiled /work/bin/gbrain artifact must be explicitly selected');
    const raw = loadPackFromFile(selected.fixture);
    assert(/^[a-z0-9][a-z0-9-]*$/.test(raw.name) && selected.fixture.endsWith(`/${raw.name}/pack.yaml`), 'Fixture pack name must match its contained wrapper directory');
    assert.equal(raw.page_types.length, selected.declaredCount, 'Declared type coverage changed');
    assert(raw.link_types.length > 0, 'Selected fixture must declare a link vocabulary to qualify');
    assert.equal(new Set(raw.page_types.map(type => type.name)).size, raw.page_types.length);
    console.log('SCHEMA_QUALIFICATION_INPUT', JSON.stringify({ fixture_path: selected.fixture, fixture_sha256: selected.sha256,
      declared_types: raw.page_types.length, backend: backendConfig().backend, runtime }));
    home = mkdtempSync(join(tmpdir(), 'gbrain-native-schema-qualification-'));
    native = new NativeFixture(home, fixtureEnv(home));
    const packPath = join(home, '.gbrain', 'schema-packs', raw.name, 'pack.yaml');
    mkdirSync(join(home, '.gbrain', 'schema-packs', raw.name), { recursive: true });
    copyFileSync(selected.fixture, packPath);
    assert.equal(sha256(packPath), selected.sha256);
    phase = 'native operator init and schema validate/use/active';
    const { backend, database } = backendConfig();
    native.cli(['init', ...(backend === 'pglite' ? ['--pglite'] : ['--url', database!]), '--no-embedding', '--non-interactive']);
    native.cli(['schema', 'validate', raw.name]);
    native.cli(['schema', 'use', raw.name]);
    const activeOutput = native.cli(['schema', 'active']);
    // Preserve evidence of a successful-but-empty native command without
    // printing arbitrary operator output, credentials, or pack descriptions.
    console.log('SCHEMA_QUALIFICATION_ACTIVE', JSON.stringify({
      stdout_chars: activeOutput.length,
      lines: activeOutput.split(/\r?\n/).filter(line => /^(Active pack:|Source:|Pack identity:|Page types:|Link verbs:)/.test(line)).slice(0, 5).map(line => line.slice(0, 512)),
    }));
    assert(activeOutput.includes(`Active pack: ${raw.name} v${raw.version}`), 'Native schema use did not select the fixture; no fallback is permitted');
    assert(activeOutput.includes('Source: home-config'), 'Fixture must resolve through native file-plane operator activation');
    const active = JSON.parse(native.cli(['schema', 'show', '--json']));
    assert.equal(active.name, raw.name); assert.equal(active.version, raw.version);
    for (const type of raw.page_types) {
      const loaded = active.page_types.find((candidate: PackPageType) => candidate.name === type.name);
      assert(loaded, `Native active pack lost declared type ${type.name}`);
      assert.equal(loaded.primitive, type.primitive);
    }
    const declaredNames = new Set(raw.page_types.map(type => type.name));
    const declaredPrimitives = new Set(raw.page_types.map(type => type.primitive));
    const extras: PackPageType[] = PACK_PRIMITIVES.filter(primitive => !declaredPrimitives.has(primitive)).map(primitive => {
      const inherited = active.page_types.find((type: PackPageType) => type.primitive === primitive && !declaredNames.has(type.name) && type.path_prefixes.length);
      assert(inherited, `No inherited content type covers primitive ${primitive}`);
      return inherited;
    });
    const covered = [...raw.page_types, ...extras];
    assert.deepEqual([...new Set(covered.map(type => type.primitive))].sort(), [...PACK_PRIMITIVES].sort());
    const configured = JSON.parse(readFileSync(join(home, '.gbrain', 'config.json'), 'utf8'));
    assert.equal(configured.schema_pack, raw.name);
    assert.equal(configured.engine, backend === 'pglite' ? 'pglite' : 'postgres');
    if (database) assert.equal(configured.database_url, database);
    assert.equal(JSON.parse(native.cli(['sources', 'writer', 'activate', '--confirm-quiesced', '--json'])).enabled, true);
    const registrations = [0, 1, 2].map(index => native!.register(`qualification-content-${index}`));
    const artifactVersion = native.cli(['--version']).trim();
    phase = 'native OAuth content identities and active pack readback';
    await native.start();
    const clients = await Promise.all(registrations.map(client => native!.mint(client)));
    assert.equal(new Set(clients.map(client => client.id)).size, 3);
    const activeIdentities: string[] = [];
    for (const client of clients) {
      const who = await native.read(client, 'whoami');
      assert.equal(who.client_id, client.id); assert.equal(who.transport, 'oauth'); assert.equal(who.source_id, 'default');
      assert.deepEqual([...who.scopes].sort(), ['read', 'write']);
      assert.equal(who.direct_write.prefixes, null);
      const identity = await native.read(client, 'get_active_schema_pack');
      assert.equal(identity.pack_name, raw.name); assert.equal(identity.version, raw.version); assert.equal(identity.source_tier, 'home-config');
      assert.equal(identity.page_types_count, active.page_types.length);
      activeIdentities.push(identity.identity);
      for (const type of covered) {
        const explained = await native.read(client, 'schema_explain_type', { type: type.name });
        assert.equal(explained.type.name, type.name); assert.equal(explained.type.primitive, type.primitive);
      }
    }
    assert.equal(new Set(activeIdentities).size, 1);
    const configBeforeContent = readFileSync(join(home, '.gbrain', 'config.json'));
    const runId = randomUUID().slice(0, 8);
    const cases: CoverageCase[] = [];
    phase = 'cofounder declared-type create';
    for (const [typeIndex, spec] of covered.entries()) {
      assert(spec.path_prefixes[0], 'Every qualified type needs its actual declared path prefix');
      for (let owner = 0; owner < clients.length; owner++) {
        const slug = `${spec.path_prefixes[0]}qualification-${runId}-${typeIndex}-${owner}`;
        validatePageSlug(slug);
        const marker = `qualdiscover${runId}type${typeIndex}owner${owner}`;
        const title = `Qualification ${typeIndex}-${owner}`;
        const controls = typeIndex === 0 && owner === 0 ? '\nschema_pack: qualification-content-must-not-activate\nadmin: true\nscopes: [admin]\npersistence.enabled: false' : '';
        const content = `---\ntype: ${JSON.stringify(spec.name)}\ntitle: ${title}${controls}\n---\nSynthetic content ${runId}, type ${typeIndex}, contributor ${owner}.\nDiscovery marker ${marker}.\n`;
        const committed = await native.write(clients[owner], 'put_page', { slug, content });
        assert.equal(committed.state, 'committed');
        cases.push({ spec, slug, owner, declared: declaredNames.has(spec.name), content, marker, title });
      }
    }
    phase = 'cross-cofounder original-revision update, semantic tag and durable declared-vocabulary link';
    const verbs = raw.link_types.map(type => type.name);
    assert(cases.length >= verbs.length, 'Coverage rows cannot cover every declared link verb');
    for (const [index, item] of cases.entries()) {
      const updater = clients[(item.owner + 1) % clients.length];
      const tagger = clients[(item.owner + 2) % clients.length];
      const before = await native.read(updater, 'get_page', { slug: item.slug, include_content: true });
      assert.equal(before.type, item.spec.name); assert.equal(typeof before.content, 'string');
      const edited = `${before.content}\nConditional update by a second contributor.\n`;
      const updated = await native.write(updater, 'put_page', { slug: item.slug, content: edited, expected_revision: before.revision });
      assert.notEqual(updated.revision, before.revision);
      const tagged = await native.write(tagger, 'add_tag', { slug: item.slug, tag: 'qualification-validated' });
      const editor = clients[item.owner];
      const linkInput = await native.read(editor, 'get_page', { slug: item.slug, include_content: true });
      assert.equal(linkInput.type, item.spec.name);
      assert(linkInput.content.includes('Conditional update by a second contributor.'));
      const target = cases[(index + 1) % cases.length];
      const linked = await native.write(editor, 'add_link', { from: item.slug, to: target.slug,
        link_type: verbs[index % verbs.length], link_source: 'qualification-manual', context: `Synthetic reference ${runId}-${index}`,
        expected_revision: linkInput.revision });
      assert.equal(linked.relationship.before, null);
      assert.equal(linked.relationship.after.link_type, verbs[index % verbs.length]);
      const readback = await native.read(tagger, 'get_page', { slug: item.slug, include_content: true });
      assert.equal(readback.type, item.spec.name); assert.equal(readback.revision, linked.revision);
      assert((await native.read(updater, 'get_tags', { slug: item.slug })).includes('qualification-validated'));
      const links = await native.read(updater, 'get_links', { slug: item.slug });
      assert(links.some((edge: any) => edge.to_slug === target.slug && edge.link_type === verbs[index % verbs.length] && edge.link_source === 'qualification-manual'));
      assert.equal((await native.read(tagger, 'get_write_request', { request_id: tagged.request_id })).state, 'committed');
    }
    phase = 'bounded cross-principal keyword discovery and full-content readback';
    const discovery = { keyword_search_requests: 0, successful_searches: 0, full_content_readbacks: 0,
      per_query_limit: 5, vector_enabled: false, expansion_applied: false };
    for (const item of cases) for (const client of clients) {
      let hit: any;
      const deadline = performance.now() + 5000;
      // Only projection readiness may be polled. Every query stays scoped to a
      // unique body token, exact type and fixed page limit; no corpus scan.
      for (let attempt = 0; attempt < 20 && performance.now() < deadline; attempt++) {
        const found = await native.call(client, 'search', { query: item.marker, types: [item.spec.name],
          source_id: 'default', limit: discovery.per_query_limit, snippet_chars: 0 });
        discovery.keyword_search_requests++;
        assert.notEqual(found.result.isError, true, `Native keyword search: ${JSON.stringify(found.body)}`);
        assert(Array.isArray(found.body), 'Native search did not return its actual result array');
        assert(found.body.length <= discovery.per_query_limit);
        const retrieval = found.result._meta?.retrieval;
        assert.equal(retrieval?.vector_enabled, false, 'Keyless keyword discovery unexpectedly enabled vector retrieval');
        assert.equal(retrieval?.expansion_applied, false, 'Keyword discovery unexpectedly expanded its query');
        hit = found.body.find((candidate: any) => candidate.slug === item.slug);
        if (hit) break;
        await Bun.sleep(100);
      }
      assert(hit, `Native keyword search did not discover ${item.slug} within the bounded projection wait`);
      assert.equal(hit.type, item.spec.name); assert.equal(hit.title, item.title);
      assert.equal(hit.keyword_hit, true, 'Discovery must be an actual lexical hit, not an alias/title-only substitute');
      assert.equal(typeof hit.chunk_text, 'string'); assert(hit.chunk_text.includes(item.marker));
      assert(hit.chunk_text.includes('Conditional update by a second contributor.'), 'Search returned stale pre-update body text');
      discovery.successful_searches++;
      const page = await native.read(client, 'get_page', { slug: hit.slug, source_id: 'default', include_content: true });
      discovery.full_content_readbacks++;
      assert.equal(page.type, hit.type); assert.equal(page.title, hit.title);
      assert(page.compiled_truth.includes(item.marker));
      assert(page.compiled_truth.includes('Conditional update by a second contributor.'));
      assert(page.content.includes(item.marker));
    }
    assert.equal(discovery.successful_searches, cases.length * clients.length);
    assert.equal(discovery.full_content_readbacks, cases.length * clients.length);
    phase = 'declared vocabulary is actually enforced';
    const vocabularyEditor = clients[0];
    const vocabularyPage = await native.read(vocabularyEditor, 'get_page', { slug: cases[0].slug });
    const undeclared = `qualification-undeclared-${runId}`;
    assert(!active.link_types.some((type: { name: string }) => type.name === undeclared));
    assert(!active.page_types.some((type: { name: string }) => type.name === undeclared));
    await native.rejectWrite(vocabularyEditor, 'add_link', { from: cases[0].slug, to: cases[1].slug, link_type: undeclared,
      link_source: 'qualification-manual', expected_revision: vocabularyPage.revision }, 'invalid_params');
    await native.rejectWrite(vocabularyEditor, 'capture', { slug: `qualification/rejected-${runId}`, content: 'Synthetic rejected vocabulary probe', type: undeclared }, 'invalid_params');
    phase = 'content identities cannot administer settings';
    for (const client of clients) {
      await native.denySettings(client, raw.name);
      const after = await native.read(client, 'get_active_schema_pack');
      assert.equal(after.identity, activeIdentities[0]); assert.equal(after.source_tier, 'home-config');
    }
    assert(readFileSync(join(home, '.gbrain', 'config.json')).equals(configBeforeContent), 'Content or schema-denial calls changed native operator config');
    assert.equal(sha256(packPath), selected.sha256, 'Content identity changed the installed pack');
    assert.equal(sha256(selected.fixture), selected.sha256, 'Read-only wrapper fixture bytes changed');
    assert.equal(native.committed.length, cases.length * 4);
    phase = 'authenticated commit-boundary database readback';
    await native.stop();
    const engine = await createEngine(configured);
    await engine.connect(configured);
    try {
      const ids = native.committed.map(call => call.request_id);
      const rows = await engine.executeRaw<any>('SELECT request_id,principal_kind,principal_id,state,source_id,operation,slug,outcome FROM persistence_requests WHERE request_id=ANY($1::uuid[])', [ids]);
      assert.equal(rows.length, ids.length);
      for (const expected of native.committed) {
        const actual = rows.find(row => row.request_id === expected.request_id);
        assert(actual); assert.equal(actual.principal_kind, 'oauth_client'); assert.equal(actual.principal_id, expected.actor);
        assert.equal(actual.state, 'committed'); assert.equal(actual.source_id, 'default');
        assert.equal(actual.operation, expected.operation); assert.equal(actual.slug, expected.slug); assert.equal(actual.outcome.revision, expected.revision);
      }
      console.log('SCHEMA_QUALIFICATION', JSON.stringify({ runtime, artifact_version: artifactVersion, backend,
        fixture_sha256: selected.sha256, pack_identity: activeIdentities[0], declared_types: raw.page_types.map(type => ({ name: type.name, primitive: type.primitive })),
        inherited_primitive_cases: extras.map(type => ({ name: type.name, primitive: type.primitive })),
        active_resolved_type_count: active.page_types.length, cofounder_principals: clients.map(client => client.id),
        discovery, cases: cases.length, committed_operations: native.committed.length, authenticated_receipts: rows.length,
        operations_per_case: ['put_page:create', 'put_page:conditional-update', 'add_tag', 'add_link'],
        declared_link_verbs: [...new Set(cases.map((_, index) => verbs[index % verbs.length]))],
        vocabulary_denials: 2, settings_denials: clients.length * 3, effective_pack_and_operator_files_unchanged: true,
        client_request_journal_sha256: native.journalHash(), production_gates_passed: [] }));
    } finally { await engine.disconnect(); }
  } catch (error) {
    console.error('SCHEMA_QUALIFICATION_FAILURE', JSON.stringify({ phase, error: error instanceof Error ? error.message : String(error), runtime }));
    throw error;
  } finally {
    await native?.stop();
    if (home) { assert(resolve(home).startsWith(resolve(tmpdir()) + '/')); rmSync(home, { recursive: true, force: true }); }
  }
}
if (import.meta.main) await qualifySelectedPack(Bun.argv.slice(2));

# Explicit native schema content qualification

`qualification/schema/schema-pack-qualification.ts` is a standalone runner,
not an automatically discovered unit/E2E test. Invoke it only through the approved
isolated qualification launchers. It requires a retained compiled artifact at
`/work/bin/gbrain` and an explicit read-only wrapper archive; missing selection,
fixture, artifact or expected hash fails. The engine repository contains no
private pack manifest, organization name, page-type list or schema snapshot.

## Inputs

Export exact committed engine and wrapper sources with
`stage_engine_source.py --committed`. Use immutable, unique archive paths. The
wrapper archive must contain the selected tracked YAML under
`config/schema-packs/<pack-name>/pack.yaml`; the launcher mounts it read-only at
`/wrapper`. Obtain the expected SHA256 from the raw Git blob, not a Windows
checkout with converted line endings.

Once the approved retained-artifact launcher supplies `/work/bin/gbrain`, its
inner command is:

```sh
/usr/bin/env GBRAIN_TEST_HTTP_EXECUTABLE=/work/bin/gbrain \
  /toolchain/bun qualification/schema/schema-pack-qualification.ts \
  --fixture /wrapper/config/schema-packs/<pack-name>/pack.yaml \
  --fixture-sha256 <raw-committed-pack-sha256> \
  --expected-declared-types <exact-child-type-count>
```

The outer launch must include `--wrapper-archive <immutable-wrapper.tar>`.
This runner never builds, downloads or substitutes a binary. Native CLI calls
use its absolute selected artifact; the helper rejects any other executable
selection. PGLite is the default fixture. PostgreSQL/pooler selection uses the
same exact synthetic database URLs and explicit backend variables as native HTTP
qualification; no requested backend falls back to PGLite.

## Coverage

A synthetic operator copies the raw selected pack into a fresh private HOME,
then runs actual native `init`, `schema validate`, `schema use`, `schema active`
and active `schema show --json`. Pack selection must resolve through the isolated
file-plane configuration. Any CLI, parser, version or configuration mismatch
fails with its phase and actual error; there is no environment/config workaround.
Native source activation and three unrestricted read/write OAuth clients are
prepared before the actual HTTP server starts on private loopback port 19873.

The child manifest supplies its own declared page types and link vocabulary.
The native resolved manifest supplies one inherited content type for every
primitive absent from the child. Thus a child covering four primitives also
qualifies the inherited fifth, rather than reporting incomplete primitive
coverage as success. Each selected type uses its actual path prefix, including
non-directory prefixes. Every principal creates one page per selected type.
Roles rotate so a second principal conditionally updates the canonical full
Markdown read with its original revision, a third adds a semantic tag, and the
original contributor adds a durable manual/custom relationship with the new
outgoing page revision. Declared link verbs are all exercised.

Every mutating delivery first appends and fsyncs its caller UUID and exact
original arguments to a private client journal. Pending responses use bounded
same-principal receipt polling. No stale body receives a freshly substituted
revision. Readback verifies exact stored type, content, tag, relationship and
revision. Each principal also finds every authored case through actual HTTP
`search`, using a unique body-only token, exact type filter and limit five. The
keyless/no-embedding fixture must report vector retrieval and query expansion
disabled, with an actual lexical-hit flag. Search type/title/updated body must
match an independent full-content `get_page` read. Missing projection readiness
gets at most twenty attempts within five seconds; stale or missing discoveries
fail. Search attempts, successful discoveries and readbacks are recorded
separately from content mutation counts.

After server shutdown, a read-only ordinary factory engine verifies
authenticated principal, source, operation, slug and revision for every commit.

Two negative vocabulary probes show that writer validation actually loaded the
selected pack. Each content principal is denied schema mutation, schema reload
and the administrative client-rescope endpoint. Configuration-shaped frontmatter
cannot change the effective pack. Native operator configuration and installed
pack bytes must remain unchanged throughout content operations.

## Evidence and limits

`SCHEMA_QUALIFICATION_INPUT` records the raw fixture hash and exact selected
runtime digest before setup. Successful `SCHEMA_QUALIFICATION` records binary
version/digest, resolved pack identity, declared types, inherited primitive cases,
actual principal/case/commit/receipt counts, vocabulary and settings denials,
and client-journal hash. The outer launcher separately records source/archive
hashes and exit status. Keep organization-specific output in private wrapper
qualification evidence; it is not a public engine source fixture.

This qualifies canonical content participation and attribution. It does not
qualify extraction providers, expert routing, attachments, generic ingest jobs,
external writer fences, production TLS, power-loss recovery or a rollout.

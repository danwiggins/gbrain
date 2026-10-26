# Deployment ordinary writer inventory

Candidate policy, based on the pinned d13aa742f engine. This records compiled
behavior and qualification scope; it does not authorize deployment or cofounder
onboarding. The final source/artifact manifest must record the integrated SHA.

## Boundary and activation

Every ordinary application engine created by `core/engine-factory.ts:createEngine`
receives the opaque facade in `persistence/deployment-runtime.ts`. No environment,
config row, principal grant or request field can select the operator engine.
Canonical primitive methods, administrative settings, migration SQL and unknown
methods are denied before effects. `sql`, `db`, `_db`, `_sql`, descriptors and the
prototype do not expose a connection. Transaction and reserved callbacks receive
the same restricted surface. New methods default to denial. The complete
BrainEngine method classification is `deployment-engine-methods.json`; the AST
inventory test detects every new method needing review.

Raw reads accept a single SELECT/WITH statement inside a database-enforced READ
ONLY, REPEATABLE READ transaction. Boundary recognition handles ordinary/escape
strings, dollar strings, quoted identifiers and nested comments; it rejects
additional statements and session-setting/Unicode-escaped identifier channels.
Data-modifying CTEs are rejected by the database. Fixed fuzzy-get isolation is
already established before the callback starts. This is a narrow runtime API,
not a hostile JavaScript or SQL sandbox: same-process trusted code can import
`persistenceEngine` or `createOperatorEngine`; SQL functions can have operational
side effects beyond row writes. Ordinary agents and co-located services must use
their own OAuth transport and must not hold the engine process, DB credential or
native administrator registration. These OS/network/credential fences remain
required deployment evidence.

On connection to an existing reviewed schema, and after schema initialization,
the factory installs independent `deployment_writer_guard` row triggers. These
survive schema replay because their names differ from the upstream optional
managed guards. They ignore `persistence_brain.enabled`. Old existing schemas
refuse runtime connection; empty isolated databases may bootstrap. Installation
errors prevent serving. The deployment triggers protect pages, tags, aliases,
facts/ontology, takes, timeline, sources, raw data, page versions, files and links.
Canonical fields require the coordinator's transaction-local source capability;
link changes validate both endpoints and old/new identities. Projection-only
embedding and retrieval changes retain the original narrow exemptions. Parent
cascade cleanup remains possible after the parent deletion was authorized.
TRUNCATE/DDL and capability forging are denied by the ordinary facade rather than
claimed to be protected by row triggers. A DB owner remains an operator.

Managed filesystem activation is still explicit and requires quiescence, verified
native ownership, durable root markers and the existing activation transaction.
The factory does not silently set the activation flag or claim worktree migration. It records refusal-only canonical/default-sync/datastore roots independently of that flag; these conservative markers grant no publication authority.
It registers refusal-only filesystem roots (including the default sync.repo_path
fallback and selected PGLite datastore) independently of that flag. These markers
conservatively prohibit legacy writes; they grant no ownership or publication authority.
`managedPersistenceEnabled` treats the ordinary runtime as requiring managed
routing even before activation, and `assertUnmanagedCanonicalWriter` refuses its
legacy paths before provider, Git or filesystem work. Missing managed roots cannot
be repaired by falling back to an unjournaled writer. A false DB flag cannot relax
these compiled rules. Older binaries/processes must still be fenced during cutover.

## Ordinary ingress and semantic dispositions

The operation registry wraps the actual operation objects consumed by generated
CLI, stdio MCP, HTTP MCP, IPC and minion tools. Enforcement does not depend on a
slug-prefix-bound client: unrestricted content principals receive the same gate.
Unknown mutating/write/admin operations are denied pending explicit review. Every
supported page/memory request retains the existing journal identity, caller intent,
revision precondition, source incarnation, authority and terminal replay contract.
No adapter fresh-reads a revision to authorize an old replacement body.

| Ingress / semantics | Actual handler and boundary | Current disposition |
| --- | --- | --- |
| Page create/edit/capture/delete/restore/revert | `ops/pages.ts`, `ops/admin.ts` -> `submitPageMutation` -> durable admission, consumer/coordinator | Supported. Create-only without a revision; replacement uses the editor's revision. Force remains prohibited. |
| Tags, timeline and takes | `ops/tags.ts`, `timeline.ts`, `takes.ts` -> the same semantic journal | Supported semantic mutations with original/current authority and guarded canonical publication. |
| Remember, forget and fact withdrawal | `persistence/memory-mutations.ts`, `memory-prepare.ts` | Supported durable requests and permanent withdrawal protection. |
| Own receipt get/list/cancel | `ops/persistence.ts` | Explicitly reviewed controls despite their write scope. Current principal/source/grant checks remain; cancellation cannot undo publication. |
| HTTP OAuth, legacy token, local CLI/stdio, IPC, minion tool adapters | shared registry; `page-mutations.ts`, `provider.ts` | Same content policy. Verified native/OAuth principals supply identity; body author fields do not. |
| Managed Markdown import/sync | `commands/sync.ts` -> `performManagedSync` -> immutable manifest/cursor/page journal | Supported native/remote-job authority and captured file/revision preconditions. Unknown job kinds and unsupported variants refuse. |
| Direct file/content import | `import-file.ts` -> immutable early legacy refusal | Disabled as an ordinary unjournaled writer. Prepared managed-sync imports remain supported inside their reviewed coordinator callback. |
| Raw-data/file upload | `ops/raw-data.ts`, `ops/files.ts`, `commands/files.ts` | Disabled before effects. Direct facade raw-data/file primitives also deny. |
| Raw HTTP ingest / GitHub webhook | `commands/serve-http.ts` route fences | Disabled before body/queue work. |
| Entity extraction/review, fact extraction and ontology proposals | `ops/extraction.ts`, `facts.ts`, `chronicle.ts` | Disabled before providers or mutation acknowledgment. Ontology facts also face the canonical facts trigger. |
| Direct add/remove links | `ops/links.ts` -> `persistence/direct-links.ts`, page journal/coordinator | Supported for one exact same-source manual/custom edge, with original outgoing revision, bounded permanent before/after history and retained target identity/visibility authority. Removal requires explicit provenance and type (empty for untyped). Managed origins, wildcards and oversized histories refuse before admission. See `durable-direct-links.md`. |
| Entity identity changes | `entity-identity.ts` | Disabled pending a durable semantic contract. |
| Loop close/mute/unmute | `ops/loops.ts` | Disabled before writes; federated read scope cannot become write authority. |
| Ingest log submission | `ops/ingest-log.ts` | Disabled as a public mutation until durable acknowledgment/attribution is defined. Internal server request telemetry is separate trusted operational data. |
| Book-mirror fanout/publication | `commands/book-mirror.ts:runBookMirrorCmd/prepareBookMirrorPublication` | Ordinary runtime explicitly refuses before chapter input/provider/job work and before legacy volatile publication UUID allocation. Trusted isolated operator helpers remain outside ordinary activation and require separate durable-job qualification. |
| Generic job/agent submit, retry, replay, pause/resume/cancel/message | `ops/jobs.ts`, registry gate | Disabled as ordinary mutations until every job kind has a reviewed contract. Managed sync uses its own reviewed journal path, not generic job admission. |
| Think with save/take | read-scoped `ops/takes.ts` | Explicitly denied before providers. Read-only think remains supported. |
| Request-tools surface enrollment | read-scoped `ops/request-tools.ts` | Surface persistence denied. Read-only descriptors/catalog remain available. |
| Admin-scoped read diagnostics | Finite `DIAGNOSTICS` policy set: stats/health/doctor/quarantine/usage/status/search/cache/job status/file reads and fixed schema-cache reload | Existing admin/localOnly/source authorization remains; these scope labels do not imply content mutation. Ordinary scoped content callers gain no admin grant. |
| Sources/admin/schema/connector/doctor/skillopt mutating operations | respective registry handlers | Ordinary mutations denied. Explicit local operator lifecycle is separate and cannot be requested through OAuth scope/body/config. |
| Background synthesis/drift/chronicle/receipt/output/enrichment writers | `cycle/*`, `chronicle/extract-events.ts`, `extract/receipt-writer.ts`, `output/writer.ts`, `enrichment-service.ts`, `think/index.ts` | Ordinary facade rejects primitive writes. Existing early-refusal sites refuse before filesystem/providers; remaining SQL-only writers cannot publish canonical changes. No success receipt is manufactured. |
| Extraction/reconciliation/sweep/minion/transcript writers | `commands/extract*.ts`, `reconcile-links.ts`, `core/sweep.ts`, `core/minions/*`, `transcripts/ingest.ts` | Unqualified canonical effects denied. Derived projection/embedding workers run through the private reviewed consumer capability. |
| Read telemetry/session continuity | `last-retrieved.ts:bumpLastRetrievedAt`, `context/session-state.ts:upsertSessionContextState/appendCheckpointManifest` | Fixed internal metadata updaters retain their original scoped parameterized SQL through a private capability. Ordinary raw metadata writes remain denied; telemetry never grants content/revision authority. |
| Pending recovery, projections and effects | `service.ts`, `consumer.ts`, `coordinator.ts`, `effects.ts` | Private engine capability retained by the reviewed runtime. Stored policy rechecked before publication; historical terminal receipts remain immutable. |
| Retention and irreversible purge | `retention-maintenance.ts`, deployment retention policy | Operator hold by default; no public primitive purge escape. Synthetic approval alone does not grant coordinator authority. |

The finer existing callsite census is `docs/architecture/canonical-writers.tsv`.
Its lexical growth guard supplements this semantic inventory; matching counts
alone are not evidence of identity, source correctness or safe publication.

## Runtime construction and trusted lifecycle exceptions

| Source | Construction / review |
| --- | --- |
| `cli.ts`, ordinary commands, brain mounts/context, server and minion worker | `createEngine`: mandatory facade. |
| Parallel PostgreSQL import and sync workers | Now `createEngine`; no raw `new PostgresEngine` worker escape. |
| Agent-install database probe | Now `createEngine`. Its legacy `sources.local_path` UPDATE is denied, so automatic fresh agent-install setup remains unqualified until it uses reviewed source lifecycle. Do not claim a usable installation from its intermediate files. |
| `commands/init.ts`, `apply-migrations.ts`, `migrations/in-process.ts` | Named `createOperatorEngine` schema/bootstrap lifecycle. Use only under isolated operator control, with ordinary writers fenced. No config switch exposes it. |
| `commands/auth.ts`, `agent-register.ts` | Explicit local operator credential registration lifecycle. Not reachable as ordinary content operations. |
| `serve-http.ts`, `mcp/http-transport.ts` | Narrow trusted auth/admin/log SQL adapters unwrap internally. Ordinary tool dispatch retains the restricted engine; generic `sqlQueryForEngine` does not unwrap. |
| `commands/migrate-engine.ts` | Ordinary source/target facade; legacy migration cannot discard durable state or perform unqualified writes. A separately qualified isolated migration is required. |
| `backup/snapshot.ts` | Concrete constructor only for explicit offline snapshot validation/restoration; never exposed as an ordinary writer. Operator restore still requires current revocation/config overlay and qualification. |
| `eval/longmemeval/harness.ts`, `commands/eval-chronicle.ts`, `claw-test/seed-pglite.ts` | Isolated fixture engines, never production configuration. |
| `ingestion/test-harness.ts` | Constructor text is an instructional example, not executable construction. |

The constructor inventory test pins these remaining direct constructors. Raw
`db.getConnection` sites in doctor/integrity/JSONB repair are trusted local repair
code; canonical row changes still encounter the installed deployment triggers.
They do not supply an OAuth SQL surface or authority to disable compiled policy.
Running arbitrary repair code inside the credential-holding process requires the
operator fence; ordinary jobs cannot be granted that process/credential boundary.

## Evidence and remaining gates

`deployment-runtime-writers.test.ts` uses actual factory-created PGLite engines,
and actual factory-created PostgreSQL when the disposable DATABASE_URL fixture is
provided. `GBRAIN_REQUIRE_RUNTIME_POSTGRES=1` makes a missing fixture fail. Tests
cover attributed create/CAS, exact/fuzzy reads, own receipt controls, independent
SQL trigger refusal with activation=false, raw DDL/CTE/session-setting/control
attempts, transaction/reserved/descriptor escape attempts, configuration denial,
canonical/history/receipt preservation and read-scoped mutation aliases. The AST
method/constructor census and existing writer census are separate growth guards.

Only the exact integrated committed source/artifact and captured launcher run can
be qualified. Memory-backed PGLite/PostgreSQL evidence establishes protocol and
SQL behavior, not persistent-storage durability, power-loss recovery, real TLS,
production UID isolation, migration safety or operational cutover. Direct links
retain relational history in the database, separately from Markdown page versions;
managed/wildcard relationships remain outside that narrowed API. Fresh agent-install
support, consumer-specific migration, external writer
fences and the final production gates remain explicit completion obligations.

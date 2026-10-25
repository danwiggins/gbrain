# Deployment mutation policy candidate

This implementation is an unqualified isolated candidate based on
`d13aa742fd68b71bfd6c98be3dda5813791f1d6c`. It is not production authorization.
The policy is compiled source, with no environment, database-config, request-body,
scope or native-registration override. Every ordinary principal, including local
CLI, stdio and application callers, is subject to the force restriction.

`persistence/deployment-policy.ts` rejects malformed force values and rejects
`force: true`. Syntax parsing retains the caller's intent so exact historical
terminal replay can still work. No adapter strips force or substitutes an
unconditional replacement. Existing-page replacement uses the revision read by
the editor; omitted revision remains create-only at the public page boundary.

Admission validates both caller and normalized intent. The consumer checks before
preparation, authority checks pending requests, and the coordinator checks before
publication. Recovery restores known original bytes and terminates rejected old
intents instead of requeueing them. Unexpected bytes remain a recovery blocker.
Terminal outcomes remain immutable, including compacted receipts without intent;
current principal/source/visibility authorization and conflicting-reuse detection
still apply. Low-level `assertPageRevision` also rejects explicit engine force.

## Mutation surface evidence

| Surface | Actual handler / enforcement | Candidate status |
| --- | --- | --- |
| HTTP OAuth, legacy bearer and stdio MCP content operations | `mcp/dispatch.ts` -> operation handler -> `submitPageMutation` / memory submission -> journal -> consumer/coordinator | Force denied; malformed force survives optional normalization and is rejected. Undeclared force on a mutation is rejected. |
| Page aliases and supported semantic mutations | `ops/pages.ts`, `tags.ts`, `timeline.ts`, `takes.ts`, `admin.ts`; `persistence/page-mutations.ts` uses canonical operation names | Supported names are explicit; a new durable alias is denied until mapped. Each request keeps its own identity. |
| Local generated CLI, capture and takes commands | `cli.ts`, `commands/capture.ts`, `commands/takes.ts` -> the same page submission functions | No local force exception. Help describes conditional replacements. |
| Remember and forget | `persistence/memory-mutations.ts` | Fresh admission and journal checks; supported semantic appends retain their existing conditional publication guard. |
| Pending queue and restart recovery | `consumer.ts`, `authority.ts`, `coordinator.ts` | Rechecked before effects and publication; old prohibited requests fail, terminal historical receipts remain available. |
| Managed import/sync and slices | `sync-run.ts` -> journal `submit_job` with one of three reviewed managed-sync kinds -> `sync-prepare.ts` -> coordinator | Frozen source/page identity, original native/remote-job authority and observed revision retained. Unknown job kinds cannot enter this journal. |
| MCP raw-data replacement | `ops/raw-data.ts: put_raw_data` | Disabled before engine mutation; reads remain available. |
| MCP file upload | `ops/files.ts: file_upload` | Disabled before file reads, storage or row creation. |
| Local file upload / mutation commands | `commands/files.ts: runFiles` | `upload`, `upload-raw`, `sync`, `mirror`, `unmirror`, `redirect`, `restore`, `clean` disabled before execution. |
| Raw HTTP ingestion | `commands/serve-http.ts: POST /ingest` | Explicit rejection after bearer authentication and before body parsing or queue admission. |
| HMAC webhook jobs | `commands/serve-http.ts: POST /webhooks/github` | Explicit rejection before body parsing or source/job execution; HMAC identity is not a reviewed per-service writer. |
| Health, OAuth, MCP reads and approved content writes | Existing HTTP routes and operation handlers | Remain enabled; production endpoint qualification belongs to the service workstream. |
| Direct engine application replacement | Both engine `putPage` methods -> `page-state/types.ts: assertPageRevision` when an explicit precondition is supplied | Explicit force denied. The legacy omitted-options API is **not** thereby made conditional; see the unresolved inventory below. |

## Unresolved E9 activation fences

These are concrete remaining review obligations, not claimed coverage. The engine
still exposes a legacy unconditional `putPage` path when both precondition fields
are omitted. Canonical-table database triggers depend on managed activation; that
database flag is not a substitute for the compiled force policy or a complete
ordinary-writer fence. Direct DB credentials therefore remain engine/operator-only.
Do not activate ordinary direct jobs or claim G9/G15 until each required caller is
routed to a durable attributed conditional handler or explicitly disabled by
verified server/process/network controls.

The source inventory of direct `putPage` callers is:

| Caller | Remaining qualification obligation |
| --- | --- |
| `core/import-file.ts` (three application paths) | `assertImportBase` checks captured revision under page locks; qualify every invocation through managed coordinator/native identity, including local import adapters. |
| `core/cycle/drift.ts` | Report writer needs durable request identity and conditional replacement or a verified job fence. |
| `core/cycle/synthesize.ts` | Summary writer needs the same attribution and conditional publication proof. |
| `core/enrichment-service.ts` | Review direct metadata/page replacements and job identity. |
| `core/extract/receipt-writer.ts` | Receipt-page writer needs durable identity and edited-revision contract. |
| `core/chronicle/extract-events.ts` | Event-page writer needs durable identity and conditional publication. |
| `core/output/writer.ts` (three methods) | Review create/append/replace callers, source routing and conditional writes. |
| `core/think/index.ts` | Local persisted output needs a reviewed writer; remote think already restricts persistence. |
| `commands/migrate-engine.ts` | Operator-only migration needs qualified replay/export provenance and separate target confinement. |
| `eval/chronicle/harness.ts` (two fixture writes) | Test-only isolated engine; never an activation path. |

Batch schedulers, job execution, non-`putPage` raw SQL mutations and every consumer
of engine methods also need the full E9 generated inventory. A list of matching
calls alone does not prove durable identity, conditional replacement or enforcement.

## Verification and fork carry

`test/persistence-deployment-policy.test.ts` exercises real PGLite admission,
publication, replay and recovery, plus shared MCP dispatch. It covers all principal
lanes negatively, verified OAuth/legacy/CLI/stdio create and conditional writes
positively, malformed force, body/config spoofing, unknown durable operations,
stale revisions, historical compacted terminal receipts, pending publication and
physical recovery. The HTTP policy test checks actual route registration and
Express traversal without opening network sockets. Existing conditional-page,
cold-import, memory, managed-sync and publication suites are relevant regressions.
Postgres/PgBouncer, process-crash, full CI and real TLS endpoint qualification are
separate required evidence; a PGLite pass does not claim them.

The fork owner must carry this compiled mutation policy and the independent
retention patch through each upstream hop. Record the exact base and patch SHAs,
source/artifact identity and carry/drop decision. A newer version is not evidence
that either patch can be dropped. Rerun force, pending/terminal replay, retention,
attribution and recovery tests on the exact proposed replacement. Generated
operation descriptions, flag registry, reference bundles and module-size limits
must be refreshed during integration; artifact/version qualification remains owned
by E2 and must describe modified bytes under a distinct release identity.

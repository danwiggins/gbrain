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
| Direct engine application replacement | Ordinary factory facade denies primitive `putPage`, including omitted options; reviewed submissions retain coordinator capability | Compiled refusal before effects. Explicit isolated operator/test classes remain trusted primitives, never ordinary client transport. |

## E9 compiled runtime fence

The ordinary engine factory now installs an opaque compiled runtime facade and
mandatory canonical SQL triggers independent of the mutable activation flag.
Qualified durable submissions retain the private coordinator engine capability;
ordinary primitive writers/settings/raw mutations are denied. Read-only and
conditional-mutation aliases receive explicit registry policy. Operator schema
bootstrap remains a named isolated lifecycle, never a configuration escape.

See [the semantic writer inventory](deployment-writer-inventory.md) and the complete
[engine method classification](deployment-engine-methods.json) for actual handlers,
construction exceptions, disabled job/import/background paths, SQL trigger scope,
runtime activation and remaining deployment obligations. Direct links and fresh
agent installation remain unqualified; this fence does not declare cofounder or
production cutover completeness. Ordinary services must not receive the engine
process, DB credential or operator registration.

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

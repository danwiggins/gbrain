# Durable direct-link contract

This candidate implements one exact same-source manual/custom relationship per
`add_link` or `remove_link` request. It does not enable the legacy direct writer.
The ordinary engine facade still refuses primitive `addLink`/`removeLink`, raw
canonical SQL, and unqualified transaction callbacks.

## Request and publication

Both verbs require a caller-generated request UUID persisted before delivery and
the UUID revision of the outgoing `from` page actually edited.
The source is selected through the existing scalar write-source resolver; readable
foreign sources never become write authority. The target is a reference: it may
be outside the outgoing page's slug-prefix grant, and no target-page revision or
content is changed. Self-links update their one shared outgoing page.

Add defaults to provenance `manual` and an empty untyped link. Remove requires
explicit `link_source` and `link_type`; an empty type means exactly the untyped
edge. Omission never becomes a wildcard. Reconciliation-managed provenances,
origin-owned metadata, inactive endpoints, unknown explicit vocabulary and
oversized before/after states refuse descriptively. Managed relationships are
changed through canonical origin-page content. The originless manual/custom
contract preserves the existing engine edge identity `(from,to,type,source,NULL)`.

Admission freezes the normalized endpoint slugs, same-source page identities,
source incarnation, exact previous edge state and intended next edge state. The
original caller arguments remain separate for the idempotency digest. Each edge
state is at most 8192 JSON bytes; new input and an existing oversized edge are
rejected before admission. Permanent terminal quota reserves 32768 bytes plus
encoded authority before acceptance, covering both states and fixed receipt and
effect overhead. Existing admission quotas remain authoritative.

Publication uses the normal source/grant guards and ordered page-key guards for
both endpoints. It rechecks original/current authority, visibility, outgoing
revision, target page identity and exact previous edge bytes. The edge mutation,
outgoing revision advance and authenticated terminal receipt share one database
transaction. A failure rolls them all back. A no-op retains the same revision.
The old expected revision is never replaced with a fresh read. Reciprocal links
and self-links use the coordinator's existing key ordering/deduplication.

## Identity, history and recovery

Persist the request UUID before delivery. Retry the exact operation and original
arguments with that UUID after a lost response or consumer restart. The existing
principal/request identity and immutable intent digest return the original
receipt; changed arguments or a changed operation conflict. A new UUID with an
old outgoing revision cannot overwrite a newer link context.

The terminal outcome permanently retains before/after edge states, their digest,
both page IDs, source incarnation and prior outgoing revision. Retained authority
also records the target slug, page ID, source ID and source incarnation. Journal
compaction may remove input bodies but retains this outcome, identity and target
authority. Receipt reads/replay intersect the original grant with current source,
principal and endpoint visibility policy. Revoked writers cannot publish or
recover protected receipts as new authority.

Links are relational canonical state. Receipts report database persistence and
`write_through.skipped = relational_state`. They are not serialized into page
Markdown or included in page-version revert. Backup/restore must retain the link
table and permanent journal together. To restore a removed/changed manual edge,
inspect its retained before-state and submit a new conditional inverse request
with a new UUID and the current outgoing revision; do not replay a historical
add over an intervening contribution. Ordinary page reconciliation preserves
manual/custom provenance. Managed-origin changes retain their page-content path.

## Qualification scope

`test/persistence-direct-links.test.ts` uses actual PGLite and factory-created
ordinary engines. It covers commit/replay, changed-intent UUID conflict, stale
revisions, exact empty-type removal, bounded history, original/current authority,
foreign source refusal, target recreation, disk-backed engine reopen, privacy after retained-input
compaction, inverse recovery, reciprocal links and self-links. Separate legacy
fixture probes demonstrate why primitive upsert/delete and page-version restore
cannot supply this contract. Retention-window qualification uses only the
synthetic `test/fixtures/retention-approved-window.json` namespace fixture; it is
not an owner approval or production retention policy.

All execution uses raw committed source staged with `stage_engine_source.py
--committed` and `ops/qualification/engine_sandbox.py`. Immutable unique archive
paths are required for concurrent runs. This suite establishes database protocol
behavior; it does not establish power-loss durability, process-kill recovery,
real TLS, production credential separation or deployment approval. PostgreSQL
and integrated HTTP qualification must use the exact final integrated candidate.

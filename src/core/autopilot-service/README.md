# Default-off autopilot control component

The in-progress production bootstrap uses fixed root-owned files
`/etc/gbrain/autopilot-owner.json` and `/etc/gbrain/autopilot-credentials.json`.
`owner-files.ts` bounds input to 64 KiB per file, rejects symlinks, writable
ancestors, non-root ownership and permissive credential files, and binds only
the non-secret owner policy. The decoder validates the outer envelope; the
native service constructors must validate every approval before activation.
The actual protected-file loader remains unqualified until exercised in its
POSIX ownership fixture; decoder tests are not that proof.

`runtime-credentials.ts` obtains actual native client-credentials OAuth tokens
outside work transactions and keeps them in memory. The status-side accessor
does not mint or refresh. Verification failure before known expiry is refused,
not hidden by issuing a replacement token. Every service operation must still
perform its own live authorization; a cached token is not cached authority.
These helpers alone do not start the deployed worker or publish prepared facts.

`owner-runtime.ts` validates the actual brain ID, live source incarnations and
retained ownership-domain proofs before native credential preparation. Normal
restart never initializes an empty domain or invents a quiescence approval.
Worker task approvals still require the worker control constructor's validation.

Private extraction input requires an explicit per-client/source/incarnation
entry in `privateExtractionSources`, loaded through the protected filesystem
loader. Merely decoding JSON cannot create that permit. The opaque input reader
uses real OAuth and the native `get_page` dispatcher with `remote: true`; its
temporary read context is bound to the exact engine, source and slug. The page
filter and private-fence sanitizer recognize this one internal read, preserving
the full body consumed by the pinned background extraction path. Other remote
reads, operations, source/tool grants and cached visibility policy retain their
ordinary behavior. Source incarnation is rechecked when retaining the snapshot.
The actual loader/private-reader positive path still needs its POSIX owner-file
fixture; context and forged-reader tests alone do not qualify it.

This component restores a bounded queue/control API, not the production daemon.
The owner supplies its private control connection and protected service approval;
the constructor never unwraps an ordinary engine. Schedulers and workers receive
only the frozen typed API. Real native OAuth verification is repeated on every
request; source and current client grant are locked and checked during writes.
Protected service approvals are immutable constructor snapshots; changing them
requires controlled reconstruction/restart. OAuth grant/token revocation remains
live and is not a callback that can race against protected configuration reads.
The individual live access-token row is then locked in that same transaction.
That check is the write's authorization point: prior token revocation is seen,
and later deletion waits until the admitted control transaction completes.
Expiry is evaluated using the database clock at that authorization point.
Lease expiry and renewal also use the live database clock after any lock wait,
not the transaction's earlier start timestamp. Exact terminal retries return
their original outcome; changing completion to failure, failure to completion,
or a retained failure category is an explicit intent conflict.
Status instead uses one enforced read-only snapshot to revalidate source
incarnation/archive, grant and individual token before exposing retained input.

The existing `minion_jobs` JSON authority and claim-generation columns hold the
original task and its source incarnation. This adds no schema. It never changes
legacy jobs or calls their application authority trusted. The private
`autopilot-service-v1` queue uses a distinct authority kind; old generic workers
must continue to refuse unknown authority rather than claim it. Their current
startup/claim guard scans **all** nonterminal jobs, so a pending experimental
service task blocks legacy workers even on other queues. Coexistence is a
remaining integration blocker, not restored legacy operation. No existing
daemon, public operation, factory policy or SQL guard is activated or relaxed.

The first path supports schedule, idempotent original-key replay, claim, lease
renewal, progress, authenticated completion/failure, and read-only status. A
publication task freezes each child request UUID, operation, slug, source
incarnation and native intent digest before that child is admitted. Earlier or
already-reserved child identities cannot be recycled for a new task. Completion
reads the owning principal's actual native journal rows and requires every
declared original request committed with all fields equal. It accepts no caller
receipt assertions. The minion result summarizes original child identities; it
does not become a second canonical receipt ledger.

Protected task policy decides which control-only tasks may legitimately have no
publication effects. No extraction or publication adapter is stubbed as restored.
The component is disabled unless its trusted owner explicitly enables it. Actual
owner wiring, worker integration, cancellation/retry/backoff/dependencies,
budgets/inbox/attachments, cycle leases/stamps, retention, and all required phase
publishers still need their own complete implementations and native tests.
Exclusive per-client control serialization prevents competing child identity
reservations. Bounded lock-wait policy and its real PostgreSQL concurrency proof
remain required before activation. Native receipt completion has focused page
publication coverage; other operation families require their own proofs.

Production restoration targets the actual `d22ed454` fork and configured behavior,
not all registered candidate features. In particular, its default-on
`realtime_absorb_recovery` phase is absent from this candidate and must be restored
with the original failed-absorb durability semantics. Checkoutless behavior and
durable backfill, budget retry and stale-checkpoint rules from the production
fork remain mandatory phase contracts. Registration alone does not mean a task
was enabled. This library cannot authorize production promotion.

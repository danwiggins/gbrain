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

## Autopilot pause switch (cutover control)

`autopilot-pause.ts` is the one explicit, typed pause control. It lives in the
file plane only, merged into `config.json` (example fragment:
`examples/config/autopilot-paused.json`):

```json
{ "autopilot": { "pause": { "paused": true, "reason": "engine-cutover-B8",
  "since": "2026-10-28T00:00:00.000Z", "allow_phases": [] } } }
```

- Each process reads it once when it builds its autopilot runtime: the
  protected worker port (`runtime.ts`), the autopilot scheduler daemon, the
  supervisor wedge watchdog, and doctor. A change takes effect only after those
  processes restart. A DB-plane `autopilot.pause*` row is ignored, and doctor
  says so.
- If the key is absent, or `paused: false`, autopilot runs as before. If the
  value is malformed in any way (unknown key, bad timestamp, unknown or
  duplicate phase, non-printable reason), the control is `invalid`. An invalid
  control acts as a pause with no phase allowed, and doctor reports `fail`.
- When paused, the scheduler queue is gated fail-closed. Freshness sync,
  auto-drain, per-source fanout, global maintenance, connector syncs, targeted
  remediation steps, the inline cycle and the paid nightly probes enqueue or run
  only what `allow_phases` admits.
- When paused, the protected worker does not claim `autopilot-cycle`,
  `autopilot-global-maintenance`, `embed-backfill`, `extract-atoms-drain` or
  `realtime-absorb-recovery-v2` unless they are admitted. Those rows stay
  `waiting` with no status change, no attempt consumed and no lease. The
  waiting-TTL sweep skips them. The worker stall detector, the supervisor wedge
  watchdog and doctor `wedged_queue` do not count them as stuck work. Their typed
  park reason is `autopilot_paused`.
- A job is admitted only when every phase it can execute is in `allow_phases`.
  The phase sets are deliberately supersets: a whole cycle needs every cycle
  phase, and global maintenance needs every non-source phase.
- Pause does not affect ingestion, capture, HTTP conditional writes and their
  persistence effects, prepared-fact publication, retrieval reads, lease hygiene
  (stalled, timeout and delayed promotion), recovery/restore, or operator-run
  CLI commands.
- Pause does stop all new paid provider calls that autopilot owns, including
  embedding installs for already-admitted effects (`embed-backfill`). While
  `embed` is not allowed, newly written pages have no vectors; keyword search
  still finds them. `purge` (retention) is a cycle phase, so it is paused too.
- Fail-loud surfaces: doctor `autopilot_pause` reports
  `autopilot: PAUSED since <t> reason=<r> allow_phases=[...] parked=N` as `warn`.
  It is never `ok` while paused, so the doctor report is never `healthy`. The
  worker logs the same line at startup and on every health tick where the parked
  count changes. The scheduler adds it to every `[cycle]` line.

Per-phase re-enable (Track D): merge and qualify the phase's own PR first. Then
append that phase to `allow_phases` and restart the worker, the scheduler and
the supervisor. Confirm with `gbrain doctor` that `allow_phases` and the parked
count changed as expected. To unpause, set `paused: false` or remove the key,
then restart. Parked rows are claimed with their original identity and attempt
count. A PR that moves a phase onto its own job must update
`AUTOPILOT_PAUSE_CLAIM_PHASES` and the scheduler mapping in the same change.

## Protected cycle phase adapters (Track D)

`worker-phase-pump.ts` runs the protected adapters of an `autopilot-cycle`
job's original whole-phase plan through the controlled job context
(`runProtectedPhases`). Adapters exist for `extract_facts`, `extract_atoms`
the genuine-skip phases below (D2) and the derived-metadata phases below
(D3: `resolve_symbol_edges`, `recompute_emotional_weight`, `orphans`); every
other census phase still has no verifier, so completion never stamps
source-cycle or global freshness (doctor `autopilot_pause` lists verified vs
unverified phases per protected task in `details.phase_verifiers`, and in its
message while paused). Adapters run only inside `autopilot-cycle` jobs: no
`autopilot-global-maintenance` phase is verified yet.

- The plan is recomputed from the job's original admitted input, bound to the
  native permit's digests, with the legacy handler's normalization. A phase the
  plan excludes is a genuine exclusion.
- Each adapter writes one insert-once outcome per claim generation on the job,
  under the reserved `.gbrain-autopilot-phase-v1.` prefix. The completion
  verifier reads it and re-proves it against native rows; the record alone is
  never authority. A pending native receipt parks the job; a contradicted
  record refuses completion (`phase_integrity`).
- Pause: claim-time parking already keeps a whole cycle `waiting` unless every
  cycle phase is allowed. The pump also parks the job, before any adapter
  write, when its pause snapshot does not allow every planned adapter phase.
- Fencing: every adapter mutation transaction re-proves the live permit, the
  per-source cycle-lock acquisition and the claimed job row FOR SHARE; a lock
  refresh precedes every provider call and publication. A takeover parks the job.
- `extract_facts` repairs fence/index drift with publication's own canonical
  projection (expire-and-detach, never delete; `cli:` rows preserved) under the
  coordinated write capability, page lock and revision CAS. Index validity and
  expiry bounds (OWNER DECISION): a repair never moves a bound later than the
  index, and D1 never clears an index-only bound. valid_until is a business
  date (consolidate writes the next fact's historical valid_from), and no
  column records when a bound was set, so nothing can prove one stale; a
  provenance column would be needed to clear them safely. An index-only
  expired_at is kept and reported as a non_authoritative exception ("index-only
  expiry, provenance unknown"). A walk with exceptions is `complete_with_exceptions`: it
  verifies only if every exception is a page still provably unprojectable at its
  recorded revision; refused or deferred repairs never verify.
  Follow-up (D1 known gap): a source larger than `FACTS_PAGE_LIMIT` never
  verifies, because a whole walk must fit one claim (no cross-job cursor-chain
  proof yet). Checkout-backed
  sources are `unmigrated_checkout`: the phantom-redirect pass needs filesystem
  publication that is not migrated. Checkoutless sources (production) have no
  phantom pass by construction.
- `extract_atoms` freezes its plan and reserved request IDs before any paid
  call. A per-item attempt marker commits in the same transaction as the
  disclosure check, a cross-job unresolved-attempt counter (keyed by source page
  and content hash) and the SETTLED cost estimate (upper bound: one token per
  UTF-8 input byte plus the full output allowance), immediately before the call;
  the record reconciles it to the actual cost. An attempt with no frozen result
  is never repeated in that job; after `MAX_UNRESOLVED_ATTEMPTS` unresolved
  attempts on identical content (any jobs, including dead-lettered ones) no new
  call is made until the page changes (crashes never tombstone content). The cap
  is per job and counts every attempt estimate. Unpriced models are refused. The
  provider text is REBUILT, not stripped: prose outside fences, no takes fence,
  each facts fence re-rendered from its parsed world rows; any unreadable fence
  line, comment, variant marker, crossing or unclosed fence withholds the page.
  Quotes verify against that text. Immediately before each `put_page`, in a
  fenced step with the lock proof, the source must still be at the disclosed
  revision and not private (residual window: the put_page admission itself runs
  later, in the coordinator's transaction). The pack gate is a strict read: an
  unreadable pack is `pack_unavailable`, never a skip. It freezes provider output before publication, publishes atom pages only
  as native `put_page` requests under the worker's principal, and keeps its
  zero-yield/malformed checkpoint in `extract_atoms_transcript_state` (no
  source-page edit). `visibility: private` pages are skipped: the adapter has
  no private-input permit. A checkout-backed default source is `unmigrated_checkout`
  (its transcript corpus is filesystem discovery). Provenance edges and the
  extract receipt page are not migrated yet.

### D1 follow-ups (known, not fixed)

- Attempt-counter rows (`gbrain-protected-attempt:*` in
  extract_atoms_transcript_state) are never cleaned up after a page edit, and a
  page stuck at `attempt_bound` or `withheld_fence` keeps the source in
  backlog; the atoms outcome should expose withheld_fence / attempt_bound counts.
- Negative spend corrections: mcp_spend_log.spend_cents is NUMERIC(12,4) NOT
  NULL with no CHECK; current readers (spend-log.ts, minions/budget-meter.ts,
  serve-http.ts) SUM without clamping, so a correction lowers the total. Any
  future per-principal reader that clamps rows at 0 would over-count.
- Attempt markers written by the round-1 format (no settled estimate) resume as
  `ambiguous_attempt` and settle to 0.
- A non_authoritative page that becomes harmlessly in_sync at the same revision
  fails verification closed (false) until the next walk.
- Sources larger than FACTS_PAGE_LIMIT never verify (no cross-job cursor-chain proof).

### Genuine-skip adapters (Track D2)

`worker-phase-skips.ts` covers the census phases whose correct protected
behaviour is the skip the legacy cycle already takes. The adapter does no
filesystem, provider or page work: it measures the skip condition inside the
transaction that re-asserts the live permit phase and records that measurement
insert-once as the generation's outcome.

| Phases | Disposition | Measured condition |
|---|---|---|
| lint, backlinks, sync, synthesize, extract, patterns | `no_brain_dir` | The legacy handler's checkout for this job is null, and the bound source has no `local_path`. The handler's inputs come from `legacyCycleCheckoutInputs`, which jobs.ts uses too: a source-bound input means the source's `local_path`; otherwise the input's `repoPath`, else `sync.repo_path`. |
| synthesize_concepts | `not_in_active_pack` | The owner's pack measurement (identity, manifest digests, declared phases) exists and does not declare the phase. It is resolved by the cycle pack gate's own resolver (`resolveCyclePack`: file-plane config and env; the DB-plane `schema_pack` key is not a tier of that gate). The measurement taken at first use is the runtime's baseline. Every gate and every verification also re-reads the live pack: if the two differ, the adapter parks (`pack_changed_restart_required`) and the verifier returns false, until the worker restarts. An unresolvable pack is not proof; the legacy gate maps it to "not declared". |
| enrich_thin, skillopt, drift | `disabled` | The enable key, read with `getConfig` exactly as the wrapper reads it, is OFF under the phase's own predicate (`cycle/phase-gates.ts`). `getConfig` reads only the DB config table; there is no env, file or source layer. |

- `extract_atoms`' pack gate reads the same baseline-plus-live check
  (`ownerPackMeasurement`) at its gate and again inside the transaction before
  every new paid call. Neither pack-gated adapter acts on a pack other than the
  live one, and none acts on a baseline the live pack no longer matches.
- Every measurement that is recorded is taken inside the permit-checked
  transaction. The verifier accepts only a record whose measurement proves the
  skip, and measures again in the completion transaction. A pack record must
  equal the owner's current measurement exactly.
- A checkout, a pack declaration, a pack change or an enable key that appears
  later makes the phase unproven.
- Pause: a paused worker never makes a fresh claim of a cycle job unless
  `allow_phases` covers every cycle phase (claim-time parking, unchanged).
  Doctor's paused message lists the cycle phases still missing. The pump's own
  pause check is defense in depth for an already-claimed job. It requires every
  planned adapter phase to be allowed, which now includes the skip phases (lint,
  backlinks, sync and extract alongside extract_facts on a source plan).
- When a planned skip phase's condition does not hold, the phase is real work
  that is not migrated. The pump parks the job before any adapter runs, with
  reason `<phase>_checkout_present`, `<phase>_declared_by_pack`,
  `<phase>_pack_unresolved`, `<phase>_pack_changed_restart_required` or
  `<phase>_enabled`. Nothing is recorded and no attempt is consumed. The job
  is released `delayed`: 60 s, doubling for each identical consecutive reason
  up to 1 h. The park trail in `stacktrace` keeps its newest 20 entries
  (`minions/park-trail.ts`). Doctor `autopilot_pause` warns with the parked
  jobs grouped by name and reason. Turning such a phase
  on is a later adapter's job, not a config flip.
- Liveness compared with the legacy cycle: on a checkout-backed source the
  legacy cycle ran its filesystem phases. Here the job parks at
  `lint_checkout_present`. With an unresolvable pack the legacy cycle treated
  the pack phases as "not declared" and ran everything else. Here the
  whole-plan job parks at `synthesize_concepts_pack_unresolved` before
  extract_facts runs.
- `drift` is not in the deployed-pin census: the phase was wired into the cycle
  after that pin. Default OFF (`dream.drift.enabled`), and its skip does not
  depend on a checkout. Enabled, it is real work: up to `max_per_cycle` paid
  judge calls under a `BudgetMeter`, then one `reports/drift-<date>` page
  written through raw `engine.putPage` into the default source. A protected
  adapter would need principal-scoped spend, a frozen candidate plan before any
  paid call, and that page published as a native `put_page` request with a
  reserved request ID. That adapter is not built; enabling drift parks the job.

### D2 follow-ups (known, not fixed)

- The pack's live read is a filesystem read inside the pre-call and publication
  transactions. Move it to just before each transaction opens, and bind the
  transaction to that read.
- The first use after an install can raise a spurious
  `*_pack_changed_restart_required`. This happens when the pack changes between
  the baseline's first resolve and the first live read.
- extract_atoms' park reasons are now prefixed (`extract_atoms_pack_changed_restart_required`,
  `extract_atoms_pack_unavailable`, `extract_atoms_plan_pending_pack_changed`).
  Its recorded `pack_unavailable` disposition is unchanged.

### Derived-metadata adapters (Track D3)

`worker-phase-derived.ts` (`resolve_symbol_edges`, `recompute_emotional_weight`)
and `worker-phase-orphans.ts` (`orphans`). None of the three native routes makes
a provider call or reads the filesystem, so these adapters make none, and a null
checkout never suppresses them.

- Scope (OWNER DECISION): the legacy phases sweep every source of the brain
  (`resolve_symbol_edges` loops over `listSources`; a cycle without `source_id`
  recomputes every page's weight and counts orphans brain-wide). A protected job
  is authorized for exactly one source, so each adapter reads and writes only
  that source. Production's checkoutless default source reaches the two global
  phases through the default source's implicit plan (the legacy single-source
  dispatch); a brain with checkout-backed sources dispatches them through
  `autopilot-global-maintenance`, which has no adapter path (below).
- `resolve_symbol_edges`: the native derivation (`planChunkBatch`, shared
  with the legacy resolver) and its writer in exclusive mode
  (`applyChunkBatchPlan(..., { exclusive: true })`): every edge of a walked
  chunk ends with exactly its current outcome's keys, and an unmatched edge has
  its stale resolution keys removed (other metadata is kept). The legacy
  resolver still merges with `||` (see follow-ups; OWNER DECISION whether to
  switch it). Chunks of the source whose watermark is NULL or older than
  `EDGE_EXTRACTOR_VERSION_TS`, with id at or below the high-water chunk id
  measured at walk start, keyset by id, `BATCH_SIZE` (200) per transaction and
  at most `SYMBOL_CHUNK_LIMIT` (2,000, the legacy per-invocation bound) per
  claim. Each batch locks its chunks `FOR UPDATE`. The watermark is the
  cross-claim resume point; a walk that leaves stale chunks is `backlog`.
  The proof is NOT a whole-source re-derivation: it requires a `complete` walk
  under the current extractor version, no stale chunk of the source at or below
  the high-water (chunks walked by earlier jobs are covered only by their
  watermark), and every edge of the chunks THIS job walked, unmatched edges
  included, carrying exactly the outcome the derivation computes now
  (conflicting or leftover resolution keys are not proof).
- `recompute_emotional_weight`: `computeEmotionalWeight` with the phase's own
  settings parser over every page of the source (soft-deleted pages included,
  DISTINCT tags, active takes only: the legacy `batchLoadEmotionalInputs` shape,
  pinned by a parity test), keyset by slug, 250 pages per transaction, at most
  `EMOTION_PAGE_LIMIT` (2,000) per claim, written by `setEmotionalWeightBatch`
  (composite key, unchanged rows skipped). Both settings are read in ONE
  statement (`readEmotionalWeightSettingsSnapshot`), so the recorded pair and
  the pair the verifier compares each existed at one instant; two `getConfig`
  calls could straddle a concurrent commit. A walk that stops early is
  `backlog`; the next job resumes after its cursor. The verifier re-weighs
  EVERY page of the source in the completion transaction (so windows written by
  earlier jobs are covered), with a 5 s per-statement timeout when none is set.
- OWNER DECISION (verification cap): a source above `EMOTION_VERIFY_LIMIT`
  (20,000 pages) never proves recompute_emotional_weight, so its protected
  cycles never stamp source-cycle freshness; the weights are still written
  every cycle. Raising the cap lengthens the completion transaction; a chained
  per-window proof is the alternative and is not built.
- `orphans`: the legacy `findOrphans`, scoped to the bound source and to the
  remote principal's read projection (`resolveExcludePrivatePages(_, true)`),
  measured inside the fenced transaction and recorded as counts only
  (orphans, linkable, pages). No slug, title, slug digest or policy-exclusion
  count is stored, so the artifact is no oracle for guessing slugs; the proof
  is count-level. No other write. The verifier re-measures and requires the
  identical record.
- Source liveness inside every writer transaction: the pump fence's permit
  assertion already holds the source row FOR SHARE and re-proves the claimed
  incarnation (`shareWorkerQueueCall` / `lockService`); the adapters also
  re-check incarnation and `archived` FOR SHARE themselves (defense in depth).
  An archived or re-incarnated source refuses every later batch with
  `permission_denied`.
- Every batch transaction runs the pump's `PhaseFence`; a takeover between
  batches refuses every later batch and records nothing (the job parks
  `cycle_lock_lost`). Pause: `recompute_emotional_weight` is in the source
  freshness plan, so a one-phase-at-a-time re-enable of a source cycle must
  allow it with `extract_facts`; the default source's implicit plan also needs
  `resolve_symbol_edges` and `orphans`.
- A verifier that cannot prove its claim returns false (no freshness stamp);
  only a header that contradicts the job throws `phase_integrity`.

### D3 follow-ups (known, not fixed)

- `autopilot-global-maintenance` has no phase-adapter path: its protected
  handler runs only extraction publication, and `verifyProtectedPhase` returns
  false for it. A global path needs an owner decision on brain-wide authority
  (a job's approval names one source) before it can sweep other sources.
- Existing native gap: chunk upserts keep the row id and the
  `edges_backfilled_at` watermark while code-edge writers delete and re-insert
  the chunk's edges with empty metadata, so a re-synced chunk's edges are never
  re-resolved by either path. The D3 verifier reports that state as "not
  proven" only for chunks its own walk covered.
- The archived-mid-walk test is refused by the pump fence's own source check
  first; rename or stub it so it covers the adapters' in-transaction check.
- `worker-phase-orphans.ts` reaches `findOrphans` by dynamic import from
  `commands/`; use a static import or move the measurement into `core/`.
- Existing native quirk (legacy resolver only): it merges metadata with `||`
  and never touches unmatched edges, so an edge whose resolution changed keeps
  both `resolved_chunk_id` and `ambiguous`, or a resolution to a deleted
  target; `readEdgeResolution` then prefers `resolved_chunk_id`. The protected
  writer is exclusive; switching the legacy writer is an owner decision.

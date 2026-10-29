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
(`runProtectedPhases`). Adapters exist for `extract_facts`, `extract_atoms`,
the genuine-skip phases below (D2), the derived-metadata phases below
(D3: `resolve_symbol_edges`, `recompute_emotional_weight`, `orphans`) and the
takes phases below (D4: `consolidate`, `propose_takes`; D4b: `grade_takes`,
`calibration_profile`) and the maintenance phases below (D6: `embed`,
`schema-suggest`, `purge`) and the conversation backfill below (D5:
`conversation_facts_backfill`). Every `autopilot-cycle` census phase now has a
verifier, so a fully verified job stamps source-cycle freshness (see
"Freshness stamping" below; doctor `autopilot_pause` lists verified vs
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
  resolver uses the same exclusive writer (OWNER DECISION 2026-10-29: adopted,
  E2). Chunks of the source whose watermark is NULL or older than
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
- Legacy resolver writer exclusivity — OWNER DECISION 2026-10-29: adopted (E2).
  The legacy resolver used to merge metadata with `||` and never touched
  unmatched edges, so an edge whose resolution changed kept both
  `resolved_chunk_id` and `ambiguous`, or a resolution to a deleted target
  (`readEdgeResolution` then preferred `resolved_chunk_id`). It now calls
  `applyChunkBatchPlan(..., { exclusive: true })` like the protected writer.
  An edge whose stored keys already match its outcome gets the same jsonb
  value. Edges torn by earlier merge writes are cleaned only when their chunk
  is walked again (watermark NULL or older than `EDGE_EXTRACTOR_VERSION_TS`);
  there is no backfill sweep. Removing resolution keys from an unmatched edge
  cannot erase a cross-file resolution: the cross-file pass
  (`search/two-pass.ts:expandAnchors`) resolves at read time by
  `symbol_name_qualified` and never writes `edge_metadata`; only this resolver
  writes the resolution keys (both pinned by tests).
## Track D4: takes-phase adapters

### Native behaviour measured before building (legacy cycle routes)

These four phases appear in a protected `autopilot-cycle` plan only for the
`default` source (any other source's plan is the freshness set).

- `consolidate` (cycle/phases/consolidate.ts). **No provider call**: it is
  deterministic (the "Sonnet synthesis" comments describe a v0.32 TODO that
  never landed). Brain-wide, not source-scoped: it scans every
  `(source_id, entity_slug)` bucket of facts with `consolidated_at IS NULL`,
  `expired_at IS NULL`, `valid_until` NULL or future, `entity_slug` set,
  `COUNT(*) >= 3`. Per bucket it reads up to 100 active unconsolidated facts
  (`valid_from DESC, id DESC`, all visibilities, audit rows included), skips
  the bucket when fewer than 3 or the oldest `valid_from` is under 24h old,
  clusters greedily by embedding cosine >= 0.85 (facts without an embedding
  are singletons), and skips the bucket when the entity page is missing. Each
  cluster of >= 2 becomes one take: claim = highest-confidence fact text,
  `kind='fact'`, `holder='self'`, weight = mean confidence clamped to [0,1],
  `since` = earliest valid_from date, source = distinct source_session/source
  joined (200 chars). It reuses an existing take with the same claim on the
  page (`kind='fact' AND holder='self'`, any active state) and otherwise
  INSERTs a takes row directly (`addTakesBatch`, MAX(row_num)+1) and refreshes
  the reused take's `source` by raw UPDATE. Then it sets `consolidated_at`
  and `consolidated_into` on every member and writes chronological
  `valid_until = next.valid_from` with `IS DISTINCT FROM` (it can move or
  clear an existing bound). Under the writer guard every one of these writes
  is refused (`takes`/`facts` triggers), and a direct takes row is not in the
  page's Markdown fence, so the next publication of that page deletes it.
- `propose_takes` (cycle/propose-takes.ts). One provider call per page (plus
  one retry at `dream.propose_takes.retry_max_tokens`, default 4096, when the
  first answer stops on `length` at `dream.propose_takes.max_tokens`, default
  2048). Off switch `cycle.propose_takes.enabled` (only an explicit falsy value
  disables). Candidates: the 100 most recently updated live pages of the
  source (`type <> 'extract_receipt'`), non-empty `compiled_truth`. The cache
  key is `(source_id, page_slug, sha256(compiled_truth), prompt_version)` in
  `take_proposals`; a hit costs nothing. The provider receives the WHOLE
  compiled_truth (private fence rows and private pages included) and the
  page's takes-fence rows of every holder. Each claim is INSERTed into
  `take_proposals` with `status='pending'` (user review: `gbrain takes
  propose --accept N` is the only route to the fence); a well-formed empty
  answer writes one `status='rejected'` tombstone so the page is a cache hit
  next time; a malformed answer or provider error writes nothing and retries
  next cycle. Budget: `cycle.propose_takes.budget_usd` from the file-plane
  config (default $5), fixed 1500+500 token estimate per page. It also writes
  an `extract_receipt` page (`takes.proposed`) and an extract rollup.
- `grade_takes` (cycle/grade-takes.ts). Brain-wide (`listTakes` is not
  source-scoped): up to 50 unresolved active takes, oldest `since_date` first,
  skips takes under 6 months old, retrieves evidence by hybrid search
  (source-scoped, all visibilities), and asks a judge per take; the cache is
  `take_grade_cache(take_id, prompt_version, judge_model_id,
  evidence_signature)`. Confidence policy actually in force: the cycle passes
  no `autoResolve`, and no code reads `cycle.grade_takes.auto_resolve.*`, so
  **the cycle never resolves a take** (`applied=false` on every verdict); the
  ensemble path is likewise never enabled from the cycle.
- `calibration_profile` (cycle/calibration-profile.ts). Owner holder
  (`emotional_weight.user_holder`) scorecard over all sources; under 5 resolved
  takes it is a no-write skip (`insufficient_data`). Otherwise several provider
  calls (voice-gated pattern statements with regenerations, bias tags) and an
  INSERT of a NEW `calibration_profiles` row on every run (no cache, unbounded
  growth).

### What this part implements

`consolidate` and `propose_takes` (worker-phase-consolidate.ts,
worker-phase-propose.ts; native publication helpers in
worker-phase-native.ts). `grade_takes` and `calibration_profile`: Track D4b
below.

- `consolidate` (source-scoped to the bound source; `world`-visibility facts
  only, audit rows excluded; thresholds unchanged). A plan (eligibility
  measurement + clusters, each with a reserved request ID) is frozen
  insert-once in a fenced transaction. Each cluster's take is published as a
  native `takes_add` under the worker's OAuth principal with receipt digest
  match. OAuth principals may only write `holder='world'` takes, so the
  protected take is `kind='fact', holder='world'` (OWNER DECISION, below); an
  existing same-claim `kind='fact'` take held by `world` or legacy `self` is
  reused instead, but ONLY when it is canonical: its index row and a row of the
  page's Markdown takes fence agree on (row_num, claim, kind, holder). An
  index-only legacy row is never reused (the next publication deletes it).
  After a committed receipt the take is found at its receipt row, else (a
  benign fence edit since) as the page's canonical world take with that claim,
  else the cluster is `publication_failed`. One fenced coordinated-write
  transaction then locks the page key (publication takes the same lock),
  re-validates the target take against the fence, re-checks every member
  fact, sets `consolidated_at` /
  `consolidated_into`, and FILLS chronological `valid_until` only where it is
  NULL (an existing bound is never cleared or moved; kept bounds are recorded).
  No take `source` refresh (a reused take is not edited). Takes ids are stable
  while the fence row keeps its row_num (publication upserts on (page_id,
  row_num)), so each record keeps (page, row_num, claim) and the verifier
  re-proves the take through the fence, not by row id; it also re-proves each
  receipt, marker and filled bound, and re-measures
  eligibility in the completion transaction: any eligible cluster left (new
  facts, an aged bucket) is unfinished work. `no_eligible` verifies only when
  the re-measurement is still empty.
- `propose_takes`. Disabled switch, provider availability and price are
  measured; `disabled` verifies only while the key still reads disabled;
  `provider_unavailable`/`provider_unpriced` never verify. The candidate window
  is frozen in an insert-once plan. Per page, in one fenced transaction
  immediately before the call: content hash unchanged, cache miss, not private,
  provider text REBUILT by providerSafeText (D1) with only active
  `world`-holder fence takes sent for dedup, the off switch re-read, the
  cross-job unresolved-attempt bound (ONE: an attempt whose result was never
  frozen blocks identical content in every later job until the page changes or
  the operator removes its `gbrain-protected-propose-attempt:` counter row),
  the insert-once attempt marker and the SETTLED estimate (UTF-8-byte upper
  bound for both the call and its one truncation retry). The call runs under a
  per-attempt invocation guard, which makes the gateway send every SDK request
  with `maxRetries: 0` and admits at most those two attempts, each priced for
  its own model and output cap within the settled estimate (a third attempt, a
  fallback or unpriced model is refused before it is made). Proposals land
  `pending` (never accepted), a well-formed empty answer writes the legacy
  tombstone, spend is reconciled in the same fenced record transaction. The
  verifier requires every planned page settled, every recorded proposal row
  still present with its exact cache tuple, and a re-measured window with no
  page needing a provider call. The extract rollup is written in the fenced
  outcome transaction. No `extract_receipt` page is written (not migrated, as
  in D1).

- Propose settlement: an attempt resolves (estimate reconciled to actual,
  counter decremented) only when every request it made returned measured
  usage; a returned malformed answer does. A timeout, connection error or
  response without usage keeps the settled estimate charged and the attempt
  UNRESOLVED (the gateway's heuristic usage is not evidence), so the cross-job
  bound stops any repeat on identical content. Operator clear, only after
  checking the provider's own billing for that request (or accepting one more
  paid call): `DELETE FROM extract_atoms_transcript_state WHERE source_id='<source>'
  AND file_path='gbrain-protected-propose-attempt:<slug>'`. Spend rows: as D1
  recorded, `mcp_spend_log.spend_cents` is NUMERIC(12,4) NOT NULL with no
  CHECK and current readers sum signed values, so reconciliation rows may be
  negative.
- Consolidate: an entity page whose takes fence cannot be parsed losslessly is
  `unpublishable` at the gate (no take is published, the cluster stays backlog)
  because an unreadable fence proves nothing about existing takes.

### D4 owner decisions (recorded, built conservatively)

- Consolidate holder: an OAuth principal may only write `holder='world'`
  takes (authorizeTakeHolder), so protected consolidate takes are
  `kind='fact', holder='world'` instead of legacy `self`; a legacy `self` take
  with the same claim is reused, never duplicated. Alternative: a
  takes-holder grant for the worker principal.
- Consolidate scope: the bound source only and `world` facts only (legacy is
  brain-wide over every visibility). Non-default sources never plan
  consolidate, so their facts are not consolidated by protected cycles.
- Thresholds unchanged from legacy: 3 facts / 24h / cosine 0.85 / 100 facts
  per bucket; propose window 100 pages; propose budget $5 per job.
- Propose withholding: private pages and pages whose fences cannot be rebuilt
  are never sent (legacy sent them); they count as settled, re-checked by the
  verifier at their current content.
- grade_takes confidence policy for the next part: the native cycle never
  auto-resolves (nothing reads `cycle.grade_takes.auto_resolve.*`), so the
  protected adapter should write verdict-cache rows only, unless the owner
  sets an explicit policy.
- calibration_profile for the next part: legacy inserts a new profile row on
  every run; a finite adapter needs a cache rule (for example, at most one row
  per scorecard digest).

### D4 follow-ups (known, not fixed)

- More than `CONSOLIDATE_BUCKET_LIMIT` (500) qualifying entity buckets never
  verifies (no cross-job cursor), like D1's FACTS_PAGE_LIMIT gap.
- A reused take's `source` is not refreshed (legacy raw UPDATE); a refresh
  would need a native `takes_update`.
- `publication_failed` / `unpublishable` clusters and propose `malformed`
  answers keep the phase in backlog until the content changes; propose retries
  malformed answers each job (legacy), bounded only by the per-job cap.
- The `takes.proposed` extract_receipt page is not written.
- Propose attempt counters reuse `extract_atoms_transcript_state` under the
  `gbrain-protected-propose-attempt:` prefix (no cleanup after an edit, as D1).
- worker-phase-atoms.ts keeps its own copy of the native publish helpers; fold
  it onto worker-phase-native.ts.
- Take-id renumbering: a fence edit that keeps a row_num but changes its claim
  leaves `consolidated_into` pointing at a different claim (the verifier then
  fails closed); record a claim digest fact-side to detect it.
- Per-attempt input pricing assumes the truncation retry resends the same
  prompt; price each attempt's own input if the retry ever changes it.
- No end-to-end test drives a guard refusal through the gateway (the guard is
  unit-tested), and no test captures the SDK options to prove `maxRetries: 0`.
- A checkout-backed `default` source is not exercised for consolidate
  (publication goes through the native coordinator's write-through).

## Track D4b: grade_takes and calibration_profile adapters

`worker-phase-grade.ts`, `worker-phase-calibration.ts`, with the shared
attempt discipline in `worker-phase-attempts.ts` (D4's propose rules
generalized to frozen request slots). Both phases are in the `default`
source's plan only, run behind the pause switch like every adapter (the pump
parks before any write unless both are allowed), and every mutation
transaction runs the pump's `PhaseFence`.

Native behaviour re-measured before building (adds to the D4 write-up):
legacy `grade_takes` runs under the writer guard (take_grade_cache is not a
guarded table) and judges takes of every holder, private pages and index-only
rows; `listTakes(sortBy: 'since_date')` sorts DESCENDING, so the legacy
"oldest first" window is really the 50 newest unresolved takes (the young ones
are then skipped). Legacy evidence is a hybrid search, which embeds the claim
(a paid embedding request). Legacy getScorecard's `excludePrivate` (and the
shared search fragment) compares `visibility` exactly, so ` Private ` passes.

Private pages: both adapters use `normalizedPrivateFilter`, the SQL twin of
`isPrivatePage` (trimmed as JavaScript trims, lower-cased), pinned by a parity
test; the domain aggregators take it as an optional page filter.

- `grade_takes` (OWNER POLICY: verdicts only). The adapter never resolves a
  take: every cache row is `applied=false`, the dead key
  `cycle.grade_takes.auto_resolve.enabled` is never read and the outcome
  records it `{consulted: false, applied: false}`; the ensemble path is never
  used. Scope: the bound source; only `holder='world'` takes (the take holder
  remote principals see by default) on live non-private pages whose index row
  is canonical (a row of the page's takes fence agrees on row_num, claim, kind,
  holder); eligible at 6 months (legacy `takeIsOldEnough`, transaction clock).
  Window (insert-once plan, fenced): ONLY takes needing a call, at most 50:
  first takes whose verdict is missing at their CURRENT evidence signature
  (oldest first; every graded eligible take's evidence is measured until 50
  misses are found), then never-graded takes (oldest first). Blocked takes are
  excluded and counted (`blocked`), which keeps the phase in backlog: a take is
  blocked only when it needs a call (no verdict at its current signature) and
  has ONE unresolved attempt or 2 malformed answers (strikes), both keyed by the
  take's CONTENT (claim, kind, since, weight, row, prompt version, judge;
  whitespace runs collapsed and trimmed), so a real edit unblocks it and a
  cosmetic one does not. The verdict signature also binds that content key, so
  an edited claim never inherits an old verdict. Doctor `autopilot_pause` lists
  blocked takes per source (`grade_takes_blocked`). At most 2,000 candidates are
  scanned; beyond, the phase never verifies and doctor `autopilot_pause` names
  the source (`grade_takes_scan_exceeded`). Evidence is REBUILT world text:
  candidate pages from the bound source's chunk full-text index (no embedding
  call), each rebuilt by D1's `providerSafeText` (private and unrebuildable
  pages dropped), re-scored on the rebuilt text (best paragraph by distinct
  claim terms), top 8 rendered by the legacy `formatEvidenceBlock`; the
  evidence signature is legacy. Per take, one fenced transaction immediately
  before the call re-proves eligibility and the content bounds, checks the
  cache at the current signature, writes the attempt marker and settles the
  estimate (prompt UTF-8 bytes + 32 framing tokens + the judge's 600-token
  cap). The call is `defaultJudge` with a chat function that refuses anything
  but exactly one user message equal to the settled prompt (no system prompt,
  no tools), under a one-slot guard (`maxRetries: 0`). Malformed answers are
  not cached (legacy) and count a strike. The verifier re-proves every planned
  take settled, every recorded cache tuple present with its recorded
  verdict/confidence and `applied=false` (anything else is `phase_integrity`),
  and re-measures: no truncation, nothing blocked, no take needing a call.
- `calibration_profile` (OWNER POLICY: at most one row per scorecard digest).
  Holder is the legacy owner holder (`emotional_weight.user_holder`, else
  `self`); the scorecard is getScorecard's aggregate over the bound source with
  private pages excluded (normalized). Under 5 resolved takes it is the legacy
  skip, recorded with the measured holder and count (verifies while still
  true). The pack is a strict read bound to the owner baseline (D2): changed
  parks `calibration_profile_pack_changed_restart_required`, unreadable is
  `pack_unavailable` (legacy wrote `{}`), and the live manifest's
  `calibration_domains` feed the legacy domain aggregators (private pages
  excluded), each in its own savepoint; a failed domain records the stable
  code `domain_aggregation_failed`, never a backend error message. The digest
  binds source, holder, prompt version, scorecard, every contributing resolved
  take (id, kind, weight, quality) and the domain scorecards. Intentionally NOT
  bound: generated_at, wave_version, cost_usd, judge_model_agreement, published
  and the model ids (a model change alone does not regenerate). The scorecard
  matches legacy getScorecard (no active or deleted-page filter; pinned by a
  parity test) except the normalized private exclusion. Its index is a
  reserved row in extract_atoms_transcript_state
  (`gbrain-protected-calibration-profile:<holder>`, content_hash = digest,
  fail_count = profile id, never tombstoned): while it points at a live row,
  the phase records `cached` (with the row's content digest), refreshes the
  index row so the reused row is the CURRENT profile (one shared selection in
  `calibration/current-profile.ts`, also used by getLatestProfile), and makes
  NO call. Two measured failures that wrote no row on the same digest
  (`gbrain-protected-calibration-strike:<holder>`) bound it (`strike_bound`). Otherwise one fenced transaction writes the marker, the cross-job
  bound (ONE per digest) and the settled estimate over the five legacy request
  slots (two generations at the chat model / 500 tokens, two voice-gate
  judgements at the utility model / 100, one bias-tags call / 200), each with
  a frozen byte bound plus 32 framing tokens; prompts are rendered with
  function replacers so no `$` pattern can grow them. The record transaction
  claims the index row first (primary key), then inserts ONE profile row with
  the legacy columns (published=false, cost_usd NULL) and freezes its content
  digest. A voice-judge failure writes no row (legacy aborts too). The
  verifier re-measures the digest now and requires the index to map it to the
  recorded row with the recorded content digest (`published` excluded: a user
  action); an index pointing away from a LIVE recorded row is
  `phase_integrity`, a re-index after the row was deleted is just not proven.
- OWNER-APPROVED EXCEPTION to "the provider sees only world-visibility
  content": calibration_profile sends the owner holder's label and numeric
  aggregates (counts, Brier, accuracy, rates) of the owner holder's resolved
  takes on non-private pages, a non-world holder. No take text, slug or claim
  is sent.
- Settlement (both): an attempt resolves only with measured usage on EVERY
  request it made; otherwise the estimate stays charged and the counter blocks
  the same content in every later job. A calibration row written while a
  request had unknown billing (e.g. a bias-tags timeout the legacy flow
  swallows) does NOT resolve its attempt (the record says `unknownUsage`), so
  deleting that row cannot launder a repeat paid attempt. Operator clear after
  checking provider billing: delete the `gbrain-protected-grade-attempt:<id>` /
  `gbrain-protected-grade-malformed:<id>` or
  `gbrain-protected-calibration-attempt:<holder>` row for the source.

### D4b follow-ups (known, not fixed)

- Evidence candidate pages are chosen by the chunk index, which also indexes
  withheld text (private fence rows); a page matched only by withheld text
  scores 0 after the rebuild and is dropped, but it can displace another
  candidate from the 40-page pool.
- Only compiled_truth feeds evidence (no timeline); only ASCII claim terms
  query the index (other claims get the legacy no-evidence note).
- Measuring the window computes evidence for every graded eligible take (up
  to the 2,000-candidate cap) in the plan and again in the completion
  transaction.
- Counter rows reuse extract_atoms_transcript_state (no cleanup after an
  edit, as D1/D4). A deleted profile row is detected and its stale index row
  removed at the next gate.
- Calibration's domain aggregation is a filesystem pack read outside the
  transaction plus SQL inside it (D2 follow-up applies). The pack-change
  verifier path is not exercised by a test (the suite's owner pack source
  reads the live pack).

## Track D6: maintenance-phase adapters (embed, schema-suggest, purge)

`worker-phase-embed.ts`, `worker-phase-schema-suggest.ts`,
`worker-phase-purge.ts`. They are planned only by the `default` source's plan
(a non-default source's plan is the freshness set), run in cycle order
(`embed` before `orphans`; `schema-suggest`, `purge` after it), behind the
same pause check, and every write transaction runs the pump's `PhaseFence`.
Each records one insert-once outcome per claim generation under the reserved
prefix. None makes a provider call.

### Native behaviour measured before building

- `embed` (cycle.ts runPhaseEmbed): `runEmbedCore({ stale: true })`, a direct
  gateway writer over every stale chunk of the brain. In the protected
  deployment this work already has owners: every native publication queues an
  `embedding` persistence effect, B6 enrolls `protocol_activation` pages, and
  the protected `embed-backfill` job drains effects under its source-job
  BudgetTracker (completion freshness `none`).
- `schema-suggest` (cycle/schema-suggest.ts -> runSuggest -> runDetect):
  deterministic SQL clustering of slug prefixes (threshold: >= 5 pages) and
  types; the gateway branch is heuristic-only, so no provider call is made even
  with a chat provider configured. Side effect: one verb/outcome line in the
  local audit directory (`schema-events-<week>.jsonl`).
- `purge` (cycle.ts runPhasePurge -> E1 runRetentionPurge): class decisions from
  the root-owned policy file (missing/untrusted reads as hold), deletes only
  inside `withAutomaticRetention`, recovery artifacts always held, every class
  brain-wide.

### What this part implements

- `embed` is a verifier, not a writer. In the fenced transaction it measures the
  bound source's open embedding effects, pending projection jobs, the page ids
  whose embedding effect the native pump committed since the job started, and
  B6's strict installed-vector proof (`readReadiness`: non-null vector in the
  active column, profile dimensions, exact model, `embedded_text_hash =
  md5(chunk_text)`, `embedded_at` set, page signature). `no_stale_work` (the
  genuine skip) and `installed` verify: the verifier re-measures under the same
  live profile and re-proves every committed page chunk by chunk.
  B6's readiness covers markdown pages only, so unverified chunks of live
  non-markdown pages are counted with the same strict predicate (`verifiedSql`,
  now exported) and refuse the proof (`unsupported_kind_unverified`). The
  verifier re-proves both the recorded committed pages and those committed
  since. `native_pending`, `stale_unenrolled` (unverified chunks with no
  enrolled effect: B6 rebuild territory), `unsupported_kind_unverified` and
  `embedding_unconfigured` are recorded and never verify; none parks. Every paid embedding call stays in the native pump's
  BudgetTracker (the suite counts calls made without one: zero).
- `schema-suggest` runs the native library for the bound source with the
  heuristic passed explicitly (it cannot reach a provider) and under the
  remote principal's read projection (private pages excluded unless the brain
  exposes them to remote reads; `excludePrivate` is a new optional
  detect/suggest parameter, default unchanged). The candidate output (counts,
  suggestions, candidate manifest; no environment notes) is embedded in the
  outcome with its own sha256, bounded to the artifact budget minus a 4 KiB
  envelope (`oversized` is recorded, never thrown, and never verifies).
  detect.ts orders ties by prefix and type so re-measurement is deterministic. The local audit line is not written: the artifact is the audit
  record. The verifier re-proves the digest and re-measures the trigger.
- `purge` reads the policy through an owner-bound source
  (`bindProtectedRetentionPolicySource`; production binds
  `inspectRetentionPolicy` in `installProtectedWorkerRuntime`). A missing,
  unreadable, malformed, untrusted or unverifiable policy, or an unbound source,
  parks the job before ANY adapter runs (`purge_policy_<problem>`); the record
  is never a hold proof. Every class decision is recorded. Scope (OWNER
  DECISION, bound source): `pages` (the source's tombstones) and
  `volunteer-telemetry` (the source's rows) are in scope; `sources`,
  `source-content`, `checkpoints`, `receipt-history`, `recovery-artifacts` and
  `audit-history` are `out_of_scope` and never deleted here. Hold: nothing is
  deleted; the source's tombstone ids (at most 20,000) and its volunteer row
  count at a high-water id are recorded, and the verifier requires every
  recorded tombstone to still exist (a restore is fine) and the count to be
  unchanged. The tombstone limit is derived from the artifact budget (4 MiB
  minus a 64 KiB envelope, 11 bytes per id); a larger source, or any record
  that would not fit, is recorded `held_unproven` without the proof. A window
  entry without finite positive hours is `purge_policy_malformed`.
  Approved window: inside `withAutomaticRetention`, the adapter authorizes the
  window against the LIVE root file (fingerprint: device, inode, mtime, ctime,
  size, sha256, taken before and after the validating read) and the owner
  source, reads the database-clock cutoff, then re-reads both immediately
  before the DELETE and requires the same fingerprint and the same window, then
  re-asserts the delete site. The decision comes from the policy parsed on the
  same fd as the fingerprint, and the trusted loader's ownership checks must
  yield the same policy. After every DELETE and the record, as the last
  statement before commit, every window used is re-proven the same way (a
  DELETE that waited on another transaction's row lock can outlive a HOLD
  install). Any difference rolls the transaction back and parks
  (`purge_policy_changed`); nothing is deleted. The statement is the
  engine's own purge statement (`engine.purgeDeletedPages` is a single
  `DELETE FROM pages WHERE deleted_at IS NOT NULL AND deleted_at < cutoff`; FK
  cascades remove the dependents, nothing else is cleaned) narrowed to the
  bound source and a bounded batch (500 pages / 5,000 volunteer rows per claim,
  `backlog` otherwise). The suite pins equivalence: a twin tombstone with a
  version, tag, chunk and inbound cross-source link leaves the same residue
  under both paths. Like the legacy path, the cascade also removes OTHER
  sources' rows that reference a purged page (inbound link rows); neither
  `runRetentionPurge` nor `runPhasePurge` does post-delete work with the
  returned slugs (they read counts only). Victims are locked `FOR UPDATE` and the full predicate is
  repeated on the outer DELETE, so a restore that commits while the batch waits
  on its row lock is not deleted (PostgreSQL race test). The deletes and the
  record commit together. The
  verifier requires the decisions still in force to equal the record, the
  class counts to equal the purged rows (and no hold proof beside a window),
  the purged rows to be gone and nothing older than the recorded cutoff to
  remain.

### Freshness stamping (deliberate change)

With D4b, D6 and D5 composed, every `autopilot-cycle` census phase has a
production verifier. A protected `autopilot-cycle` job whose every planned
phase verifies (excluded phases are genuine exclusions) stamps
`last_source_cycle_at` / `last_full_cycle_at` for its source. This is the
design (owner approved; the autopilot is paused, all phases disallowed, at
cutover). A non-default source's plan is the freshness set, so its fully
verified cycles stamp first; the default source's whole plan stamps only when
every phase, `conversation_facts_backfill` included, proves its outcome.
`test/autopilot-worker-phase-maintenance.serial.test.ts` pins both: with the
production verifiers alone a fully verified non-default source now stamps for
real (`D6_FRESHNESS_STAMP {"unverified":[],"stamped":true}`), and its test
seam (`createWorkerCompletionVerifier(..., missingPhaseVerifiers)`, never
passed by `installProtectedWorkerRuntime`, and now supplying nothing) keeps
the corrupted-outcome negative branch. `autopilot-global-maintenance` still has
no adapter path (D3 follow-up).

### D6 follow-ups (known, not fixed)

- `embed` never verifies while any embedding effect, projection job or
  unverified chunk of the source is open, so a source with steady writes
  stamps freshness only after the embed-backfill job drains. Stale chunks
  with no enrolled effect wait for a B6 rebuild window.
- `purge`: brain-wide classes (expired archived sources, checkpoints,
  receipt history) have no protected lane; a global retention lane needs the
  same brain-wide authority decision as D3's global maintenance. The policy
  file is read inside the write transaction (as D2's pack read).
- A source with more tombstones than the derived proof limit (~375,000) never
  proves `purge` under hold. The pre-DELETE re-read narrows, but cannot close,
  the window between the last policy read and the DELETE statement (no file
  lock exists between the operator and the engine).
- `schema-suggest` proofs are content-level: any page change under the source
  makes the recorded artifact stale (`false`) until the next cycle.
## Track D5: conversation_facts_backfill and realtime_absorb_recovery

### Native behaviour measured before building

- `conversation_facts_backfill` (cycle/conversation-facts-backfill.ts ->
  commands/extract-conversation-facts.ts). Off switch
  `cycle.conversation_facts_backfill.enabled` (absent = OFF; any non-OFF
  spelling enables; production has it `true`). The wrapper loops over EVERY
  source; per source it walks the pages of the configured types (aliases
  expanded) that have no fresh durable outcome (a terminal or
  non-extractable audit row whose `source_session` carries the page's version
  token), parses the body (summary body, or a `raw_transcript` sidecar FILE
  resolved against the source checkout or `sync.repo_path`), splits it into
  segments (30-minute gap, 30 messages), and per segment makes one provider
  call (plus a truncation retry at 2x the cap and a malformed-output retry)
  and one embedding call per fact. The page is replaced, not appended: it
  DELETEs this command's own prior rows for the page
  (`cli:extract-conversation-facts%`), inserts the segment facts
  (`source_markdown_slug` = the conversation page, page-global `row_num`,
  `valid_from` = segment start, private by default) and the terminal row;
  a matched page with fewer than two eligible messages gets a
  non-extractable row instead. Checkpoint: `op_checkpoints`
  (`extract-conversation-facts`, `<source>|<slug>|<endIso>`, REPLACE).
  Budgets: per source min(`max_cost_usd` $1, brain-wide remainder of
  `max_total_cost_usd` $5); time min(`max_walltime_min` 20, remainder of
  `max_total_walltime_min` 30). The v0.51 engine's absent-`types` default is
  all six allowed types; the deployed pin (d22ed454) defaults to
  `[meeting, slack]`.
- Under the writer guard the native route is broken in an expensive way: it
  sends the WHOLE raw body to the provider (private pages and private fence
  rows included), pays for every segment and embedding, then every raw
  `insertFacts` is refused (`writer_coordinator_required`) and nothing is
  written (pinned by the D5 suite).
- Native defect: a conversation page that also carries an indexed facts fence
  collides on `(source_id, source_markdown_slug, row_num)`; `insertFacts`'
  `ON CONFLICT DO NOTHING` silently drops the colliding conversation facts.
- Deployed-pin divergence (not ported): d22ed454 adds tail-only incremental
  extraction from the checkpoint, long-form meeting-summary extraction,
  normalized Slack parsing and budget-capped retry rules. This adapter follows
  the v0.51 engine's page loop.

### What this part implements

`worker-phase-conversation-facts.ts` (adapter) and
`persistence/conversation-facts-publication.ts` (native contract).

- Scope: the job's bound source only (owner decision: bound-source scope).
  Types: the key, else the deployed default `[meeting, slack]`. Budget per job
  min(`max_cost_usd`, `max_total_cost_usd`); time per job
  min(`max_walltime_min`, `max_total_walltime_min`) from the plan's frozen
  start (DB clock), and the job deadline.
- Gates measured in the permit-checked transaction: the enable key
  (`CONVERSATION_FACTS_BACKFILL_GATE`, shared with the native wrapper) ->
  `disabled` (verifies only while the key still reads disabled); the facts
  kill switch -> `extraction_disabled` (never verifies). Then the window:
  every page of the types, classified exactly as the native page loop decides
  on the REBUILT world-only body (`providerSafeText`): fresh outcome, body cap,
  no_match, speaker decline, segments, non-extractable. No work ->
  `no_eligible` with the measurement recorded (verifies only while a fresh
  re-measurement still finds none). Private pages and unrebuildable fences are
  withheld (never sent, not work). A `raw_transcript` sidecar on a source with
  a checkout or `sync.repo_path`, and the opt-in LLM parse fallback, are
  unmigrated work: never planned, they keep the window unproven.
- Plan (insert-once): pages needing work (`CFB_PAGE_LIMIT` 200 per claim) with
  revision, version token and per-segment text digests; the settings and model
  policy. Per segment, one fenced transaction immediately before the call
  re-reads both switches, re-classifies the page at the planned revision
  (privacy, text digest), re-reads the model policy, applies the cross-job
  unresolved-attempt bound (ONE), writes the insert-once attempt marker,
  bumps the counter and settles the estimate (UTF-8 bytes as tokens for the
  call and both retries at their caps, plus `CFB_FACTS_PER_SEGMENT`
  embeddings). The call runs under `cfbAttemptGuard` (SDK `maxRetries: 0`; at
  most 3 chat and 10 embedding attempts, each priced, all within the settled
  estimate; an unpriced embedding is refused and the fact keeps a NULL
  embedding, as the native extractor does on an outage). Resolution only with
  measured usage on every request; otherwise the estimate stays charged and
  the attempt unresolved. The segment record freezes the facts (entity slugs
  resolved, embeddings, segment `valid_from`, native session/context).
- Publication: a page whose every segment extracted is ONE native request,
  operation `extract_facts`, intent kind `conversation_facts_v1`, under the
  worker's OAuth principal, after a fenced re-check (switches, revision,
  privacy). It is admitted only inside the code-owned admission scope
  (`assertConversationFactsAdmission` in journal.ts; deployment policy admits
  only this kind and `prepared_fact_v1` for `extract_facts`). The preparer
  re-binds it to its protected job (client, source, request, planned slug),
  re-checks the kill switch, page identity, privacy and version token, and in
  the coordinator's transaction (page CAS) replaces this command's own rows for
  the page with the frozen facts and the terminal / non-extractable row
  (ownership and numbering: see below). The page record and the native checkpoint entry commit fenced
  together; the extract rollup with the outcome.
- Verifier: re-proves every planned page: its published record, the
  committed receipt whose digest equals the intent REBUILT from the frozen plan
  and segment records, the receipt outcome (version token, fact count) and the
  checkpoint entry; then re-measures the window under the CURRENT settings (a
  widened `types` key is unfinished work). A pending receipt parks; a
  contradicted record is `phase_integrity`.
- Frozen request (review round 1): the plan freezes the extraction policy
  (model, token cap, prompt appendix, junk filter) and the embedding model and
  dimension. The gate compares that digest (and re-runs the dimension check);
  right before dispatch the live policy is re-read and any change is refused
  with no call (attempt resolved at zero). The extractor executes the FROZEN
  policy (`frozenRequest`, no config re-read) and refuses unless the request it
  builds has the disclosed digest; every retry derives from that request (the
  malformed retry resends the same system plus a fixed reminder and the same
  user content; the estimate counts the reminder bytes). The guard admits only
  the frozen chat model at its two output caps and the frozen embedding model.
  Entity resolution of extracted facts is DB-only (aliases, trigram fuzzy).
- Ownership at publication: this command's rows are numbered from
  `CONVERSATION_ROW_BASE` (1e9), disjoint from any facts fence on the page now
  or after it grows. A row is "own" only if it carries the command provenance
  AND is not a row (row_num + claim) of the page's CURRENT canonical facts
  fence, read under the coordinator's page CAS; an authored or promoted fence
  row with that provenance is preserved.
- Review round 2: ownership compares against `compileCanonicalFactRows` over
  BOTH body sections (the publication projection and its normalisation); a
  fence that cannot be parsed losslessly refuses the publication. Positions
  are allocated from `CONVERSATION_ROW_BASE` skipping every row number the
  index or a canonical fence holds, and the fence allocator (fence-write.ts)
  seeds below the base. The frozen request also carries the embedding
  provider identity and dimension (one text per send; the guard admits only
  that `<recipe>:<model>`); planning is refused when an embedding provider is
  serving but its identity cannot be frozen. The guard's output caps come from
  the frozen request descriptor; `maxFactsPerTurn` is pinned. The window pages
  by slug keyset.
- The preparer re-binds each request to the intent REBUILT from its job's
  frozen plan and segment records (job, client, source, page, revision,
  version token, facts: exact digest).
- Not migrated: the `facts.conversation` receipt page (as D1/D4), sidecar
  reads, the LLM parse fallback.

### D5 owner decisions (new)

- Types default: the deployed `[meeting, slack]`, not the v0.51 engine's
  all-types default (the legacy wrapper is unchanged).
- Brain-wide caps bound each job (one source per job); there is no cross-job
  brain-wide spend window. Production has one checkoutless source.
- Replace semantics kept from native: this command's own prior rows for a page
  are DELETED at publication (they are derived from the page, the system of
  record), never other writers' rows.

### D5 follow-ups (known, not fixed)

- More than `CFB_WINDOW_LIMIT` (5,000) candidate pages without a fresh outcome
  never verifies (no cross-job cursor), like D1/D4.
- A page failing deterministically (refusal, truncation, malformed output),
  and a page whose publication failed, re-extracts and re-pays every segment in
  each later job (native behaviour), bounded only by the per-job cap. Reusing
  another job's frozen facts while the version token is unchanged would need a
  cross-job record lookup; not built.
- Attempt counters reuse `extract_atoms_transcript_state` under
  `gbrain-protected-cfb-attempt:` (no cleanup after an edit, as D1/D4).
  Operator clear after checking provider billing: `DELETE FROM
  extract_atoms_transcript_state WHERE source_id='<source>' AND
  file_path='gbrain-protected-cfb-attempt:<slug>'`.
- The pre-publication re-check and the coordinator CAS both sit after the
  provider call; a page edited between the record and admission is refused at
  publication and re-extracted next job.

### realtime_absorb_recovery: design note (not built in this part)

Census: default ON at the deployed pin (`cycle.realtime_absorb_recovery.*`;
25 pages, $0.25, 240 s); it re-runs `runFactsBackstop` inline for the latest
unresolved `facts:absorb` failure per slug and appends a TIMESTAMP tombstone
(`facts:absorb-recovered`, `created_at >=` the failure). The phase is absent
from this engine's `ALL_PHASES`, so it is not an `autopilot-cycle` adapter
phase; the protected route is the separate task
`realtime-absorb-recovery-v2` (already gated by `AUTOPILOT_PAUSE_CLAIM_PHASES`
with phase `realtime_absorb_recovery`). What exists at this base:
`createRealtimeRecoveryProducer` (indexed origin: captured native failure ID
and cutoff, owner domain index, frozen v2 plan, private input through the
protected reader), `prepared_fact_v1` publication with receipt digest binding,
`drainOriginalExtractionPlan` and `completeProtectedExtraction` with
`appendExactRecoveryAcknowledgments` (exact per-failure-ID ACKs, never a
timestamp tombstone). What the next part must add, in order:
1. Worker wiring: the protected worker claims `realtime-absorb-recovery-v2`
   parents (today `issueWorkerExecutionPermit` admits only autopilot-cycle,
   global-maintenance and embed-backfill, and the drain admits only the first
   two); a scheduler that starts recovery only for indexed unresolved failures
   of the bound source (never inventing an origin; no index row -> no job).
2. A pump entry that runs discovery (the producer's frozen plan, provider
   call under the D4 attempt discipline: marker + settled estimate + guard),
   then the drain, parking on pending receipts.
3. An outcome record and a verifier registered for the task that re-proves
   every child receipt digest and every exact ACK row against the captured
   failure IDs, and re-measures the bound source's unresolved indexed backlog.
4. Qualification of the private-input positive path (POSIX owner-file
   fixture), which the README above still lists as unqualified.

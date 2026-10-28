# Retention review follow-up

This isolated follow-up starts at exact component cbb0440bc3. Its first checkpoint
adds actual synthetic PGLite, CLI and cycle regression cases without changing the
runtime. Execution uses the reviewed private Bun 1.3.14 namespace and the protected
synthetic 96h policy. It has no production configuration or provider access.

The targeted obligations are conservative progress when the current operator
window is longer than the persisted admission window, canonical UTC SQL cutoff
handling, a real readonly preview without target write locks, preserved preview
mode and honest bounded scope, simultaneous held/range summary signals, and
completed-class diagnostics when later work fails. Missing control still refuses;
the original error identity/classification must survive. No automatic state
creation/reset or weaker policy check is authorized.

## Explicit standalone provenance exception

At this exact source, `eval_candidates.job_id` and `eval_candidates.subagent_id`
are optional, unconstrained scalar provenance. Migration31 explicitly says they
partition replay by run. `logEvalCandidate` records those values without checking
live jobs; `listEvalCandidates` reads the captured record without joining jobs;
the replay format makes both fields optional. The existing native
`test/eval-candidates.test.ts` deliberately inserts IDs9001/42 without creating
jobs and asserts their preservation.

They therefore confer no live-parent dependency. Job expiry must preserve the
entire standalone eval record, its original IDs and exportable payload, and must
not add a new foreign key, reject historical capture, or block expiry solely on
these optional values. The follow-up has an actual native preservation control.
This is an explicit exception for these two columns at the reviewed source, not
permission to ignore arbitrary future non-FK references.

All 14 existing source-owned FK/history holds remain unchanged. The live catalog
must still equal that exact census. If a future migration adds an eval FK, it is
new schema and must refuse until reviewed; this exception cannot override it.
Other dependent lifecycle decisions, no-concurrent-migration prerequisite,
actual PostgreSQL/pooler race and scale/index evidence, protected restore and
production role separation remain separate gates.

## Prepared repair, not qualification

The repair uses one canonical UTC SQL cutoff helper for the low-level queue and
the controller's batch. Actual execution may move older to satisfy a longer
current window; the persisted original cutoff and upper ID remain unchanged.
Every actual deletion still performs the existing fresh policy check and exact
original-row eligibility comparison. Previews omit target write locks, retain
their preview status and report the actual cutoff and visited ID range.

Failed maintenance keeps the original thrown value and failure classification.
An immutable `retention_progress` property is attached when possible. An additive
per-invocation failure observer carries the same completed-class counts to the
cycle even for a frozen Error or primitive thrown value. Observer failure cannot
replace the original failure. No global side table, ledger, state recreation,
reset or new authority is introduced. Only fully returned classes are counted;
a rolled-back job batch is not reported as completed work.

The immutable RED archive and branch remain at c4d205f743. The repair descendant
is prepared separately while that exact RED waits for its resource slot. Neither
the old cbb0 qualification nor source inspection qualifies these changed bytes.
Actual RED inspection, repaired typechecks/tests, real backend evidence and the
new complete-diff challenge remain required.

Composition must preserve the parent's separately qualified checkpoint-hour and
error-propagation fixes. This isolated older-base branch still calls its existing
checkpoint-days API; adapting that call to the parent's hours API is an explicit
composition requirement, not covered by an isolated-source passing result.

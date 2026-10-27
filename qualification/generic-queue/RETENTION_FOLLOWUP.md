# Retention review follow-up

This isolated follow-up starts at exact component cbb0440bc3. Its first checkpoint
adds actual synthetic PGLite, CLI and cycle regression cases without changing the
runtime. Execution uses the reviewed private Bun1.3.14 namespace and the protected
synthetic96h policy. It has no production configuration or provider access.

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

All14 existing source-owned FK/history holds remain unchanged. The live catalog
must still equal that exact census. If a future migration adds an eval FK, it is
new schema and must refuse until reviewed; this exception cannot override it.
Other dependent lifecycle decisions, no-concurrent-migration prerequisite,
actual PostgreSQL/pooler race and scale/index evidence, protected restore and
production role separation remain separate gates.

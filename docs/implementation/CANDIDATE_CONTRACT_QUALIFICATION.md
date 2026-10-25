# Candidate PGLite contract qualification

Candidate source baseline: `d13aa742fd68b71bfd6c98be3dda5813791f1d6c` (`0.51.0.0`).
The maintenance branch deliberately retains that exact baseline under the
operator's isolated-worktree exception; unrelated upstream changes are excluded.

The focused `test/deployment-contract-qualification.test.ts` uses the actual
candidate `PGLiteEngine`, native `dispatchToolCall`, managed writer activation,
verified local CLI registration, disk journal, page/version tables and canonical
filesystem publication. It contains no fake engine, OAuth endpoint, provider,
database URL or production data. Temporary database and canonical paths belong
to the test directory. All examples and content markers are synthetic.

## Assertions

| Scenario | Required evidence |
| --- | --- |
| Create and conditional update | Absent page/file before create; exact body and returned revision in real page, canonical file and committed principal-bound journal; update changes revision and retains prior content/revision in history |
| Create collision and stale revision | Native conflict, terminal conflict journal, unchanged page/revision/file/history |
| Exact same-key replay | Original committed revision/journal and unchanged page/file/history |
| Same key, changed body/precondition | Native `idempotency_conflict`; original committed journal and page/file/history remain unchanged |
| Two in-flight same-revision submissions | Exactly one committed winner and one revision conflict; winner's body/revision/file, one prior-version snapshot, terminal journal for both UUIDs |
| Discarded response and graceful reopen | Fault raised only after actual commit/page/file/journal verification; disk close/reopen retains original status/replay revision and unchanged history |

Returning `disabled`, acceptance-only or an unbacked success envelope cannot
satisfy the positive tests. Mutation evidence is read independently from the
actual database and canonical file, rather than inferred from an exit code,
receipt alone or page existence alone.

## Execution evidence

Executed on 2026-10-25 in the supervisor's Linux qualification launcher. It
copies Git-listed source, mounts frozen dependencies read-only, and supplies a
private Bun runtime, filesystem, home, temporary database and network namespace.
The operator home, production configuration and credentials are not mounted;
network egress is unavailable. The launcher was supplied and its isolation probe
verified by the supervisor. No engine or dependency installation ran on the host.

| Check | Command inside sandbox | Result | Evidence run directory |
| --- | --- | --- | --- |
| Focused contract suite | `/toolchain/bun test test/deployment-contract-qualification.test.ts` | **6 passed, 0 failed, 166 assertions**; 17.83 seconds | `candidate-qogq8nej` |
| TypeScript | `/toolchain/bun node_modules/typescript/bin/tsc --noEmit` | Exit 0 | `candidate-rxjcuazb` |
| Focused test-isolation guard | `bash scripts/check-test-isolation.sh test/deployment-contract-qualification.test.ts` with exported `awk` function calling `/usr/bin/mawk` | Exit 0; one new test file scanned | `candidate-1tsvv_6y` |

Runtime: Bun **1.3.14** (`0d9b296a`). The suite cold-initialized the actual candidate
schema at v159, applying 154 migrations. The tested fixture SHA256 is
`869becd67d863c71ccb9de53414fc1c6666f6db169f1153954f4483897cfdde5`.
The candidate source baseline remained the exact commit above; production source
was not patched by this qualification slice. Each evidence directory retains
`source-manifest.json`, `invocation.json`, `output.log` and `exit-code.txt` in the
supervisor's private qualification evidence root.

The first suite attempt (`candidate-gyac5g1t`) failed all six cases because the
new harness incorrectly queried a journal `revision` column. The actual candidate
stores the revision in `outcome`; correcting the test query to
`outcome->>'revision'` produced the passing result above. This was a harness
defect, not an engine failure, and its failed output is retained.

An initial shell-guard attempt exited 127 because private `/etc` omitted the
system awk alternatives link (`candidate-5uev2hnv`). Calling concrete `mawk`
allowed the unchanged guard to run (`candidate-4qphs87w`), but the whole-tree scan
reported 44 historical false failures: the Windows checkout's existing allowlist
has CRLF lines while the exact Git blob has LF; shell whole-line matching retains
the CR. The new qualification test was not among those failures. No unrelated
source or allowlist was changed. The focused guard passed as recorded above;
the whole-tree guard is not claimed passed. The supervisor subsequently added
the private awk alternatives link to the launcher without mounting host `/etc`.

## Scope limits

These are local candidate-contract tests, not deployment approval. The concurrent
case has two overlapping submissions using one PGLite engine/driver; it does not
qualify independent PostgreSQL sessions, a pooler or RLS. The lost-response seam
discards a completed native dispatch result in process; it does not simulate TCP
loss or test the Python conditional writer. Graceful disk close/reopen does not
prove process-death, host/power-loss, backup/restore or acknowledged-write RPO.

Real OAuth principals/revocation, TLS routing/brain identity, forced-write policy,
source-conditional durable tags/links, aggregate recovery/cursor integration and
the patched deployment artifact remain separate qualification gates. This test
does not change production activation, service settings or credentials.

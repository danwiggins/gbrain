# Same-schema native recovery work in progress

The base is qualified source b690777d657cb2982acdd3368814e6571e6badc9,
schema 159. Current work contains a closed source-derived inventory and native
read-only catalog capture/metadata validation and a low-level full row-image
capture with private backup framing. It does not publish a qualified export, import, activate serving, replay a
request, initialize recovery state, or qualify G5. No production data belongs
in this repository or its tests.

All 80 source-censused tables are represented, including fact/maintenance,
autopilot jobs/artifacts, permanent request/effect history, identity, permissions,
and checkpoints. Class membership grants no omission of caches or derived data.
Missing/unknown storage refuses the entire inventory. This candidate census
still needs comparison against actual schema159 catalogs on both engines;
source parsing alone is not live schema qualification. The catalog reader also
records non-system provider/extension storage, ownership, types, functions,
ACLs and policies. The 104-table all-schema restore inventory is not the same
scope as the engine-only source list; materialized/foreign relations and
sequences remain explicit. No provider data is silently omitted or authorized.
External blobs and
tombstones require actual per-record inventories, not empty declarations.

Next source steps are qualified native export boundaries, exact row-image import into
a separately restored/fenced target with before-image checks, current auth and
revocation overlays, and real older159/newer-cursor reconciliation. Original row
IDs, source incarnations, revisions, journal IDs, UUID keys, outcomes and history
must remain exact. Ordinary API resubmission would generate different revisions
and is not recovery. Missing compacted/GC material or unknown pending outcomes
keeps serving fenced. No old145 rollback is allowed after an acknowledged write.

Row capture uses one ordered native `TYPE::text` value per column inside a JSON
string/null array. It validates this envelope without re-encoding row values,
casting a
whole row to JSONB, select only newer sequence IDs, or deduplicate equal rows.
This retains JSON-column whitespace/duplicate keys, bigint/numeric precision,
bytea and microsecond timestamp text. Native round-trip testing is still needed.
`ONLY` captures partition/inheritance storage once per physical table; provider
tables and materialized views remain explicit. Foreign tables currently refuse
because their remote snapshot consistency has no qualified adapter. RLS-filtered
reads refuse rather than exporting a role-visible subset.

The row reader rechecks actual read-only/RR state, snapshot, schema, brain and
UTF8 encoding. It requires empty private caller-owned POSIX staging, writes
bounded 0600 streams, and preserves failed partial captures. Sequence values are
separate because they are not MVCC: these reads do not prove writer quiescence.
`createNativeRecoveryCapture` establishes its own direct-route read-only RR
transaction, verifies the independently expected brain/schema fingerprint,
captures all row-bearing catalog relations, and uses the existing private
checksum/size/path-bounded backup container. It records producer expectations
as caller-supplied, unqualified expectations. Neither the archive nor a journal
min/max/count is a no-gap, last-acknowledgement or artifact-authenticity proof.
No importer may treat this capture as a qualified or authenticated recovery
package. External assets, pending-family closure, producer quiescence and
concurrent-DDL exclusion are still unqualified prerequisites.

The new tests are pure metadata/encoding checks. They have not executed at this checkpoint;
Ubuntu/native execution remains separately scheduled. The inventory supplies no
row mutation, credential or administration capability. The fixed
catalog SQL requires an actual read-only repeatable-read transaction and has
not executed at this checkpoint.

The explicit first native lane is `qualification/recovery/run-capture.ts`, with
the immutable executed source commit supplied as its argument by the launcher.
It runs whole-source and fixture typechecks, all three pure recovery test files,
then four complete synthetic PGLite tests. The native setup uses the real
operator engine factory, journal admission, claim and coordinator commit. Its
separate provider codec table covers raw JSON duplicate keys, bigint/numeric,
bytea and microsecond timestamps. A deliberately deleted synthetic journal row
is a corruption arrangement, never an approved receipt-retention operation.
The lane must expose that absence in full before/after images and continues to
mark every package unqualified/fenced. Archive truncation and tampering, wrong
expected brain/schema, and cross-transaction capture all have negative checks.
This lane has not executed; its results cannot qualify restoration or G5.

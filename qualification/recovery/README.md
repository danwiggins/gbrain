# Same-schema native recovery work in progress

The base is qualified source b690777d657cb2982acdd3368814e6571e6badc9,
schema 159. This first checkpoint contains only a closed source-derived inventory
and metadata validation. It does not export, import, activate serving, replay a
request, initialize recovery state, or qualify G5. No production data belongs
in this repository or its tests.

All 80 source-censused tables are represented, including fact/maintenance,
autopilot jobs/artifacts, permanent request/effect history, identity, permissions,
and checkpoints. Class membership grants no omission of caches or derived data.
Missing/unknown storage refuses the entire inventory. This candidate census
still needs comparison against actual schema159 catalogs on both engines;
source parsing alone is not live schema qualification. External blobs and
tombstones require actual per-record inventories, not empty declarations.

Next source steps are secure native export packages, exact row-image import into
a separately restored/fenced target with before-image checks, current auth and
revocation overlays, and real older159/newer-cursor reconciliation. Original row
IDs, source incarnations, revisions, journal IDs, UUID keys, outcomes and history
must remain exact. Ordinary API resubmission would generate different revisions
and is not recovery. Missing compacted/GC material or unknown pending outcomes
keeps serving fenced. No old145 rollback is allowed after an acknowledged write.

The new tests are pure metadata checks. They have not executed at this checkpoint;
Ubuntu/native execution remains separately scheduled. The inventory supplies no
raw SQL, filesystem, credential or administration capability.

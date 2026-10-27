# Native retention backend qualification

This fixture is source-only and synthetic. It qualifies the reviewed retention
runtime through the separately reviewed `synthetic-retention-window-v1` runner.
It does not qualify a compiled artifact, production service privileges, RLS,
concurrent migrations, disaster recovery, or the entire native CI suite.

The database helper is copied byte-for-byte from the already reviewed B2 native
backend fixture. It validates both private endpoints, checks the fresh database
and actual role before schema initialization, and observes actual backend PIDs
and `pg_blocking_pids` during transactions. It never adopts an existing brain.

Required evidence includes all 14 source-owned incoming FK arms, both reference
insertion/deletion orderings, unchanged retained rows, a real positive deletion,
cursor-lock contention and deletion/progress rollback. The protected loader is
checked independently by the native test. Output bounds do not establish query
work bounds: actual catalog/index definitions, cardinalities, execution plans,
buffers and elapsed times are retained separately for reference probes.

No backend fixture has executed yet. The follow-up PGLite RED and GREEN archives
remain frozen and separate. The original failure and historical regression
results remain unchanged.

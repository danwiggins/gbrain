# Conservative generic job retention design

Status: source implementation and tests are present but unexecuted. The test-only RED source3c6e702383bfbe58d6f740842a5b913fcd9c9b63 remains independently preserved; its runtime is exactlyeddea. No repaired-source approved deletion, graph invariants, catalog behavior or caller continuation has been qualified yet. See RETENTION_REPAIR_CHECKPOINT.md for the implemented scope and explicit pending gates.

The two real consumers are src/commands/jobs.ts (numeric dry-run display; manual deletion already refused) and src/core/retention-maintenance.ts (existing automatic receipt-history capability). Keep prune's Promise<number> contract. An additive internal pruneWithReport returns the selected/deleted count and excluded reason counts; maintenance and CLI consume that report so retained work is visible. A held policy stays held, and no new operation, flag or grant enables deletion.

Every selected candidate is counted once, with precedence: private domain; malformed or unsupported original authority; changed state/age/identity; connected job; attachment; dependent history. SQL NULL legacy and unknown terminal authority remain retained for explicit review. Success counts use strict decimal integer parsing and fail closed on missing, negative, imprecise or malformed driver values. Eligible and deleted counts remain distinct; dry-run uses the same eligibility classifier while returning zero actual deletions.

For actual deletion, capture only required candidate metadata, classify private/unreviewed inputs before row locks, lock the eligible original IDs in ascending order, then recheck current status, cutoff, exact queue/authority and all relationships in a fresh statement. Hold these row locks through deletion. Any incoming or outgoing job ownership relationship excludes the candidate, regardless of the related row's authority/status. Any other incoming history reference also excludes it. Attachments remain separately held. The final DELETE must use the same exact eligible IDs and original tuples. No private or unknown row is retagged or adopted, and explicit graph controls remain all-or-nothing.

The reviewed source-owned FK census below is derived from schema.sql, pglite-schema.ts and migrate.ts at the preserved candidate. It is checked against live pg_catalog before any deletion. Compare schema/table/column, referenced id column, single-column shape and delete action; do not depend on generated constraint-name spelling. Missing, unknown, malformed or composite relationships fail closed rather than automatically acquiring a new lifecycle policy. Catalog enumeration detects unsupported relationships; it does not authorize them. All dependent rows in this list remain held by this first repair.

| Referencing table | Referencing column | Action | Exclusion |
| --- | --- | --- | --- |
| minion_jobs | parent_job_id | SET NULL | connected job |
| minion_jobs | budget_owner_job_id | SET NULL | connected job |
| minion_jobs | private_queue_owner_job_id | SET NULL | connected job |
| minion_inbox | job_id | CASCADE | dependent history |
| minion_attachments | job_id | CASCADE | attachment |
| subagent_messages | job_id | CASCADE | dependent history |
| subagent_tool_executions | job_id | CASCADE | dependent history |
| subagent_rate_leases | owner_job_id | CASCADE | dependent history |
| mcp_spend_reservations | job_id | SET NULL | dependent history |
| minion_lease_pressure_log | job_id | SET NULL | dependent history |
| minion_budget_log | job_id | SET NULL | dependent history |
| minion_self_fix_log | parent_id | SET NULL | dependent history |
| minion_self_fix_log | child_id | SET NULL | dependent history |
| migration_impact_log | job_id | SET NULL | dependent history |

Qualification requires schema migrations to remain quiescent. Row locks protect incoming FK insertion against the final eligibility check; they do not prove that a concurrently introduced FK cannot escape an earlier catalog snapshot. The catalog-census versus concurrent-DDL race must be investigated and qualified before making an arbitrary future-schema safety claim. This proposal adds no broad table lock that stalls workers and does not permit concurrent schema migration by inference.

Required verification includes the actual synthetic approved-window RED; a corresponding repaired positive/negative matrix; observed PostgreSQL and transaction-pooler contention where child/reference insertion and prune overlap; authority/status/queue transfer refusal; dry-run versus actual eligibility parity; all14 live relationships; held dependent audit/transcript rows; strict malformed catalog/count adapters; and unchanged affected retention/CLI/queue files. The existing policy fixture maps namespace uid0 to an unprivileged host account and does not prove production root/service separation. No full CI, automatic coexistence or production gate passes follow from this design.

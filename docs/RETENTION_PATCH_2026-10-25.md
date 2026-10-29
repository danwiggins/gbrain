# Retention patch inventory and qualification limits

This is an isolated engine patch based on `d13aa742fd68b71bfd6c98be3dda5813791f1d6c`.
It has not been deployed. Existing installations keep their existing behavior until
this exact patched artifact is qualified and deployed; this document does not pause
production maintenance or approve a production retention duration.

**Say to your agent:** *"Show whether irreversible maintenance is held, and keep my recoverable history."* The agent inspects the retention result; it cannot authorize a purge.

## Operator policy

The fixed POSIX policy path is `/etc/gbrain/retention-policy.json`. The engine does
not consult a DB config value, source frontmatter, environment override, job payload
or CLI flag for retention authority. The file and every ancestor must be root-owned,
non-symlinked and not group/world writable. The file must be a regular single-link
file, at most 64 KiB. Deployment must run the engine and ordinary services without
root ownership privileges. Content principals cannot write this file. A Windows
installation stays held until an ACL-verifying policy loader is qualified.

Missing, unreadable, malformed, unsupported or untrusted policy resolves to `hold`
with an operator-owned stderr warning. An explicit hold emits a class-specific
warning. Warnings do not echo untrusted policy text or private filesystem errors.
There is no separately governed manual irreversible operator operation in this
release: CLI, content and service callers cannot grant themselves manual purge.

A version-1 `approved-window` policy requires an approval record, approver, approval
time, and a positive integer hour duration plus named backup/recovery dependency for
each approved class. Omitted classes remain held. Source deletion requires both
source and page/version windows and uses the longer duration. The policy records
the backup dependency; validation of the backup itself belongs to operator approval
and production recovery qualification. It is not fabricated by this parser.

`test/fixtures/retention-approved-window.json` is a synthetic 96-hour approval with
synthetic backup dependencies. It authorizes isolated fixture tests only. The
qualification launcher mounts it inside a private namespace; it does not modify the
host policy. Namespace UID mapping tests the loader's root-ownership checks, not
production separation between root, engine UID, and service UIDs.

## Destructive surface inventory

| Entry or data class | Actual boundary and disposition |
| --- | --- |
| Scheduled `dream`, cycle and autopilot purge | `cycle.ts:runPhasePurge` delegates to `retention-maintenance.ts:runRetentionPurge`; records `retention-held`, and other phases keep running. |
| Fanout and queued global maintenance | `autopilot-fanout.ts` queues `autopilot-global-maintenance`; its registered `jobs.ts` handler calls the same cycle. No separate deletion exists in the dispatcher. |
| Queued `purge` job | `jobs.ts:registerBuiltinHandlers` calls the same retention runner; job-supplied TTL/policy cannot override operator policy; dry-run remains non-destructive. |
| Deleted pages, versions and page FK dependents | Both engines' `purgeDeletedPages` require a current approved page window and engine maintenance context. Strict `deleted_at < now() - duration` uses the DB clock. No fallback to 72h. |
| Single/batch hard page deletes | Both engines' `deletePage` and `deletePages` refuse manual irreversible deletion. Managed `page-prepare.ts` also validates purge parameters before artifact removal. Pending old purge cannot publish. |
| CLI and transport purge | `commands/pages.ts`, `ops/pages.ts:purge_deleted_pages`, and `persistence/purge-params.ts` deny actual manual purge, including trusted local CLI. Read-only page preview remains available. |
| Source archive expiry / cascading history | `destructive-guard.ts:purgeExpiredSources` requires maintenance authority and the effective approved source/page duration; selection and metadata DELETE recheck archive age. Physical clone directories are retained independently of source/page approvals. Managed lifecycle rechecks before publication. |
| Source remove/purge aliases | `commands/sources.ts`, `sources-ops.ts:removeSource`, and `persistence/source-lifecycle.ts` refuse manual irreversible removal before credential/filesystem teardown. Existing terminal source receipts remain queryable. |
| Source clone replacement and old checkout | Direct and lifecycle managed reclone refuse replacement; legacy reclone preserves existing paths. Pre-patch committed aside cleanup records a permanent retained artifact with hash/physical/owner identity; it releases the active writer fence while keeping measured retained bytes plus bounded metadata charged and releasing unused staging budget. Restart cannot charge or release it twice. |
| Clone orphan sweep | Previous automatic `.tmp` clone deletion is removed from purge. Unclassified artifacts remain held, including under an otherwise approved policy. |
| Provider reconcile and webhook deletions | `github-source.ts` and `google/google-source.ts` use `softDeletePages`, retain physical source files, and keep the rest of sync running. Native transcript overlap replacement uses `softDeletePage`. |
| Native connector conversation spool | `connectors/spool.ts:removeSpool/pruneSpool` hold raw provider source by default and require a positive source-content age window before deleting. |
| Transcript corpus, ledger and sidecars | `commands/hook.ts:gcOldFiles` and `context/corpus-segments.ts:gcCorpusArtifacts` hold by default; approved source-content windows include orphan sidecars and temporary corpus files. |
| DB and filesystem resume checkpoints | `op-checkpoint.ts:purgeStaleCheckpoints` requires maintenance context and class duration. Brainstorm and skillopt TTL collectors hold by default and never shorten an approved duration. |
| Durable page receipt compaction | `persistence/journal.ts:compactWriteReceipts` retains intent/error/history under hold; approved compaction cannot shorten the class duration. Permanent request IDs/outcomes remain retained as before. |
| Minion terminal job history and attachments | `minions/queue.ts` holds prune by default, denies manual job/attachment deletion, and retains rows despite content-supplied `remove_on_complete`/`remove_on_fail`; CLI prune is denied and the primitive requires engine automatic context. The retention runner uses at least the approved duration. Jobs carrying attachments remain held until their source artifacts have a qualified expiry path. |
| Volunteer telemetry (`context_volunteer_events`) | Class `volunteer-telemetry`. `context/volunteer-events.ts:purgeVolunteerEventsOlderThanHours` runs only inside `runRetentionPurge` with the approved class window; held by default, and the `volunteer_retention` doctor check reports the growth. Owner-approved window (2026-10-29): 2160 h (the legacy 90 days). It is not an engine default: retention stays held until the operator writes it into the root-owned policy file (see `qualification/volunteer/README.md`). |
| Retry and lock-renewal audit history | Both audit TTL collectors hold by default and cannot shorten approved audit-history duration. |
| Whole-brain uninstall | `commands/bootstrap.ts` and `core/bootstrap/uninstall.ts` deny `--delete-brain` / `deleteBrain: true` before harness teardown or filesystem deletion, including `--yes`. |
| Engine migration target reset | The raw pages/facts/simple-table reset operations in `commands/migrate-engine.ts` are fenced pending a separately governed operator migration/recovery operation. Source is preserved. |
| Install/version migration orchestrator | `commands/migrations/index.ts` is a registry, not a deletion handler. Listed migrations perform versioned transformations; they do not run the removed 72h retention sweep. |
| Bootstrap probe pages | `bootstrap/verify.ts` cleans up by reversible tombstones, rather than bypassing the hard-delete boundary. |

## Operational cleanup classification

The following remain outside the retained knowledge/recovery set and keep running:

- Query/vector/traversal caches, transient OAuth tokens/codes, expired execution/rate
  leases, and cycle/native lock files contain no sole canonical knowledge or restore
  history. Their deletion releases operational resources; canonical pages and retained
  versions are independent.
- Projection reconciliation (chunks, extracted takes/facts, aliases and duplicate
  derived timeline/link rows) rebuilds from canonical pages/fences and versions; it
  is not page/version retention. Historical schema migrations removing exact duplicate
  projections have the same classification.
- Completed publication staging is removed only after verified bytes/identity and
  completion/recovery checks. Its before/after recovery record is cleared only after
  terminal commitment or verified restoration; canonical page versions and permanent
  receipts remain. An unresolved recovery record is not expired by age. Topology old
  checkout bytes remain held with a permanent terminal receipt reference and measured charged
  recovery capacity; unused clone staging budget is released atomically. Committed replacement roots become active; retaining an old copy
  does not leave the writer in recovery forever. Diagnostics report retained artifact
  count and reserved bytes separately from active recovery, without private paths.
- PGLite reinit preserves the old database through `backupUnmanagedPglite` and refuses managed datastores; it is not an irreversible retention purge.
- Successful checkpoint clear removes resume bookkeeping only after the operation
  has committed its durable result. Failed/incomplete checkpoint TTL deletion is held.
- Backup archive/snapshot staging is removed only after archive publication or while
  abandoning an uncommitted temporary export; existing backup archives are not rotated
  away by this patch. Harness install rollback files are configuration repair artifacts,
  not brain knowledge backups.

This inventory is source-level coverage of the pinned engine. Direct database
credentials or arbitrary native filesystem/code execution remain operator powers,
not content/service capabilities; OS and deployment credential separation still
require qualification. It does not claim PostgreSQL runtime parity, a production
backup/restore drill, production UID separation, TLS cutover, or capacity sizing.
Retained spool/history can increase disk and journal usage; capacity alarms and the
operator-approved duration remain deployment gates.

## Evidence

Tests run only through the approved no-network, no-production-config Linux launcher
with private Bun 1.3.14 and copied source. Initial real-engine hold/restart tests passed
3/3 (37 assertions), and the expanded hold/path suite passed 7/7 (60 assertions).
The synthetic mounted approval suite passed its initial page boundary checks; the
final evidence manifest records the final non-default-duration rerun. No result is a
production approval. Exact final source hashes and run logs are owned by the parent
qualification record, not by an old candidate smoke result.

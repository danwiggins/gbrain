# Volunteer telemetry approved-window lane (E1, E2)

`approved-window.qualification.ts` needs a mounted operator policy, so its
`.qualification.ts` suffix keeps it out of ordinary `bun test` discovery (where
the default hold applies). Run it by exact `./` path, separately from the hold
suite, inside the isolated Docker qualification sandbox with
`--retention-policy-fixture test/fixtures/volunteer-retention-approved.json`
(bound read-only at `/etc/gbrain/retention-policy.json`, container UID 0):

```
bun x --no-install tsc --noEmit -p qualification/volunteer/tsconfig.json
bun test --timeout=60000 ./qualification/volunteer/approved-window.qualification.ts
```

PostgreSQL: add `/usr/bin/env GBRAIN_TEST_E1_BACKEND=postgres` in front of the
`bun test` argv (fresh database next to `qualification-postgres` only).

A missing policy is a failure, never a skip. The fixture approves only the
`volunteer-telemetry` class, at the owner-approved window (2160 h), on
disposable databases. Its approval record is synthetic: the fixture is not a
production authorization.

## Owner-approved production window (2026-10-29)

The owner approved a `volunteer-telemetry` window of **2160 h** (the legacy
90-day TTL that older engines applied automatically;
`VOLUNTEER_TELEMETRY_OWNER_APPROVED_HOURS`). The engine default is still
**hold**: nothing in the engine, config, database or environment applies the
window. Expiry starts only after the operator writes the window into the
root-owned policy file `/etc/gbrain/retention-policy.json` (cutover step B8).
Until then `gbrain doctor` (`volunteer_retention`) names the approved window as
not yet written and reports the held rows.

The policy file holds every class. A file that lists only this class keeps all
other classes held. Merge this entry into the file the operator writes at B8
(the approval fields are the operator's to fill; do not copy the synthetic
fixture's record):

```json
{
  "version": 1,
  "state": "approved-window",
  "approval": { "record": "<owner approval record>", "approvedBy": "<owner>", "approvedAt": "<ISO-8601 time>" },
  "classes": {
    "volunteer-telemetry": { "hours": 2160, "backupRecoveryDependency": "<named backup/recovery dependency>" }
  }
}
```

After writing it: `gbrain doctor` reports `context_volunteer_events approved
window 2160h`; the next purge phase deletes rows strictly older than 2160 h.

### B8 checklist note: growth while held

Since E2 the ordinary runtime records volunteer events again (remote
source-scoped `volunteer_context` calls and hook deliveries included), so under
hold `context_volunteer_events` grows until the window is written. Growth is
bounded per process by `VOLUNTEER_EVENT_CAPS` (`context/volunteer-events.ts`):
at most 600 rows per (source, session) and 6,000 rows per source per hour;
rows over a cap are dropped with a `recording_capped` warning. The caps live
in process memory: they bound a long-lived `gbrain serve`, but they bound
nothing for short-lived processes (each hook invocation or CLI run starts with
fresh budgets), so they are not a growth limit for hook traffic. At B8: check
`gbrain doctor` `volunteer_retention` (row count, oldest age) before and after
writing the window, and write the window in the same change window as the
cutover rather than leaving the class held.

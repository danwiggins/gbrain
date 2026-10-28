# Volunteer telemetry approved-window lane (E1)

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
`volunteer-telemetry` class (96 h) on disposable databases. It is not a
production retention decision; the production window is the owner's.

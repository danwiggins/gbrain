# Native HTTP and actual wrapper qualification

These synthetic tests execute the native CLI, native client registration, actual
`serve --http`, `/token` client-credentials grant and authenticated `/mcp` calls.
They do not inject `AuthInfo` or replace the engine with a protocol fixture.

The runtime base for the first receipts was
`26713f9c3e752499d58c1d72492f514ae0af57aa`, descended from the approved
`d13aa742fd68b71bfd6c98be3dda5813791f1d6c` pin. No upstream integration was
performed. Later runtime or package changes require the same tests again.

## Composed artifact qualification

The completed HTTP matrix used the same retained Linux executable in every
backend. Runtime source commit:
`1fb8b5f3e260dceed4387768a02a08d075b21324`; source tree:
`33453b5cbb42d062024e4663c760c6da162df470`; raw source archive SHA-256:
`a7226e4ceb41054fc13058d37092f004855757f9f9ac3228fff4bedfaa31210e`.
Package/runtime version is `0.51.0.9001`. Executable SHA-256:
`44d4024333ce4dfde933a83e107a1a28de53d0071692f5dc2c9cd750e3d1a669`.

| Backend and scope | Evidence run | Result |
| --- | --- | --- |
| PGLite native HTTP plus actual Python/TLS conditional writer | `candidate-am8mux8l` | 2 passed, 563 Bun assertions plus Python assertions, 38.69 s |
| Native HTTP on real PostgreSQL | `orgbrain-qual-30fec6985885` | 1 passed, 552 assertions, 14.12 s |
| Native HTTP through transaction-mode PgBouncer | `orgbrain-qual-3a43d1bbc146` | 1 passed, 552 assertions, 14.26 s |

Every test executed; no skip or helper-injected authentication was used. Native
activation, native client registration and native HTTP service startup used
`/work/bin/gbrain`. The runtime output independently hashed the loaded executable.
All three backends exercised the generated 24 admin / 28 write / 14 local-only
negative operation matrices, separate positive controls, scalar write versus
federated read grants, CAS, exact replay, forced/malformed-force denial, settings
and alternate-ingress denial, revocation and retained actor/request/source/revision
history. The Python transport, canonical SQLite store and private POSIX cache
were qualified against PGLite; Python-over-PostgreSQL is not claimed.

The PGLite build used private Bun 1.3.14, executable toolchain SHA-256
`9fd36f87e4b90b07632b987a2e4ec81ca15a62c81bf983190cea6d715be2ad74`,
and canonical `bun run build` within the mandatory bubblewrap launcher. The
retained executable was copied once to a digest-named qualification directory.
The Docker runner's `--qualified-binary` input validated the adjacent build
manifest against source commit, tree, raw archive and binary digests before
creating any resources, then mounted those exact bytes read-only. No rebuild
occurred in either final PostgreSQL run.

Docker evidence is under
`C:/Users/Dan/scratchpad/engine-postgres-qualification/`. Both final invocation
records contain `network_internal=true`, `host_ports=[]`, `storage=memory`,
`cleanup_errors=[]`, `final_exit_code=0` and `production_gates_passed=[]`.
The disposable containers, networks and volumes were removed by their owning
launchers. These are SQL/protocol/process qualifications, not power-loss,
production restoration, UID separation or cutover approvals.

## Initial executed receipts

| Scope | Engine source commit | Wrapper source commit | Evidence run | Result |
| --- | --- | --- | --- | --- |
| Native HTTP authorization and retained audit | `d02c34f2426f1913395740ce73890a955d6b459a` | launcher only | `candidate-_m34n9y9` | 1 passed, 548 assertions, 17.63 s |
| Actual Python transport and writer | `70a2bd59d7f7e1df72b9654b51625dd0f6c7f85b` | `6294257d52e2e28cc8289957b27c214df6f7a513` | `candidate-hwjwdewg` | 1 passed, 11 Bun assertions plus Python assertions, 11.71 s |

Evidence directories are under
`/home/floridastyle/gbrain-candidate-qualification/runs/`. Each contains the
executed command, exact raw-blob source manifest, archive and private Bun hashes,
full output and exit code. Cross-stack runs additionally retain the wrapper
archive hash and wrapper source manifest. Failed exploratory runs remain
historical receipts; they are not successful qualifications.

## Native authorization coverage

`qualification/http/multiuser-http-qualification.serial.test.ts` registers two distinct
content principals, a separate synthetic operator and a separate four-operation
service principal through native CLI commands before service startup. It then
mints every token over the real `/token` endpoint.

The exact operation registry generates the negative matrix. The first receipt
covered all 24 non-local admin operations for a read/write token, all 28 non-local
write operations for a read token, and all 14 local-only operations over HTTP.
The output retains the actual operation names. Positive controls include native
`get_stats` for the operator and `whoami` for the read token. This is HTTP
authorization evidence, rather than a source-code or helper-dispatch assertion.

The test also covers admin/API-key/grant/TTL endpoint denial, disabled `/ingest`
and `/webhooks/github`, default-source writes versus neighboring-source
federated reads, create and conditional overwrite by distinct authenticated
principals, stale CAS, immutable intent reuse, the same request UUID in different
principal namespaces, exact replay, malformed force values and forced writes
from all three scopes, foreign receipt denial and retained version history.
Revocation uses a separate synthetic admin login. Previously minted bearer
requests and new token issuance fail with HTTP 401 within 60 seconds. After
shutdown, a read-only native database inspection proves retained principal,
source, operation, target and revision attribution for three committed requests.

## Actual Python/native integration

`qualification/http/multiuser-http-crossstack.serial.test.ts` requires the read-only
`/wrapper` mount supplied by the launcher. Absence fails the test; it is never a
skip. The wrapper fixture is
`ops/qualification/native_http_client.py` in the wrapper repository.

The Python fixture starts a transparent synthetic TLS frontend using an ephemeral
localhost certificate and calls the real `OAuthMcpTransport`. CA, hostname and
certificate-pin verification stay enabled. A wrong pin fails before any HTTP
request or OAuth credential reaches the frontend. The frontend forwards native
requests and responses without synthesizing OAuth tokens, MCP payloads or
persistence receipts.

Two service principals have the exact native grant
`whoami,put_page,get_write_request,list_write_requests`, read/write scopes,
`source_id=default`, `federated_read=[default]` and an explicitly approved
source-only null prefix fence. An unrestricted native client returns
`allowed_operations=null`, which this wrapper deliberately rejects; operators
must apply the explicit service grant with native `auth rescope-client
--allowed-operations`.

The fixture creates an actual `AtlasControlPlane`, schema-managed SQLite store,
private POSIX `IntentCache` and conditional writer. It exercises create, another
principal's conditional overwrite, stale conflict, receipt ownership, immutable
local intent, replay and status. A connection is dropped only after the actual
native server has returned the committed mutation. The writer reports unknown,
then resumes the same UUID and immutable input to the original revision.
Revocation blocks that service while the second identity remains usable. A final
native read-only audit proves all three receipts and overwritten page history
remain after revocation.

## Repeat

These suites live outside ordinary unit/E2E discovery because they require the
mandatory isolated launcher. They are explicitly invoked and contain no skip
gates. A missing wrapper mount fails cross-stack qualification before startup.

Read the wrapper repository's `ops/qualification/README.md`. Export both selected
committed repositories with `stage_engine_source.py --committed`; that exports
raw Git blobs rather than newline-transformed Windows checkout bytes. Run only
through the mandatory private Bun 1.3.14/bubblewrap launcher:

```powershell
wsl -d Ubuntu -- python3 /mnt/c/Users/Dan/org-brain-multiuser-impl/ops/qualification/engine_sandbox.py --source /mnt/c/Users/Dan/gbrain-http-qualification --archive /mnt/c/Users/Dan/scratchpad/gbrain-http-qualification.tar --wrapper-archive /mnt/c/Users/Dan/scratchpad/org-brain-crossstack.tar -- /toolchain/bun test qualification/http/multiuser-http-qualification.serial.test.ts qualification/http/multiuser-http-crossstack.serial.test.ts
```

The native HTTP suite also accepts explicit `GBRAIN_TEST_HTTP_BACKEND=postgres`
or `pooler`, paired with `GBRAIN_TEST_HTTP_DATABASE_URL`. Requested database modes
have no PGLite fallback: they verify the saved native configuration and `/health`
engine identity. The only accepted URLs are the approved Docker runner's exact
synthetic `postgres:qualification-only` credentials, database
`gbrain_qualification_test`, and host `qualification-postgres` or
`qualification-pooler` respectively. Direct-pool bypass is disabled. Each mode
requires a fresh disposable runner database; do not substitute an existing one.
Run through `docker_engine_sandbox.py` with its pinned images, private internal
network and no published host ports. The Python/TLS fixture remains PGLite-only.

Both suites explicitly activate managed persistence through native
`sources writer activate --confirm-quiesced --json` in their new synthetic
installation before service startup. Fixture preparation is operator lifecycle,
not authority available to content OAuth principals.

`GBRAIN_TEST_HTTP_EXECUTABLE=/work/bin/gbrain` explicitly selects a compiled
artifact for all native CLI and server subprocesses. Other paths, a missing file
or a symlink fail before startup. There is no PATH search or source fallback.
The result records the selected executable and its SHA-256. Without that explicit
option, the suite records the private Bun executable digest and executes source.
Build the compiled artifact from the same source archive in the same isolated
run before selecting it. Production artifact qualification requires the composed
runtime source and final artifact digest, rather than any earlier source-mode
receipt.

Dependency preparation and the isolation probe are separate commands; do not
mount wrapper source during either. Normal execution has loopback only, private
home/environment/process namespaces, read-only dependencies and no production
paths or credentials. Do not substitute direct engine execution when isolation
fails.

## Exploratory receipt disposition

`orgbrain-qual-94b77643ae7b` executed the raw archive from
`0d42810e67b5cab36efeca29fb2207f1d0c98ad9` and reached 551 successful native
HTTP/PostgreSQL assertions. Its invocation was mistakenly labeled with a different
source commit. The original invocation and output remain unchanged. This run is
exploratory and excluded from exact-SHA qualification; a correct composed-source
rerun is required.

`candidate-ur95ri6u` and `orgbrain-qual-e4013b9e71d4` tested the integrated
`16c8308a5411045eee9e3623aba8c4cbb5d2e09d` source. The actual Python/TLS
writer passed. Native multi-source fixture preparation correctly failed because
it had omitted required managed-persistence activation. The fixture now performs
the actual operator activation; the runtime guard was not relaxed.

## Limits

The initial successful receipts above are PGLite HTTP and actual wrapper protocol tests. The native database,
SQLite WAL and cache are under the namespace's memory-backed `/tmp`; fsync calls
and replay logic are exercised but power-loss durability is not established.
The initial PGLite receipts do not qualify PostgreSQL or transaction-pooler behavior.
The final composed matrix above adds native HTTP SQL/protocol coverage for those
backends, while these HTTP tests do not independently qualify RLS,
production TLS/DNS/firewalls, service UID separation, backup restoration,
revocation overlays, deployment activation or a soak. Production gates remain
empty. The synthetic approval's brain fingerprint is a fixture input; the native
protocol does not independently attest that deployment fingerprint.

No git-backed source is configured in these tests. Retained database
principal/request/source/revision attribution is verified. Git commit actor
trailers and commit-to-request linkage are not established, and are not an
additional rollout gate invented by this harness. No providers, production APIs,
VPS commands, production manifests or frozen specifications are used or changed.

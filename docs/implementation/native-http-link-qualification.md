# Durable links over actual authenticated HTTP

The extension in `qualification/http/link-cases.ts` is composed from runtime
base `55465fc3140f8e5577961e0bc7e5fd3565419a50`. It is called from the existing
native OAuth HTTP suite; original page/CAS/scope/revocation tests remain intact.
This document describes the new fixture scope, not a successful execution
receipt. The previous retained-artifact HTTP results do not qualify these added
cases or later runtime bytes. A fresh combined compiled-artifact run is required.

All link calls use actual native client-credentials tokens and the real `/mcp`
HTTP path. The fixture creates two additional pages with distinct explicit
request UUIDs, then verifies manual link creation, context replacement by another
content principal and exact conditional removal. It checks outgoing revision
changes and target revision stability. Stale new add/remove requests fail;
reusing an existing UUID with changed intent fails; exact original add/remove
replays retain their original revisions even after intervening context changes
and removal, without resurrecting an edge.

Negative wire cases cover missing UUIDs, omitted removal selectors, wildcard
provenance, all four reconciliation-managed provenances, an inaccessible foreign
endpoint, a federated-readable but unwritable endpoint, and explicit foreign
write routing. Refusals must preserve page/edge state. The final native database
audit checks that refused UUIDs were not admitted.

Origin-owned edge refusal needs a distinct bootstrap arrangement because ordinary
remote clients correctly cannot manufacture an origin-owned edge. Before HTTP
starts, `seedSyntheticOriginOwnedLink` opens an explicitly operator-owned native
engine against the already selected synthetic datastore. PGLite paths must stay
below that test's private `.gbrain`; PostgreSQL URLs must match the existing exact
private runner allowlist. A guarded operator transaction seeds a default-source
from/to pair and a neighboring-source origin, preserving all three concrete
source identities. Its custom `origin-probe` relationship has a real origin page
and origin field. This arrangement proves no ordinary authority and injects no
`AuthInfo` or OAuth response.

Over HTTP, the default-only principal sees the authorized same-source edge and
context with `origin_slug`/`origin_source_id` redacted to null; the federated
principal can resolve its exact foreign origin identity. Both outgoing and
incoming reads verify that established contract. Both principals' direct
add/remove attempts must fail. The visible edge, outgoing revision and foreign
origin revision must remain unchanged. After revocation and HTTP shutdown, a
read-only native audit checks the three committed link receipts with their actual
OAuth principals, source, operation, target and retained before/after evidence;
it also verifies the protected edge remains.

The existing native HTTP backend and artifact options apply unchanged: explicit
PGLite/PostgreSQL/pooler selection, exact synthetic URL allowlist, mandatory
isolated launchers, no requested-backend fallback, and optional strict compiled
`/work/bin/gbrain` selection with executable digest. No skip gates, production
URLs, production credentials, providers, frozen specifications or compatibility
pins are added or changed.

## Pending Python/TLS backend extension

`native-database.ts` now shares the exact disposable backend allowlist between
the native HTTP and actual Python/TLS suites. The Python driver supports explicit
PostgreSQL and PgBouncer selection, verifies native saved configuration and
`/health` engine identity, and performs the same read-only native retained-receipt
audit through the selected engine. It never falls back to PGLite. The actual
Python transport, TLS frontend, SQLite store, POSIX cache, lost-ACK recovery and
revocation assertions remain unchanged.

Those new backend paths are pending execution on the final combined retained
artifact and the separately qualified package-only Python/OpenSSL/Git image.
They need a validated read-only raw wrapper archive mounted at `/wrapper`; no
production credentials or Docker socket enter the runtime. Earlier PGLite
Python results and native-only PostgreSQL results remain historical scope.

## Origin-visibility fixture correction

The first expanded HTTP run exposed an incorrect new fixture expectation: it
expected the entire authorized edge to disappear when only its origin lay
outside the principal's source grant. Existing F1 regression coverage in
`test/get-page-federated-scope.test.ts`, engine-parity coverage and the public
`Link.origin_source_id` type explicitly preserve that edge while redacting its
origin identity. The fixture now verifies both exact authorized endpoints and
context, null foreign origin fields for the restricted principal, full identity
for the federated principal, and identical outgoing/incoming observations after
both principals' protected-edge mutation refusals. No runtime visibility policy
was changed. Fresh actual HTTP verification remains required on the corrected
combined artifact.

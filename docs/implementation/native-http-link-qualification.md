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

Over HTTP, the default-only principal cannot read that foreign-origin edge; the
federated principal can read its exact origin source. Both principals' direct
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

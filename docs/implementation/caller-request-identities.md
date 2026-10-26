# Caller-owned mutation identities

This deployment requires an explicit caller UUID for every supported ordinary
page or memory mutation. `WRITE_REQUEST_PARAM.required` advertises that contract;
`requireWriteRequestId` uses the existing UUID parser and raises `invalid_params`
for missing or malformed IDs. Both page and memory submission validate before
local writer registration, journal admission, provider work or canonical effects.
Existing request/receipt identity and exact replay rules remain unchanged.

The native MCP client, local IPC delegate, capture CLI, take mutation CLI and
forget CLI now require the supplied ID. They do not allocate an ID when an
invocation omits it. `--request-id UUID` and `--request-id=UUID` remain supported.
CLI help/validation and errors tell the caller to persist the UUID **and original
intent before delivery**, then reuse both after an uncertain response. A new
intent requires a new UUID. Authentication refresh keeps the original supplied
ID. Missing IDs fail before OAuth/tool delivery or owner IPC delivery and never
invent a receipt or claim acceptance.

This requirement is not a native client intent journal. It does not establish
that a harness or human retained the ID and intent across process loss or a
restart. Onboarding must qualify that caller retention and same-principal replay;
the governed wrapper already owns its durable intent/cache workflow. Do not add
a second ad hoc intent store to native clients or claim restart durability merely
because an ID is now required. Acknowledgment loss still requires inspecting or
replaying the original retained request, not substituting a new ID.

Managed sync is different: its existing durable manifest/cursor owns request IDs
and recovery. This change preserves that generation, stored intents, terminal
receipts, unrelated entity IDs and fixture IDs. Read operations and receipt lookup
remain available; cancellation uses its existing target request ID.

`persistence-request-id-required.test.ts` exercises actual factory-created PGLite:
missing/malformed page, remember and forget IDs leave registrations, requests,
pages and facts untouched; supplied IDs replay one page/fact and conflicting reuse
fails. Native HTTP client tests verify no OAuth or tool delivery on missing IDs
and preserve supplied IDs after refresh or acknowledgment loss. CLI delegation
checks real subprocess flags, refusal before owner contact and retained raw input.
These isolated tests do not qualify production onboarding or caller restart storage.

Ordinary runtime book-mirror publication is explicitly fenced before input loading,
job/provider work or its legacy volatile publication UUID. Its low-level helper is
also fenced when passed an ordinary runtime. Enrich already has the same early
legacy-writer refusal. UUID generation retained in those trusted isolated legacy
helpers, operator topology lifecycle, journal internals and conformance fixtures
is not proof of caller persistence and is not an ordinary client exception. Such
jobs need their own reviewed durable intent/cursor qualification before activation.

The native local wire operation allowlist includes qualified add/remove links and
fact withdrawal, not just their mutation classification. Supplied IDs therefore
route to the resident owner instead of falling through to a competing PGLite open.
Native CLI `call` tests prove this real socket handoff; actual link semantics remain
covered by the separately composed durable-link engine qualification.

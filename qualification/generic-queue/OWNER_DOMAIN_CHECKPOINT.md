# Owner-index domain guard checkpoint

This source-only slice imports the exact constants-only b2ab809cc9dc5df750b88ca95ddf2bbba5eac8b4 checkpoint. It does not import the index producer, initialize a domain, register a generic authority parser, or activate coexistence. No tests have run on this slice yet.

The shared domain fence now excludes the owner queue OR owner authority kind, including inconsistent actual object tuples. Existing graph, leaf, explicit control and attachment fences inherit that fourth domain. The generic admission path refuses both exact reserved global idempotency prefixes before any database access, including an absent key. A generic caller therefore cannot occupy a future private event or domain key or retrieve an existing row by submitting its reserved key.

Retention uses the shared private-domain SQL predicate in both dry-run and actual deletion, replacing the former queue-only two-extraction-queue exception. Existing deployment retention approval and automatic-retention capability remain mandatory. The new test checks the dry-run row selection and immutability; it does not claim execution of approved deletion. The predicate excludes actual private authority objects and all reserved queues. Malformed scalar authority remains a global worker refusal; conservative treatment of malformed terminal history in automatic batch maintenance is still a separate unresolved contract.

The new six-case native fixture is explicit operator-owned synthetic arrangement, not evidence of private admission or authentication. It preserves ordinary nonreserved idempotency reuse and tests both reserved prefixes, either domain dimension, correct-token leaf refusal, complete mixed-graph refusal, attachment and inbox refusal, retention dry-run selection, and malformed actual JSONB scalar refusal. Private authority parsing stays unsupported.

Unfinished surfaces are unchanged: generic getJob/getJobs/getStats, child-completion and directed diagnostic projections, and broad automatic sweep/claim/recovery coexistence. They must receive explicit read exclusions and safe-component processing with refused counts before activation. The global unknown-authority inventory gate is deliberately unchanged and still stops automatic workers in the presence of private or malformed active jobs. A fourth-domain constant and mutation fences do not establish content secrecy or complete coexistence.

The A3 inbox repair is a separate branch and archive. This checkpoint retains the earlier inbox graph-lock implementation and must not be attributed any A3 repair result.

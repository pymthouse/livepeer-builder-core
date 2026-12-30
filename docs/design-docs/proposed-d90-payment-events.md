# D90 (proposed): Payment events travel as a thin, signed, processor-agnostic envelope

The engine's asynchronous payment events — usage rows a processor has settled, and the notices that come
with them — travel in one envelope: `{contract_version, event_id, processor, type, occurred_at,
resource_ref, data}`. A processor adapter normalizes what that processor sends into the envelope; the
receiver verifies the signature, de-duplicates on `(processor, event_id)` and answers `202` before any
handler runs. The Batteries authorization webhook stays the only synchronous check at signing (D85
point 1, as amended on 19 November 2026), and this proposal touches nothing about it.

This absorbs the D88 usage feed proposed on 1 December 2026 (below): the feed becomes the envelope's
first event family, `usage.*`, and its HMAC usage webhook becomes one verifier of the pluggable one.
D88's questions (a) to (c) are answered here; D89 is not touched.

## Questions for Mike

1. May events come from the clearinghouse in M4, which D86 point 4 left out of the first version? The
   first version is inbound only: the engine receives events. An engine that pushes events meets the
   ISS-26 bar (an outbox written with the finish, at-least-once delivery with event ids, signing,
   retries with a dead-letter path and a callback-URL allowlist) in M5, as tech debt when it starts.
2. Does `usage.*` from the envelope count as charged when it arrives, or only after the daily comparison
   with `GET /v1/ledger/report` says so? The recommendation is "charged on arrival, corrected by the
   comparison": cost sync stays the authority, and an event only ever moves a row sooner.
3. May the engine read Batteries' `livepeer-signing` topic through an adapter it is given, while D85
   point 1 holds (only the clearinghouse reaches Batteries)? The recommendation is yes for the
   clearinghouse role, whose engine already reaches Batteries; the work half reads events the
   clearinghouse pushes or forwards to it.

| # | Proposal | Amends |
| --- | --- | --- |
| D90 (proposed) | **Payment events in one envelope.** (1) The envelope. A frozen contract, `WebhookEvent`: `contract_version`, `event_id` (unique per processor, the de-duplication key), `processor`, `type` (`object.verb`, a typed catalog), `occurred_at`, `resource_ref` and an optional `data` snapshot that is never the source of truth. Unknown types are logged and answered `2xx`, never refused with `4xx`: a processor that adds a type must not trap its events in retry limbo. Money stays `Decimal`. (2) Verification. A `SignatureVerifier` protocol, so each processor's scheme stays in its adapter: the first version signs with HMAC-SHA256 over the raw body with a signed timestamp and a 300-second replay tolerance, and a secret rotates with both keys valid for a window. Secrets come from the `SecretStore`; a record holds a `SecretRef`, never the secret. (3) The receiver. One pipeline, in order: verify, de-duplicate on a durable `(processor, event_id)` unique constraint, persist, answer `202`. A handler's failure never changes the answer: delivery is at-least-once, and a consumer de-duplicates by `event_id` as the sender does. (4) The routes. `POST /v1/events` receives one signed event, and `GET /v1/events/received?after=` pages what the engine has stored. The sink and the feed are optional protocols beside the five payment ports (`PaymentEventSink`, `UsageEventSource`): a deployment without them serves no event routes, and no sixth port is added (D84 point 1 holds). (5) The usage intake. A work engine opts in: it reads `usage.*` events where cost sync reads a usage page today, same match, same projection, and Batteries stays the sole ledger — cost-sync polling stays the authority, and an event moves a row sooner, never doubles it. A row's identity is one, whichever intake brings it: the envelope carries Batteries' usage-row `event_id`, and both intakes skip a row whose `event_id` is already stored (a migration makes it unique among stored usage rows, as D88 point 5 proposed). (6) What this is not. The signer's authorization webhook is unchanged: still `POST /v1/signer/authorize` with the `Livepeer-Clearinghouse-Token` credential, still the only check at signing. The envelope carries no credential and no key. (7) Attribution, for the feed adapter: an event's `auth_id` is a Batteries session; one cached read of `GET /v1/sessions/{id}` gives the allocation, and the engine's own records give the tenant and the actor. An event it cannot attribute yet is kept and retried, never dropped (D88 point 2). **Questions:** (a) events from the clearinghouse in M4, against D86 point 4; (b) charged on arrival or after the daily ledger comparison; (c) the Kafka read credential and D85 point 1's tenancy boundary | D84 point 3 (a second `UsageSource` intake: the events), D86 point 4 (events from the clearinghouse), D87 point 3 (the route list: `POST /v1/events`, `GET /v1/events/received`) |
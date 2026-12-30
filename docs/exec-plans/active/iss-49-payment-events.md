# ISS-49: Payment events in a thin, signed, processor-agnostic envelope

## Status

- **Owners:** Mike decides and reviews; John owns the engine design.
- **Ticket:** proposed as a builder-core issue; the number is confirmed before the first push, and the
  Status line is amended when it is.
- **Proposal:** [proposed-d90-payment-events.md](../../design-docs/proposed-d90-payment-events.md),
  which absorbs the D88 usage feed proposed on 1 December 2026 and answers its questions (a) to (c).
- **Research:** the fork's webhook archaeology and the processor-webhook survey behind the proposal are
  kept out of this repository; the report lives with the PymtHouse research notes.
- **Depends on:** nothing built. It amends D84 point 3, D86 point 4 and D87 point 3, so it waits on
  Mike's review of the proposal before any code lands (AGENTS.md: money could move; a change that
  alters an accepted decision escalates).
- **Branch:** `tasks/m4/payment-events`, one pull request into `releases/m4`.

## Goal

Asynchronous payment events travel in one envelope — `{contract_version, event_id, processor, type,
occurred_at, resource_ref, data}` — that any payment processor's adapter normalizes into, and one
receiver verifies, de-duplicates and stores before a handler runs. A work engine can opt in to read
`usage.*` events where cost sync reads a usage page today, with the same match and the same projection,
while Batteries stays the sole ledger and cost-sync polling stays the authority. The signer's
authorization webhook is untouched: it remains the only synchronous check at signing (D85 point 1).

## Acceptance

- [ ] Mike has reviewed and locked D90, including its three questions, before any code merges.
- [ ] The envelope is a frozen contract (`contracts/`), with a typed event catalog whose unknown types
  are logged and answered `2xx`, never refused with `4xx`. Money is `Decimal`.
- [ ] `SignatureVerifier`, `PaymentEventSink` and `UsageEventSource` are optional protocols beside the
  five payment ports, classified in `tests/structure/test_two_halves.py`; no sixth port is added and
  D84 point 1 holds.
- [ ] One pipeline, in order: verify, de-duplicate on a durable `(processor, event_id)` unique
  constraint, persist, answer `202`. A handler's failure never changes the answer.
- [ ] `POST /v1/events` receives one signed event and `GET /v1/events/received` pages what the engine
  stored; both are additive under `/v1`, so `scripts/check_api_compat.py` passes.
- [ ] A migration makes a usage row's identity one, whichever intake brings it (the Batteries usage-row
  `event_id`, unique among stored usage rows), so an engine that moves from cost sync to the feed does
  not count a synced fee twice (D88 point 5). `lpb gen-docs` is regenerated; `tests/store/test_durability.py`
  passes.
- [ ] The Batteries feed adapter attributes each event to a tenant and an actor (cached session read of
  the `auth_id`, the engine's own records for the rest) and keeps an event it cannot attribute yet,
  retrying it, never dropping it (D88 point 2).
- [ ] A work engine that opts in reads `usage.*` where cost sync reads a page today: same match, same
  projection; cost sync stays the default and stays the only intake of an engine that reaches Batteries
  itself (`both`).
- [ ] Tooling: `lpb` can fire a signed test event, replay stored events and reconcile a consumer cursor.
- [ ] The ISS-26 webhook bar is answered point by point in the proposal: the first version is inbound
  only, so the outbox, dead-letter and callback-allowlist obligations are recorded as M5 debt when the
  emitter starts.
- [ ] A paid proof in the ISS-31 evidence style exercises the sink end to end, and its evidence is
  committed under `docs/references/evidence/`.
- [ ] Full CI is green: `uv run pytest`, `ruff check` and `format --check`, strict `mypy`,
  `scripts/check_docs.py`, `scripts/check_api_compat.py`, `lpb smoke`, and the coverage gates.

## Progress

- [ ] 15 December 2026 — proposal drafted (D90), absorbing D88; this plan opened. Awaiting Mike's review.
- [ ] Stage 1: the envelope contract, the three optional protocols, their classification and structural tests.
- [ ] Stage 2: the Batteries feed adapter, the HMAC verifier, the testing fakes.
- [ ] Stage 3: the `lpb_events` migration and store, `POST /v1/events`, the runtime wiring.
- [ ] Stage 4: the `lpb` tooling and the PymtHouse consumer mapping.
- [ ] Stage 5: contract docs, `lpb gen-docs`, the paid proof.

## Decision log

- **15 December 2026 — the envelope, not a second webhook mechanism.** The research into how Stripe,
  Coinbase, PayPal, Adyen and Plaid design webhooks converges on one shape: a thin `{event_id, type,
  timestamp, resource}` envelope, a signature over the raw body with a signed timestamp, bounded
  retries, and an explicit "de-duplicate and do not trust ordering" posture. Stripe's own move to
  unversioned thin events — notifications that carry identifiers, with state fetched from the API — is
  the strongest signal that the stable contract is metadata, not payload. So the contract carries
  identifiers and a `resource_ref`, and `data` is a snapshot that is never the source of truth
  (proposal point 1).
- **15 December 2026 — de-duplication is the load-bearing wall, not polish.** RFC 9110 section 9.2.2
  says an automatic retry is safe only when the receiver can tell that the original request was never
  applied. The durable `(processor, event_id)` unique constraint is what makes at-least-once delivery
  safe, so it is a database constraint, not a cache (proposal point 3; stage 3's migration).
- **15 December 2026 — an optional protocol, not a sixth port.** The contract is asynchronous notice,
  not a payment path: the work half still pays through the signer inside `RunnerTransport` and reads
  usage through `UsageSource`. `PaymentEventSink`, `SignatureVerifier` and `UsageEventSource` are
  classified behind the ports in `tests/structure/test_two_halves.py`, and D84 is amended only where
  the proposal says (point 3: a second `UsageSource` intake), which is what Mike's review locks
  (proposal point 4).
- **15 December 2026 — D88 is absorbed, not run in parallel.** The D88 usage feed proposed on
  1 December 2026 is the envelope's first event family, `usage.*`; its HMAC usage webhook becomes one
  verifier of the pluggable one; its `event_id` uniqueness rule becomes the migration in stage 3. Running
  both would mean two intake paths and two idempotency schemes for the same rows, which is the
  consumer-side sprawl this feature exists to remove (proposal preamble).
- **15 December 2026 — the authorization webhook is out of scope.** It lives in two Go repositories
  builder-core only pins, and upstream amended D85 and D87 three times in one day to keep it the sole
  signing-time control. The envelope carries no credential and no key, and this feature changes nothing
  about the check (proposal points 2 and 6).
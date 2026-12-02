# Job events: delivery and cost events to a CloudEvents sink

## Status

- **Owners:** John builds it. Mike decides and reviews before it goes upstream.
- **Ticket:** none yet. This is Part 2 of the PymtHouse plan "M4 usage export to OpenMeter". It is
  built on `pymthouse/livepeer-builder-core` first, as an optional feature that can go upstream.
- **Decisions:** none locked. Part 1 of the same plan, the clearinghouse usage feed, is proposed as D88,
  and the work engine for several tenants as D89, in [m4-decisions.md](../../design-docs/m4-decisions.md).
  This plan amends no accepted decision.
- **Branch:** `feat/usage-events`, based on `releases/m4`.
- **Progress:** built and tested on SQLite and PostgreSQL. Not yet reviewed.

## Goal

An engine that runs jobs tells a billing system about each job, as it happens and without polling. It
sends `livepeer.job.delivered` when a job succeeds and `livepeer.job.cost` when the job's cost is
observed, as CloudEvents, to a sink such as OpenMeter. Each event names the caller with the claims its
token carried. The engine carries no prices, so each merchant prices deliveries in its own billing
system ([contract](../../contracts/engine.md#job-events)).

## Acceptance

- [x] `LPB_JWT_ATTRIBUTE_CLAIMS` keeps the named claims of a caller's token as `ActorContext.attributes`,
  and a job keeps them (`Job.attributes`, column `lpb_jobs.attributes`).
- [x] A job that ends `succeeded` owes one `delivered` event, and a cost first stored `observed` owes
  one `cost` event; each correction that changes it owes another with the difference. Each is recorded
  in the same transaction as the fact it reports.
- [x] The publisher sends batches to `LPB_USAGE_EVENTS_URL` as `application/cloudevents-batch+json`. It
  retries what the sink could not take, with a backoff, and parks only the events the sink refuses on
  their own.
- [x] An event's `id` and `source` are fixed, so a sink that drops repeats counts it once.
- [x] `/readyz` shows `usage_events_at`, `usage_events_error` and `usage_events_parked`, and
  `lpb release-usage-events` sends the parked events again.
- [x] No error or log line carries the sink's token.
- [x] Migration 0018 upgrades and downgrades on SQLite and PostgreSQL.
- [ ] Mike's review, and a decision row if he wants one.

## Progress

- [x] 2026-12-01: the settings (`config/events.py`, with `config` made a package for room), the claims
  kept by the JWT authenticator (`adapters/jwt_claims.py`, split out of `adapters/jwt.py`), the outbox
  (`store/usage_events.py`, migration 0018), the event shapes and the publisher (`services/`), the HTTP
  sink (`adapters/usage_sink.py`), the wiring (`runtime/usage_events.py`), the CLI command, and the docs.
- [ ] Send one batch to a real OpenMeter: the content type, a meter grouped by
  `$.attributes.client_id`, a `SUM` over a decimal sent as a string, and an event whose `fee_usd` is
  `null`.
- [ ] Deploy on PymtHouse's router (`router-test`) against OpenMeter's staging ingest, and check one paid
  job's two events under the payer's customer. The router runs the bridge branch, so this needs the
  bridge merged again onto `releases/m4` with this branch.

## Decision log

- 2026-12-01 (John): the job's attributes are `ActorContext.attributes`, the existing extension point
  for labels copied onto records, not a new field. The setting is `LPB_JWT_ATTRIBUTE_CLAIMS`; the plan's
  draft name was `LPB_JWT_EVENT_CLAIMS`.
- 2026-12-01 (John): the outbox records a reference to each event, and the event is built when it is
  sent. The store only adds an outbox row inside a transaction it already runs; it never builds an event.
- 2026-12-01 (John): every event is recorded whether or not a sink is set, so a sink set later receives
  the backlog. Events go with their job under job retention.
- 2026-12-01 (John): a correction sends a second cost event that carries only the difference, under its own
  id (`job/<id>/cost/<revision>`), so the sum of a job's cost events is its cost
  ([T55](../tech-debt-tracker.md), closed). The difference is worked out in the transaction that stores
  the correction, from the figures the earlier events recorded, so a cost event's money is fixed when it
  is owed and not read again when it is sent.
- 2026-12-01 (John): the delivered event carries the job's measured usage when it was reported. The
  signer's `billable_secs` and `pixels` arrive with Part 1, the clearinghouse usage feed (proposed D88).

# One work engine for several tenants (D89, proposed)

## Status

- **Owners:** John builds it. Mike decides; D89 is a proposal on `pymthouse/livepeer-builder-core`
  (`docs/proposed-d88-d89`), not an accepted decision.
- **Ticket:** none yet. Needed by PymtHouse's hosted router, which serves one tenant per application owner.
- **Branch:** `feat/multi-tenant-work` on `pymthouse/livepeer-builder-core`, in this order on `releases/m4`:
  the conditional top-up and the work role's own allotment (T41), job events
  ([job-events.md](job-events.md)), the runtime split, then this. Its migration is 0019.
- **Progress:** built and tested on SQLite and PostgreSQL. Not yet reviewed.

## Goal

One engine in its `work` role serves every tenant whose admin key its clearinghouse admin registers. A
request's tenant is its caller's, its jobs pay with that tenant's allocations, and cost sync reads every
tenant served ([contract](../../contracts/payments.md#serving-several-tenants)).

## Acceptance

- [x] `PUT`, `DELETE` and `GET /v1/served-tenants` register, forget and list tenants; a key the
  clearinghouse refuses or answers for another tenant is 400 and nothing is kept; no key is in an answer.
- [x] A served tenant's actor is allotted from that tenant's grant, and its job is signed with that
  allocation's key.
- [x] One cost-sync checkpoint covers every tenant served; a refused tenant is skipped and logged, and the
  others sync.
- [x] An unserved or forgotten tenant is 402 `not_provisioned` before anything is sent.
- [x] `OwnAllocationsApi` still takes no tenant: a served tenant's allotment is it, with the tenant fixed.
- [x] With JWT bearer and `LPB_JWT_TENANT_CLAIM`, a token naming a served tenant runs its actor's job on that
  tenant's allocation, and a token naming an actor the tenant has not allotted pays nothing (402).
- [ ] Mike's review of D89, and the decision row if he accepts it.

## Progress

- [x] 2026-12-02: `adapters/clearinghouse_tenants.py` (a wire per tenant, the multi-tenant usage source),
  the lazy key of `ClearinghouseWire`, `services/served_tenants.py`, `http/served_tenants.py`,
  `lpb_served_tenants` (0019), and `ReadyBeforeCommands.ready_for_commands(tenant_id)`. The read ports
  moved to `adapters/clearinghouse_reads.py` for the size limit.
- [x] 2026-12-02: `tests/unit/test_served_tenants_jwt.py`: the tenant is the caller's token's, with no code
  change; the arrangement takes `work_settings` for the work engine's own settings.
- [x] PymtHouse's router: registers each owner's tenant, allots its actors through
  `/v1/served-tenants/{t}/actors/{a}/allocation`, and mints router tokens carrying `tenant_id`
  (pymthouse `feat/owner-tenants`, slices 1 to 3).

## Decision log

- 2026-12-02 (John): tenant keys are registered by an admin route on the work engine and kept in its secret
  store, not mounted as a file, so they can be rotated without a restart (D89 question (b)).
- 2026-12-02 (John): one cost-sync checkpoint holds every tenant's position, read one page of each tenant
  per call, so the worker and the store's checkpoint are unchanged. A cursor that moved tenant by tenant
  would park on the last one.
- 2026-12-02 (John): a tenant whose key is refused is skipped by cost sync, not fatal, so one bad key does
  not stop every tenant's costs (D89 question (c), for cost sync; jobs of that tenant fail at the
  clearinghouse as before).

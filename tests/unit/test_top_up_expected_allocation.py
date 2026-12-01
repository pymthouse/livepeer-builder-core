"""A top-up that names the allocation its caller read (``AllocationTopUpRequest.expected_allocation_id``).

A caller reads the actor, then tops it up. The actor can be revoked and allotted again in between, and a
plain top-up would then fund the new allocation. Naming the allocation it read, the caller is refused
instead, before any provider call, when the actor did not hold it as the top-up began: the check is
made against the actor the top-up's record notes (``began_as``, #158), so a repeat of a top-up that
finished answers with its recorded result whatever the actor holds now.

A request without the field is a top-up as before: the same ledger hash, the same provider call. What a
clearinghouse does with the field is in ``test_clearinghouse_adapters.py``.
"""

from decimal import Decimal

import httpx
import pytest
from pydantic import ValidationError

from livepeer_builder.contracts import OPERATION_REPLAYED, ActorContext, AllocationTopUpRequest, TopUpRequest
from livepeer_builder.errors import InvalidRequest, OperationConflict
from livepeer_builder.http import create_app
from livepeer_builder.services import ledger
from livepeer_builder.store import SqlStore
from livepeer_builder.testing import FakeAllocationManager
from tests.conftest import EngineFactory
from tests.unit.test_payments import allot_request, usd
from tests.unit.test_top_up_own_allocation import FINGERPRINT


def bound(ref: str, expected: str | None) -> AllocationTopUpRequest:
    return AllocationTopUpRequest(amount=usd("1"), operation_ref=ref, expected_allocation_id=expected)


async def test_a_top_up_naming_an_allocation_the_actor_no_longer_holds_sends_nothing_and_frees_its_reference(
    make_engine: EngineFactory, admin: ActorContext, manager: FakeAllocationManager, store: SqlStore
) -> None:
    engine = await make_engine()
    first = await engine.payments.allot(admin, allot_request())
    await engine.payments.revoke(admin, "default", "alice")
    again = await engine.payments.allot(admin, allot_request().model_copy(update={"operation_ref": "again"}))
    calls = list(manager.calls)

    with pytest.raises(InvalidRequest, match="no longer holds the expected allocation"):
        await engine.payments.top_up(admin, "default", "alice", bound("fund", first.allocation_id))

    assert manager.calls == calls  # no provider call at all
    assert manager.allocations[again.allocation_id].granted == Decimal(5)
    # a refusal that applied nothing frees the reference: the caller repeats it for what it reads now
    assert await store.get_operation("default", "operator", "fund") is None
    funded = await engine.payments.top_up(admin, "default", "alice", bound("fund", again.allocation_id))
    assert funded.allocation_id == again.allocation_id
    assert manager.allocations[again.allocation_id].granted == Decimal(6)


async def test_a_bound_top_up_survives_a_replacement_and_its_replay(
    make_engine: EngineFactory, admin: ActorContext, manager: FakeAllocationManager
) -> None:
    """Ported from draft #207. A top-up that finished is repeated after its actor was revoked and allotted
    again: the repeat answers with its recorded result. A new reference naming the old allocation is
    refused, and the new allocation receives nothing from either."""
    engine = await make_engine()
    initial = await engine.payments.allot(admin, allot_request())
    first = bound("credit-a", initial.allocation_id)
    receipt = await engine.payments.top_up(admin, "default", "alice", first)
    assert manager.allocations[initial.allocation_id].granted == Decimal(6)
    await engine.payments.revoke(admin, "default", "alice")
    replacement = await engine.payments.allot(
        admin, allot_request().model_copy(update={"operation_ref": "replace"})
    )

    assert await engine.payments.top_up(admin, "default", "alice", first) == receipt
    assert OPERATION_REPLAYED.get()
    with pytest.raises(InvalidRequest, match="expected allocation"):
        await engine.payments.top_up(
            admin, "default", "alice", first.model_copy(update={"operation_ref": "credit-b"})
        )
    assert manager.allocations[replacement.allocation_id].granted == Decimal(5)


async def test_a_top_up_without_the_field_hashes_and_is_sent_as_before(
    make_engine: EngineFactory, admin: ActorContext, manager: FakeAllocationManager, store: SqlStore
) -> None:
    """The hash of a top-up that names no allocation is the one #158 pinned, so a record an earlier
    release began is repeated, not refused as another request. Either request type, without the field,
    is the same top-up."""
    engine = await make_engine()
    actor = await engine.payments.allot(admin, allot_request(amount="0"))
    plain = TopUpRequest(amount=usd("1"), operation_ref="fund")
    funded = await engine.payments.top_up(admin, "default", "alice", plain)

    held = await store.get_operation("default", "operator", "fund")
    assert held is not None and held.fingerprint == FINGERPRINT
    assert await engine.payments.top_up(admin, "default", "alice", bound("fund", None)) == funded
    assert OPERATION_REPLAYED.get()
    assert manager.calls.count("top_up_allocation") == 1
    assert manager.allocations[actor.allocation_id].granted == Decimal(1)


async def test_naming_the_allocation_is_part_of_what_a_reference_means(
    make_engine: EngineFactory, admin: ActorContext, store: SqlStore
) -> None:
    """A reference that named one allocation, repeated naming none or another, is another request."""
    engine = await make_engine()
    actor = await engine.payments.allot(admin, allot_request())
    await engine.payments.top_up(admin, "default", "alice", bound("fund", actor.allocation_id))

    held = await store.get_operation("default", "operator", "fund")
    target = {"tenant_id": "default", "actor_id": "alice", "amount": usd("1")}
    assert held is not None and held.fingerprint == ledger.fingerprint(
        "top_up", target | {"expected_allocation_id": actor.allocation_id}
    )
    for other in (None, "another"):
        with pytest.raises(OperationConflict):
            await engine.payments.top_up(admin, "default", "alice", bound("fund", other))


def test_an_expected_allocation_is_never_empty() -> None:
    with pytest.raises(ValidationError, match="expected_allocation_id"):
        bound("fund", "")


async def test_over_rest_a_stale_allocation_is_400_and_the_current_one_is_topped_up(
    make_engine: EngineFactory, admin: ActorContext, manager: FakeAllocationManager
) -> None:
    """``POST /v1/clearinghouse/tenants/{tenant_id}/actors/{actor_id}/allocation/top-up``, as a payment
    coordinator calls it with the allocation it read."""
    engine = await make_engine()
    first = await engine.payments.allot(admin, allot_request())
    await engine.payments.revoke(admin, "default", "alice")
    again = await engine.payments.allot(admin, allot_request().model_copy(update={"operation_ref": "again"}))
    key = await engine.keys.bootstrap_admin()
    app = create_app(engine, manage_lifecycle=False)
    route = "/v1/clearinghouse/tenants/default/actors/alice/allocation/top-up"
    body = {"amount": {"amount": "1", "currency": "USD"}, "operation_ref": "credit"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://engine") as client:
        headers = {"Authorization": f"Bearer {key.token}"}
        stale = await client.post(
            route, json=body | {"expected_allocation_id": first.allocation_id}, headers=headers
        )
        assert stale.status_code == 400 and "expected allocation" in stale.text
        assert manager.allocations[again.allocation_id].granted == Decimal(5)
        held = await client.post(
            route, json=body | {"expected_allocation_id": again.allocation_id}, headers=headers
        )
        assert held.status_code == 200 and held.json()["allocation_id"] == again.allocation_id
    assert manager.allocations[again.allocation_id].granted == Decimal(6)

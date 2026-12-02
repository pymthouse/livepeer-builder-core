"""D89 (proposed): one engine in its ``work`` role serves several tenants of its payment clearinghouse.

The arrangement is ``test_work_through_a_clearinghouse.py``'s: a real clearinghouse engine with tenants one
and two, behind a loopback socket, and tenant one's engine in its ``work`` role. Here that engine's admin
registers tenant two by tenant two's admin key, allots tenant two's actor, runs a job paid with that actor's
allocation, and syncs the cost of both tenants' payments under one checkpoint.
"""

import json
from decimal import Decimal

import pytest

from livepeer_builder.contracts import SecretRef
from livepeer_builder.http.replies import JOB_ID_HEADER
from tests.unit import test_work_through_a_clearinghouse as through
from tests.unit.paying_ports import FIXED_APP
from tests.unit.test_payment_port_suite import row
from tests.unit.test_work_through_a_clearinghouse import PROMPT, Arrangement, bearer

# The arrangement and the network it pays on are that module's fixtures, used here by name
arrangement = through.arrangement
net = through.net
work_settings = through.work_settings

SERVED = "/v1/served-tenants"
ALLOT = {"amount": {"amount": "5", "currency": "USD"}, "operation_ref": "allot-carol"}


def key_of(tenant_admin: dict[str, str]) -> str:
    return tenant_admin["Authorization"].removeprefix("Bearer ")


async def serve_two(house: Arrangement) -> None:
    answer = await house.work.put(
        f"{SERVED}/{house.two.id}", json={"key": key_of(house.two.admin)}, headers=house.enterprise_admin
    )
    assert answer.status_code == 200, answer.text
    assert answer.json()["tenant_id"] == house.two.id and "key" not in answer.json()


async def carol_of_two(house: Arrangement) -> str:
    """Tenant two's actor, allotted at the work engine from tenant two's grant: the allocation's id."""
    allotted = await house.work.post(
        f"{SERVED}/{house.two.id}/actors/carol/allocation", json=ALLOT, headers=house.enterprise_admin
    )
    assert allotted.status_code == 201, allotted.text
    assert allotted.json()["credential_custody"] == "secret_store"
    allocation_id: str = allotted.json()["allocation_id"]
    return allocation_id


async def test_a_tenant_is_served_once_its_own_admin_key_is_registered(arrangement: Arrangement) -> None:
    house = arrangement
    before = await house.work.get(SERVED, headers=house.enterprise_admin)
    assert [(t["tenant_id"], t["home"]) for t in before.json()] == [(house.one.id, True)]

    unserved = await house.work.post(
        f"{SERVED}/{house.two.id}/actors/carol/allocation", json=ALLOT, headers=house.enterprise_admin
    )
    assert unserved.status_code == 402 and "no admin key of tenant" in unserved.text, unserved.text

    # tenant one's key named as tenant two's: the clearinghouse answers for tenant one, and nothing is kept
    crossed = await house.work.put(
        f"{SERVED}/{house.two.id}", json={"key": key_of(house.one.admin)}, headers=house.enterprise_admin
    )
    assert crossed.status_code == 400 and "not tenant" in crossed.text, crossed.text
    assert key_of(house.one.admin) not in crossed.text

    await serve_two(house)
    after = await house.work.get(SERVED, headers=house.enterprise_admin)
    assert [(t["tenant_id"], t["home"]) for t in after.json()] == [
        (house.one.id, True),
        (house.two.id, False),
    ]
    assert key_of(house.two.admin) not in after.text


async def test_only_the_engines_clearinghouse_admin_registers_a_tenant(arrangement: Arrangement) -> None:
    house = arrangement
    refused = await house.work.put(
        f"{SERVED}/{house.two.id}", json={"key": key_of(house.two.admin)}, headers=house.alice
    )
    assert refused.status_code == 403
    assert (await house.work.get(SERVED, headers=house.alice)).status_code == 403


async def test_a_served_tenants_actor_is_allotted_from_its_own_grant_and_pays_its_own_jobs(
    arrangement: Arrangement,
) -> None:
    house = arrangement
    await serve_two(house)
    carol_allocation = await carol_of_two(house)

    # The clearinghouse holds carol in tenant two, and tenant one has no such actor.
    at_two = await house.outside.get(house.two.allocation("carol"), headers=house.two.admin)
    assert at_two.status_code == 200 and at_two.json()["allocation_id"] == carol_allocation
    at_one = await house.outside.get(house.one.allocation("carol"), headers=house.one.admin)
    assert at_one.status_code == 404

    key = {"kind": "actor", "actor_id": "carol", "tenant_id": house.two.id, "operation_ref": "key-carol"}
    issued = await house.work.post("/v1/keys", json=key, headers=house.enterprise_admin)
    assert issued.status_code == 201, issued.text
    carol = bearer(issued.json()["token"])
    answer = await house.work.post(
        "/v1/jobs", json={"app": FIXED_APP, "payload": {"prompt": PROMPT}}, headers=carol
    )
    assert answer.status_code == 200, answer.text
    job = (await house.work.get(f"/v1/jobs/{answer.headers[JOB_ID_HEADER]}", headers=carol)).json()
    [attempt] = job["attempts"]
    assert attempt["payment_sent"] and attempt["allocation_id"] == carol_allocation
    # signed with the key tenant two's allotment handed over for carol
    signed_with = f"Bearer {house.batteries_key(carol_allocation)}"
    assert house.net.signer_headers[-1].get("Authorization") == signed_with


async def test_one_checkpoint_syncs_the_cost_of_every_tenant_served(arrangement: Arrangement) -> None:
    house = arrangement
    await serve_two(house)
    carol_allocation = await carol_of_two(house)
    usage = house.provider_usage
    usage.grant_of[house.alice_allocation] = house.one.id
    usage.grant_of[carol_allocation] = house.two.id
    usage.page_size = 1  # several pages of each tenant, so the cursor is followed across them
    for n, allocation in enumerate([house.alice_allocation, carol_allocation] * 2, start=1):
        usage.rows.append(row(n, allocation).model_copy(update={"computed_fee_usd": Decimal("0.01")}))

    first = await house.enterprise.costs.sync_once()
    assert first.rows_new == 4  # both tenants' rows, each once
    checkpoint = await house.enterprise.store.cost_checkpoint()
    assert checkpoint is not None and checkpoint.resume_cursor is not None
    assert set(json.loads(checkpoint.resume_cursor)) == {house.one.id, house.two.id}

    again = await house.enterprise.costs.sync_once()  # each tenant's last page read again: nothing new
    assert again.rows_new == 0

    usage.rows.append(row(5, carol_allocation).model_copy(update={"computed_fee_usd": Decimal("0.01")}))
    later = await house.enterprise.costs.sync_once()
    assert later.rows_new == 1  # tenant two's new row, and tenant one's sync did not start over


async def test_a_tenant_whose_key_is_refused_is_left_out_and_the_others_sync(
    arrangement: Arrangement, caplog: pytest.LogCaptureFixture
) -> None:
    house = arrangement
    usage = house.provider_usage
    usage.grant_of[house.alice_allocation] = house.one.id
    usage.rows.append(row(1, house.alice_allocation).model_copy(update={"computed_fee_usd": Decimal("0.01")}))
    # A key kept for tenant two that the clearinghouse does not take (rotated away there, say)
    ref = await house.enterprise_secrets.put("served-tenant/two", "lpk_not-a-key-it-takes")
    store = house.enterprise.store
    await store.save_served_tenant(house.two.id, ref, house.enterprise.clock.now())  # type: ignore[attr-defined]

    report = await house.enterprise.costs.sync_once()
    assert report.rows_new == 1  # tenant one's row: tenant two did not stop the sync
    assert "costs.tenant_skipped" in [getattr(record, "event", "") for record in caplog.records]
    assert isinstance(ref, SecretRef)


async def test_a_forgotten_tenant_is_served_no_more(arrangement: Arrangement) -> None:
    house = arrangement
    await serve_two(house)
    forgot = await house.work.delete(f"{SERVED}/{house.two.id}", headers=house.enterprise_admin)
    assert forgot.status_code == 204
    after = await house.work.get(SERVED, headers=house.enterprise_admin)
    assert [t["tenant_id"] for t in after.json()] == [house.one.id]
    unserved = await house.work.post(
        f"{SERVED}/{house.two.id}/actors/carol/allocation", json=ALLOT, headers=house.enterprise_admin
    )
    assert unserved.status_code == 402, unserved.text


async def test_an_allotment_asked_again_answers_the_same_allocation(arrangement: Arrangement) -> None:
    """PymtHouse allots on first need under one reference per tenant and actor, and asks again after a lost
    answer: the repeat answers the allocation the first made, and allots nothing more."""
    house = arrangement
    await serve_two(house)
    first = await carol_of_two(house)
    again = await house.work.post(
        f"{SERVED}/{house.two.id}/actors/carol/allocation", json=ALLOT, headers=house.enterprise_admin
    )
    assert again.status_code in (200, 201), again.text
    assert again.json()["allocation_id"] == first
    assert [held for held, _, _ in house.provider.keys.values()].count(first) == 1


async def test_the_home_tenant_is_allotted_through_the_same_route(arrangement: Arrangement) -> None:
    """The engine's own tenant is served without a registration, so its actors are allotted at the same
    path as a registered tenant's."""
    house = arrangement
    body = {"amount": {"amount": "0", "currency": "USD"}, "operation_ref": "allot-dave"}
    allotted = await house.work.post(
        f"{SERVED}/{house.one.id}/actors/dave/allocation", json=body, headers=house.enterprise_admin
    )
    assert allotted.status_code == 201, allotted.text
    assert allotted.json()["tenant_id"] == house.one.id and allotted.json()["actor_id"] == "dave"

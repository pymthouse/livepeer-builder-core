"""An engine in its ``work`` role allots its own tenant's actors over REST (T41, the owner's decision of
30 November 2026).

``POST /v1/actors/{actor_id}/allocation`` runs what ``deploy/enterprise/allot.py`` runs in the engine's
container: ``PaymentsService.allot`` with the tenant the engine is at its clearinghouse, over the remote
``AllocationManager``. So the key the clearinghouse hands over goes into this engine's secret store, and
the answer holds none. ``GET`` at the same path reads the actor's record with its allowance.

The enterprise's engine and the clearinghouse are both real engines here (``payment_ports.py``): the
clearinghouse's public listener answers the engine's wire in process, and the provider behind it is the
shipped fake.
"""

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from livepeer_builder.docs_gen import render_openapi
from livepeer_builder.http import create_app
from livepeer_builder.http.own_allocations import OWN_ALLOCATION
from tests.conftest import EngineFactory
from tests.unit.payment_ports import OPERATOR, Ports, open_ports
from tests.unit.role_engines import PRIVATE_PORT, in_role, served

ALICE = "/v1/actors/alice/allocation"
ROUTES = {("POST", OWN_ALLOCATION), ("GET", OWN_ALLOCATION)}


def allot_body(amount: str = "5", ref: str = "allot-alice", **more: Any) -> dict[str, Any]:
    return {"amount": {"amount": amount, "currency": "USD"}, "operation_ref": ref, **more}


def client_of(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://engine")


def bearer(token: str | None) -> dict[str, str]:
    assert token is not None
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
async def ports() -> AsyncIterator[Ports]:
    async with open_ports("remote") as opened:
        yield opened


@pytest.fixture
async def admin(ports: Ports) -> str:
    """The enterprise engine's own admin key, as ``lpb bootstrap-admin`` issues it: a clearinghouse admin
    of this engine, in the tenant ``default``."""
    assert ports.engine.keys is not None
    issued = await ports.engine.keys.bootstrap_admin()
    assert issued.token is not None
    return issued.token


async def key_of(ports: Ports, kind: str, tenant_id: str | None = None) -> str:
    assert ports.engine.keys is not None
    issued = await ports.engine.keys.issue(
        OPERATOR,
        kind=kind,  # type: ignore[arg-type]
        actor_id=f"{kind}-1",
        tenant_id=tenant_id or ports.tenant_id,
        permissions=["discover", "jobs.run", "jobs.read", "costs.read"] if kind == "actor" else None,
        operation_ref=f"key-{kind}-{tenant_id}",
    )
    assert issued.token is not None
    return issued.token


async def post(app: FastAPI, token: str, body: dict[str, Any], path: str = ALICE) -> httpx.Response:
    async with client_of(app) as client:
        return await client.post(path, json=body, headers=bearer(token))


def allotments_sent(ports: Ports) -> list[str]:
    return [path for path in ports.sent() if path.endswith("/allocation")]


async def test_an_allotment_over_rest_stores_the_key_in_the_engine_and_answers_none(
    ports: Ports, admin: str
) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)

    answer = await post(app, admin, allot_body())

    assert answer.status_code == 201, answer.text
    assert answer.headers["Cache-Control"] == "no-store"
    assert "Idempotent-Replayed" not in answer.headers
    body = answer.json()
    assert (body["tenant_id"], body["actor_id"], body["status"]) == (ports.tenant_id, "alice", "active")
    assert body["credential_custody"] == "secret_store"
    assert "allocation_api_key" not in body
    assert ports.secrets is not None and ports.clearinghouse_secrets is not None
    (secret,) = ports.secrets.values.values()  # the one key handed over, in this engine's store
    assert secret not in answer.text
    assert ports.clearinghouse_secrets.values == {}  # the clearinghouse keeps none
    alice = await ports.credentials.credential(ports.actor("alice"))
    assert (alice.token, alice.allocation_id) == (secret, body["allocation_id"])
    assert await ports.pays_for(secret) == body["allocation_id"]
    assert allotments_sent(ports) == ["/v1/clearinghouse/actors/alice/allocation"]


async def test_a_repeat_of_the_reference_answers_the_first_and_sends_nothing(
    ports: Ports, admin: str
) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)
    first = await post(app, admin, allot_body())
    sent = list(ports.requests)

    again = await post(app, admin, allot_body())

    assert again.status_code == 201, again.text
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first.json()
    assert ports.requests == sent  # answered from the ledger: no second call to the clearinghouse
    assert ports.secrets is not None and len(ports.secrets.values) == 1


async def test_an_actor_allotted_under_another_reference_is_409_and_nothing_is_added(
    ports: Ports, admin: str
) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)
    first = await post(app, admin, allot_body())
    allocation = first.json()["allocation_id"]

    other = await post(app, admin, allot_body(ref="allot-alice-again"))

    assert other.status_code == 409, other.text
    assert allocation in other.json()["error"]
    assert ports.provider.allocations[allocation].granted == 5
    assert ports.secrets is not None and len(ports.secrets.values) == 1


async def test_a_zero_amount_gives_the_actor_a_key_and_no_money(ports: Ports, admin: str) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)

    answer = await post(app, admin, allot_body(amount="0", ref="allot-alice-zero"))

    assert answer.status_code == 201, answer.text
    body = answer.json()
    assert (body["status"], body["credential_custody"]) == ("exhausted", "secret_store")
    assert ports.provider.allocations[body["allocation_id"]].granted == 0
    assert ports.secrets is not None and len(ports.secrets.values) == 1


async def test_a_tenant_admin_of_the_engines_tenant_allots_and_one_of_another_tenant_is_403(
    ports: Ports,
) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)
    own = await key_of(ports, "tenant_admin")
    other = await key_of(ports, "tenant_admin", ports.other_tenant)

    refused = await post(app, other, allot_body())
    assert refused.status_code == 403, refused.text
    assert allotments_sent(ports) == []

    allotted = await post(app, own, allot_body())
    assert allotted.status_code == 201, allotted.text
    assert allotted.json()["tenant_id"] == ports.tenant_id


@pytest.mark.parametrize("kind", ["actor", "auditor"])
async def test_an_actor_key_or_an_auditor_key_is_403_before_anything_is_sent(ports: Ports, kind: str) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)
    token = await key_of(ports, kind)

    answer = await post(app, token, allot_body())

    assert answer.status_code == 403, answer.text
    assert ports.requests == []
    assert ports.secrets is not None and ports.secrets.values == {}
    assert await ports.engine.store.get_actor(ports.tenant_id, "alice") is None


async def test_no_credential_is_401(ports: Ports) -> None:
    async with client_of(create_app(ports.engine, manage_lifecycle=False)) as client:
        answer = await client.post(ALICE, json=allot_body())
    assert answer.status_code == 401
    assert ports.requests == []


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"amount": {"amount": "5", "currency": "USD"}}, id="no operation_ref"),
        pytest.param({"operation_ref": "allot-alice"}, id="no amount"),
        pytest.param(allot_body(amount="-1"), id="a negative amount"),
        pytest.param(allot_body(amount="1.0000000000000000001"), id="beyond the provider's format"),
        pytest.param(allot_body(tenant_id="grant_2"), id="a tenant: the engine's own is used"),
        pytest.param(allot_body(grant_id="grant_2"), id="a grant"),
        pytest.param(allot_body(label="x" * 201), id="a label longer than a record keeps"),
    ],
)
async def test_a_body_the_route_cannot_take_is_422_before_anything_is_sent(
    ports: Ports, admin: str, body: dict[str, Any]
) -> None:
    answer = await post(create_app(ports.engine, manage_lifecycle=False), admin, body)
    assert answer.status_code == 422, answer.text
    assert ports.requests == []


async def test_an_amount_in_another_currency_than_the_engines_is_400_before_anything_is_sent(
    ports: Ports, admin: str
) -> None:
    body = allot_body() | {"amount": {"amount": "5", "currency": "ETH"}}
    answer = await post(create_app(ports.engine, manage_lifecycle=False), admin, body)
    assert answer.status_code == 400, answer.text
    assert ports.requests == []


async def test_an_actor_id_a_record_cannot_keep_is_422(ports: Ports, admin: str) -> None:
    answer = await post(
        create_app(ports.engine, manage_lifecycle=False),
        admin,
        allot_body(),
        path=f"/v1/actors/{'a' * 201}/allocation",
    )
    assert answer.status_code == 422, answer.text
    assert ports.requests == []


async def test_the_read_answers_the_record_and_the_allowance_with_no_key(ports: Ports, admin: str) -> None:
    app = create_app(ports.engine, manage_lifecycle=False)
    allotted = (await post(app, admin, allot_body())).json()
    auditor = await key_of(ports, "auditor")
    actor = await key_of(ports, "actor")

    async with client_of(app) as client:
        read = await client.get(ALICE, headers=bearer(admin))
        audited = await client.get(ALICE, headers=bearer(auditor))
        by_actor = await client.get(ALICE, headers=bearer(actor))
        missing = await client.get("/v1/actors/bob/allocation", headers=bearer(admin))
        # The allowance read looks in the caller's own tenant: the bootstrap admin's is ``default``, so it
        # finds no allocation of the engine's tenant. That is why the record has a read of its own here.
        allowance = await client.get("/v1/allowance", params={"actor_id": "alice"}, headers=bearer(admin))
        # A key of the engine's tenant reads the allowance there: amounts and the provider's status, and
        # not the record (no ``credential_custody``)
        tenant_admin = await key_of(ports, "tenant_admin")
        allowances = [
            await client.get("/v1/allowance", params={"actor_id": "alice"}, headers=bearer(token))
            for token in (tenant_admin, auditor)
        ]

    assert read.status_code == 200, read.text
    body = read.json()
    assert {key: body[key] for key in allotted} == allotted
    assert body["allowance"]["allocation_id"] == allotted["allocation_id"]
    assert body["allowance"]["granted"]["amount"] in ("5", "5.00", "5.0")
    assert ports.secrets is not None
    (secret,) = ports.secrets.values.values()
    assert secret not in read.text
    assert audited.status_code == 200 and audited.json() == body
    assert by_actor.status_code == 403
    assert missing.status_code == 404
    assert allowance.status_code == 404
    for answer in allowances:
        assert answer.status_code == 200, answer.text
        assert answer.json()["allocation_id"] == allotted["allocation_id"]
        assert "credential_custody" not in answer.json()
    assert ports.engine.own_allocations is not None
    assert ports.engine.own_allocations.tenant_id == ports.tenant_id == body["tenant_id"]


async def test_both_listeners_of_a_work_engine_serve_the_routes_each_to_the_kinds_it_takes() -> None:
    async with open_ports("remote", http_private_port=PRIVATE_PORT) as ports:
        assert ports.engine.keys is not None
        issued = await ports.engine.keys.bootstrap_admin()
        own = await key_of(ports, "tenant_admin")
        public = create_app(ports.engine, manage_lifecycle=False, listener="public")
        private = create_app(ports.engine, manage_lifecycle=False, listener="private")
        assert served(public).keys() >= ROUTES and served(private).keys() >= ROUTES

        assert issued.token is not None
        assert (await post(public, issued.token, allot_body())).status_code == 403  # the listener's rule
        assert (await post(private, own, allot_body())).status_code == 403
        assert ports.requests == []
        assert (await post(public, own, allot_body())).status_code == 201
        bob = await post(private, issued.token, allot_body(ref="allot-bob"), path="/v1/actors/bob/allocation")
        assert bob.status_code == 201


async def test_an_engine_in_its_both_or_its_clearinghouse_role_serves_neither_route(
    make_engine: EngineFactory,
) -> None:
    both = await in_role(make_engine, "both")
    assert both.own_allocations is None
    assert not served(create_app(both, manage_lifecycle=False)).keys() & ROUTES
    house = await in_role(make_engine, "clearinghouse")
    assert house.own_allocations is None
    for listener in ("public", "private"):
        app = create_app(house, manage_lifecycle=False, listener=listener)  # type: ignore[arg-type]
        assert not served(app).keys() & ROUTES
        async with client_of(app) as client:
            answer = await client.post(ALICE, json=allot_body())
        assert answer.status_code == 404


async def test_a_work_engine_documents_the_routes_and_the_answer_names_no_key(ports: Ports) -> None:
    schema = create_app(ports.engine, manage_lifecycle=False).openapi()
    allot = schema["paths"][OWN_ALLOCATION]["post"]
    answered = allot["responses"]["201"]["content"]["application/json"]["schema"]["$ref"]
    assert answered.endswith("/ActorAllocation")
    assert "work half" in allot["tags"]
    assert "allocation_api_key" not in json.dumps(schema["components"]["schemas"]["ActorAllocation"])


async def test_the_work_roles_spec_is_published_with_the_routes_and_openapi_json_has_neither() -> None:
    """``docs/generated/openapi-work.json`` is the schema of an engine in its ``work`` role, built by the
    same ``create_app``: the only document with these routes, since only that role serves them."""
    rendered = await render_openapi("work")
    generated = Path(__file__).parents[2] / "docs" / "generated"
    assert (generated / "openapi-work.json").read_text() == rendered, "run `uv run lpb gen-docs`"
    spec = json.loads(rendered)
    assert {"get", "post"} <= spec["paths"][OWN_ALLOCATION].keys()
    assert not [path for path in spec["paths"] if path.startswith("/v1/clearinghouse")]
    assert "DeliveredAllocationBody" not in spec["components"]["schemas"]
    for other in ("openapi.json", "openapi-clearinghouse.json"):
        assert OWN_ALLOCATION not in json.loads((generated / other).read_text())["paths"], other

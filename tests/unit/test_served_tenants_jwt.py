"""D89 (proposed) with JWT bearer: the router picks a served tenant from the caller's token.

``test_served_tenants.py``'s arrangement, with tenant one's engine also taking an identity provider's
tokens whose ``tenant_id`` claim names the tenant (LPB_JWT_TENANT_CLAIM), as PymtHouse's router tokens do.
A token naming tenant two and its actor runs a job paid with that actor's allocation, and a token naming an
actor the tenant has not allotted is refused before anything is paid.
"""

from typing import Any

import pytest

from livepeer_builder.http.replies import JOB_ID_HEADER
from tests.unit import test_jwt_service as jwt_service
from tests.unit import test_served_tenants as served
from tests.unit import test_work_through_a_clearinghouse as through
from tests.unit.paying_ports import FIXED_APP
from tests.unit.test_jwt_service import IdentityProvider, bearer, jwt_settings
from tests.unit.test_work_through_a_clearinghouse import PROMPT, Arrangement

# The arrangement, its network and the identity provider are those modules' fixtures, used here by name
arrangement = through.arrangement
net = through.net
idp = jwt_service.idp


@pytest.fixture
def work_settings(idp: IdentityProvider) -> dict[str, Any]:
    return jwt_settings(
        idp,
        auth="jwt,api_keys",
        jwt_tenant_claim="tenant_id",
        jwt_attribute_claims="client_id=client_id,external_user_id=external_user_id",
    )


def router_token(idp: IdentityProvider, tenant_id: str, actor_id: str) -> dict[str, str]:
    return bearer(
        idp.token(
            sub=actor_id,
            tenant_id=tenant_id,
            client_id="app_1",
            external_user_id="carol@app",
            scope="discover jobs.run jobs.read",
        )
    )


async def test_a_token_naming_a_served_tenant_runs_its_actors_job_on_that_tenants_allocation(
    arrangement: Arrangement, idp: IdentityProvider
) -> None:
    house = arrangement
    await served.serve_two(house)
    carol_allocation = await served.carol_of_two(house)

    carol = router_token(idp, house.two.id, "carol")
    answer = await house.work.post(
        "/v1/jobs", json={"app": FIXED_APP, "payload": {"prompt": PROMPT}}, headers=carol
    )
    assert answer.status_code == 200, answer.text
    job = (await house.work.get(f"/v1/jobs/{answer.headers[JOB_ID_HEADER]}", headers=carol)).json()
    [attempt] = job["attempts"]
    assert attempt["payment_sent"] and attempt["allocation_id"] == carol_allocation
    assert (
        house.net.signer_headers[-1].get("Authorization") == f"Bearer {house.batteries_key(carol_allocation)}"
    )


async def test_a_token_naming_an_actor_its_tenant_has_not_allotted_pays_nothing(
    arrangement: Arrangement, idp: IdentityProvider
) -> None:
    house = arrangement
    await served.serve_two(house)
    await served.carol_of_two(house)
    signed_before = len(house.net.signer_headers)

    # alice is tenant one's actor: a token naming tenant two for her finds no allocation there
    crossed = router_token(idp, house.two.id, "alice")
    answer = await house.work.post(
        "/v1/jobs", json={"app": FIXED_APP, "payload": {"prompt": PROMPT}}, headers=crossed
    )
    assert answer.status_code == 402, answer.text
    assert len(house.net.signer_headers) == signed_before

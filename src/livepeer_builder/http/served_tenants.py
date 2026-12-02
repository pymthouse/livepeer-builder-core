"""The tenants an engine in its ``work`` role serves beside its own, and their actors' allotment (D89,
proposed). The work half's routes, mounted only when the engine has ``served_tenants``: its ``work`` role.

What only this engine's clearinghouse admin does. Served on each listener, as T41's routes are, and each
listener admits that key by its own rule. The access policy decides (``admin.tenants`` to register,
forget or list; ``admin.allocations`` to allot), so a tenant admin or an actor key is refused with 403. A
tenant admin key given here is in no answer and no log.

- ``GET /v1/served-tenants``: the engine's own tenant and each one registered.
- ``PUT /v1/served-tenants/{tenant_id}``: serve the tenant whose admin key the body holds, once the
  clearinghouse has confirmed it is that tenant's. A key registered before is replaced.
- ``DELETE /v1/served-tenants/{tenant_id}``: serve it no more.
- ``GET`` and ``POST /v1/served-tenants/{tenant_id}/actors/{actor_id}/allocation``: the allocation read and
  the allotment of one served tenant's actor, as ``/v1/actors/{actor_id}/allocation`` is for the engine's
  own tenant (T41).
"""

from typing import Annotated

from fastapi import Depends, FastAPI, Response

from livepeer_builder.api import WorkApi
from livepeer_builder.contracts import ActorAllocation, ActorContext, AllocationRead, ServedTenant
from livepeer_builder.http.auth import actor_dependency
from livepeer_builder.http.bodies import AllotBody, ServedTenantKeyBody
from livepeer_builder.http.params import GrantTenantId, PathId
from livepeer_builder.http.replies import replay

SERVED = "/v1/served-tenants"
SERVED_TENANT = SERVED + "/{tenant_id}"
SERVED_ALLOCATION = SERVED_TENANT + "/actors/{actor_id}/allocation"


def mount_served_tenant_routes(app: FastAPI, engine: WorkApi) -> None:
    """Add the served tenants' routes, when the engine serves tenants beside its own."""
    if engine.served_tenants is None:  # not in its work role: these routes do not exist
        return
    served = engine.served_tenants
    Actor = Annotated[ActorContext, Depends(actor_dependency(engine))]

    @app.get(SERVED)
    async def list_served_tenants(actor: Actor) -> list[ServedTenant]:
        """The tenants this engine serves: its own (`home`, `LPB_CLEARINGHOUSE_TENANT_ID`), then each one
        registered, with when. No key is in the answer."""
        return await served.served(actor)

    @app.put(SERVED_TENANT)
    async def register_served_tenant(
        actor: Actor, tenant_id: GrantTenantId, body: ServedTenantKeyBody, response: Response
    ) -> ServedTenant:
        """Serve the tenant whose admin key `key` is. The clearinghouse reads the tenant's grant with it
        first: a key of another tenant is 403, one it refuses is its own refusal, and nothing is kept.
        The key goes to the engine's secret store and is in no answer. A key registered before for the
        tenant is replaced."""
        response.headers["Cache-Control"] = "no-store"
        return await served.register(actor, tenant_id, body.key.get_secret_value())

    @app.delete(SERVED_TENANT, status_code=204)
    async def forget_served_tenant(actor: Actor, tenant_id: GrantTenantId) -> Response:
        """Serve the tenant no more: its key is deleted. Its actors' records stay."""
        await served.forget(actor, tenant_id)
        return Response(status_code=204)

    @app.get(SERVED_ALLOCATION)
    async def get_served_allocation(
        actor: Actor, tenant_id: GrantTenantId, actor_id: PathId
    ) -> AllocationRead:
        """The allocation of a served tenant's actor: its record here, and as `allowance` what the
        clearinghouse reports for it now. No key is in it."""
        return await served.allocations(tenant_id).get(actor, actor_id)

    @app.post(SERVED_ALLOCATION, status_code=201)
    async def allot_served_actor(
        actor: Actor, tenant_id: GrantTenantId, actor_id: PathId, body: AllotBody, response: Response
    ) -> ActorAllocation:
        """Allot a served tenant's actor from that tenant's grant at the clearinghouse. The key it hands
        over is stored in this engine's secret store and is in no answer. A repeat of `operation_ref` is
        answered as the first was (`Idempotent-Replayed: true`). A tenant the engine serves no more is
        402 `not_provisioned`."""
        response.headers["Cache-Control"] = "no-store"
        allotted = await served.allocations(tenant_id).allot(
            actor, actor_id, body.amount, label=body.label, operation_ref=body.operation_ref
        )
        return replay(response, allotted)

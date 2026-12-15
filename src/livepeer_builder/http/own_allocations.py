"""An enterprise engine's allotment of its own tenant's actors, as work routes (T41, the owner's
decision of 30 November 2026).

An engine in its ``work`` role is one tenant of a payment clearinghouse. These routes allot that tenant's
actors and read their allocations, at paths that name no tenant:

- ``POST /v1/actors/{actor_id}/allocation`` allots the actor from the tenant's grant at the
  clearinghouse. The key the clearinghouse hands over is stored in this engine's ``SecretStore``, where
  its jobs find it, and the answer is the actor's record with ``credential_custody: secret_store``: no
  key. It is what ``deploy/enterprise/allot.py`` runs in the engine's container, over REST;
- ``GET /v1/actors/{actor_id}/allocation`` reads the actor's record in this engine, with the allowance the
  clearinghouse reports for it.

The paths are a tenant's own allocation routes at the clearinghouse (``/v1/clearinghouse/actors/...``)
without the ``/v1/clearinghouse`` prefix, which is the clearinghouse half's: these are the work engine's,
and the tenant is the engine's own (``LPB_CLEARINGHOUSE_TENANT_ID``), never the caller's choice.

Mounted only when the engine has that tenant (``engine.own_allocations``), so an engine in its ``both``
or ``clearinghouse`` role serves neither path: there an allotment is a clearinghouse route. Typed against
``WorkApi``. Routes are thin: the access policy decides who may allot (``admin.allocations`` on the
tenant's allocation: a clearinghouse admin or a tenant admin of this tenant) and who may read
(``admin.read``), so an actor key is refused with 403 and an auditor reads but does not allot.
"""

from typing import Annotated

from fastapi import Depends, FastAPI, Response

from livepeer_builder.api import WorkApi
from livepeer_builder.contracts import ActorAllocation, ActorContext, AllocationRead
from livepeer_builder.http.auth import actor_dependency
from livepeer_builder.http.bodies import AllotBody
from livepeer_builder.http.params import PathId
from livepeer_builder.http.query_names import engine_routes
from livepeer_builder.http.replies import replay

OWN_ALLOCATION = "/v1/actors/{actor_id}/allocation"


@engine_routes
def mount_own_allocation_routes(app: FastAPI, engine: WorkApi) -> None:
    """Add the allotment and the allocation read of the engine's own tenant, when it has one."""
    if engine.own_allocations is None:  # no clearinghouse tenant: these routes do not exist (T41)
        return
    allocations = engine.own_allocations
    Actor = Annotated[ActorContext, Depends(actor_dependency(engine))]

    @app.get(OWN_ALLOCATION)
    async def get_own_allocation(actor: Actor, actor_id: PathId) -> AllocationRead:
        """The actor's allocation in this engine's tenant: its record here, and as `allowance` what the
        clearinghouse reports for it now (allotted, spent, available, status). `allowance` is `null`
        when the clearinghouse could not be read. No key is in it. Served by an engine in its `work`
        role only, whose tenant it is (`LPB_CLEARINGHOUSE_TENANT_ID`)."""
        return await allocations.get(actor, actor_id)

    @app.post(OWN_ALLOCATION, status_code=201)
    async def allot_own_actor(
        actor: Actor, actor_id: PathId, body: AllotBody, response: Response
    ) -> ActorAllocation:
        """Allot the actor of this engine's tenant from the tenant's grant at the clearinghouse. The key
        the clearinghouse hands over is stored in this engine's secret store and is in no answer:
        `credential_custody` is `secret_store`. A zero amount gives the actor a key and no money. A repeat
        of `operation_ref` is answered as the first was (`Idempotent-Replayed: true`), and an actor already
        allotted under another reference is 409 `already_allotted`. Served by an engine in its `work`
        role only, whose tenant it is (`LPB_CLEARINGHOUSE_TENANT_ID`)."""
        response.headers["Cache-Control"] = "no-store"
        allotted = await allocations.allot(
            actor, actor_id, body.amount, label=body.label, operation_ref=body.operation_ref
        )
        return replay(response, allotted)

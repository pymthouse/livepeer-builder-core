"""The two read ports of an engine in its ``work`` role at its payment clearinghouse: the allowance of an
actor's allocation (``AllowanceReader``) and the tenant's payment records (``UsageSource``). Split from
``clearinghouse.py``, which re-exports them, by responsibility: they read, and send no command.
"""

from livepeer_builder.adapters.clearinghouse_errors import not_held
from livepeer_builder.adapters.clearinghouse_tenant import USAGE_PATH, TenantWire, allocation_path, own_tenant
from livepeer_builder.adapters.clearinghouse_tenants import Tenants, tenants_of
from livepeer_builder.adapters.clearinghouse_wire import ClearinghouseWire
from livepeer_builder.contracts import AllocationRead, Allowance, UsagePage
from livepeer_builder.errors import ProviderError, ProviderUnavailable
from livepeer_builder.protocols import ActorByAllocation, ActorRepo


class ClearinghouseAllowances:
    """``AllowanceReader``. The allocation that pays for an actor is the engine's own record: it is the
    one whose payment key the engine holds. Its allowance is read at the clearinghouse."""

    def __init__(self, wire: "ClearinghouseWire | TenantWire | Tenants", actors: ActorRepo) -> None:
        self._wires = tenants_of(wire)
        self._actors = actors

    async def allocation_for(self, tenant_id: str, actor_id: str) -> str | None:
        allotted = await self._actors.get_actor(tenant_id, actor_id)
        return allotted.allocation_id if allotted else None

    async def read_allowance(self, allocation_id: str) -> Allowance:
        """The clearinghouse reads an actor's allocation, so the actor is found first, among the actors
        this engine has allotted in the tenants it serves: by the allocation where the store can look it
        up (``ActorByAllocation``), and among every actor of the tenant where it cannot."""
        for tenant_id in await self._wires.tenant_ids():
            if isinstance(self._actors, ActorByAllocation):
                holder = await self._actors.actor_by_allocation(tenant_id, allocation_id)
            else:
                listed = await self._actors.list_actors(tenant_id)
                holder = next((actor for actor in listed if actor.allocation_id == allocation_id), None)
            if holder is None:
                continue
            wire = self._wires.wire(tenant_id)
            return await read_allowance(wire, tenant_id, holder.actor_id, allocation_id)
        raise ProviderError(
            404, f"no actor of a tenant this engine serves holds allocation {allocation_id!r} now"
        )


class ClearinghouseUsage:
    """``UsageSource``: the tenant's payment records, oldest first. The page is the port's own."""

    def __init__(self, wire: ClearinghouseWire | TenantWire) -> None:
        self._wire = TenantWire.over(wire)

    async def page(self, cursor: str | None, limit: int = 1000) -> UsagePage:
        params = {"limit": str(limit)} | ({"cursor": cursor} if cursor else {})
        return await self._wire.read_as(UsagePage, USAGE_PATH, params)


async def read_allowance(wire: TenantWire, tenant_id: str, actor_id: str, allocation_id: str) -> Allowance:
    """The allowance of the allocation ``allocation_id``, which ``actor_id`` must hold now: read from the
    actor's allocation route, which answers it with the record. Another tenant's actor is refused (403)
    and never asked for. An allowance the clearinghouse could not read at its own provider (``null``) is
    ``ProviderUnavailable``: unknown, and never read as zero."""
    own_tenant(wire, tenant_id)
    read = await wire.read_as(AllocationRead, allocation_path(actor_id))
    if read.allocation_id != allocation_id:
        raise not_held(actor_id, allocation_id)
    if read.allowance is None:
        raise ProviderUnavailable("the clearinghouse could not read the allowance at its payment provider")
    return read.allowance

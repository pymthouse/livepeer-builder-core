"""The tenants an engine in its ``work`` role serves at its payment clearinghouse (D89, proposed).

The engine's own tenant is ``LPB_CLEARINGHOUSE_TENANT_ID``. Its admin, a clearinghouse admin of this engine,
registers another tenant by that tenant's admin key, which the clearinghouse confirms before the engine
keeps it in its secret store. A caller's requests are then that caller's tenant's: its jobs pay with its
actors' allocations, allotted from its grant. The allotment of a served tenant's actors is the T41 command
with that tenant fixed (``OwnTenantAllocations``), so nothing that takes a tenant reaches it from a route
that names none.

Only a clearinghouse admin of this engine registers, forgets or lists tenants
(``Operation.ADMIN_TENANTS``): a tenant admin acts within its tenant and never names another.
"""

from pydantic import TypeAdapter

from livepeer_builder.contracts import ActorContext, Operation, ServedTenant
from livepeer_builder.contracts.common import GrantId
from livepeer_builder.protocols import AccessPolicy, ServedTenantKeys
from livepeer_builder.services.arguments import checked
from livepeer_builder.services.own_allocations import OwnTenantAllocations
from livepeer_builder.services.payments import PaymentsService

_TENANT = TypeAdapter(GrantId)  # a tenant's id is its grant's id (D83)


class ServedTenants:
    """``ServedTenantsApi``."""

    def __init__(self, keys: ServedTenantKeys, payments: PaymentsService, policy: AccessPolicy) -> None:
        self._keys = keys
        self._payments = payments
        self._policy = policy

    async def register(self, admin: ActorContext, tenant_id: str, key: str) -> ServedTenant:
        """Serve ``tenant_id``, whose admin key is ``key``: the clearinghouse confirms it is that tenant's
        before it is kept. A key registered before for the tenant is replaced. ``key`` is in no answer."""
        self._policy.check(admin, Operation.ADMIN_TENANTS)
        return await self._keys.register(checked(_TENANT, tenant_id, "tenant_id"), key)

    async def forget(self, admin: ActorContext, tenant_id: str) -> None:
        """Serve ``tenant_id`` no more: its key is deleted. Its actors' records and keys stay, and their
        jobs are refused at the clearinghouse until the tenant is registered again."""
        self._policy.check(admin, Operation.ADMIN_TENANTS)
        await self._keys.forget(checked(_TENANT, tenant_id, "tenant_id"))

    async def served(self, admin: ActorContext) -> list[ServedTenant]:
        self._policy.check(admin, Operation.ADMIN_TENANTS)
        return await self._keys.served()

    def allocations(self, tenant_id: str) -> OwnTenantAllocations:
        """The allotment and allocation read of ``tenant_id``'s actors, the tenant fixed. A tenant the
        engine holds no key for is refused at its first call, ``not_provisioned``."""
        return OwnTenantAllocations(self._payments, checked(_TENANT, tenant_id, "tenant_id"))

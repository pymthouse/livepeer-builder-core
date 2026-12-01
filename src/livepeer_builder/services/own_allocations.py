"""The allocations of an enterprise engine's own tenant (T41, the owner's decision of 30 November 2026).

An engine in its ``work`` role is one tenant of a payment clearinghouse (``LPB_CLEARINGHOUSE_TENANT_ID``),
and its actors are that tenant's. ``OwnTenantAllocations`` is the allotment that engine makes for them:
``PaymentsService.allot`` with the tenant fixed, so no caller names one. Behind it the command is the
engine's ordinary one, over the ``AllocationManager`` port, which in this role is the remote adapter: the
amount moves from the tenant's grant at the clearinghouse, and the key the clearinghouse hands over is
stored in this engine's ``SecretStore``, where its jobs find it. It is in no answer.

Nothing here decides who may allot: the access policy does, in the command, for
``Operation.ADMIN_ALLOCATIONS`` on the tenant's allocation. Nothing here changes how an allotment moves
money either: a repeat of the reference, a second reference for an allotted actor, a zero amount and a
lost answer are the command's, as for every other caller (docs/contracts/payments.md).
"""

from pydantic import TypeAdapter

from livepeer_builder.contracts import ActorAllocation, ActorContext, AllocationRead, AllotRequest, Money
from livepeer_builder.services.arguments import checked
from livepeer_builder.services.payments import PaymentsService

_REQUEST = TypeAdapter(AllotRequest)


class OwnTenantAllocations:
    """``OwnAllocationsApi``: one tenant's allotment and allocation read, the tenant fixed here."""

    def __init__(self, payments: PaymentsService, tenant_id: str) -> None:
        self._payments = payments
        self._tenant_id = tenant_id

    @property
    def tenant_id(self) -> str:
        return self._tenant_id

    async def allot(
        self, admin: ActorContext, actor_id: str, amount: Money, *, label: str = "", operation_ref: str
    ) -> ActorAllocation:
        """Allot ``actor_id`` of the engine's tenant ``amount`` from the tenant's grant. Zero is allowed:
        the actor then has a key and no money until a top-up. The answer is the actor's record, whose
        ``credential_custody`` is ``secret_store``: the key is this engine's, and the answer holds none."""
        request = checked(
            _REQUEST,
            {
                "tenant_id": self._tenant_id,
                "actor_id": actor_id,
                "amount": amount,
                "label": label,
                "operation_ref": operation_ref,
            },
            "allotment",
        )
        return await self._payments.allot(admin, request)

    async def get(self, admin: ActorContext, actor_id: str) -> AllocationRead:
        """The actor's record in this engine, with the allowance the clearinghouse reports for it now
        (``null`` when it could not be read). An actor this engine has not allotted is ``NotFound``."""
        return await self._payments.get_allocation(admin, self._tenant_id, actor_id)

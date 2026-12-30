"""What a top-up of one actor's allocation checks, hashes and sends (docs/contracts/payments.md#allotment).

A top-up may name the allocation its caller read (``AllocationTopUpRequest.expected_allocation_id``).
``PaymentsService`` refuses it when the actor did not hold that allocation as the top-up began
(``expect_held``), before any provider call. Where the manager can bind the call itself to that
allocation (``ConditionalAllocationFund``: a payment clearinghouse, whose routes name an actor and no
allocation), it is sent that way, so a revoke and a new allotment there between the check and the call
never receive the money. A manager without it is called by the allocation's id (Batteries), which names
no other allocation, and the engine's check is the whole check.
"""

from typing import Any

from livepeer_builder.contracts import ActorAllocation, AllocationTopUpRequest, TopUpRequest
from livepeer_builder.errors import InvalidRequest
from livepeer_builder.protocols import AllocationManager, ConditionalAllocationFund


def _expected(request: TopUpRequest) -> str | None:
    """The allocation the top-up must find its actor holding, when the request names one."""
    return request.expected_allocation_id if isinstance(request, AllocationTopUpRequest) else None


def expect_held(began: ActorAllocation, request: TopUpRequest) -> None:
    """Refuse a top-up whose actor, as it began, does not hold the allocation the request names. A
    refusal: nothing was sent, so a first run frees its reference (``services/ledger.py``)."""
    expected = _expected(request)
    if expected is not None and began.allocation_id != expected:
        raise InvalidRequest("the actor no longer holds the expected allocation")


def fund_target(tenant_id: str, actor_id: str, request: TopUpRequest) -> dict[str, Any]:
    """What a top-up's ledger record hashes, so a reference repeated with another body is refused. The
    expected allocation is in it only when the request names one: a top-up without it hashes as every
    top-up did before the field, and a record begun by an earlier release is repeated as before."""
    target: dict[str, Any] = {"tenant_id": tenant_id, "actor_id": actor_id, "amount": request.amount}
    if (expected := _expected(request)) is not None:
        target["expected_allocation_id"] = expected
    return target


async def top_up_target(
    manager: AllocationManager, allocation_id: str, request: TopUpRequest, idempotency_key: str
) -> None:
    """Add the request's amount to ``allocation_id``, which ``expect_held`` found the actor holding. A
    request that named it goes to a manager that can have its provider refuse it for any other
    allocation that way; any other request, and any other manager, is a plain top-up."""
    if _expected(request) is not None and isinstance(manager, ConditionalAllocationFund):
        await manager.top_up_if_held(allocation_id, request.amount, idempotency_key)
    else:
        await manager.top_up_allocation(allocation_id, request.amount, idempotency_key)

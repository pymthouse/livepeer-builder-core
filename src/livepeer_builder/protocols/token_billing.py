"""Token billing (D94): the port a paid runner call asks when its rate is priced per token.

The engine proper knows nothing of tokens. A runner transport built with a port asks it — through the
port's own methods, never by importing a token module — at the points of the paid call where a per-token
payment differs from a per-second or fixed one: before the first ``402`` (``prepare``), for the payment
type and the signer's ceiling (``payment_type``, ``ceiling``), for a runner's context bound
(``context_limit``), at each signature (``sign``), once the paid request has gone out (``funding``), and
as the reply arrives (``reader``, ``finish``). A transport built without a port pays every call the
engine's own way, and a rate in the port's unit is then refused: it has no ceiling.

The port is the boundary an external package depends on directly. A package that bills per token imports
``TokenBillingPort`` and the contracts, implements these methods, and hands the implementation to the
transport it builds (``SdkRunnerTransport(..., token_billing=...)``) or supplies as its own transport
through ``EngineSupply.transport``; it patches nothing of the engine. ``livepeer_builder``'s own
``adapters/token_billing`` package is that boundary's reference implementation, and nothing in
``runtime/``, ``services/`` or ``http/`` imports it.

Every method speaks through the paid call's own surface: ``call`` is the transport's paid request (the
adapters' ``PaidRequest``), ``payment`` the signer's payment session, ``body`` the adapters' ``ReplyBody``.
They are typed ``Any`` because the port crosses the layer boundary without importing it, the way
``services/failover.py`` reads a stream's optional ``usage`` through ``object``.
"""

import asyncio
from typing import Any, Protocol, runtime_checkable

from livepeer_builder.contracts import NetworkRate


@runtime_checkable
class TokenBillingPort(Protocol):
    """How one paid call whose rate is in ``unit`` is prepared, signed, funded and read.

    A port is optional for a transport, as ``SignerProbe`` and ``UsageEventSink`` are: the transport asks
    with it only when it was built with one, and a rate in any other unit never reaches it."""

    @property
    def unit(self) -> str:
        """The payment unit the port bills (``"tokens"``). A rate in any other unit is the engine's own."""
        ...

    def prepare(self, call: Any) -> None:
        """Before the first ``402``, on every paid request: rewrite the call's body for the port's pricing
        and attach the call's billing state (its ``_billing`` attribute). The call carries ``_max_context``,
        the runner's context bound, when it names one. A body the port cannot price is refused here, before
        anything is paid, through the call's own payment error."""
        ...

    def payment_type(self, rate: NetworkRate) -> str:
        """The payment type the port's unit is signed as (``"tokens"``)."""
        ...

    def ceiling(self, rate: NetworkRate) -> dict[str, Any] | None:
        """The signer's ceiling for the port's unit, as exact digits; ``None`` when there is none to give.
        A binary float is never a price."""
        ...

    def context_limit(self, metadata: str | None) -> int | None:
        """The runner's context bound from its discovery metadata, when it names one; ``None`` otherwise."""
        ...

    async def sign(self, call: Any, session: Any) -> Any:
        """One signer request for the next payment the port may sign. Nothing is posted without the port's
        ceiling, or past any of the call's limits; the counts are taken before the signer is asked, so a
        signature whose answer is lost still counts against them."""
        ...

    def funding(self, call: Any, payment: Any) -> asyncio.Task[Any] | None:
        """The task that tops the payment session up as the reply is delivered, or ``None`` when the port
        funds nothing for this payment. ``None`` payment funds nothing."""
        ...

    def reader(self, call: Any) -> Any | None:
        """The reader a token-priced reply passes through on its way to the caller as it arrives, so the
        funding sees the output delivered; ``None`` when the call is not priced in the port's unit."""
        ...

    def finish(self, call: Any, body: Any, content_type: str) -> tuple[Any, str]:
        """Read the reply's measured usage once it is whole, and answer a caller that did not ask to
        stream with one assembled completion. Returns the body and content type the caller gets; the
        measured usage is on the call's ``usage`` attribute."""
        ...

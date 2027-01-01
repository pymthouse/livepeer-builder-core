"""The token billing port implementation (D94): ``livepeer_builder.protocols.TokenBillingPort`` over
``token_billing.job``, ``token_billing.reply`` and ``token_billing.funding``.

This is the module an external package's transport is given: ``SdkRunnerTransport(...,
token_billing=TokenPaymentBilling())``. It holds no state of its own and talks to the paid call only
through the port's methods, so the engine's paid call (``adapters/runner_call.py``) imports nothing of
this package.
"""

import asyncio
from typing import Any

from livepeer_builder.adapters.runner_price import token_ceiling
from livepeer_builder.adapters.token_billing.funding import prepare_token_request, sign_token_payment, top_up
from livepeer_builder.adapters.token_billing.job import context_limit
from livepeer_builder.adapters.token_billing.reply import TokenStream, finish_token_reply, token_stream
from livepeer_builder.contracts import NetworkRate

UNIT = "tokens"


class TokenPaymentBilling:
    """A ``TokenBillingPort``: pays a job from separate input and output token rates (D94).

    The orchestrator meters token usage and the engine funds one payment session in chunks; the pair of
    rates is frozen on the session and bound into the ticket. What a call may sign is ``job``'s, and every
    signature passes ``check_counts``. The meter is the orchestrator's word: it says when to pay, never how
    much may be paid."""

    @property
    def unit(self) -> str:
        return UNIT

    def prepare(self, call: Any) -> None:
        prepare_token_request(call)

    def payment_type(self, rate: NetworkRate) -> str:
        if rate.unit != UNIT:
            raise ValueError(f"a token billing port bills {UNIT!r}, not {rate.unit!r}")
        return UNIT

    def ceiling(self, rate: NetworkRate) -> dict[str, Any] | None:
        return token_ceiling(rate)

    def context_limit(self, metadata: str | None) -> int | None:
        return context_limit(metadata)

    async def sign(self, call: Any, session: Any) -> Any:
        return await sign_token_payment(call, session)

    def funding(self, call: Any, payment: Any) -> asyncio.Task[Any] | None:
        return top_up(call, payment)

    def reader(self, call: Any) -> TokenStream | None:
        return token_stream(call)

    def finish(self, call: Any, body: Any, content_type: str) -> tuple[Any, str]:
        return finish_token_reply(call, body, content_type)

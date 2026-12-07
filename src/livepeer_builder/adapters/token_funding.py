"""Token payments the engine signs itself (D53, D88).

The SDK's payment request sends a type and a single ceiling. A tokens payment also sends the input
and output counts and a pair of ceilings, so this module posts that body, reads the orchestrator's
meter, and tops the session up one output chunk at a time. No payment signs output past the job's cap
(``max_completion_tokens`` or ``max_tokens``), and no job signs input past its bound: the most tokens its
body can hold, never the orchestrator's word. What the meter holds back beyond a chunk is input the
estimate fell short of, paid within that bound; at the cap it is paid once. It does not follow redirects.

What a call may sign is ``token_job``'s, and the request and reply format ``token_reply``'s.
"""

import asyncio
import json
from decimal import Decimal
from typing import Any
from urllib.parse import urlsplit

import aiohttp
from livepeer_gateway.errors import LivepeerHTTPError, PaymentError, SignerRefreshRequired
from livepeer_gateway.remote_signer import GetPaymentResponse

from livepeer_builder.adapters.runner_address import origin
from livepeer_builder.adapters.token_job import (
    OUTPUT_CHUNK,
    TokenJob,
    count_signed,
    input_bound,
    input_estimate,
    next_counts,
    shortfall_counts,
)
from livepeer_builder.adapters.token_reply import dumps_exact, streaming_body
from livepeer_builder.contracts.openai import COMPLETIONS_PATH

SEGMENT = "Livepeer-Segment"
PAYMENT = "Livepeer-Payment"
NO_TICKETS = 482  # the signer's answer when the session's carried credit already covers a payment


def prepare_token_request(request: Any) -> None:
    """Force a streaming body for a tokens rate, and remember the first chunk the call will buy."""
    rate = request._rate
    if rate is None or rate.unit != "tokens" or rate.components is None:
        return
    try:
        body, caller, cap = streaming_body(request._body)
    except ValueError as error:
        raise request._events.error("payment_refused", str(error)) from error
    request._body = body
    estimate = input_estimate(body, request._max_context)
    request._tokens = TokenJob(
        caller_streams=caller.streams,
        input_tokens=estimate,
        output_chunk=OUTPUT_CHUNK,
        output_cap=cap,
        input_rate=rate.components["input_tokens"],
        output_rate=rate.components["output_tokens"],
        text=urlsplit(request.url).path.endswith(COMPLETIONS_PATH),
        caller_usage=caller.usage,
        caller_continuous_usage=caller.continuous_usage,
        input_bound=input_bound(body, request._max_context),
    )


def start_funding(payment: Any | None) -> asyncio.Task[Any] | None:
    return None if payment is None else asyncio.create_task(payment.run_payments())


def begin_funding(request: Any, payment: Any | None) -> asyncio.Task[Any] | None:
    """A live session uses the SDK loop. A tokens session tops up from the meter."""
    if payment is None:
        return None
    if request._payment_type == "tokens":
        return asyncio.create_task(_fund(request, payment))
    if request._payment_type == "live":
        return start_funding(payment)
    return None


async def stop_funding(task: asyncio.Task[Any] | None) -> None:
    """The funding's own cancellation is absorbed. A cancel of the caller still propagates."""
    if task is None:
        return
    task.cancel()
    await asyncio.wait([task])
    if not task.cancelled():
        task.exception()


async def sign_token_payment(
    request: Any, session: Any, counts: dict[str, int] | None = None
) -> GetPaymentResponse:
    """One signer request for ``counts``, by default the next token chunk. Nothing is posted without the
    pair ceiling."""
    job: TokenJob = request._tokens
    ceiling = request._max_price
    if not _has_pair(ceiling):
        raise PaymentError("token payment requires an input and output ceiling")
    counts = counts or next_counts(job)
    payload: dict[str, Any] = {
        "orchestrator": session._challenge.payment_params,
        "type": "tokens",
        "ManifestID": session.manifest_id,
        "tokens": counts,
        "maxPrice": ceiling,
    }
    if session._app:
        payload["app"] = session._app
    if session._state is not None:
        payload["state"] = session._state
    data = await _post_json(_signer_url(request._signer_url), payload, request._signer_headers)
    state = data.get("state")
    payment, segment = data.get("payment"), data.get("segCreds")
    if not isinstance(state, dict) or not isinstance(payment, str) or not isinstance(segment, str):
        raise PaymentError("remote signer response is missing payment state")
    session._state = state
    job.segment = segment
    count_signed(job, counts)
    return GetPaymentResponse(payment=payment, seg_creds=segment)


async def _fund(request: Any, session: Any) -> None:
    """Top the session up from its meter until the meter goes. Below the cap, output that waits or a
    balance under half a chunk buys the next chunk. At the cap the meter is watched, since it waits for a
    change while nothing is held back; output held back there is paid for once, and held back again ends
    the funding, since the meter would then answer at once, again and again."""
    job: TokenJob = request._tokens
    half = job.output_rate * job.output_chunk / 2
    while not job.released:
        meter = await _meter(session, job)
        if meter is None:
            job.released = True
            return
        waiting, balance = meter
        if waiting <= 0 and balance >= half:
            continue
        if not job.at_cap:
            await _top_up(request, session, job, next_counts(job, waiting))
        elif waiting > 0 and not job.shortfall_paid:
            job.shortfall_paid = True
            counts = shortfall_counts(job, waiting)
            if counts is None:
                job.released = True
            else:
                await _top_up(request, session, job, counts)
        elif waiting > 0:
            job.released = True


async def _top_up(request: Any, session: Any, job: TokenJob, counts: dict[str, int]) -> None:
    """Sign ``counts`` and post the payment. A signer that answers that the session's carried credit
    covers them has already paid the orchestrator for them: they count as signed."""
    try:
        await request._events.remember(session.manifest_id)
        try:
            signed = await sign_token_payment(request, session, counts)
        except LivepeerHTTPError as error:
            if error.status_code != NO_TICKETS:
                raise
            count_signed(job, counts)
            return
        await request._events.confirmed(session.manifest_id)
        await _post_payment(session._challenge.payment_url, signed)
    except SignerRefreshRequired:
        job.released = True
    except (PaymentError, LivepeerHTTPError, aiohttp.ClientError):
        job.released = True


async def _meter(session: Any, job: TokenJob) -> tuple[Decimal, Decimal] | None:
    url = _meter_url(session._challenge.payment_url)
    if url is None or not job.segment:
        return None
    try:
        status, payload = await _get_json(url, {SEGMENT: job.segment})
    except (TimeoutError, aiohttp.ClientError, ValueError):
        return None
    if status != 200 or not isinstance(payload, dict):
        return None
    try:
        waiting = Decimal(str(payload["waiting_wei"]))
        balance = Decimal(str(payload["balance_wei"]))
    except (KeyError, ArithmeticError, ValueError):
        return None
    return waiting, balance


def _has_pair(ceiling: object) -> bool:
    if not isinstance(ceiling, dict):
        return False
    prices = ceiling.get("prices")
    if not isinstance(prices, dict):
        return False
    return "input_tokens" in prices and "output_tokens" in prices


def _signer_url(signer_url: str) -> str:
    base = origin(signer_url)
    if base is None:
        raise PaymentError("invalid signer URL")
    return base + "/generate-live-payment"


def _meter_url(payment_url: str) -> str | None:
    if not payment_url.endswith("/payment"):
        return None
    return payment_url[: -len("payment")] + "meter"


async def _post_json(url: str, payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
    timeout = aiohttp.ClientTimeout(total=30)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.post(
            url,
            data=dumps_exact(payload),
            headers={**headers, "Content-Type": "application/json"},
            allow_redirects=False,
        ) as response,
    ):
        text = await response.text()
        if response.status == 480:
            raise SignerRefreshRequired(text)
        if response.status >= 300:
            raise LivepeerHTTPError(response.status, url, text)
        try:
            data = json.loads(text)
        except json.JSONDecodeError as error:
            raise PaymentError("remote signer response is not JSON") from error
        if not isinstance(data, dict):
            raise PaymentError("remote signer response is not an object")
        return data


async def _get_json(url: str, headers: dict[str, str]) -> tuple[int, object]:
    timeout = aiohttp.ClientTimeout(total=6)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.get(url, headers=headers, allow_redirects=False) as response,
    ):
        if response.status >= 300:
            return response.status, None
        return response.status, json.loads(await response.text())


async def _post_payment(url: str, signed: GetPaymentResponse) -> None:
    headers = {PAYMENT: signed.payment, SEGMENT: signed.seg_creds or ""}
    timeout = aiohttp.ClientTimeout(total=30)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.post(url, data=b"", headers=headers, allow_redirects=False) as response,
    ):
        if response.status >= 300:
            raise LivepeerHTTPError(response.status, url, await response.text())

"""Token payments the engine signs itself (D53, D94).

The SDK's payment request sends a type and a single ceiling. A tokens payment also sends the input
and output counts and a pair of ceilings, so this module posts that body, reads the orchestrator's
meter, and tops the session up one output chunk at a time. The meter is the orchestrator's word: it says
when to pay, never how much may be paid. What a call may sign (its input bound, its output cap, and output
no further ahead of delivery than the lookahead) is ``token_job``'s, and every signature passes its
``check_counts``. It does not follow redirects.

The request and reply format is ``token_reply``'s.
"""

import asyncio
import json
import logging
from decimal import Decimal
from typing import Any
from urllib.parse import urlsplit

import aiohttp
from livepeer_gateway.errors import LivepeerHTTPError, PaymentError, SignerRefreshRequired
from livepeer_gateway.remote_signer import GetPaymentResponse

from livepeer_builder.adapters.runner_address import origin
from livepeer_builder.adapters.signer_failures import refused_by_signer
from livepeer_builder.adapters.token_job import (
    OUTPUT_CHUNK,
    TokenJob,
    check_counts,
    count_signed,
    input_bound,
    input_estimate,
    next_counts,
    uncount,
)
from livepeer_builder.adapters.token_reply import dumps_exact, streaming_body
from livepeer_builder.contracts.openai import COMPLETIONS_PATH

SEGMENT = "Livepeer-Segment"
PAYMENT = "Livepeer-Payment"
NO_TICKETS = 482  # the signer's answer when the session's carried credit already covers a payment
# How long the funding waits for more of the reply when its output is as far ahead of delivery as it may be,
# before it reads the meter again.
DELIVERY_WAIT_S = 5.0
# How long the funding keeps reading a meter that does not answer before it takes the meter as gone. The
# meter can answer 404 until the orchestrator has taken the paid request, which the first read may beat,
# and one failed read is not the end of a session; the orchestrator's pause is 10 seconds.
METER_RETRY_S = 8.0
METER_INTERVAL_S = 0.2  # the least time between two meter reads
METER_TIMEOUT_S = 15.0  # the meter holds a read open for up to 5 seconds

_LOG = logging.getLogger(__name__)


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
    pair ceiling, or past any of the job's limits (``check_counts``). The counts are taken before the signer
    is asked, so a signature whose answer is lost (a timeout, a cancel) still counts against the limits;
    they are given back only when the signer certainly did not sign."""
    job: TokenJob = request._tokens
    ceiling = request._max_price
    if not _has_pair(ceiling):
        raise PaymentError("token payment requires an input and output ceiling")
    counts = counts or next_counts(job)
    if counts is None:
        raise PaymentError("token payment has nothing it may sign")
    check_counts(job, counts)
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
    url = _signer_url(request._signer_url)
    count_signed(job, counts)
    try:
        data = await _post_json(url, payload, request._signer_headers)
    except Exception as error:
        if refused_by_signer(error):
            uncount(job, counts)
        raise
    state = data.get("state")
    payment, segment = data.get("payment"), data.get("segCreds")
    if not isinstance(state, dict) or not isinstance(payment, str) or not isinstance(segment, str):
        raise PaymentError("remote signer response is missing payment state")
    session._state = state
    job.segment = segment
    return GetPaymentResponse(payment=payment, seg_creds=segment)


async def _fund(request: Any, session: Any) -> None:
    """Top the session up from its meter until the meter goes or the call ends. Output that waits, or a
    balance under half a chunk, buys what ``next_counts`` allows. With nothing it may sign, the funding
    waits for more of the reply while output is held to delivery, and ends when the meter holds back
    output past the cap: the meter would then answer at once, again and again. Every end is logged with
    its reason and counts, never the meter's words (D58)."""
    job: TokenJob = request._tokens
    half = job.output_rate * job.output_chunk / 2
    reason = "error"
    try:
        reason = await _funded(request, session, job, half)
    except asyncio.CancelledError:
        reason = "call_ended"
        raise
    finally:
        _log_end(job, reason)


async def _funded(request: Any, session: Any, job: TokenJob, half: Decimal) -> str:
    """The funding loop. Returns why it ended."""
    reads = _MeterReads(session, job)
    while True:
        meter = await reads.next()
        if meter is None:
            return "meter_gone"
        waiting, balance = meter
        if waiting <= 0 and balance >= half:
            continue
        ended = await _step(request, session, job, waiting)
        if ended is not None:
            return ended


async def _step(request: Any, session: Any, job: TokenJob, waiting: Decimal) -> str | None:
    """Pay what may be paid, or wait for delivery; the reason the funding ends, if it does."""
    counts = next_counts(job, waiting)
    if counts is not None:
        return await _top_up(request, session, counts)
    if job.at_cap:
        return "over_cap" if waiting > 0 else None
    await job.wait_for_delivery(DELIVERY_WAIT_S)
    return None


class _MeterReads:
    """One session's meter, read at most every ``METER_INTERVAL_S``, and gone once it has not answered for
    ``METER_RETRY_S``."""

    def __init__(self, session: Any, job: TokenJob) -> None:
        self._session, self._job = session, job
        self._last_read = self._last_answer = asyncio.get_running_loop().time()

    async def next(self) -> tuple[Decimal, Decimal] | None:
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(max(0.0, self._last_read + METER_INTERVAL_S - loop.time()))
            self._last_read = loop.time()
            meter = await _meter(self._session, self._job)
            if meter is not None:
                self._last_answer = loop.time()
                return meter
            if loop.time() - self._last_answer >= METER_RETRY_S:
                return None


async def _top_up(request: Any, session: Any, counts: dict[str, int]) -> str | None:
    """Sign ``counts`` and post the payment; the reason the funding ends when that fails. A signer that
    answers that the session's carried credit covers them has already paid the orchestrator for them: they
    count as signed."""
    try:
        await request._events.remember(session)  # once: a session already remembered is left as it is
        try:
            signed = await sign_token_payment(request, session, counts)
        except LivepeerHTTPError as error:
            if error.status_code == NO_TICKETS:
                return None
            _unless_refused(request, error)
            raise
        except (TimeoutError, aiohttp.ClientError, PaymentError) as error:
            _unless_refused(request, error)
            raise
        except asyncio.CancelledError:
            request._events.unknown = True  # cancelled while signing: the signer may have signed
            raise
        await request._events.confirmed()  # this chunk's signing is a charge: it counts (ISS-49)
        await _post_payment(session._challenge.payment_url, signed)
    except SignerRefreshRequired:
        return "signer_refresh"
    except PaymentError:
        return "payment_refused"
    except LivepeerHTTPError as error:
        return f"http_{error.status_code}"
    except TimeoutError:
        return "timeout"
    except aiohttp.ClientError:
        return "network"
    return None


def _unless_refused(request: Any, error: BaseException) -> None:
    """A top-up the signer may have signed makes the call's payment unknown. The manifest itself is not
    marked unpaid on a refusal: the session's earlier payments stand (D54)."""
    if not refused_by_signer(error):
        request._events.unknown = True


def _log_end(job: TokenJob, reason: str) -> None:
    _LOG.info(
        "token funding ended",
        extra={
            "event": "token_funding.ended",
            "reason": reason,
            "input_signed": job.input_signed,
            "output_signed": job.output_signed,
            "input_bound": job.input_bound,
            "output_cap": job.output_cap,
            "delivered_bytes": job.delivered_bytes,
            "reported_input": job.reported_input,
            "reported_output": job.reported_output,
        },
    )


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
    waiting, balance = _wei(payload.get("waiting_wei")), _wei(payload.get("balance_wei"))
    if waiting is None or balance is None:
        return None
    return waiting, balance


def _wei(value: object) -> Decimal | None:
    """A meter figure: a whole number of wei, from a JSON integer or a string of digits. Anything else (a
    float, a sign, a fraction, NaN, infinity) is not a figure, and the meter is read as gone."""
    if isinstance(value, int) and not isinstance(value, bool):
        return Decimal(value) if value >= 0 else None
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return Decimal(value)
    return None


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
    timeout = aiohttp.ClientTimeout(total=METER_TIMEOUT_S)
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

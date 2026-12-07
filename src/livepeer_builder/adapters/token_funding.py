"""Token payments the engine signs itself (D53, D88).

The SDK's payment request sends a type and a single ceiling. A tokens payment also sends the input
and output counts and a pair of ceilings, so this module posts that body, reads the orchestrator's
meter, and tops the session up one output chunk at a time. No payment signs output past the job's cap
(``max_completion_tokens`` or ``max_tokens``), and no job signs input past its bound: the most tokens its
body can hold, never the orchestrator's word. What the meter holds back beyond a chunk is input the
estimate fell short of, paid within that bound; at the cap it is paid once. It does not follow redirects.

It also owns the token reply's format (D88 (8)). The runner is always asked to stream with usage on every
chunk. A caller that did not ask to stream gets one completion assembled from the chunks, tool calls
included; one that did gets the chunks as they arrive (``TokenStream``), with only the usage it asked for.
"""

import asyncio
import json
import math
import re
import secrets
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, NamedTuple
from urllib.parse import urlsplit

import aiohttp
from livepeer_gateway.errors import LivepeerHTTPError, PaymentError, SignerRefreshRequired
from livepeer_gateway.remote_signer import GetPaymentResponse

from livepeer_builder.adapters.reply_body import ReplyBody
from livepeer_builder.adapters.runner_address import origin
from livepeer_builder.contracts import MeasuredUsage
from livepeer_builder.contracts.openai import COMPLETIONS_PATH

OUTPUT_CHUNK = 256
# Prompt tokens the runner's chat template adds that are not in the body (role markers, a default system
# prompt, the generation prompt). The body's own JSON keys already outweigh them; this is the margin.
TEMPLATE_TOKENS = 256
_DIGITS = r"(-?(?:0|[1-9]\d*)(?:\.\d+)?)"
SEGMENT = "Livepeer-Segment"
PAYMENT = "Livepeer-Payment"
NO_TICKETS = 482  # the signer's answer when the session's carried credit already covers a payment


class TokenJob:
    """The counts one token-priced call has signed for, and whether its meter gave up.

    ``output_cap`` is the most output the call can produce, from its body; ``None`` when the body sets
    none. ``input_bound`` is the most input the job may ever sign, worked out from its body, so a meter
    that overstates what it holds back cannot draw more; with none given it is the estimate.
    ``shortfall_paid`` is set once the one payment at the cap for an input estimate that fell short is
    made."""

    def __init__(
        self,
        caller_streams: bool,
        input_tokens: int,
        output_chunk: int,
        output_cap: int | None,
        input_rate: Decimal,
        output_rate: Decimal,
        text: bool = False,
        caller_usage: bool = False,
        caller_continuous_usage: bool = False,
        input_bound: int | None = None,
    ) -> None:
        self.caller_streams = caller_streams
        self.text = text  # a text completion (/v1/completions), not a chat completion
        # The caller's own stream_options: which of the usage the engine asks for it is to see.
        self.caller_usage = caller_usage
        self.caller_continuous_usage = caller_continuous_usage
        self.input_tokens = input_tokens
        self.input_bound = input_tokens if input_bound is None else max(input_bound, input_tokens)
        self.output_chunk = output_chunk
        self.output_cap = output_cap
        self.input_rate = input_rate
        self.output_rate = output_rate
        self.input_signed = 0
        self.output_signed = 0
        self.shortfall_paid = False
        self.released = False
        self.segment = ""

    @property
    def at_cap(self) -> bool:
        """Every output token the call can produce is signed for."""
        return self.output_cap is not None and self.output_signed >= self.output_cap


def dumps_exact(value: object) -> bytes:
    """JSON whose decimals are their decimal digits, never a binary float.

    Each ``Decimal`` is first written as a string under a marker made for this call, then unquoted. The
    marker is plain hex, so JSON writes it as it is, and no string the caller sent can carry it.
    """
    mark = secrets.token_hex(16)

    def convert(item: object) -> str:
        if isinstance(item, Decimal):
            return f"{mark}:{item:f}"
        raise TypeError(type(item))

    text = json.dumps(value, default=convert, separators=(",", ":"))
    return re.sub(f'"{mark}:{_DIGITS}"', r"\1", text).encode()


def context_limit(metadata: str | None) -> int | None:
    """``max_context`` from a runner's metadata, when it is a positive integer."""
    if not metadata:
        return None
    try:
        data = json.loads(metadata)
    except json.JSONDecodeError:
        return None
    value = data.get("max_context") if isinstance(data, dict) else None
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def prepare_token_request(request: Any) -> None:
    """Force a streaming body for a tokens rate, and remember the first chunk the call will buy."""
    rate = request._rate
    if rate is None or rate.unit != "tokens" or rate.components is None:
        return
    try:
        body, caller, cap = _streaming_body(request._body)
    except ValueError as error:
        raise request._events.error("payment_refused", str(error)) from error
    request._body = body
    estimate = _input_estimate(body, request._max_context)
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
        input_bound=_input_bound(body, request._max_context),
    )


def token_stream(request: Any) -> "TokenStream | None":
    """The reader a token-priced reply passes through on its way to a caller as it arrives."""
    job: TokenJob | None = request._tokens
    return None if job is None else TokenStream(job)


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
    counts = counts or _next_counts(job)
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
    _count_signed(job, counts)
    return GetPaymentResponse(payment=payment, seg_creds=segment)


async def finish_token_reply(request: Any, body: ReplyBody, content_type: str) -> tuple[ReplyBody, str]:
    """Read the metered usage. A caller that did not ask to stream gets one completion: a text completion
    for ``/v1/completions``, else a chat completion."""
    job: TokenJob | None = request._tokens
    if job is None:
        return body, content_type
    try:
        content, usage = _assemble(body.content, job)
    except ValueError as error:
        raise request._events.error("http", str(error)) from error
    request.usage = usage
    if job.caller_streams:
        return body, content_type
    return ReplyBody(content), "application/json"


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
            await _top_up(request, session, job, _next_counts(job, waiting))
        elif waiting > 0 and not job.shortfall_paid:
            job.shortfall_paid = True
            counts = _shortfall_counts(job, waiting)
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
            _count_signed(job, counts)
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


def _next_counts(job: TokenJob, waiting: Decimal = Decimal(0)) -> dict[str, int]:
    """The next chunk of output, within the cap. The first payment adds the input estimate. When the
    meter holds back more than the chunk pays, the input the estimate fell short of is paid with it, in
    the same payment, since the orchestrator waits only a short grace, too short for chunk after chunk;
    never past the job's input bound, whatever the meter says."""
    room = job.output_chunk
    if job.output_cap is not None:
        room = min(room, job.output_cap - job.output_signed)
    if room <= 0:
        raise PaymentError("token payment is over the job's output budget")
    first = job.input_tokens if job.input_signed == 0 else 0
    behind = waiting - job.output_rate * room
    extra = 0
    if behind > 0 and job.input_rate > 0:
        extra = min(_input_for(job, behind), max(0, _input_room(job) - first))
    return {"input": first + extra, "output": room}


def _shortfall_counts(job: TokenJob, waiting: Decimal) -> dict[str, int] | None:
    """Enough input tokens to pay what the meter holds back, within the job's input bound; ``None`` when
    input can pay nothing more: the bound is reached, or input is free."""
    room = _input_room(job)
    if room <= 0 or job.input_rate <= 0:
        return None
    return {"input": min(max(1, _input_for(job, waiting)), room), "output": 0}


def _input_room(job: TokenJob) -> int:
    """Input tokens the job may still sign."""
    return max(0, job.input_bound - job.input_signed)


def _input_for(job: TokenJob, wei: Decimal) -> int:
    """The fewest input tokens that pay ``wei``."""
    return math.ceil(wei / job.input_rate)


def _count_signed(job: TokenJob, counts: dict[str, int]) -> None:
    job.input_signed += counts["input"]
    job.output_signed += counts["output"]


class _CallerStream(NamedTuple):
    """What the caller's body asked of the stream, before the engine's own options replace it."""

    streams: bool
    usage: bool
    continuous_usage: bool


def _streaming_body(raw: bytes) -> tuple[bytes, _CallerStream, int | None]:
    try:
        payload = json.loads(raw, parse_float=Decimal)
    except json.JSONDecodeError as error:
        raise ValueError("a token priced request must be a JSON object") from error
    if not isinstance(payload, dict):
        raise ValueError("a token priced request must be a JSON object")
    streams = payload.get("stream") is True
    payload["stream"] = True
    options = payload.get("stream_options")
    if not isinstance(options, dict):
        options = {}
    caller = _CallerStream(
        streams=streams,
        usage=streams and options.get("include_usage") is True,
        continuous_usage=streams and options.get("continuous_usage_stats") is True,
    )
    options["include_usage"] = True
    options["continuous_usage_stats"] = True
    payload["stream_options"] = options
    return dumps_exact(payload), caller, _output_cap(payload)


def _output_cap(payload: dict[str, Any]) -> int | None:
    """The most output a call can produce. A chat body may set ``max_completion_tokens`` beside
    ``max_tokens``; runners differ on which one wins, so the larger is the cap and no payment stops
    short of what the runner produces."""
    caps = [
        cap
        for cap in (payload.get("max_tokens"), payload.get("max_completion_tokens"))
        if isinstance(cap, int) and not isinstance(cap, bool) and cap > 0
    ]
    return max(caps) if caps else None


def _input_bound(body: bytes, max_context: int | None) -> int:
    """The most input tokens a body can be. A token is at least one byte, so a prompt has no more tokens
    than its body has bytes, plus what the template adds; the runner's context, when known, is tighter."""
    bound = len(body) + TEMPLATE_TOKENS
    if max_context is not None:
        bound = min(bound, max_context)
    return bound


def _input_estimate(body: bytes, max_context: int | None) -> int:
    estimate = max(1, (len(body) + 2) // 3)
    if max_context is not None:
        estimate = min(estimate, max_context)
    return estimate


def _assemble(raw: bytes, job: TokenJob) -> tuple[bytes, MeasuredUsage]:
    reply = _Reply()
    for event in raw.decode().split("\n\n"):
        payload = _chunk(_event_data(event))
        if payload is not None:
            reply.read(payload)
    measured, counts = _measured(reply, job)
    return dumps_exact(reply.completion(job.text, counts)), measured


def _chunk(data: str | None) -> dict[str, Any] | None:
    """One event's completion chunk; ``None`` for the end marker or anything that is not a chunk. An error
    event is a ``ValueError``: the orchestrator stopped the stream."""
    if data is None or data == "[DONE]":
        return None
    payload = json.loads(data)
    if isinstance(payload, dict) and "error" in payload:
        message = payload["error"]
        text = message.get("message") if isinstance(message, dict) else None
        raise ValueError(text or "the orchestrator stopped the token stream")
    return payload if isinstance(payload, dict) else None


def _measured(reply: "_Reply", job: TokenJob) -> tuple[MeasuredUsage, dict[str, int]]:
    """The job's measured usage from the last usage a stream reported, and the counts in OpenAI's shape."""
    usage = reply.usage
    if usage is None:
        raise ValueError("completion did not report token usage")
    prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
    if type(prompt) is not int or type(completion) is not int or prompt < 0 or completion < 0:
        raise ValueError("completion did not report token usage")
    metered = job.input_rate * prompt + job.output_rate * completion
    measured = MeasuredUsage(
        quantities={"input_tokens": prompt, "output_tokens": completion},
        source="engine_meter",
        reported_at=datetime.now(UTC),
        metered_wei=metered,
    )
    counts = {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}
    return measured, counts


class TokenStream:
    """A token-priced reply on its way to a caller that asked to stream, as it arrives (D88 (8)).

    ``feed`` takes the runner's bytes as they come (an event or a UTF-8 character may be split anywhere)
    and returns the whole events it completed, for the caller. Each is the runner's own, except the usage
    the engine asked for and the caller did not: ``usage`` is taken off every chunk unless the caller set
    ``continuous_usage_stats``, and the closing usage-only chunk is dropped unless it set
    ``include_usage``. ``finish`` returns what is left and the job's measured usage; an error event, or a
    stream that never reported usage, is a ``ValueError``, as a reply read whole is.
    """

    def __init__(self, job: TokenJob) -> None:
        self._job = job
        self._pending = b""
        self._reply = _Reply()
        self._error: str | None = None

    def feed(self, data: bytes) -> bytes:
        self._pending += data.replace(b"\r\n", b"\n") if b"\r" in data else data
        *complete, self._pending = self._pending.split(b"\n\n")
        return b"".join(self._relay(event) for event in complete)

    def finish(self) -> tuple[bytes, MeasuredUsage]:
        rest = self._relay(self._pending) if self._pending.strip() else b""
        self._pending = b""
        if self._error is not None:
            raise ValueError(self._error)
        measured, _ = _measured(self._reply, self._job)
        return rest, measured

    def _relay(self, event: bytes) -> bytes:
        text = event.decode()
        try:
            payload = _chunk(_event_data(text))
        except ValueError as error:
            self._error = self._error or str(error)
            return event + b"\n\n"
        except json.JSONDecodeError:
            return event + b"\n\n"
        if payload is None:
            return event + b"\n\n"
        self._reply.read(payload)
        if "usage" not in payload or self._job.caller_continuous_usage:
            return event + b"\n\n"
        if not payload.get("choices"):  # the closing usage chunk
            return event + b"\n\n" if self._job.caller_usage else b""
        shown = {name: value for name, value in payload.items() if name != "usage"}
        return b"data: " + json.dumps(shown, ensure_ascii=False, separators=(",", ":")).encode() + b"\n\n"


class _Reply:
    """What a stream of completion chunks adds up to: its id, model and time, the text, why it ended,
    and the usage of its last chunk that reports one."""

    def __init__(self) -> None:
        self.head: dict[str, Any] = {}
        self.content: list[str] = []
        self.reasoning: list[str] = []
        self.finish_reason: object = None
        self.usage: dict[str, Any] | None = None
        self.tool_calls: dict[int, dict[str, Any]] = {}  # by the index each delta names

    def read(self, chunk: dict[str, Any]) -> None:
        for name in ("id", "created", "model", "system_fingerprint"):
            if name not in self.head and chunk.get(name) is not None:
                self.head[name] = chunk[name]
        choices = chunk.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            choice = choices[0]
            delta = choice.get("delta")
            if isinstance(delta, dict):  # a chat chunk
                self._add(self.content, delta.get("content"))
                self._add(self.reasoning, delta.get("reasoning_content", delta.get("reasoning")))
                calls = delta.get("tool_calls")
                if isinstance(calls, list):
                    for call in calls:
                        if isinstance(call, dict):
                            self._add_call(call)
            self._add(self.content, choice.get("text"))  # a text completion chunk
            if choice.get("finish_reason") is not None:
                self.finish_reason = choice["finish_reason"]
        reported = chunk.get("usage")
        if isinstance(reported, dict):
            self.usage = reported

    @staticmethod
    def _add(parts: list[str], value: object) -> None:
        if isinstance(value, str):
            parts.append(value)

    def _add_call(self, delta: dict[str, Any]) -> None:
        """One tool call delta: its id, type and name come once, and its arguments in pieces."""
        index = delta.get("index", len(self.tool_calls))
        if not isinstance(index, int):
            return
        fresh: dict[str, Any] = {"id": None, "type": "function", "name": [], "arguments": []}
        call = self.tool_calls.setdefault(index, fresh)
        if isinstance(delta.get("id"), str):
            call["id"] = delta["id"]
        if isinstance(delta.get("type"), str):
            call["type"] = delta["type"]
        function = delta.get("function")
        if isinstance(function, dict):
            self._add(call["name"], function.get("name"))
            self._add(call["arguments"], function.get("arguments"))

    def _calls(self) -> list[dict[str, Any]]:
        return [
            {
                "id": call["id"],
                "type": call["type"],
                "function": {"name": "".join(call["name"]), "arguments": "".join(call["arguments"])},
            }
            for _, call in sorted(self.tool_calls.items())
        ]

    def completion(self, text: bool, usage: dict[str, int]) -> dict[str, Any]:
        choice: dict[str, Any] = {"index": 0}
        if text:
            choice["text"] = "".join(self.content)
        else:
            # A reply that only calls tools has no content, which OpenAI writes as null.
            said = "".join(self.content)
            content = said if said or not self.tool_calls else None
            message: dict[str, Any] = {"role": "assistant", "content": content}
            if self.reasoning:
                message["reasoning_content"] = "".join(self.reasoning)
            if self.tool_calls:
                message["tool_calls"] = self._calls()
            choice["message"] = message
        choice["finish_reason"] = self.finish_reason
        kind = "text_completion" if text else "chat.completion"
        return {**self.head, "object": kind, "choices": [choice], "usage": usage}


def _event_data(event: str) -> str | None:
    lines = [line[5:].lstrip() for line in event.split("\n") if line.startswith("data:")]
    text = "\n".join(lines).strip()
    return text or None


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

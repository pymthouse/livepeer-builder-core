"""A token-priced call's payments, against a loopback signer and orchestrator (D88).

One aiohttp server plays the signer (``/generate-live-payment``) and the orchestrator's payment and meter
endpoints, so ``adapters/token_funding.py`` posts and reads over real HTTP. The call and its payment
session are stand-ins with the attributes the module reads of ``runner_call``'s objects.
"""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from livepeer_gateway.errors import LivepeerHTTPError, PaymentError, SignerRefreshRequired

from livepeer_builder.adapters.reply_body import ReplyBody
from livepeer_builder.adapters.token_funding import (
    PAYMENT,
    SEGMENT,
    _fund,
    _has_pair,
    _meter,
    begin_funding,
    prepare_token_request,
    sign_token_payment,
    stop_funding,
)
from livepeer_builder.adapters.token_job import (
    OUTPUT_CHUNK,
    TEMPLATE_TOKENS,
    TokenJob,
    context_limit,
    next_counts,
)
from livepeer_builder.adapters.token_reply import (
    TokenStream,
    finish_token_reply,
    streaming_body,
)
from livepeer_builder.contracts import NetworkRate

CEILING = {
    "currency": "WEI",
    "unit": "tokens",
    "prices": {"input_tokens": Decimal("0.5"), "output_tokens": Decimal("2.25")},
}
STREAM = (
    b'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],'
    b'"usage":{"prompt_tokens":4,"completion_tokens":1}}\n\ndata: [DONE]\n\n'
)
Answer = tuple[int, Any]  # a status and a JSON body; a body of bytes is sent as it is


@dataclass
class Orchestra:
    """What the signer and the orchestrator answer, in order, and what each was sent."""

    server: TestServer
    signs: list[Answer] = field(default_factory=list)
    meters: list[Answer] = field(default_factory=list)
    payments: list[int] = field(default_factory=list)
    signed: list[dict[str, Any]] = field(default_factory=list)
    signer_headers: list[str | None] = field(default_factory=list)
    metered: list[str | None] = field(default_factory=list)
    paid: list[tuple[str | None, str | None]] = field(default_factory=list)

    def url(self, path: str) -> str:
        return str(self.server.make_url(path))


def _reply(answer: Answer) -> web.Response:
    status, body = answer
    if isinstance(body, bytes):
        return web.Response(status=status, body=body)
    return web.json_response(body, status=status)


def _signature(state: str = "s1", segment: str = "seg-1") -> Answer:
    return 200, {"payment": "ticket", "segCreds": segment, "state": {"n": state}}


@pytest.fixture
async def orchestra() -> AsyncIterator[Orchestra]:
    app = web.Application()
    holder: list[Orchestra] = []

    async def sign(request: web.Request) -> web.Response:
        net = holder[0]
        net.signed.append(json.loads(await request.text(), parse_float=Decimal))
        net.signer_headers.append(request.headers.get("Authorization"))
        return _reply(net.signs.pop(0) if net.signs else _signature())

    async def meter(request: web.Request) -> web.Response:
        net = holder[0]
        net.metered.append(request.headers.get(SEGMENT))
        return _reply(net.meters.pop(0) if net.meters else (404, b""))

    async def pay(request: web.Request) -> web.Response:
        net = holder[0]
        net.paid.append((request.headers.get(PAYMENT), request.headers.get(SEGMENT)))
        return web.Response(status=net.payments.pop(0) if net.payments else 200)

    app.router.add_post("/generate-live-payment", sign)
    app.router.add_get("/live/meter", meter)
    app.router.add_post("/live/payment", pay)
    async with TestServer(app) as server:
        holder.append(Orchestra(server))
        yield holder[0]


class Events:
    """The call's job events: each step the funding takes, and the error it raises."""

    def __init__(self) -> None:
        self.log: list[str] = []

    async def remember(self, manifest_id: str) -> None:
        self.log.append(f"remember {manifest_id}")

    async def confirmed(self, manifest_id: str) -> None:
        self.log.append(f"confirmed {manifest_id}")

    def error(self, kind: str, message: str) -> RuntimeError:
        return RuntimeError(f"{kind}: {message}")


def job(**changes: Any) -> TokenJob:
    made = TokenJob(False, 10, OUTPUT_CHUNK, None, Decimal("1"), Decimal("2"))
    for name, value in changes.items():
        setattr(made, name, value)
    return made


def started(**changes: Any) -> TokenJob:
    """A job whose first payment, the input estimate and one chunk, is signed."""
    return job(input_signed=10, output_signed=OUTPUT_CHUNK, segment="seg-0", **changes)


def call(net: Orchestra, tokens: TokenJob | None = None, **changes: Any) -> SimpleNamespace:
    made = SimpleNamespace(
        _tokens=tokens or job(),
        _max_price=CEILING,
        _signer_url=net.url("/any/path"),
        _signer_headers={"Authorization": "Bearer signer"},
        _events=Events(),
        _payment_type="tokens",
        usage=None,
    )
    for name, value in changes.items():
        setattr(made, name, value)
    return made


def session(net: Orchestra, **changes: Any) -> SimpleNamespace:
    made = SimpleNamespace(
        _challenge=SimpleNamespace(payment_params={"p": 1}, payment_url=net.url("/live/payment")),
        manifest_id="manifest-1",
        _app=None,
        _state=None,
    )
    for name, value in changes.items():
        setattr(made, name, value)
    return made


# -- signing -----------------------------------------------------------------------------------------


async def test_the_first_payment_signs_the_input_estimate_and_one_chunk_with_exact_ceilings(
    orchestra: Orchestra,
) -> None:
    request, paying = call(orchestra), session(orchestra, _app="blueclaw/chat", _state={"n": "s0"})
    signed = await sign_token_payment(request, paying)
    (sent,) = orchestra.signed
    assert sent == {
        "orchestrator": {"p": 1},
        "type": "tokens",
        "ManifestID": "manifest-1",
        "tokens": {"input": 10, "output": OUTPUT_CHUNK},
        "maxPrice": CEILING,  # decimals as their digits: 0.5 and 2.25, never a binary float
        "app": "blueclaw/chat",
        "state": {"n": "s0"},
    }
    assert orchestra.signer_headers == ["Bearer signer"]
    assert (signed.payment, signed.seg_creds) == ("ticket", "seg-1")
    assert (paying._state, request._tokens.segment, request._tokens.output_signed) == (
        {"n": "s1"},
        "seg-1",
        256,
    )


async def test_the_first_payment_of_a_capped_job_signs_no_more_output_than_the_cap(
    orchestra: Orchestra,
) -> None:
    request = call(orchestra, job(output_cap=16))
    await sign_token_payment(request, session(orchestra))
    assert orchestra.signed[0]["tokens"] == {"input": 10, "output": 16}
    assert (request._tokens.input_signed, request._tokens.output_signed, request._tokens.at_cap) == (
        10,
        16,
        True,
    )


async def test_a_later_payment_signs_only_more_output(orchestra: Orchestra) -> None:
    request = call(orchestra, started())
    await sign_token_payment(request, session(orchestra))
    assert orchestra.signed[0]["tokens"] == {"input": 0, "output": OUTPUT_CHUNK}
    assert "app" not in orchestra.signed[0] and "state" not in orchestra.signed[0]
    assert request._tokens.output_signed == 512


@pytest.mark.parametrize("ceiling", [None, {"prices": None}, {"prices": {"input_tokens": 1}}])
async def test_nothing_is_signed_without_both_token_ceilings(orchestra: Orchestra, ceiling: object) -> None:
    with pytest.raises(PaymentError, match="input and output ceiling"):
        await sign_token_payment(call(orchestra, _max_price=ceiling), session(orchestra))
    assert orchestra.signed == []


@pytest.mark.parametrize(
    ("answer", "error", "match"),
    [
        ((480, b"refresh"), SignerRefreshRequired, "refresh"),
        ((503, b"price feed down"), LivepeerHTTPError, "503"),
        ((200, b"not json"), PaymentError, "not JSON"),
        ((200, [1]), PaymentError, "not an object"),
        ((200, {"payment": "t", "state": {}}), PaymentError, "missing payment state"),
    ],
)
async def test_a_signer_answer_that_is_not_a_payment_is_an_error(
    orchestra: Orchestra, answer: Answer, error: type[Exception], match: str
) -> None:
    orchestra.signs = [answer]
    with pytest.raises(error, match=match):
        await sign_token_payment(call(orchestra), session(orchestra))


async def test_a_signer_url_with_no_usable_origin_is_refused(orchestra: Orchestra) -> None:
    with pytest.raises(PaymentError, match="invalid signer URL"):
        await sign_token_payment(call(orchestra, _signer_url="not a url"), session(orchestra))


def test_a_job_at_its_output_budget_signs_no_more() -> None:
    assert next_counts(job(input_signed=10, output_signed=100, output_cap=300)) == {
        "input": 0,
        "output": 200,
    }
    with pytest.raises(PaymentError, match="output budget"):
        next_counts(job(input_signed=10, output_signed=300, output_cap=300))


@pytest.mark.parametrize(("cap", "chunks"), [(1000, [256, 256, 256, 232]), (512, [256, 256])])
def test_payments_after_the_first_fill_the_cap_and_stop_on_it(cap: int, chunks: list[int]) -> None:
    made, signed = job(output_cap=cap), []
    while not made.at_cap:
        counts = next_counts(made)
        signed.append(counts["output"])
        made.input_signed += counts["input"]
        made.output_signed += counts["output"]
    assert signed == chunks


def test_a_pair_needs_a_prices_object() -> None:
    assert _has_pair(CEILING)
    assert not _has_pair({"prices": []})


# -- topping up from the meter ----------------------------------------------------------------------


async def test_the_funding_tops_up_when_output_waits_and_stops_when_the_meter_goes(
    orchestra: Orchestra,
) -> None:
    orchestra.meters = [
        (200, {"waiting_wei": 0, "balance_wei": 10_000}),  # funded: read again
        (200, {"waiting_wei": "12", "balance_wei": 0}),  # output is waiting: top up
        (404, b""),  # the session is over
    ]
    request = call(orchestra, started())
    await _fund(request, session(orchestra))
    assert orchestra.metered == ["seg-0", "seg-0", "seg-1"]
    assert orchestra.signed[0]["tokens"] == {"input": 0, "output": OUTPUT_CHUNK}
    assert orchestra.paid == [("ticket", "seg-1")]
    assert request._events.log == ["remember manifest-1", "confirmed manifest-1"]
    assert request._tokens.released


async def test_held_back_input_past_one_chunk_is_paid_with_the_next_chunk_in_one_payment(
    orchestra: Orchestra,
) -> None:
    # A prompt the estimate undercounted: the meter holds back 1,000 wei, a chunk pays 512 of it.
    orchestra.meters = [(200, {"waiting_wei": "1000", "balance_wei": 0}), (404, b"")]
    request = call(orchestra, started(input_bound=10_000))
    await _fund(request, session(orchestra))
    assert [sent["tokens"] for sent in orchestra.signed] == [{"input": 488, "output": OUTPUT_CHUNK}]
    assert orchestra.paid == [("ticket", "seg-1")]


def test_a_chunk_that_pays_what_waits_adds_no_input() -> None:
    assert next_counts(started(input_bound=10_000), Decimal(2 * OUTPUT_CHUNK)) == {
        "input": 0,
        "output": OUTPUT_CHUNK,
    }


async def test_a_meter_that_overstates_what_it_holds_back_draws_no_input_past_the_bound(
    orchestra: Orchestra,
) -> None:
    # 10 input signed of a bound of 110: whatever the meter claims, 100 more input is all it can draw.
    huge = {"waiting_wei": str(10**30), "balance_wei": 0}
    orchestra.meters = [(200, huge), (200, huge), (404, b"")]
    request = call(orchestra, started(input_bound=110))
    await _fund(request, session(orchestra))
    assert [sent["tokens"] for sent in orchestra.signed] == [
        {"input": 100, "output": OUTPUT_CHUNK},
        {"input": 0, "output": OUTPUT_CHUNK},
    ]
    assert request._tokens.input_signed == 110


def test_a_job_with_no_bound_given_signs_no_input_past_its_estimate() -> None:
    assert next_counts(started(), Decimal(10**30)) == {"input": 0, "output": OUTPUT_CHUNK}


async def test_at_the_cap_the_shortfall_is_paid_within_the_bound(orchestra: Orchestra) -> None:
    orchestra.meters = [(200, {"waiting_wei": str(10**30), "balance_wei": 0}), (404, b"")]
    request = call(orchestra, started(output_cap=OUTPUT_CHUNK, input_bound=15))
    await _fund(request, session(orchestra))
    assert [sent["tokens"] for sent in orchestra.signed] == [{"input": 5, "output": 0}]


@pytest.mark.parametrize(
    "changes", [{}, {"input_bound": 10_000, "input_rate": Decimal(0)}], ids=["no-room", "free"]
)
async def test_at_the_cap_with_no_input_left_to_pay_the_funding_ends_unpaid(
    orchestra: Orchestra, changes: dict[str, Any]
) -> None:
    orchestra.meters = [(200, {"waiting_wei": "7", "balance_wei": 0})]
    request = call(orchestra, started(output_cap=OUTPUT_CHUNK, **changes))
    await _fund(request, session(orchestra))
    assert orchestra.signed == [] and request._tokens.released and len(orchestra.metered) == 1


def test_free_input_adds_no_input_for_what_waits() -> None:
    assert next_counts(started(input_rate=Decimal(0), input_bound=10**6), Decimal(10_000)) == {
        "input": 0,
        "output": OUTPUT_CHUNK,
    }


async def test_at_the_cap_the_funding_watches_the_meter_and_signs_nothing_while_nothing_waits(
    orchestra: Orchestra,
) -> None:
    orchestra.meters = [
        (200, {"waiting_wei": 0, "balance_wei": 3}),
        (404, b""),
    ]  # a reply that ends at its cap
    request = call(orchestra, started(output_cap=OUTPUT_CHUNK))
    await _fund(request, session(orchestra))
    assert orchestra.signed == [] and len(orchestra.metered) == 2 and request._tokens.released


async def test_output_held_back_at_the_cap_is_an_input_shortfall_paid_once(orchestra: Orchestra) -> None:
    orchestra.meters = [
        (
            200,
            {"waiting_wei": "7", "balance_wei": 0},
        ),  # the input estimate fell short: 7 wei at 2 wei a token
        (200, {"waiting_wei": 0, "balance_wei": 1}),  # paid
        (404, b""),
    ]
    request = call(orchestra, started(output_cap=OUTPUT_CHUNK, input_rate=Decimal("2"), input_bound=100))
    await _fund(request, session(orchestra))
    assert [sent["tokens"] for sent in orchestra.signed] == [{"input": 4, "output": 0}]
    assert orchestra.paid == [("ticket", "seg-1")]
    assert (request._tokens.input_signed, request._tokens.output_signed) == (14, OUTPUT_CHUNK)


async def test_output_held_back_again_after_the_shortfall_ends_the_funding(orchestra: Orchestra) -> None:
    orchestra.meters = [
        (200, {"waiting_wei": 1, "balance_wei": 0}),
        (200, {"waiting_wei": 1, "balance_wei": 0}),
    ]
    request = call(orchestra, started(output_cap=OUTPUT_CHUNK, input_bound=100))
    await _fund(request, session(orchestra))
    assert len(orchestra.signed) == 1 and len(orchestra.metered) == 2 and request._tokens.released


async def test_a_payment_the_signer_s_carried_credit_covers_counts_as_signed(orchestra: Orchestra) -> None:
    orchestra.signs = [(482, b"no tickets needed")]
    orchestra.meters = [(200, {"waiting_wei": 1, "balance_wei": 0}), (404, b"")]
    request = call(orchestra, started())
    await _fund(request, session(orchestra))
    assert orchestra.paid == []  # nothing to post: the orchestrator already holds that credit
    assert request._tokens.output_signed == 2 * OUTPUT_CHUNK
    assert request._events.log == ["remember manifest-1"]
    assert len(orchestra.metered) == 2  # it went on reading the meter


@pytest.mark.parametrize(
    ("signs", "payments"),
    [([(480, b"refresh")], []), ([(500, b"down")], []), ([], [402])],
    ids=["signer-refresh", "signer-error", "payment-refused"],
)
async def test_a_failed_top_up_releases_the_job(
    orchestra: Orchestra, signs: list[Answer], payments: list[int]
) -> None:
    orchestra.signs, orchestra.payments = signs, payments
    orchestra.meters = [(200, {"waiting_wei": 1, "balance_wei": 0})]
    request = call(orchestra, started())
    await _fund(request, session(orchestra))
    assert request._tokens.released
    assert len(orchestra.metered) == 1  # it did not read the meter again


@pytest.mark.parametrize(
    "answer",
    [(500, b""), (200, b"[1]"), (200, {"waiting_wei": 1}), (200, {"waiting_wei": "x", "balance_wei": 1})],
    ids=["status", "not-object", "missing", "not-number"],
)
async def test_a_meter_that_does_not_answer_with_both_figures_is_no_meter(
    orchestra: Orchestra, answer: Answer
) -> None:
    orchestra.meters = [answer]
    assert await _meter(session(orchestra), job(segment="seg-0")) is None


async def test_there_is_no_meter_before_a_segment_or_off_a_payment_url(orchestra: Orchestra) -> None:
    assert await _meter(session(orchestra), job()) is None
    elsewhere = session(orchestra, _challenge=SimpleNamespace(payment_url=orchestra.url("/live/pay")))
    assert await _meter(elsewhere, job(segment="seg-0")) is None
    gone = session(orchestra, _challenge=SimpleNamespace(payment_url="http://127.0.0.1:9/live/payment"))
    assert await _meter(gone, job(segment="seg-0")) is None  # the connection is refused
    assert orchestra.metered == []


async def test_the_meter_s_figures_are_decimals(orchestra: Orchestra) -> None:
    orchestra.meters = [(200, {"waiting_wei": "1.5", "balance_wei": 7})]
    assert await _meter(session(orchestra), job(segment="seg-0")) == (Decimal("1.5"), Decimal(7))


# -- which loop funds a call, and stopping it ----------------------------------------------------------


async def test_each_payment_type_gets_its_own_funding() -> None:
    ran: list[str] = []

    async def run_payments() -> None:
        ran.append("live")

    live = SimpleNamespace(run_payments=run_payments)
    assert begin_funding(SimpleNamespace(_payment_type="tokens"), None) is None
    assert begin_funding(SimpleNamespace(_payment_type="per_request"), live) is None
    task = begin_funding(SimpleNamespace(_payment_type="live"), live)
    assert task is not None
    await task
    assert ran == ["live"]
    tokens = begin_funding(SimpleNamespace(_payment_type="tokens", _tokens=job(released=True)), live)
    assert tokens is not None
    await tokens  # a released job funds nothing


async def test_stopping_the_funding_absorbs_its_own_failure() -> None:
    async def fails() -> None:
        raise PaymentError("gone")

    task = asyncio.create_task(fails())
    await asyncio.sleep(0)
    await stop_funding(task)
    await stop_funding(None)
    assert task.done()


# -- the request and the reply -----------------------------------------------------------------------------


def tokens_rate() -> NetworkRate:
    return NetworkRate.model_validate(
        {
            "amount": "2",
            "currency": "WEI",
            "unit": "tokens",
            "components": {"input_tokens": "1", "output_tokens": "2"},
        }
    )


def test_only_a_tokens_rate_changes_the_request() -> None:
    request = SimpleNamespace(_rate=None, _body=b"{}", _tokens=None)
    prepare_token_request(request)
    assert (request._body, request._tokens) == (b"{}", None)


def test_a_tokens_request_streams_with_usage_and_keeps_its_cap_and_context() -> None:
    body = b'{"messages":[],"max_tokens":40,"stream_options":"x","temperature":0.1}'
    request = SimpleNamespace(
        _rate=tokens_rate(), _body=body, _max_context=2, url="https://o.example/v1/chat/completions"
    )
    prepare_token_request(request)
    assert json.loads(request._body) == {
        "messages": [],
        "max_tokens": 40,
        "temperature": 0.1,
        "stream": True,
        "stream_options": {"include_usage": True, "continuous_usage_stats": True},
    }
    assert b'"temperature":0.1' in request._body  # the caller's digits, not a float's
    assert (request._tokens.output_cap, request._tokens.input_tokens, request._tokens.input_bound) == (
        40,
        2,
        2,
    )


def test_a_tokens_request_s_input_bound_is_its_body_bytes_and_the_template_margin() -> None:
    request = SimpleNamespace(
        _rate=tokens_rate(),
        _body=b'{"messages":[{"role":"user","content":"1234567890"}]}',
        _max_context=None,
        url="https://o.example/v1/chat/completions",
    )
    prepare_token_request(request)
    assert request._tokens.input_bound == len(request._body) + TEMPLATE_TOKENS


@pytest.mark.parametrize("body", [b"[]", b"{"])
def test_a_tokens_request_that_is_not_an_object_is_refused(body: bytes) -> None:
    request = SimpleNamespace(_rate=tokens_rate(), _body=body, _max_context=None, _events=Events(), url="")
    with pytest.raises(RuntimeError, match="payment_refused: a token priced request must be a JSON object"):
        prepare_token_request(request)


def test_a_cap_that_is_not_a_positive_count_is_no_cap() -> None:
    for cap in ("10", True, 0):
        assert streaming_body(json.dumps({"max_tokens": cap}).encode())[2] is None
        assert streaming_body(json.dumps({"max_completion_tokens": cap}).encode())[2] is None


@pytest.mark.parametrize(
    ("body", "cap"),
    [
        ({"max_completion_tokens": 16}, 16),
        ({"max_tokens": 8, "max_completion_tokens": 16}, 16),
        ({"max_tokens": 16, "max_completion_tokens": 8}, 16),
        ({"max_tokens": 16, "max_completion_tokens": "8"}, 16),
    ],
)
def test_the_cap_is_the_larger_of_the_two_output_limits(body: dict[str, Any], cap: int) -> None:
    assert streaming_body(json.dumps(body).encode())[2] == cap


async def test_a_streaming_caller_gets_the_stream_and_the_call_its_usage() -> None:
    request = SimpleNamespace(_tokens=job(caller_streams=True), _events=Events(), usage=None)
    body, kind = await finish_token_reply(request, ReplyBody(STREAM), "text/event-stream")
    assert (body.content, kind) == (STREAM, "text/event-stream")
    assert request.usage.quantities == {"input_tokens": 4, "output_tokens": 1}


async def test_a_non_streaming_caller_gets_json() -> None:
    request = SimpleNamespace(_tokens=job(), _events=Events(), usage=None)
    body, kind = await finish_token_reply(request, ReplyBody(STREAM), "text/event-stream")
    assert kind == "application/json"
    assert json.loads(body.content)["choices"][0]["message"]["content"] == "ok"


async def test_a_call_that_is_not_token_priced_keeps_its_reply() -> None:
    reply = ReplyBody(b"x")
    assert await finish_token_reply(SimpleNamespace(_tokens=None), reply, "a/b") == (reply, "a/b")


async def test_a_stream_without_usage_is_a_runner_error() -> None:
    request = SimpleNamespace(_tokens=job(), _events=Events(), usage=None)
    with pytest.raises(RuntimeError, match="http: completion did not report token usage"):
        await finish_token_reply(request, ReplyBody(b"data: {}\n\n"), "text/event-stream")


@pytest.mark.parametrize(
    ("metadata", "limit"),
    [(None, None), ("", None), ("{", None), ("[]", None), ('{"max_context": true}', None),
     ('{"max_context": 0}', None), ('{"max_context": 32768}', 32768)],
)  # fmt: skip
def test_a_runner_s_context_limit_is_a_positive_count(metadata: str | None, limit: int | None) -> None:
    assert context_limit(metadata) == limit


# -- tool calls, and a reply relayed as it arrives (D88 (8)) ----------------------------------------------


def sse(*chunks: object) -> bytes:
    return b"".join(
        b"data: " + (c if isinstance(c, bytes) else json.dumps(c).encode()) + b"\n\n" for c in chunks
    )


USAGE = {"prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15}
HEAD = {"id": "chatcmpl-1", "created": 7, "model": "Qwen4-35B-A3B", "object": "chat.completion.chunk"}


def delta(
    delta: dict[str, Any], finish: str | None = None, usage: dict[str, int] | None = None
) -> dict[str, Any]:
    chunk: dict[str, Any] = {**HEAD, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
    if usage is not None:
        chunk["usage"] = usage
    return chunk


def call_delta(index: int, **fields: Any) -> dict[str, Any]:
    return delta({"tool_calls": [{"index": index, **fields}]}, usage=USAGE)


TOOL_STREAM = sse(
    delta({"role": "assistant", "content": ""}, usage=USAGE),
    call_delta(0, id="call_a", type="function", function={"name": "get_weather", "arguments": ""}),
    call_delta(0, function={"arguments": '{"city": '}),
    call_delta(1, id="call_b", type="function", function={"name": "get_time", "arguments": "{}"}),
    call_delta(0, function={"arguments": '"Lisbon"}'}),
    delta({}, finish="tool_calls", usage=USAGE),
    {**HEAD, "choices": [], "usage": USAGE},
    b"[DONE]",
)


async def test_a_non_streaming_caller_gets_the_model_s_tool_calls_whole() -> None:
    request = SimpleNamespace(_tokens=job(), _events=Events(), usage=None)
    body, _ = await finish_token_reply(request, ReplyBody(TOOL_STREAM), "text/event-stream")
    choice = json.loads(body.content)["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    message = choice["message"]
    assert message["content"] is None  # only tool calls: OpenAI writes no content as null
    assert [(c["id"], c["type"], c["function"]["name"]) for c in message["tool_calls"]] == [
        ("call_a", "function", "get_weather"),
        ("call_b", "function", "get_time"),
    ]
    assert json.loads(message["tool_calls"][0]["function"]["arguments"]) == {"city": "Lisbon"}
    assert request.usage.quantities == {"input_tokens": 12, "output_tokens": 3}


async def test_text_beside_tool_calls_is_kept() -> None:
    raw = sse(
        delta({"content": "Checking."}), call_delta(0, id="c", function={"name": "f", "arguments": "{}"})
    )
    request = SimpleNamespace(_tokens=job(), _events=Events(), usage=None)
    body, _ = await finish_token_reply(request, ReplyBody(raw), "text/event-stream")
    message = json.loads(body.content)["choices"][0]["message"]
    assert message["content"] == "Checking."
    assert message["tool_calls"][0]["function"] == {"name": "f", "arguments": "{}"}


def relayed(stream: TokenStream, raw: bytes, piece: int) -> bytes:
    """Feed ``raw`` in ``piece``-byte pieces, as a network delivers it, and collect what is relayed."""
    out = b"".join(stream.feed(raw[at : at + piece]) for at in range(0, len(raw), piece))
    rest, _ = stream.finish()
    return out + rest


def events_of(raw: bytes) -> list[str]:
    return [event for event in raw.decode().split("\n\n") if event]


@pytest.mark.parametrize("piece", [1, 7, 64, 100_000])
def test_the_relay_hands_on_whole_events_however_the_bytes_arrive(piece: int) -> None:
    text = sse(delta({"content": "olá ✓"}, usage=USAGE), delta({}, finish="stop", usage=USAGE), b"[DONE]")
    stream = TokenStream(job(caller_streams=True))
    out = relayed(stream, text, piece)
    shown = [json.loads(e[6:]) for e in events_of(out) if e != "data: [DONE]"]
    assert [c["choices"][0]["delta"].get("content") for c in shown] == ["olá ✓", None]
    assert events_of(out)[-1] == "data: [DONE]"


def test_usage_the_caller_did_not_ask_for_is_taken_off() -> None:
    out = relayed(TokenStream(job(caller_streams=True)), TOOL_STREAM, 13)
    chunks = [json.loads(e[6:]) for e in events_of(out) if e != "data: [DONE]"]
    assert all("usage" not in chunk for chunk in chunks)
    assert all(chunk["choices"] for chunk in chunks)  # no closing usage-only chunk


def test_include_usage_keeps_only_the_closing_usage_chunk() -> None:
    stream = TokenStream(job(caller_streams=True, caller_usage=True))
    chunks = [json.loads(e[6:]) for e in events_of(relayed(stream, TOOL_STREAM, 13)) if e != "data: [DONE]"]
    assert [chunk.get("usage") for chunk in chunks if chunk["choices"]] == [None] * 6
    assert chunks[-1] == {**HEAD, "choices": [], "usage": USAGE}


def test_continuous_usage_stats_relays_the_runner_s_events_unchanged() -> None:
    stream = TokenStream(job(caller_streams=True, caller_usage=True, caller_continuous_usage=True))
    assert relayed(stream, TOOL_STREAM, 5) == TOOL_STREAM


def test_the_relayed_stream_measures_the_job_s_usage() -> None:
    stream = TokenStream(job(caller_streams=True))
    stream.feed(TOOL_STREAM)
    rest, measured = stream.finish()
    assert rest == b""
    assert measured.quantities == {"input_tokens": 12, "output_tokens": 3}
    assert measured.metered_wei == Decimal(12 * 1 + 3 * 2)


def test_an_event_without_its_closing_blank_line_is_still_relayed_and_read() -> None:
    stream = TokenStream(job(caller_streams=True, caller_usage=True))
    tail = b'data: {"choices":[],"usage":' + json.dumps(USAGE).encode() + b"}"
    assert stream.feed(tail) == b""
    rest, measured = stream.finish()
    assert rest == tail + b"\n\n"
    assert measured.quantities["output_tokens"] == 3


def test_an_error_event_reaches_the_caller_and_fails_the_job() -> None:
    stream = TokenStream(job(caller_streams=True))
    error = sse({"error": {"message": "the orchestrator ran out of credit"}})
    assert stream.feed(sse(delta({"content": "a"}, usage=USAGE)) + error).endswith(error)
    with pytest.raises(ValueError, match="ran out of credit"):
        stream.finish()


def test_a_relayed_stream_without_usage_fails_the_job() -> None:
    stream = TokenStream(job(caller_streams=True))
    stream.feed(sse(delta({"content": "a"}), b"[DONE]"))
    with pytest.raises(ValueError, match="did not report token usage"):
        stream.finish()


def test_the_caller_s_own_stream_options_are_remembered_and_the_engine_s_sent() -> None:
    raw = json.dumps({"stream": True, "stream_options": {"include_usage": True}}).encode()
    body, caller, _ = streaming_body(raw)
    assert (caller.streams, caller.usage, caller.continuous_usage) == (True, True, False)
    assert json.loads(body)["stream_options"] == {"include_usage": True, "continuous_usage_stats": True}
    _, quiet, _ = streaming_body(json.dumps({"stream_options": {"include_usage": True}}).encode())
    assert (quiet.streams, quiet.usage) == (False, False)  # stream_options without stream: true is moot

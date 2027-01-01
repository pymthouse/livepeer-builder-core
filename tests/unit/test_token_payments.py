"""Token rates, the pair ceiling, and a streamed completion read back as one reply."""

import json
from decimal import Decimal
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from livepeer_builder.adapters.discovery_inventory import read_inventory
from livepeer_builder.adapters.runner_price import max_price
from livepeer_builder.adapters.token_billing.funding import (
    _has_pair,
    prepare_token_request,
)
from livepeer_builder.adapters.token_billing.job import (
    MAX_OUTPUT_TOKENS,
    OUTPUT_CHUNK,
    TokenJob,
    input_estimate,
)
from livepeer_builder.adapters.token_billing.reply import (
    assemble,
    dumps_exact,
)
from livepeer_builder.contracts import NetworkRate, PriceInfo
from livepeer_builder.contracts.payments import payable_rate, unspent_credit
from livepeer_builder.services.discovery import _rate_order
from livepeer_builder.testing.discovery import _price


def test_a_token_inventory_keeps_both_rates_as_decimals() -> None:
    raw = """[{
        "address": "https://orch.example:8936",
        "runners": [{
            "url": "https://orch.example:8936/apps/runner/app",
            "app": "blueclaw/chat/qwen",
            "observed_at": "2026-12-04T12:00:00Z",
            "price_info": {
                "currency": "wei", "unit": "tokens", "price": 1,
                "prices": {"input_tokens": 15, "output_tokens": 60},
                "prices_usd": {"input_tokens": 0.15, "output_tokens": 0.60}
            }
        }]
    }]"""
    runner = read_inventory(raw)[0]
    rate = payable_rate(runner.price_info)
    assert rate is not None
    assert rate.amount == Decimal("60")
    assert rate.components == {"input_tokens": Decimal("15"), "output_tokens": Decimal("60")}
    assert rate.price_usd == Decimal("0.60")
    assert isinstance(rate.components["input_tokens"], Decimal)


def test_the_token_ceiling_is_a_decimal_pair() -> None:
    rate = payable_rate(
        PriceInfo(
            currency="wei",
            unit="tokens",
            prices={"input_tokens": Decimal("15"), "output_tokens": Decimal("60")},
        )
    )
    ceiling = max_price(rate)
    assert ceiling is not None
    assert ceiling["unit"] == "tokens"
    assert ceiling["prices"]["input_tokens"] == Decimal("15") * Decimal("1.012")
    assert ceiling["prices"]["output_tokens"] == Decimal("60") * Decimal("1.012")
    assert _has_pair(ceiling)
    assert b'"input_tokens":15.18' in dumps_exact(ceiling)  # a JSON number, its digits as they are


def test_exact_json_writes_every_decimal_as_a_number_and_leaves_strings_alone() -> None:
    value = {"a": Decimal("0.5"), "b": [Decimal("-1.25"), Decimal("1E+3")], "c": "\u0000dec:1", "d": 0.1}
    assert dumps_exact(value) == b'{"a":0.5,"b":[-1.25,1000],"c":"\\u0000dec:1","d":0.1}'
    assert max_price(NetworkRate(amount=Decimal("2"), currency="wei", unit="hour")) is None


def test_token_ranges_order_by_output_then_input() -> None:
    dear_output = NetworkRate(
        amount=Decimal("9"),
        currency="wei",
        unit="tokens",
        components={"input_tokens": Decimal("1"), "output_tokens": Decimal("9")},
    )
    dear_input = NetworkRate(
        amount=Decimal("4"),
        currency="wei",
        unit="tokens",
        components={"input_tokens": Decimal("8"), "output_tokens": Decimal("4")},
    )
    assert _rate_order(dear_output) > _rate_order(dear_input)


def test_a_tokens_rate_without_the_pair_is_not_payable() -> None:
    assert payable_rate(PriceInfo(price=Decimal("1"), currency="wei", unit="tokens")) is None
    with pytest.raises(ValidationError, match="component prices"):
        NetworkRate(
            amount=Decimal("1"),
            currency="wei",
            unit="seconds",
            components={"input_tokens": Decimal("1")},
        )


def test_missing_meter_data_is_not_an_unspent_credit_of_zero() -> None:
    assert unspent_credit(None, Decimal("0")) is None
    assert unspent_credit(Decimal("10"), None) is None
    assert unspent_credit(Decimal("10"), Decimal("4")) == Decimal("6")


def test_the_first_chunk_covers_an_input_estimate_and_one_output_chunk() -> None:
    body = b'{"messages":[{"role":"user","content":"hello"}]}'
    assert input_estimate(body, None) == max(1, (len(body) + 2) // 3)
    assert input_estimate(body, 2) == 2
    assert OUTPUT_CHUNK == 256


def test_a_non_streaming_caller_gets_one_completion_and_the_metered_usage() -> None:
    raw = (
        b'data: {"choices":[{"delta":{"content":"hi"}}],"usage":{"prompt_tokens":3,"completion_tokens":1}}\n\n'
        b'data: {"choices":[{"delta":{"content":"!"}}],"usage":{"prompt_tokens":3,"completion_tokens":2}}\n\n'
        b"data: [DONE]\n\n"
    )
    job = TokenJob(
        caller_streams=False,
        input_tokens=3,
        output_chunk=256,
        output_cap=MAX_OUTPUT_TOKENS,
        input_rate=Decimal("2"),
        output_rate=Decimal("5"),
    )
    content, usage = assemble(raw, job)
    reply = json.loads(content)
    assert reply["choices"][0]["message"]["content"] == "hi!"
    assert usage.quantities == {"input_tokens": 3, "output_tokens": 2}
    assert usage.source == "engine_meter"
    assert usage.metered_wei == Decimal("16")


def test_a_stream_that_reports_no_usage_fails_closed() -> None:
    job = TokenJob(False, 1, 256, MAX_OUTPUT_TOKENS, Decimal("1"), Decimal("1"))
    with pytest.raises(ValueError, match="did not report token usage"):
        assemble(b'data: {"choices":[{"delta":{"content":"x"}}]}\n\n', job)


CHAT_STREAM = (
    b'data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":7,"model":"Qwen4-35B-A3B",'
    b'"choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"think"}}]}\n\n'
    b'data: {"id":"chatcmpl-1","created":7,"model":"Qwen4-35B-A3B",'
    b'"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}],'
    b'"usage":{"prompt_tokens":19,"completion_tokens":2}}\n\n'
    b"data: [DONE]\n\n"
)
TEXT_STREAM = (
    b'data: {"id":"cmpl-1","object":"text_completion","created":8,"model":"Qwen4-35B-A3B",'
    b'"choices":[{"index":0,"text":"Paris","finish_reason":null}]}\n\n'
    b'data: {"id":"cmpl-1","created":8,"model":"Qwen4-35B-A3B",'
    b'"choices":[{"index":0,"text":".","finish_reason":"length"}],'
    b'"usage":{"prompt_tokens":5,"completion_tokens":2}}\n\n'
    b"data: [DONE]\n\n"
)


def test_a_chat_reply_is_an_openai_chat_completion_with_the_stream_s_id_model_and_reasoning() -> None:
    content, usage = assemble(
        CHAT_STREAM, TokenJob(False, 19, 256, MAX_OUTPUT_TOKENS, Decimal("1"), Decimal("1"))
    )
    assert json.loads(content) == {
        "id": "chatcmpl-1",
        "created": 7,
        "model": "Qwen4-35B-A3B",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "ok", "reasoning_content": "think"},
                "finish_reason": "stop",
            }
        ],
        "usage": {"prompt_tokens": 19, "completion_tokens": 2, "total_tokens": 21},
    }
    assert usage.quantities == {"input_tokens": 19, "output_tokens": 2}


def test_a_completions_reply_is_a_text_completion_not_a_chat_completion() -> None:
    job = TokenJob(False, 5, 256, MAX_OUTPUT_TOKENS, Decimal("3"), Decimal("7"), text=True)
    content, usage = assemble(TEXT_STREAM, job)
    reply = json.loads(content)
    assert reply["object"] == "text_completion"
    assert reply["choices"] == [{"index": 0, "text": "Paris.", "finish_reason": "length"}]
    assert reply["usage"] == {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}
    assert (reply["id"], reply["model"]) == ("cmpl-1", "Qwen4-35B-A3B")
    assert usage.metered_wei == Decimal(5 * 3 + 2 * 7)


def test_a_chat_reply_without_reasoning_has_no_reasoning_field() -> None:
    raw = (
        b'data: {"choices":[{"delta":{"content":"x"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}\n\n'
    )
    content, _ = assemble(raw, TokenJob(False, 1, 256, MAX_OUTPUT_TOKENS, Decimal("1"), Decimal("1")))
    assert json.loads(content)["choices"][0]["message"] == {"role": "assistant", "content": "x"}


def test_a_stream_error_is_refused_with_the_orchestrator_s_message() -> None:
    job = TokenJob(False, 1, 256, MAX_OUTPUT_TOKENS, Decimal("1"), Decimal("1"))
    with pytest.raises(ValueError, match="out of credit"):
        assemble(b'data: {"error":{"message":"out of credit"}}\n\n', job)


@pytest.mark.parametrize(
    ("url", "text"),
    [
        ("https://orch.example/apps/a/app/v1/completions", True),
        ("https://orch.example/apps/a/app/v1/chat/completions", False),
        ("https://orch.example/apps/a/app", False),
    ],
)
def test_a_tokens_call_knows_a_text_completion_by_its_path(url: str, text: bool) -> None:
    rate = SimpleNamespace(
        unit="tokens", components={"input_tokens": Decimal("1"), "output_tokens": Decimal("2")}
    )
    call = SimpleNamespace(_rate=rate, _body=b'{"prompt":"hi","stream":false}', _max_context=None, url=url)
    prepare_token_request(call)
    assert call._billing.text is text
    assert json.loads(call._body)["stream"] is True  # the runner always streams, with usage
    assert call._billing.caller_streams is False


def test_a_price_map_with_a_value_that_is_not_a_number_is_dropped() -> None:
    raw = """[{"address": "https://orch.example:8936", "runners": [{
        "url": "https://orch.example:8936/apps/runner/app", "app": "blueclaw/chat/qwen",
        "observed_at": "2026-12-04T12:00:00Z",
        "price_info": {"currency": "wei", "unit": "tokens", "price": 1,
                       "prices": {"input_tokens": "15", "output_tokens": 60}}}]}]"""
    (runner,) = read_inventory(raw)
    assert runner.price_info is not None and runner.price_info.prices is None
    assert payable_rate(runner.price_info) is None  # a tokens rate without its pair is not paid


def test_a_token_ceiling_the_signer_could_not_read_is_no_ceiling() -> None:
    huge = Decimal("9.9e299")  # a price, but not once padded
    rate = NetworkRate(
        amount=huge,
        currency="wei",
        unit="tokens",
        components={"input_tokens": Decimal(1), "output_tokens": huge},
    )
    assert max_price(rate) is None
    unpaired = NetworkRate.model_construct(amount=Decimal(1), currency="wei", unit="tokens", components=None)
    assert max_price(unpaired) is None


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"unit": "fixed", "components": {"input_tokens": 1, "output_tokens": 2}}, "only a tokens rate"),
        ({"components": {"input_tokens": 1}}, "needs input_tokens and output_tokens"),
        ({"components": {"input_tokens": 0, "output_tokens": 2}}, "price must be"),
        ({"components": {"input_tokens": 1, "output_tokens": 3}}, "amount is its output price"),
    ],
)
def test_a_tokens_rate_is_its_pair_and_only_a_tokens_rate_has_one(fields: dict, message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        NetworkRate.model_validate({"amount": 2, "currency": "wei", "unit": "tokens", **fields})


def test_the_test_discovery_advertises_both_price_maps() -> None:
    info = PriceInfo(
        price=Decimal(2),
        currency="wei",
        unit="tokens",
        prices={"input_tokens": Decimal(1), "output_tokens": Decimal(2)},
        prices_usd={"input_tokens": Decimal("0.1"), "output_tokens": Decimal("0.2")},
    )
    advertised = _price(info)
    assert advertised["prices"] == info.prices and advertised["prices_usd"] == info.prices_usd

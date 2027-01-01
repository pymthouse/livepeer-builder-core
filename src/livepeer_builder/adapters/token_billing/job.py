"""What one token-priced call may sign (D94): its input estimate and bound, its output cap and chunk, and
the counts of each payment. The funding (``token_billing.funding``) asks this module what to sign next,
and every signature passes ``check_counts`` first; nothing here talks to the network.

The meter is the orchestrator's word, so no limit here is taken from it. A job signs input up to its bound,
worked out from its body, and output up to its cap and no further ahead of the output the engine has itself
seen delivered than ``DELIVERY_LOOKAHEAD`` (D94 (11)). What an orchestrator that lies can draw from one job
is its input bound and that lookahead, never more."""

import asyncio
import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from livepeer_gateway.errors import PaymentError

OUTPUT_CHUNK = 256
# Prompt tokens the runner's chat template adds that are not in the body (role markers, a default system
# prompt, the generation prompt). The body's own JSON keys already outweigh them; this is the margin.
TEMPLATE_TOKENS = 256
# The most output one call is paid for. A caller's larger cap is lowered to it in the body; a call that sets
# none is paid up to it, and the runner is left to stop at its own context (D94 (11)).
MAX_OUTPUT_TOKENS = 32_768
# How far signed output may run ahead of the output the engine has seen. It covers the events the
# orchestrator has debited that are still on their way, a slow caller's included (D94 (11)).
DELIVERY_LOOKAHEAD = 4_096
# Content parts a token-priced chat message may hold. Anything else (an image, audio, a file) is tokens the
# body's bytes do not bound, and the engine would stop paying for it mid-stream.
TEXT_PARTS = frozenset({"text"})


class TokenJob:
    """The counts one token-priced call has signed for, and the output it has seen delivered.

    ``output_cap`` is the most output the call is paid for. ``input_bound`` is the most input the job may
    ever sign, worked out from its body; with none given it is the estimate. ``delivered`` is the output
    the engine has itself seen arrive: the bytes of the text it generated (each token is at least one byte),
    lowered to the stream's own ``completion_tokens`` when that is less. ``input_settled`` is set once the
    stream reports its prompt, which the orchestrator debits with its first event: input past the first
    payment is signed at most once, and only before then."""

    def __init__(
        self,
        caller_streams: bool,
        input_tokens: int,
        output_chunk: int,
        output_cap: int,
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
        self.output_cap = min(output_cap, MAX_OUTPUT_TOKENS)
        self.input_rate = input_rate
        self.output_rate = output_rate
        self.input_signed = 0
        self.output_signed = 0
        self.input_topped = False
        self.input_settled = False
        self.delivered_bytes = 0
        self.reported_output: int | None = None
        self.reported_input: int | None = None
        self.progress = asyncio.Event()
        self.segment = ""

    @property
    def at_cap(self) -> bool:
        """Every output token the call is paid for is signed for."""
        return self.output_signed >= self.output_cap

    @property
    def delivered(self) -> int:
        if self.reported_output is None:
            return self.delivered_bytes
        return min(self.delivered_bytes, self.reported_output)

    def note_delivery(self, generated_bytes: int, usage: object) -> None:
        """An event the engine read: the bytes of text it generated, and the usage it reported."""
        self.delivered_bytes += generated_bytes
        if isinstance(usage, Mapping):
            prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
            if type(prompt) is int and prompt >= 0:
                self.reported_input = prompt
                self.input_settled = True
            if type(completion) is int and completion >= 0:
                self.reported_output = completion
        if generated_bytes or usage is not None:
            self.progress.set()

    async def wait_for_delivery(self, timeout_s: float) -> None:
        """Until the engine reads more of the reply, or ``timeout_s``."""
        self.progress.clear()
        try:
            await asyncio.wait_for(self.progress.wait(), timeout_s)
        except TimeoutError:
            return


def context_limit(metadata: str | None) -> int | None:
    """``max_context`` from a runner's metadata, when it is a positive integer."""
    if not metadata:
        return None
    try:
        data = json.loads(metadata)
    except (ValueError, RecursionError):
        return None
    value = data.get("max_context") if isinstance(data, dict) else None
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def next_counts(job: TokenJob, waiting: Decimal = Decimal(0)) -> dict[str, int] | None:
    """What to sign next, within every limit; ``None`` when nothing may be signed now.

    The next chunk of output, within the cap and the delivery lookahead. The first payment adds the input
    estimate. When the meter holds back more than the output pays, the input the estimate fell short of is
    paid with it, in the same payment, since the orchestrator waits only a short grace, too short for chunk
    after chunk: once, before the stream reports its prompt, and never past the job's input bound."""
    output = output_room(job)
    first = job.input_tokens if job.input_signed == 0 else 0
    behind = waiting - job.output_rate * output
    extra = 0
    if behind > 0 and job.input_rate > 0 and input_open(job):
        extra = min(input_for(job, behind), max(0, input_room(job) - first))
    if output == 0 and first + extra == 0:
        return None
    return {"input": first + extra, "output": output}


def check_counts(job: TokenJob, counts: Mapping[str, int]) -> None:
    """Refuse a payment past any of the job's limits. Every signature passes here (D94 (11))."""
    if set(counts) != {"input", "output"}:
        raise PaymentError("token payment counts are input and output only")
    paid_in, paid_out = counts["input"], counts["output"]
    if type(paid_in) is not int or type(paid_out) is not int or paid_in < 0 or paid_out < 0:
        raise PaymentError("token payment counts must be whole numbers")
    if paid_in + paid_out == 0:
        raise PaymentError("token payment pays for nothing")
    if paid_out > output_room(job):
        raise PaymentError("token payment is over the job's output budget")
    if paid_in > input_room(job):
        raise PaymentError("token payment is over the job's input bound")
    if paid_in and job.input_signed and not input_open(job):
        raise PaymentError("token payment pays input after the prompt was settled")


def output_room(job: TokenJob) -> int:
    """Output the job may sign now: one chunk at most, within the cap and the delivery lookahead."""
    paced = job.delivered + DELIVERY_LOOKAHEAD - job.output_signed
    return max(0, min(job.output_chunk, job.output_cap - job.output_signed, paced))


def input_open(job: TokenJob) -> bool:
    """Whether input past the first payment may still be signed: once, before the prompt is settled."""
    return not job.input_topped and not job.input_settled


def input_room(job: TokenJob) -> int:
    """Input tokens the job may still sign."""
    return max(0, job.input_bound - job.input_signed)


def input_for(job: TokenJob, wei: Decimal) -> int:
    """The fewest input tokens that pay ``wei``."""
    return math.ceil(wei / job.input_rate)


def count_signed(job: TokenJob, counts: Mapping[str, int]) -> None:
    if counts["input"] and job.input_signed:
        job.input_topped = True
    job.input_signed += counts["input"]
    job.output_signed += counts["output"]


def uncount(job: TokenJob, counts: Mapping[str, int]) -> None:
    """Take back counts the signer refused. The one input payment past the estimate stays used."""
    job.input_signed -= counts["input"]
    job.output_signed -= counts["output"]


def priceable(payload: Mapping[str, Any]) -> None:
    """Refuse, before anything is paid, a request whose tokens the engine cannot bound: more than one
    completion (``n``, ``best_of``, a list of prompts), or a chat message with a part that is not text
    (D94 (11)). A prompt of token ids is one prompt."""
    _one_completion(payload)
    messages = payload.get("messages")
    if isinstance(messages, list):
        _text_only(messages)


def _one_completion(payload: Mapping[str, Any]) -> None:
    for name in ("n", "best_of"):
        if payload.get(name) not in (None, 1):
            raise ValueError(f"a token priced request asks for one completion ({name} must be 1)")
    prompt = payload.get("prompt")
    if isinstance(prompt, list) and len(prompt) > 1 and not all(type(item) is int for item in prompt):
        raise ValueError("a token priced request asks for one completion (one prompt)")


def _text_only(messages: list[Any]) -> None:
    for message in messages:
        content = message.get("content") if isinstance(message, Mapping) else None
        for part in content if isinstance(content, list) else ():
            kind = part.get("type") if isinstance(part, Mapping) else None
            if kind not in TEXT_PARTS:
                raise ValueError("a token priced request takes text only: each content part's type is text")


def limit_output(payload: dict[str, Any]) -> int:
    """The most output the call is paid for, after lowering any cap the body sets past
    ``MAX_OUTPUT_TOKENS`` to it. A chat body may set ``max_completion_tokens`` beside ``max_tokens``;
    runners differ on which one wins, so the larger is the cap. With none set, the cap is the maximum: the
    body is left without one, since a runner refuses a cap its context cannot hold beside the prompt, and
    the engine cannot count the prompt."""
    caps = []
    for name in ("max_tokens", "max_completion_tokens"):
        cap = payload.get(name)
        if isinstance(cap, int) and not isinstance(cap, bool) and cap > 0:
            payload[name] = min(cap, MAX_OUTPUT_TOKENS)
            caps.append(payload[name])
    return max(caps, default=MAX_OUTPUT_TOKENS)


def input_bound(body: bytes, max_context: int | None) -> int:
    """The most input tokens a body can be. A token is at least one byte, so a prompt has no more tokens
    than its body has bytes, plus what the template adds; the runner's context, when known, is tighter."""
    bound = len(body) + TEMPLATE_TOKENS
    if max_context is not None:
        bound = min(bound, max_context)
    return bound


def input_estimate(body: bytes, max_context: int | None) -> int:
    estimate = max(1, (len(body) + 2) // 3)
    if max_context is not None:
        estimate = min(estimate, max_context)
    return estimate

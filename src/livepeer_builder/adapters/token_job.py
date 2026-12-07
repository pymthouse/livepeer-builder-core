"""What one token-priced call may sign (D88): its input estimate and bound, its output cap and chunk, and
the counts of each payment. The funding (``token_funding``) asks this module what to sign next; nothing here
talks to the network."""

import json
import math
from decimal import Decimal
from typing import Any

from livepeer_gateway.errors import PaymentError

OUTPUT_CHUNK = 256
# Prompt tokens the runner's chat template adds that are not in the body (role markers, a default system
# prompt, the generation prompt). The body's own JSON keys already outweigh them; this is the margin.
TEMPLATE_TOKENS = 256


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


def next_counts(job: TokenJob, waiting: Decimal = Decimal(0)) -> dict[str, int]:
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
        extra = min(input_for(job, behind), max(0, input_room(job) - first))
    return {"input": first + extra, "output": room}


def shortfall_counts(job: TokenJob, waiting: Decimal) -> dict[str, int] | None:
    """Enough input tokens to pay what the meter holds back, within the job's input bound; ``None`` when
    input can pay nothing more: the bound is reached, or input is free."""
    room = input_room(job)
    if room <= 0 or job.input_rate <= 0:
        return None
    return {"input": min(max(1, input_for(job, waiting)), room), "output": 0}


def input_room(job: TokenJob) -> int:
    """Input tokens the job may still sign."""
    return max(0, job.input_bound - job.input_signed)


def input_for(job: TokenJob, wei: Decimal) -> int:
    """The fewest input tokens that pay ``wei``."""
    return math.ceil(wei / job.input_rate)


def count_signed(job: TokenJob, counts: dict[str, int]) -> None:
    job.input_signed += counts["input"]
    job.output_signed += counts["output"]


def output_cap(payload: dict[str, Any]) -> int | None:
    """The most output a call can produce. A chat body may set ``max_completion_tokens`` beside
    ``max_tokens``; runners differ on which one wins, so the larger is the cap and no payment stops
    short of what the runner produces."""
    caps = [
        cap
        for cap in (payload.get("max_tokens"), payload.get("max_completion_tokens"))
        if isinstance(cap, int) and not isinstance(cap, bool) and cap > 0
    ]
    return max(caps) if caps else None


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

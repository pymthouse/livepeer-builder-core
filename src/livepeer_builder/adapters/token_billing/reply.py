"""A token-priced call's request and reply format (D94 (8)). The runner is always asked to stream with usage
on every chunk. A caller that did not ask to stream gets one completion assembled from the chunks, tool calls
included; one that did gets the chunks as they arrive (``TokenStream``), with only the usage it asked for."""

import json
import re
import secrets
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, NamedTuple

from livepeer_builder.adapters.reply_body import ReplyBody
from livepeer_builder.adapters.token_billing.job import TokenJob, limit_output, priceable
from livepeer_builder.contracts import MeasuredUsage

# The most one event of a token stream may be. A runner streams a reply in small events; a larger one is
# not held, and fails the job.
MAX_EVENT_BYTES = 1024 * 1024

_DIGITS = r"(-?(?:0|[1-9]\d*)(?:\.\d+)?)"


def dumps_exact(value: object, ensure_ascii: bool = True) -> bytes:
    """JSON whose decimals are their decimal digits, never a binary float.

    Each ``Decimal`` is first written as a string under a marker made for this call, then unquoted. The
    marker is plain hex, so JSON writes it as it is, and no string the caller sent can carry it.
    """
    mark = secrets.token_hex(16)

    def convert(item: object) -> str:
        if isinstance(item, Decimal):
            return f"{mark}:{item:f}"
        raise TypeError(type(item))

    text = json.dumps(value, default=convert, separators=(",", ":"), ensure_ascii=ensure_ascii)
    return re.sub(f'"{mark}:{_DIGITS}"', r"\1", text).encode()


class _CallerStream(NamedTuple):
    """What the caller's body asked of the stream, before the engine's own options replace it."""

    streams: bool
    usage: bool
    continuous_usage: bool


def streaming_body(raw: bytes) -> tuple[bytes, _CallerStream, int]:
    """The body the runner is sent, what the caller asked of the stream, and the most output the call is
    paid for. A body the engine cannot price is a ``ValueError``, before anything is paid."""
    try:
        payload = json.loads(raw, parse_float=Decimal)
    except json.JSONDecodeError as error:
        raise ValueError("a token priced request must be a JSON object") from error
    if not isinstance(payload, dict):
        raise ValueError("a token priced request must be a JSON object")
    priceable(payload)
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
    cap = limit_output(payload)
    try:
        # As UTF-8, not escaped: a prompt's bound and estimate are its bytes, and ``\uXXXX`` would double
        # them for text outside ASCII.
        body = dumps_exact(payload, ensure_ascii=False)
    except UnicodeEncodeError as error:
        raise ValueError("a token priced request must be valid UTF-8 text") from error
    return body, caller, cap


def token_stream(request: Any) -> "TokenStream | None":
    """The reader a token-priced reply passes through on its way to a caller as it arrives."""
    job: TokenJob | None = request._billing
    return None if job is None else TokenStream(job)


def finish_token_reply(request: Any, body: ReplyBody, content_type: str) -> tuple[ReplyBody, str]:
    """Read the metered usage. A caller that did not ask to stream gets one completion: a text completion
    for ``/v1/completions``, else a chat completion."""
    job: TokenJob | None = request._billing
    if job is None:
        return body, content_type
    try:
        content, usage = assemble(body.content, job)
    except ValueError as error:
        raise request._events.error("http", str(error)) from error
    request.usage = usage
    if job.caller_streams:
        return body, content_type
    return ReplyBody(content), "application/json"


def assemble(raw: bytes, job: TokenJob) -> tuple[bytes, MeasuredUsage]:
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
    """A token-priced reply on its way to a caller that asked to stream, as it arrives (D94 (8)).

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
        self._carry = b""  # a CR at the end of a piece, whose LF may be the next piece's first byte
        self._reply = _Reply(keep_text=False)  # usage and delivery only: the text is the caller's
        self._error: str | None = None

    def feed(self, data: bytes) -> bytes:
        data, self._carry = self._carry + data, b""
        if data.endswith(b"\r"):
            data, self._carry = data[:-1], b"\r"
        if b"\r" in data:
            data = data.replace(b"\r\n", b"\n")
        start = max(0, len(self._pending) - 1)  # only the new bytes, and the one before, can end an event
        self._pending += data
        if self._pending.find(b"\n\n", start) < 0:
            self._bound()
            return b""
        *complete, self._pending = self._pending.split(b"\n\n")
        relayed = b"".join(self._relay(event) for event in complete)
        self._bound()
        return relayed

    def _bound(self) -> None:
        """An event past ``MAX_EVENT_BYTES`` is not held: it is dropped and the job fails."""
        if len(self._pending) > MAX_EVENT_BYTES:
            self._pending = b""
            self._error = self._error or "a token stream event is too large"

    def finish(self) -> tuple[bytes, MeasuredUsage]:
        self._pending, self._carry = self._pending + self._carry, b""
        rest = self._relay(self._pending) if self._pending.strip() else b""
        self._pending = b""
        if self._error is not None:
            raise ValueError(self._error)
        measured, _ = _measured(self._reply, self._job)
        return rest, measured

    def _relay(self, event: bytes) -> bytes:
        text = event.decode(errors="replace")  # parsed only: the caller gets the runner's bytes
        try:
            payload = _chunk(_event_data(text))
        except json.JSONDecodeError:  # not a chunk: relayed, as an event that is not data is
            return event + b"\n\n"
        except ValueError as error:
            self._error = self._error or str(error)
            return event + b"\n\n"
        if payload is None:
            return event + b"\n\n"
        self._job.note_delivery(self._reply.read(payload), payload.get("usage"))
        if "usage" not in payload or self._job.caller_continuous_usage:
            return event + b"\n\n"
        if not payload.get("choices"):  # the closing usage chunk
            return event + b"\n\n" if self._job.caller_usage else b""
        shown = {name: value for name, value in payload.items() if name != "usage"}
        return b"data: " + json.dumps(shown, ensure_ascii=False, separators=(",", ":")).encode() + b"\n\n"


class _Reply:
    """What a stream of completion chunks adds up to: its id, model and time, the text, why it ended,
    and the usage of its last chunk that reports one."""

    def __init__(self, keep_text: bool = True) -> None:
        self._keep_text = keep_text
        self.head: dict[str, Any] = {}
        self.content: list[str] = []
        self.reasoning: list[str] = []
        self.finish_reason: object = None
        self.usage: dict[str, Any] | None = None
        self.tool_calls: dict[int, dict[str, Any]] = {}  # by the index each delta names

    def read(self, chunk: dict[str, Any]) -> int:
        """Add a chunk. Returns the bytes of text it generated: content, reasoning, a tool call's name and
        arguments, a text completion's text."""
        generated = 0
        for name in ("id", "created", "model", "system_fingerprint"):
            if name not in self.head and chunk.get(name) is not None:
                self.head[name] = chunk[name]
        choices = chunk.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            generated = self._read_choice(choices[0])
        reported = chunk.get("usage")
        if isinstance(reported, dict):
            self.usage = reported
        return generated

    def _read_choice(self, choice: dict[str, Any]) -> int:
        delta = choice.get("delta")
        generated = self._read_delta(delta) if isinstance(delta, dict) else 0  # a chat chunk
        generated += self._add(self.content, choice.get("text"))  # a text completion chunk
        if choice.get("finish_reason") is not None:
            self.finish_reason = choice["finish_reason"]
        return generated

    def _read_delta(self, delta: dict[str, Any]) -> int:
        generated = self._add(self.content, delta.get("content"))
        generated += self._add(self.reasoning, delta.get("reasoning_content") or delta.get("reasoning"))
        calls = delta.get("tool_calls")
        for call in calls if isinstance(calls, list) else ():
            if isinstance(call, dict):
                generated += self._add_call(call)
        return generated

    def _add(self, parts: list[str], value: object) -> int:
        if not isinstance(value, str):
            return 0
        if self._keep_text:
            parts.append(value)
        return len(value.encode(errors="replace"))

    def _add_call(self, delta: dict[str, Any]) -> int:
        """One tool call delta: its id, type and name come once, and its arguments in pieces."""
        index = delta.get("index", len(self.tool_calls))
        if not isinstance(index, int):
            return 0
        fresh: dict[str, Any] = {"id": None, "type": "function", "name": [], "arguments": []}
        call = self.tool_calls.setdefault(index, fresh)
        if isinstance(delta.get("id"), str):
            call["id"] = delta["id"]
        if isinstance(delta.get("type"), str):
            call["type"] = delta["type"]
        function = delta.get("function")
        if not isinstance(function, dict):
            return 0
        return self._add(call["name"], function.get("name")) + self._add(
            call["arguments"], function.get("arguments")
        )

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

"""Types layer: the job an OpenAI request becomes on a work engine (docs/contracts/engine.md#openai-routes).

The routes take the OpenAI body as the caller sent it and run it as a job at the same path on the
configured app's runner, so the runner (vLLM behind an orchestrator) reads the body it was written for.
One change is made: a chat request that does not say whether the model thinks is sent with thinking off,
because a thinking model otherwise answers with an empty ``content``.
"""

import json
from typing import Final, Literal

from livepeer_builder.contracts.jobs import JobRequest

ChatPath = Literal["/v1/chat/completions"]
CompletionsPath = Literal["/v1/completions"]
OpenAIPath = ChatPath | CompletionsPath
CHAT_PATH: Final[ChatPath] = "/v1/chat/completions"
COMPLETIONS_PATH: Final[CompletionsPath] = "/v1/completions"
THINKING: Final = "enable_thinking"


def openai_job(app: str, path: OpenAIPath, raw: bytes) -> JobRequest:
    """The job one OpenAI request runs. A body that is not a JSON object is a ``ValueError``."""
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("the body must be a JSON object") from error
    if not isinstance(payload, dict):
        raise ValueError("the body must be a JSON object")
    body = raw
    if path == CHAT_PATH:
        options = payload.get("chat_template_kwargs", {})
        if not isinstance(options, dict):
            raise ValueError("chat_template_kwargs must be an object")
        if THINKING not in options:
            payload["chat_template_kwargs"] = {**options, THINKING: False}
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
    model = payload.get("model")
    return JobRequest(
        app=app,
        path=path,
        raw_body=body,
        content_type="application/json",
        model=model if isinstance(model, str) and model else None,
    )

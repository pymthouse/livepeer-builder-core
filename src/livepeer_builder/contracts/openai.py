"""Types layer: the job an OpenAI request becomes on a work engine (docs/contracts/engine.md#openai-routes).

The routes take the OpenAI body as the caller sent it and run it as a job at the same path on the runner
of the app its ``model`` names (``OpenAIApps``), so the runner (vLLM behind an orchestrator) reads the
body it was written for. One change is made: a chat request that does not say whether the model thinks is
sent with thinking off, because a thinking model otherwise answers with an empty ``content``.
"""

import json
from typing import Final, Literal, NamedTuple

from pydantic import Field, model_validator

from livepeer_builder.contracts.common import Contract
from livepeer_builder.contracts.jobs import JobRequest

ChatPath = Literal["/v1/chat/completions"]
CompletionsPath = Literal["/v1/completions"]
OpenAIPath = ChatPath | CompletionsPath
CHAT_PATH: Final[ChatPath] = "/v1/chat/completions"
COMPLETIONS_PATH: Final[CompletionsPath] = "/v1/completions"
MODELS_PATH: Final = "/v1/models"
THINKING: Final = "enable_thinking"


class UnknownModel(LookupError):
    """The request names a model no app is configured for: nothing runs and nothing is paid."""

    def __init__(self, model: str) -> None:
        super().__init__(f"model {model!r} is not offered here; GET /v1/models lists the models")
        self.model = model


class OpenAIApps(Contract):
    """Which app runs an OpenAI request. Exactly one of:

    - ``app`` (``LPB_OPENAI_APP``): every request, whatever its ``model``, which reaches the runner as sent;
    - ``models`` (``LPB_OPENAI_MODELS``): the app each model name runs on. The name is the one the runner
      serves, such as ``Qwen4-35B-A3B``, so the body is sent unchanged. A request without ``model``, or
      with one the map does not name, runs nothing (a typo is never a paid failure).
    """

    app: str | None = Field(default=None, min_length=1, max_length=256)
    models: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _one_way(self) -> "OpenAIApps":
        if (self.app is None) == (not self.models):
            raise ValueError(
                "an OpenAI route runs one app (app) or the app each model names (models), not both"
            )
        return self

    def app_for(self, model: str | None) -> str:
        """The app ``model`` runs on: ``ValueError`` when the map needs a model and none is named,
        ``UnknownModel`` when it names one the map does not."""
        if self.app is not None:
            return self.app
        if model is None:
            raise ValueError("the body must name a model; GET /v1/models lists them")
        found = self.models.get(model)
        if found is None:
            raise UnknownModel(model)
        return found


class OpenAIModel(Contract):
    """One model, as OpenAI's ``GET /v1/models`` lists it. ``owned_by`` is the app that runs it."""

    id: str
    object: Literal["model"] = "model"
    created: int  # when the engine last saw one of its runners, in Unix seconds
    owned_by: str


class OpenAIModelList(Contract):
    object: Literal["list"] = "list"
    data: list[OpenAIModel]


class OpenAICall(NamedTuple):
    """The job one OpenAI request runs, and whether its caller asked to stream (``stream: true``): a
    streamed call is answered as the runner's events arrive, any other with the whole reply."""

    job: JobRequest
    streams: bool


def openai_job(apps: OpenAIApps, path: OpenAIPath, raw: bytes) -> OpenAICall:
    """The job one OpenAI request runs, on the app its model names. A body that is not a JSON object, or
    one without the model the map needs, is a ``ValueError``; a model the map does not name is
    ``UnknownModel``."""
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("the body must be a JSON object") from error
    if not isinstance(payload, dict):
        raise ValueError("the body must be a JSON object")
    named = payload.get("model")
    model = named if isinstance(named, str) and named else None
    app = apps.app_for(model)
    body = raw
    if path == CHAT_PATH:
        options = payload.get("chat_template_kwargs", {})
        if not isinstance(options, dict):
            raise ValueError("chat_template_kwargs must be an object")
        if THINKING not in options:
            payload["chat_template_kwargs"] = {**options, THINKING: False}
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
    job = JobRequest(app=app, path=path, raw_body=body, content_type="application/json", model=model)
    return OpenAICall(job=job, streams=payload.get("stream") is True)

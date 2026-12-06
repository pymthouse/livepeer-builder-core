"""The OpenAI routes of a work engine: ``POST /v1/chat/completions``, ``POST /v1/completions`` and, when the
engine maps models to apps, ``GET /v1/models`` (docs/contracts/engine.md#openai-routes).

Each completion is a job: the caller's OpenAI body runs at the same path on the runner of the app its
``model`` names (``LPB_OPENAI_MODELS``), or of the one app every request runs on (``LPB_OPENAI_APP``), paid
and recorded as any other job, and the runner's answer comes back as it was sent. A model the map does not
name is 404 before any job. A token-priced runner's answer is read whole, so its meter is settled before
the reply: a caller that asked to stream gets the whole event stream at once, and one that did not gets one
completion. Without either setting the routes do not exist.
"""

from typing import Annotated, Any

from fastapi import Depends, FastAPI, Request, Response

from livepeer_builder.api import WorkApi
from livepeer_builder.contracts import ActorContext
from livepeer_builder.contracts.openai import (
    CHAT_PATH,
    COMPLETIONS_PATH,
    MODELS_PATH,
    OpenAIModel,
    OpenAIModelList,
    OpenAIPath,
    UnknownModel,
    openai_job,
)
from livepeer_builder.errors import InvalidRequest, NotFound
from livepeer_builder.http.auth import actor_dependency
from livepeer_builder.http.replies import JOB_ID_HEADER

_BODY: dict[str, Any] = {
    "requestBody": {
        "required": True,
        "content": {"application/json": {"schema": {"type": "object", "additionalProperties": True}}},
    }
}
_ANSWER: dict[int | str, dict[str, Any]] = {
    200: {
        "description": "The runner's own status, content type and body: one completion, or the whole event "
        "stream when the request set `stream: true`. `Livepeer-Job-Id` names the job."
    },
    404: {"description": "The model is not one this engine maps to an app (`GET /v1/models`); nothing ran."},
}


def mount_openai_routes(app: FastAPI, engine: WorkApi) -> None:
    """Add the OpenAI routes to ``app`` when the engine names the app each request runs."""
    apps = engine.openai_apps
    if apps is None:
        return
    Actor = Annotated[ActorContext, Depends(actor_dependency(engine))]

    async def run(actor: ActorContext, request: Request, path: OpenAIPath) -> Response:
        try:
            job = openai_job(apps, path, await request.body())
        except UnknownModel as unknown:
            raise NotFound(str(unknown)) from unknown
        except ValueError as error:  # also a JobRequest the body cannot make, such as one over 8 MiB
            raise InvalidRequest(str(error)) from error
        result = await engine.jobs.run(actor, job)
        return Response(  # the runner's content type as a header: media_type would add a charset (C27)
            content=result.content,
            status_code=result.status_code,
            headers={"Content-Type": result.content_type, JOB_ID_HEADER: str(result.job.id)},
        )

    @app.post(CHAT_PATH, openapi_extra=_BODY, responses=_ANSWER)
    async def chat_completions(actor: Actor, request: Request) -> Response:
        return await run(actor, request, CHAT_PATH)

    @app.post(COMPLETIONS_PATH, openapi_extra=_BODY, responses=_ANSWER)
    async def completions(actor: Actor, request: Request) -> Response:
        return await run(actor, request, COMPLETIONS_PATH)

    if not apps.models:
        return  # one app for every request: the engine knows no model's name to list

    @app.get(MODELS_PATH, response_model=OpenAIModelList)
    async def list_models(actor: Actor) -> OpenAIModelList:
        """The mapped models whose app has a runner now: the runners a job would be sent to."""
        listed = []
        for model, served_by in apps.models.items():
            runners = engine.discovery.runners(actor, served_by)
            if not runners:
                continue
            seen = [runner.observed_at for runner in runners if runner.observed_at is not None]
            created = int(max(seen).timestamp()) if seen else 0
            listed.append(OpenAIModel(id=model, created=created, owned_by=served_by))
        return OpenAIModelList(data=listed)

"""The OpenAI routes of a work engine (docs/contracts/engine.md#openai-routes).

``POST /v1/chat/completions`` and ``POST /v1/completions`` run the caller's body as a job at the same path
on the runner of the app its model names (``LPB_OPENAI_MODELS``), or of ``LPB_OPENAI_APP``. A model the map
does not name runs nothing. ``GET /v1/models`` lists the mapped models whose app has a runner. A chat
request that does not say whether the model thinks is sent with thinking off. Without either setting the
routes do not exist.
"""

import json
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest

from livepeer_builder import BuilderEngine, EngineSettings
from livepeer_builder.contracts import (
    ActorContext,
    AllotRequest,
    JobRequest,
    MeasuredUsage,
    Money,
    Runner,
    RunnerReply,
)
from livepeer_builder.contracts.openai import (
    CHAT_PATH,
    COMPLETIONS_PATH,
    MODELS_PATH,
    OpenAIApps,
    UnknownModel,
    openai_job,
)
from livepeer_builder.http import create_app
from livepeer_builder.testing import ScriptedStreamTransport, StreamScript
from tests.conftest import EngineFactory

APP = "example/echo"  # the app of the default test runner
ONE = OpenAIApps(app=APP)
MAPPED = OpenAIApps(models={"Qwen4-35B-A3B": APP, "gemma4:26b": "example/absent"})
CHAT = {"model": "Qwen4-35B-A3B", "messages": [{"role": "user", "content": "hi"}], "temperature": 0.7}

Sent = list[JobRequest]


def answering(sent: Sent, body: bytes = b'{"choices":[]}') -> Callable[..., RunnerReply]:
    """A runner step that records the job it was handed and answers ``body``."""

    def step(runner: Runner, request: JobRequest, credential: str | None) -> RunnerReply:
        sent.append(request)
        return ScriptedStreamTransport.ok(body)

    return step


async def client_for(engine: BuilderEngine, admin: ActorContext) -> tuple[httpx.AsyncClient, dict[str, str]]:
    alice = await engine.keys.issue(admin, kind="actor", actor_id="alice", operation_ref="issue-openai-1")
    amount = Money(amount=Decimal(5), currency="USD")
    await engine.payments.allot(
        admin, AllotRequest(tenant_id="default", actor_id="alice", amount=amount, operation_ref="openai-p1")
    )
    app = create_app(engine, manage_lifecycle=False)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://engine")
    return client, {"Authorization": f"Bearer {alice.token}"}


@pytest.fixture
async def api(
    make_engine: EngineFactory, admin: ActorContext
) -> AsyncIterator[tuple[httpx.AsyncClient, dict]]:
    engine = await make_engine(openai_app=APP)
    client, headers = await client_for(engine, admin)
    async with client:
        yield client, headers


# -- the job a request becomes ------------------------------------------------------------------------


def test_a_chat_request_that_says_nothing_of_thinking_is_sent_with_thinking_off() -> None:
    job = openai_job(ONE, CHAT_PATH, json.dumps(CHAT).encode()).job
    assert (job.app, job.path, job.content_type, job.model) == (
        APP,
        CHAT_PATH,
        "application/json",
        "Qwen4-35B-A3B",
    )
    assert job.raw_body is not None
    assert json.loads(job.raw_body) == {**CHAT, "chat_template_kwargs": {"enable_thinking": False}}


@pytest.mark.parametrize("thinking", [True, False])
def test_a_chat_request_that_sets_thinking_is_sent_as_written(thinking: bool) -> None:
    raw = json.dumps({**CHAT, "chat_template_kwargs": {"enable_thinking": thinking}}).encode()
    assert openai_job(ONE, CHAT_PATH, raw).job.raw_body == raw


def test_other_chat_template_options_are_kept_beside_thinking_off() -> None:
    raw = json.dumps({**CHAT, "chat_template_kwargs": {"custom": 1}}).encode()
    body = openai_job(ONE, CHAT_PATH, raw).job.raw_body
    assert body is not None
    assert json.loads(body)["chat_template_kwargs"] == {"custom": 1, "enable_thinking": False}


def test_a_completions_request_is_sent_byte_for_byte() -> None:
    raw = b'{"model": "Qwen4-35B-A3B", "prompt": "The capital of France is", "max_tokens": 4}'
    job = openai_job(ONE, COMPLETIONS_PATH, raw).job
    assert (job.path, job.raw_body) == (COMPLETIONS_PATH, raw)


@pytest.mark.parametrize("raw", [b"", b"[]", b'"text"', b"{", b"\xff"])
def test_a_body_that_is_not_a_json_object_is_refused(raw: bytes) -> None:
    with pytest.raises(ValueError, match="JSON object"):
        openai_job(ONE, CHAT_PATH, raw)


def test_chat_template_options_that_are_not_an_object_are_refused() -> None:
    with pytest.raises(ValueError, match="chat_template_kwargs"):
        openai_job(ONE, CHAT_PATH, json.dumps({**CHAT, "chat_template_kwargs": []}).encode())


@pytest.mark.parametrize("model", [None, 3, ""])
def test_a_model_that_is_not_text_names_no_model(model: object) -> None:
    assert openai_job(ONE, COMPLETIONS_PATH, json.dumps({"model": model}).encode()).job.model is None


# -- the routes ------------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", [CHAT_PATH, COMPLETIONS_PATH])
async def test_each_route_runs_the_body_at_its_own_path_on_the_configured_app(
    api: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport, path: str
) -> None:
    client, headers = api
    sent: Sent = []
    transport.steps = [answering(sent, b'{"object":"x"}')]
    answer = await client.post(path, content=json.dumps(CHAT).encode(), headers=headers)
    assert answer.status_code == 200, answer.text
    assert answer.content == b'{"object":"x"}'
    assert answer.headers["content-type"] == "application/json"
    assert answer.headers["livepeer-job-id"]
    (job,) = sent
    assert (job.app, job.path) == (APP, path)


async def test_the_chat_route_turns_thinking_off_on_the_way_to_the_runner(
    api: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = api
    sent: Sent = []
    transport.steps = [answering(sent)]
    await client.post(CHAT_PATH, json=CHAT, headers=headers)
    assert sent[0].raw_body is not None
    assert json.loads(sent[0].raw_body)["chat_template_kwargs"] == {"enable_thinking": False}


async def test_a_body_that_is_not_a_json_object_is_a_400_before_any_runner_is_asked(
    api: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = api
    answer = await client.post(CHAT_PATH, content=b"[1, 2]", headers=headers)
    assert answer.status_code == 400, answer.text
    assert transport.calls == []


async def test_the_routes_need_a_credential(api: tuple[httpx.AsyncClient, dict]) -> None:
    client, _ = api
    assert (await client.post(CHAT_PATH, json=CHAT)).status_code == 401


async def test_without_an_openai_app_the_routes_do_not_exist(
    make_engine: EngineFactory, admin: ActorContext
) -> None:
    engine = await make_engine()
    client, headers = await client_for(engine, admin)
    async with client:
        for path in (CHAT_PATH, COMPLETIONS_PATH):
            assert (await client.post(path, json=CHAT, headers=headers)).status_code == 404


async def test_a_token_reply_s_measured_usage_is_kept_on_the_job(
    api: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = api
    usage = MeasuredUsage(
        quantities={"input_tokens": 19, "output_tokens": 2},
        source="engine_meter",
        reported_at=datetime.now(UTC),
        metered_wei=Decimal(23),
    )
    transport.steps = [lambda *_: ScriptedStreamTransport.ok(b"{}").model_copy(update={"usage": usage})]
    answer = await client.post(CHAT_PATH, json=CHAT, headers=headers)
    job = (await client.get(f"/v1/jobs/{answer.headers['livepeer-job-id']}", headers=headers)).json()
    assert job["usage"]["quantities"] == {"input_tokens": 19, "output_tokens": 2}
    assert job["usage"]["source"] == "engine_meter"


async def test_a_streamed_call_is_answered_as_the_runner_s_events_arrive(
    api: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = api
    usage = MeasuredUsage(
        quantities={"input_tokens": 12, "output_tokens": 3},
        source="engine_meter",
        reported_at=datetime.now(UTC),
        metered_wei=Decimal(18),
    )
    events = [
        b'data: {"choices":[{"delta":{"content":"he"}}]}\n\n',
        b'data: {"choices":[{"delta":{"content":"y"}}]}\n\n',
    ]
    transport.opens = [StreamScript(events=[*events, b"data: [DONE]\n\n"], usage=usage)]
    async with client.stream("POST", CHAT_PATH, json={**CHAT, "stream": True}, headers=headers) as answer:
        assert answer.status_code == 200
        assert answer.headers["content-type"].startswith("text/event-stream")
        job_id = answer.headers["livepeer-job-id"]
        body = b"".join([chunk async for chunk in answer.aiter_bytes()])
    assert body == b"".join(events) + b"data: [DONE]\n\n"
    assert transport.steps == []  # nothing was read whole
    job = (await client.get(f"/v1/jobs/{job_id}", headers=headers)).json()
    assert job["state"] == "succeeded"
    assert job["usage"]["quantities"] == {"input_tokens": 12, "output_tokens": 3}


async def test_a_call_that_does_not_stream_is_answered_whole(
    api: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = api
    sent: Sent = []
    transport.steps = [answering(sent, b'{"object":"chat.completion"}')]
    answer = await client.post(CHAT_PATH, json={**CHAT, "stream": False}, headers=headers)
    assert answer.content == b'{"object":"chat.completion"}'
    assert transport.opens == [] and transport.streams == []


# -- which app a model runs on -----------------------------------------------------------------------


def test_the_map_runs_each_model_on_its_app_and_sends_the_name_unchanged() -> None:
    raw = json.dumps(CHAT).encode()
    job = openai_job(MAPPED, COMPLETIONS_PATH, raw).job
    assert (job.app, job.model, job.raw_body) == (APP, "Qwen4-35B-A3B", raw)


def test_a_model_the_map_does_not_name_is_unknown_and_one_app_takes_any_model() -> None:
    with pytest.raises(UnknownModel, match="'gpt-4o' is not offered here"):
        openai_job(MAPPED, CHAT_PATH, json.dumps({**CHAT, "model": "gpt-4o"}).encode())
    assert openai_job(ONE, CHAT_PATH, json.dumps({**CHAT, "model": "gpt-4o"}).encode()).job.app == APP


@pytest.mark.parametrize("body", [{"prompt": "hi"}, {"model": "", "prompt": "hi"}, {"model": 3}])
def test_the_map_needs_the_body_to_name_a_model(body: dict) -> None:
    with pytest.raises(ValueError, match="must name a model"):
        openai_job(MAPPED, COMPLETIONS_PATH, json.dumps(body).encode())


@pytest.mark.parametrize("fields", [{}, {"app": APP, "models": {"m": APP}}])
def test_the_apps_are_one_app_or_a_map(fields: dict) -> None:
    with pytest.raises(ValueError, match="not both"):
        OpenAIApps(**fields)


def test_the_map_comes_from_model_app_pairs_and_excludes_the_one_app() -> None:
    pairs = "Qwen4-35B-A3B=blueclaw/chat/qwen4-35b-a3b, gemma4:26b = anlivepeer/chat/gemma4-26b"
    settings = EngineSettings.from_env({"LPB_OPENAI_MODELS": pairs})
    assert settings.openai_apps() == OpenAIApps(
        models={"Qwen4-35B-A3B": "blueclaw/chat/qwen4-35b-a3b", "gemma4:26b": "anlivepeer/chat/gemma4-26b"}
    )
    assert EngineSettings.from_env({}).openai_apps() is None
    assert EngineSettings.from_env({"LPB_OPENAI_APP": APP}).openai_apps() == ONE
    with pytest.raises(ValueError, match="not both"):
        EngineSettings.from_env({"LPB_OPENAI_APP": APP, "LPB_OPENAI_MODELS": f"m={APP}"})


@pytest.mark.parametrize("pairs", ["Qwen4-35B-A3B", "m=a,m=b", "=a", "m=", f"m={'a' * 257}"])
def test_a_map_that_is_not_model_app_pairs_is_refused(pairs: str) -> None:
    with pytest.raises(ValueError, match="LPB_OPENAI_MODELS"):
        EngineSettings.from_env({"LPB_OPENAI_MODELS": pairs})


@pytest.fixture
async def mapped(
    make_engine: EngineFactory, admin: ActorContext
) -> AsyncIterator[tuple[httpx.AsyncClient, dict]]:
    engine = await make_engine(openai_models=MAPPED.models)
    client, headers = await client_for(engine, admin)
    async with client:
        yield client, headers


async def test_a_mapped_model_runs_on_its_app(
    mapped: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = mapped
    sent: Sent = []
    transport.steps = [answering(sent)]
    assert (await client.post(CHAT_PATH, json=CHAT, headers=headers)).status_code == 200
    assert [(job.app, job.model) for job in sent] == [(APP, "Qwen4-35B-A3B")]


async def test_an_unknown_model_is_a_404_and_no_model_a_400_before_any_runner_is_asked(
    mapped: tuple[httpx.AsyncClient, dict], transport: ScriptedStreamTransport
) -> None:
    client, headers = mapped
    unknown = await client.post(CHAT_PATH, json={**CHAT, "model": "gpt-4o"}, headers=headers)
    assert unknown.status_code == 404, unknown.text
    assert "GET /v1/models" in unknown.json()["error"]
    nameless = await client.post(COMPLETIONS_PATH, json={"prompt": "hi"}, headers=headers)
    assert nameless.status_code == 400, nameless.text
    assert transport.calls == []
    jobs = (await client.get("/v1/jobs", headers=headers)).json()
    assert jobs == [], "nothing ran, so nothing was recorded or paid"


async def test_the_models_are_the_mapped_ones_whose_app_has_a_runner(
    mapped: tuple[httpx.AsyncClient, dict],
) -> None:
    client, headers = mapped
    answer = await client.get(MODELS_PATH, headers=headers)
    assert answer.status_code == 200, answer.text
    listed = answer.json()
    assert listed["object"] == "list"
    [model] = listed["data"]  # gemma4:26b's app has no runner
    assert (model["id"], model["object"], model["owned_by"]) == ("Qwen4-35B-A3B", "model", APP)
    assert isinstance(model["created"], int)
    assert (await client.get(MODELS_PATH)).status_code == 401


async def test_one_app_for_every_request_lists_no_models(api: tuple[httpx.AsyncClient, dict]) -> None:
    client, headers = api
    assert (await client.get(MODELS_PATH, headers=headers)).status_code == 404

"""The OpenAI routes of a work engine (docs/contracts/engine.md#openai-routes).

``POST /v1/chat/completions`` and ``POST /v1/completions`` run the caller's body as a job at the same path
on the runner of ``LPB_OPENAI_APP``. A chat request that does not say whether the model thinks is sent
with thinking off. Without the setting the routes do not exist.
"""

import json
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest

from livepeer_builder import BuilderEngine
from livepeer_builder.contracts import (
    ActorContext,
    AllotRequest,
    JobRequest,
    MeasuredUsage,
    Money,
    Runner,
    RunnerReply,
)
from livepeer_builder.contracts.openai import CHAT_PATH, COMPLETIONS_PATH, openai_job
from livepeer_builder.http import create_app
from livepeer_builder.testing import ScriptedStreamTransport
from tests.conftest import EngineFactory

APP = "example/echo"  # the app of the default test runner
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
    job = openai_job(APP, CHAT_PATH, json.dumps(CHAT).encode())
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
    assert openai_job(APP, CHAT_PATH, raw).raw_body == raw


def test_other_chat_template_options_are_kept_beside_thinking_off() -> None:
    raw = json.dumps({**CHAT, "chat_template_kwargs": {"custom": 1}}).encode()
    body = openai_job(APP, CHAT_PATH, raw).raw_body
    assert body is not None
    assert json.loads(body)["chat_template_kwargs"] == {"custom": 1, "enable_thinking": False}


def test_a_completions_request_is_sent_byte_for_byte() -> None:
    raw = b'{"model": "Qwen4-35B-A3B", "prompt": "The capital of France is", "max_tokens": 4}'
    job = openai_job(APP, COMPLETIONS_PATH, raw)
    assert (job.path, job.raw_body) == (COMPLETIONS_PATH, raw)


@pytest.mark.parametrize("raw", [b"", b"[]", b'"text"', b"{", b"\xff"])
def test_a_body_that_is_not_a_json_object_is_refused(raw: bytes) -> None:
    with pytest.raises(ValueError, match="JSON object"):
        openai_job(APP, CHAT_PATH, raw)


def test_chat_template_options_that_are_not_an_object_are_refused() -> None:
    with pytest.raises(ValueError, match="chat_template_kwargs"):
        openai_job(APP, CHAT_PATH, json.dumps({**CHAT, "chat_template_kwargs": []}).encode())


@pytest.mark.parametrize("model", [None, 3, ""])
def test_a_model_that_is_not_text_names_no_model(model: object) -> None:
    assert openai_job(APP, COMPLETIONS_PATH, json.dumps({"model": model}).encode()).model is None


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

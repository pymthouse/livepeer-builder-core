"""The CloudEvents HTTP sink (``adapters/usage_sink.py``): what it sends, and what each answer means."""

import json
import traceback
from uuid import uuid4

import httpx
import pytest

from livepeer_builder.adapters.usage_sink import BATCH_CONTENT_TYPE, CloudEventsSink
from livepeer_builder.contracts import DeliveredJob, UsageEvent
from livepeer_builder.errors import ProviderError, ProviderUnavailable
from livepeer_builder.testing import FixedClock

URL = "https://sink.example/api/v1/events"
TOKEN = "om_secret_token"


def an_event() -> UsageEvent:
    job_id = uuid4()
    data = DeliveredJob(
        job_id=job_id, tenant_id="t", actor_id="a", attributes={}, app="x", capability=None, model=None,
        mode="immediate", duration_ms=1, attempts=1, runner_url=None, orchestrator_url=None, usage=None,
    )  # fmt: skip
    return UsageEvent(
        id=f"job/{job_id}/delivered", source="router", type="livepeer.job.delivered", subject="a",
        time=FixedClock().now(), data=data,
    )  # fmt: skip


def sink_answering(answer: httpx.Response | Exception, seen: list[httpx.Request]) -> CloudEventsSink:
    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if isinstance(answer, Exception):
            raise answer
        return answer

    return CloudEventsSink(URL, TOKEN, transport=httpx.MockTransport(handle))


async def test_a_batch_is_one_post_of_cloudevents_with_the_bearer() -> None:
    seen: list[httpx.Request] = []
    sink = sink_answering(httpx.Response(204), seen)
    events = [an_event(), an_event()]
    await sink.send(events)
    [request] = seen
    assert (request.method, str(request.url)) == ("POST", URL)
    assert request.headers["content-type"] == BATCH_CONTENT_TYPE
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    sent = json.loads(request.content)
    assert [event["id"] for event in sent] == [event.id for event in events]
    assert "null" not in request.content.decode()  # OpenMeter refuses a null: a field without one is left out
    assert "capability" not in sent[0]["data"] and sent[0]["data"]["app"] == "x"
    await sink.send([])  # nothing to send: no request
    assert len(seen) == 1
    await sink.aclose()


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503])
async def test_a_sink_that_cannot_take_events_now_is_unavailable(status: int) -> None:
    sink = sink_answering(httpx.Response(status), [])
    with pytest.raises(ProviderUnavailable):
        await sink.send([an_event()])


@pytest.mark.parametrize("status", [301, 400, 401, 403, 404, 422])
async def test_any_other_answer_is_a_refusal_with_its_status(status: int) -> None:
    sink = sink_answering(httpx.Response(status), [])
    with pytest.raises(ProviderError) as refused:
        await sink.send([an_event()])
    assert refused.value.status_code == status


async def test_no_error_leads_to_the_token() -> None:
    sink = sink_answering(httpx.ConnectError("refused"), [])
    with pytest.raises(ProviderUnavailable) as caught:
        await sink.send([an_event()])
    error = caught.value
    assert error.__cause__ is None and error.__context__ is None
    shown = "".join(traceback.TracebackException.from_exception(error, capture_locals=True).format())
    assert TOKEN not in shown

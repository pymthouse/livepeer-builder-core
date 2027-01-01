"""The publisher of job events (``services/usage_events.py``), over the SQL store and a recording sink;
and an engine that runs a paid job and sends both its events (``LPB_USAGE_EVENTS_*``)."""

import asyncio
import contextlib
from datetime import timedelta
from decimal import Decimal

import pytest

from livepeer_builder.contracts import ActorContext, AllotRequest, JobRequest, Money
from livepeer_builder.runtime import BuilderEngine
from livepeer_builder.runtime.assembly import EngineSupply
from livepeer_builder.services.usage_events import MAX_BACKOFF_S, PublishLimits, UsageEventPublisher
from livepeer_builder.store import SqlStore
from livepeer_builder.testing import FakeUsageSource, FixedClock, RecordingUsageSink, ScriptedTransport
from tests.conftest import EngineFactory
from tests.store.conftest import make_attempt, make_job
from tests.unit.test_costs import row

LIMITS = PublishLimits(source="router", subject_attribute="billing_subject", batch_size=2, interval_s=1.0)


async def delivered_jobs(store: SqlStore, clock: FixedClock, count: int) -> list[str]:
    ids = []
    for _ in range(count):
        job = make_job(clock, state="running").model_copy(update={"attributes": {"billing_subject": "cust"}})
        await store.create_job(job, None)
        await store.start_attempt(make_attempt(job.id, clock))
        await store.finish_job(job.id, "succeeded", None, None, clock.now())
        ids.append(f"job/{job.id}/delivered")
        clock.advance(1)
    return ids


async def test_batches_go_oldest_first_and_each_is_marked_sent(store: SqlStore, clock: FixedClock) -> None:
    ids = await delivered_jobs(store, clock, 3)
    sink = RecordingUsageSink()
    publisher = UsageEventPublisher(store, sink, clock, LIMITS)
    assert await publisher.publish_once() == 2
    assert await publisher.publish_once() == 1
    assert await publisher.publish_once() == 0
    assert sink.batches == [ids[:2], ids[2:]]
    assert {event.subject for event in sink.events.values()} == {"cust"}
    assert (publisher.last_sent_at, publisher.last_error, publisher.parked) == (clock.now(), None, 0)


async def test_a_sink_that_cannot_take_a_batch_gets_it_again_after_a_backoff(
    store: SqlStore, clock: FixedClock
) -> None:
    [only] = await delivered_jobs(store, clock, 1)
    sink = RecordingUsageSink()
    sink.unavailable = 2
    publisher = UsageEventPublisher(store, sink, clock, LIMITS)
    assert await publisher.publish_once() == 0
    assert publisher.last_error == "unavailable"
    assert await publisher.publish_once() == 0  # not due yet: a second after the first failure
    clock.advance(1)
    assert await publisher.publish_once() == 0  # the second failure: two seconds now
    clock.advance(1)
    assert await publisher.publish_once() == 0
    clock.advance(1)
    assert await publisher.publish_once() == 1
    assert list(sink.events) == [only] and publisher.last_error is None
    assert len(sink.batches) == 3


async def test_the_backoff_stops_growing_at_five_minutes(store: SqlStore, clock: FixedClock) -> None:
    await delivered_jobs(store, clock, 1)
    sink = RecordingUsageSink()
    sink.unavailable = 30
    publisher = UsageEventPublisher(store, sink, clock, LIMITS)
    for _ in range(12):
        await publisher.publish_once()
        clock.advance(MAX_BACKOFF_S)
    [entry] = await store.due_usage_events(clock.now(), 10)
    assert entry.attempts == 12


async def test_a_refused_event_is_parked_alone_and_the_rest_of_its_batch_is_sent(
    store: SqlStore, clock: FixedClock
) -> None:
    refused, kept = await delivered_jobs(store, clock, 2)
    sink = RecordingUsageSink()
    sink.refuse = {refused}
    publisher = UsageEventPublisher(store, sink, clock, LIMITS)
    assert await publisher.publish_once() == 1
    assert list(sink.events) == [kept]
    assert (publisher.last_error, publisher.parked) == ("refused", 1)
    assert await publisher.publish_once() == 0  # parked: not sent again
    sink.refuse = set()
    assert await store.release_parked_usage_events() == 1
    assert await publisher.publish_once() == 1
    assert set(sink.events) == {refused, kept} and publisher.parked == 0


class FailsOddly(RecordingUsageSink):
    async def send(self, events):  # type: ignore[no-untyped-def]
        raise RuntimeError("a supplied sink's own error, holding who knows what")


class ChokesOn(RecordingUsageSink):
    """A supplied sink that fails in its own way on one event, whatever batch holds it."""

    def __init__(self, bad: str) -> None:
        super().__init__()
        self.bad = bad

    async def send(self, events):  # type: ignore[no-untyped-def]
        if any(event.id == self.bad for event in events):
            raise UnicodeEncodeError("utf-8", "x", 0, 1, "a supplied sink's own error")
        await super().send(events)


async def test_an_event_a_supplied_sink_chokes_on_holds_up_no_other(
    store: SqlStore, clock: FixedClock
) -> None:
    bad, good = await delivered_jobs(store, clock, 2)
    sink = ChokesOn(bad)
    publisher = UsageEventPublisher(store, sink, clock, LIMITS)
    assert await publisher.publish_once() == 1
    assert list(sink.events) == [good] and publisher.last_error == "unavailable"
    [left] = await store.due_usage_events(clock.now() + timedelta(seconds=1), 10)
    assert (left.id, left.attempts) == (bad, 1)  # due again alone, after the backoff


async def test_any_other_error_of_a_supplied_sink_is_tried_again(store: SqlStore, clock: FixedClock) -> None:
    await delivered_jobs(store, clock, 1)
    publisher = UsageEventPublisher(store, FailsOddly(), clock, LIMITS)
    assert await publisher.publish_once() == 0
    assert publisher.last_error == "unavailable"
    [entry] = await store.due_usage_events(clock.now() + timedelta(seconds=1), 10)
    assert entry.attempts == 1


async def test_an_engine_sends_a_paid_jobs_delivered_and_cost_events_and_a_correction(
    make_engine: EngineFactory, admin: ActorContext, transport: ScriptedTransport, usage: FakeUsageSource,
    clock: FixedClock,
) -> None:  # fmt: skip
    sink = RecordingUsageSink()
    engine = await make_engine(
        supply=EngineSupply(usage_sink=sink),
        default_currency="ETH",
        usage_events_subject_attribute="billing_subject",
        usage_events_interval_s=3600,
    )
    carol = ActorContext(
        actor_id="carol",
        permissions=frozenset({"jobs.run", "jobs.read", "costs.read"}),
        attributes={"client_id": "app_123", "billing_subject": "cust_9"},
    )
    amount = Money(amount=Decimal(1), currency="ETH")
    request = AllotRequest(operation_ref="allot:carol", tenant_id="default", actor_id="carol", amount=amount)
    allocation = (await engine.payments.allot(admin, request)).allocation_id
    transport.steps = [ScriptedTransport.ok(manifest_ids=("m-carol",))]
    job = (await engine.jobs.run(carol, JobRequest(app="example/echo"))).job
    assert job.attributes == carol.attributes

    await drain(engine)
    delivered = sink.events[f"job/{job.id}/delivered"]
    assert (delivered.subject, delivered.data.attributes) == ("cust_9", carol.attributes)
    assert f"job/{job.id}/cost" not in sink.events  # its cost is pending: no usage row yet

    usage.rows = [row("u1", "sess-1", "0.5", usd="1.25", allocation=allocation, manifest="m-carol")]
    await engine.costs.sync_once()
    await drain(engine)
    cost = sink.events[f"job/{job.id}/cost"].data
    assert (cost.billable.fee_eth, cost.billable.fee_usd) == (Decimal("0.5"), Decimal("1.25"))

    clock.advance(60)  # a usage row that arrives after the cost was observed corrects it
    usage.rows.append(row("u2", "sess-1", "0.25", usd="0.5", allocation=allocation, manifest="m-carol"))
    await engine.costs.sync_once()
    await drain(engine)
    correction = sink.events[f"job/{job.id}/cost/2"].data
    assert (correction.status, correction.revision) == ("corrected", 2)  # type: ignore[union-attr]
    assert (correction.billable.fee_eth, correction.billable.fee_usd) == (Decimal("0.25"), Decimal("0.5"))  # type: ignore[union-attr]
    total = await engine.costs.for_job(carol, job.id)
    assert total.billable.fee_eth == cost.billable.fee_eth + correction.billable.fee_eth  # type: ignore[union-attr]
    health = engine.health()
    assert (health.usage_events_error, health.usage_events_parked) == (None, 0)
    assert health.usage_events_at is not None


async def test_an_engine_without_a_sink_sends_nothing_but_owes_each_event(
    make_engine: EngineFactory, admin: ActorContext, alice: ActorContext, transport: ScriptedTransport,
    store: SqlStore, clock: FixedClock,
) -> None:  # fmt: skip
    engine = await make_engine()
    assert engine.usage_events is None and engine.health().usage_events_parked is None
    amount = Money(amount=Decimal(5), currency="USD")
    await engine.payments.allot(
        admin, AllotRequest(operation_ref="a", tenant_id="default", actor_id="alice", amount=amount)
    )
    transport.steps = [ScriptedTransport.ok()]
    job = (await engine.jobs.run(alice, JobRequest(app="example/echo"))).job
    [entry] = await store.due_usage_events(clock.now(), 10)
    assert entry.job_id == job.id  # a sink set later sends it


async def drain(engine: BuilderEngine) -> None:
    assert engine.usage_events is not None
    while await engine.usage_events.publish_once():
        pass


class BrokenOutbox(SqlStore):
    async def due_usage_events(self, now, limit):  # type: ignore[no-untyped-def]
        raise OSError("the database went away")


async def test_a_store_failure_is_raised_and_shown_as_its_code(store: SqlStore, clock: FixedClock) -> None:
    publisher = UsageEventPublisher(BrokenOutbox(store.engine), RecordingUsageSink(), clock, LIMITS)
    with pytest.raises(OSError, match="went away"):
        await publisher.publish_once()
    assert publisher.last_error == "store_error"


async def test_the_loop_publishes_until_it_is_stopped(store: SqlStore, clock: FixedClock) -> None:
    """A full batch is followed by the next at once; the loop then waits, and ends when stopped."""
    ids = await delivered_jobs(store, clock, 3)
    sink = RecordingUsageSink()
    publisher = UsageEventPublisher(store, sink, clock, LIMITS)
    stop = asyncio.Event()
    loop = asyncio.create_task(publisher.run(stop))
    for _ in range(200):
        if len(sink.events) == 3:
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(loop, timeout=5)
    assert sink.batches == [ids[:2], ids[2:]]


async def test_the_loop_keeps_going_after_a_store_failure(store: SqlStore, clock: FixedClock) -> None:
    publisher = UsageEventPublisher(BrokenOutbox(store.engine), RecordingUsageSink(), clock, LIMITS)
    stop = asyncio.Event()
    loop = asyncio.create_task(publisher.run(stop))
    for _ in range(200):
        if publisher.last_error == "store_error":
            break
        await asyncio.sleep(0.01)
    stop.set()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(loop, timeout=5)
    assert publisher.last_error == "store_error" and loop.done() and loop.exception() is None


def test_the_default_sink_is_built_only_with_an_address() -> None:
    from livepeer_builder.adapters.usage_sink import CloudEventsSink
    from livepeer_builder.config import EngineSettings
    from livepeer_builder.runtime.usage_events import default_usage_sink

    closes: list[object] = []
    assert default_usage_sink(EngineSettings(), lambda resource, close: closes.append(resource)) is None
    settings = EngineSettings(usage_events_url="https://sink.example/events", usage_events_token="om_secret")
    sink = default_usage_sink(settings, lambda resource, close: closes.append(resource))
    assert isinstance(sink, CloudEventsSink) and closes == [sink]

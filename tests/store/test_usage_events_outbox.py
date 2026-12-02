"""The outbox of job events (``store/usage_events.py``, revision 0018), on SQLite and PostgreSQL.

An event is owed in the transaction of the fact it reports, once: a job that ends ``succeeded`` owes
``delivered``, and a cost first stored ``observed`` owes ``cost``. A job keeps its caller's attributes.
"""

from collections.abc import AsyncIterator
from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from livepeer_builder.contracts import Fees, JobCost
from livepeer_builder.store import SqlStore, create_engine, current_revision, purge, upgrade
from livepeer_builder.store import schema as t
from livepeer_builder.store.migrate import downgrade
from livepeer_builder.testing import FixedClock
from tests.store.conftest import make_attempt, make_job


@pytest.fixture
async def store(database_url: str) -> AsyncIterator[SqlStore]:
    opened = await SqlStore.connect(database_url)
    yield opened
    await opened.close()


async def owed(store: SqlStore) -> list[tuple[str, str]]:
    async with store.engine.connect() as conn:
        rows = await conn.execute(
            select(t.usage_events.c.id, t.usage_events.c.kind).order_by(t.usage_events.c.id)
        )
        return [(row[0], row[1]) for row in rows]


async def a_running_job(store: SqlStore, clock: FixedClock, attributes: dict[str, str] | None = None):  # type: ignore[no-untyped-def]
    job = make_job(clock, state="running").model_copy(update={"attributes": attributes or {}})
    await store.create_job(job, None)
    await store.start_attempt(make_attempt(job.id, clock))
    return job


def observed(job_id, clock: FixedClock, status: str = "observed") -> JobCost:  # type: ignore[no-untyped-def]
    fees = Fees(fee_eth=Decimal("0.1"), fee_usd=None, row_count=1)
    return JobCost(
        job_id=job_id, status=status, fees=fees, attempts=(), first_observed_at=clock.now(),  # type: ignore[arg-type]
        updated_at=clock.now(), billable=fees,
    )  # fmt: skip


async def test_a_job_keeps_its_callers_attributes(store: SqlStore, clock: FixedClock) -> None:
    job = await a_running_job(store, clock, {"client_id": "app_123"})
    found = await store.get_job(job.id)
    assert found is not None and found.attributes == {"client_id": "app_123"}
    bare = await a_running_job(store, clock)
    assert (await store.get_job(bare.id)).attributes == {}  # type: ignore[union-attr]


async def test_a_job_that_ends_succeeded_owes_one_delivered_event(store: SqlStore, clock: FixedClock) -> None:
    job = await a_running_job(store, clock)
    assert await store.finish_job(job.id, "succeeded", None, None, clock.now())
    assert not await store.finish_job(job.id, "succeeded", None, None, clock.now())  # ended: no second
    failed = await a_running_job(store, clock)
    assert await store.finish_job(failed.id, "failed", None, None, clock.now())
    assert await owed(store) == [(f"job/{job.id}/delivered", "delivered")]
    [entry] = await store.due_usage_events(clock.now(), 10)
    assert (entry.job_id, entry.kind, entry.attempts) == (job.id, "delivered", 0)


async def test_a_cost_owes_its_event_when_first_stored_observed_and_a_correction_its_difference(
    store: SqlStore, clock: FixedClock
) -> None:
    job = await a_running_job(store, clock)
    await store.finish_job(job.id, "failed", None, None, clock.now())
    pending = observed(job.id, clock).model_copy(update={"status": "pending"})
    await store.save_projection(pending, evidence_version=0)
    assert await owed(store) == []
    await store.save_projection(observed(job.id, clock), evidence_version=1)
    await store.save_projection(observed(job.id, clock, "corrected"), evidence_version=2)  # same figures
    await store.save_projection(observed(job.id, clock), evidence_version=1)  # older evidence: not stored
    assert await owed(store) == [(f"job/{job.id}/cost", "cost")]

    grown = Fees(fee_eth=Decimal("0.35"), fee_usd=None, row_count=3)
    corrected = observed(job.id, clock, "corrected").model_copy(update={"fees": grown, "billable": grown})
    await store.save_projection(corrected, evidence_version=3)
    await store.save_projection(corrected, evidence_version=4)  # nothing changed again
    assert await owed(store) == [(f"job/{job.id}/cost", "cost"), (f"job/{job.id}/cost/2", "cost")]
    first, second = await store.due_usage_events(clock.now(), 10)
    assert (first.revision, second.revision) == (1, 2)
    assert second.figures is not None and second.figures.fees == Fees(
        fee_eth=Decimal("0.25"), fee_usd=None, row_count=2
    )


async def test_sent_deferred_and_parked_events_are_not_due(store: SqlStore, clock: FixedClock) -> None:
    jobs = [await a_running_job(store, clock) for _ in range(3)]
    for job in jobs:
        await store.finish_job(job.id, "succeeded", None, None, clock.now())
    first, second, third = (f"job/{job.id}/delivered" for job in jobs)
    await store.usage_events_sent([first], clock.now())
    await store.usage_events_deferred([second], clock.now() + timedelta(seconds=10))
    await store.usage_events_parked([third], "http_400")
    assert await store.due_usage_events(clock.now(), 10) == []
    [again] = await store.due_usage_events(clock.now() + timedelta(seconds=10), 10)
    assert (again.id, again.attempts) == (second, 1)
    assert await store.parked_usage_events() == 1
    assert await store.release_parked_usage_events() == 1
    assert await store.parked_usage_events() == 0
    assert [entry.id for entry in await store.due_usage_events(clock.now(), 10)] == [third]


async def test_an_event_goes_with_its_job(store: SqlStore, clock: FixedClock) -> None:
    job = await a_running_job(store, clock)
    await store.finish_job(job.id, "succeeded", None, None, clock.now())
    report = await purge(store.engine, clock.now() + timedelta(days=2), 1, None)
    assert report.jobs_deleted == 1 and await owed(store) == []


async def test_the_revision_downgrades_and_upgrades_again(database_url: str, clock: FixedClock) -> None:
    engine = create_engine(database_url)
    try:
        await upgrade(engine)
        store = SqlStore(engine)
        job = await a_running_job(store, clock, {"client_id": "app_123"})
        await store.finish_job(job.id, "succeeded", None, None, clock.now())
        await downgrade(engine, "0017")
        assert await current_revision(engine) == "0017"
        await upgrade(engine)
        assert (await store.get_job(job.id)).attributes == {}  # type: ignore[union-attr]
        assert await owed(store) == []  # no event is owed for a job that ended before the revision
    finally:
        await engine.dispose()

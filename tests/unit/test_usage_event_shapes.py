"""What each job event says (``services/usage_event_shapes.py``)."""

import json
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from livepeer_builder.contracts import (
    Attempt,
    AttemptCost,
    CostFigures,
    Fees,
    Job,
    JobCost,
    MeasuredUsage,
    UsageEventEntry,
    cost_difference,
    cost_figures,
    usage_event_id,
)
from livepeer_builder.services.usage_event_shapes import cost_event, delivered_event
from livepeer_builder.testing import FixedClock

NOW = FixedClock().now()
ATTRIBUTES = {"client_id": "app_123", "billing_subject": "cust_9"}


def a_job(state: str = "succeeded", attributes: dict[str, str] | None = None) -> Job:
    job_id = uuid4()

    def attempt(number: int, outcome: str, url: str) -> Attempt:
        return Attempt(
            job_id=job_id, number=number, runner_url=url, orchestrator_url=f"{url}/o", allocation_id="a",
            sessions=(), payment_sent=True, outcome=outcome, status_code=None, started_at=NOW, ended_at=NOW,  # type: ignore[arg-type]
        )  # fmt: skip

    return Job(
        id=job_id, actor_id="user-1", tenant_id="owner-1", operation_ref=None, mode="immediate", app="a/b",
        capability="text-to-image", model="flux", state=state, failure=None, result=None,  # type: ignore[arg-type]
        usage=MeasuredUsage(quantities={"images": 2}, source="app_reported", reported_at=NOW),
        created_at=NOW, completed_at=NOW + timedelta(milliseconds=1500),
        attempts=(attempt(1, "refused", "https://r1"), attempt(2, "succeeded", "https://r2")),
        attributes=ATTRIBUTES if attributes is None else attributes,
    )  # fmt: skip


def test_a_delivered_event_names_the_caller_the_runner_and_the_time_it_took() -> None:
    job = a_job()
    event = delivered_event(job, source="router", subject_attribute="billing_subject")
    assert (event.id, event.type, event.source, event.subject) == (
        f"job/{job.id}/delivered",
        "livepeer.job.delivered",
        "router",
        "cust_9",
    )
    assert event.time == job.completed_at
    body = json.loads(event.model_dump_json())
    assert body["specversion"] == "1.0" and body["datacontenttype"] == "application/json"
    assert body["data"] | {"job_id": None} == {
        "job_id": None, "tenant_id": "owner-1", "actor_id": "user-1", "attributes": ATTRIBUTES,
        "app": "a/b", "capability": "text-to-image", "model": "flux", "mode": "immediate",
        "duration_ms": 1500, "attempts": 2, "runner_url": "https://r2", "orchestrator_url": "https://r2/o",
        "usage": {"images": 2},
    }  # fmt: skip


def test_the_subject_is_the_actor_without_the_named_attribute() -> None:
    assert (
        delivered_event(a_job(attributes={}), source="s", subject_attribute="billing_subject").subject
        == "user-1"
    )
    assert delivered_event(a_job(), source="s", subject_attribute=None).subject == "user-1"


def test_only_a_succeeded_job_delivered() -> None:
    with pytest.raises(ValueError, match="did not deliver"):
        delivered_event(a_job("failed"), source="s", subject_attribute=None)


def a_cost(job: Job, delivered: Fees, failed_over: Fees) -> JobCost:
    return JobCost(
        job_id=job.id, status="observed", fees=Fees(fee_eth=delivered.fee_eth + failed_over.fee_eth, fee_usd=None, row_count=2),
        attempts=(AttemptCost(attempt_number=1, cost_class="failed_after_payment", fees=failed_over),
                  AttemptCost(attempt_number=2, cost_class="delivered", fees=delivered)),
        first_observed_at=NOW, updated_at=NOW, billable=delivered,
    )  # fmt: skip


def entry_for(job: Job, figures: CostFigures, revision: int = 1) -> UsageEventEntry:
    return UsageEventEntry(
        id=usage_event_id(job.id, "cost", revision), kind="cost", job_id=job.id,
        created_at=NOW + timedelta(seconds=30 * revision), revision=revision, figures=figures,
    )  # fmt: skip


DELIVERED = Fees(fee_eth=Decimal("0.000001"), fee_usd=Decimal("0.0025"), row_count=1)
FAILED_OVER = Fees(fee_eth=Decimal("0.000002"), fee_usd=None, row_count=1)


def test_a_cost_event_gives_the_fees_by_class_as_exact_decimals_and_a_missing_usd_as_null() -> None:
    job = a_job()
    entry = entry_for(job, cost_figures(a_cost(job, DELIVERED, FAILED_OVER)))
    event = cost_event(job, entry, source="router", subject_attribute="billing_subject")
    assert (event.id, event.type, event.subject, event.time) == (
        f"job/{job.id}/cost",
        "livepeer.job.cost",
        "cust_9",
        NOW + timedelta(seconds=30),
    )
    data = json.loads(event.model_dump_json())["data"]
    assert data["billable"] == {"fee_eth": "0.000001", "fee_usd": "0.0025", "row_count": 1}
    assert data["fees"]["fee_usd"] is None
    assert data["by_class"] == {
        "delivered": {"fee_eth": "0.000001", "fee_usd": "0.0025", "row_count": 1},
        "failed_after_payment": {"fee_eth": "0.000002", "fee_usd": None, "row_count": 1},
    }
    assert (data["state"], data["status"], data["revision"]) == ("succeeded", "observed", 1)


def test_a_correction_carries_the_difference_and_the_sum_of_the_events_is_the_cost() -> None:
    job = a_job()
    first = cost_figures(a_cost(job, DELIVERED, FAILED_OVER))
    later_row = Fees(fee_eth=Decimal("0.000004"), fee_usd=Decimal("0.01"), row_count=1)
    grown = Fees(fee_eth=DELIVERED.fee_eth + later_row.fee_eth, fee_usd=Decimal("0.0125"), row_count=2)
    difference = cost_difference(cost_figures(a_cost(job, grown, FAILED_OVER)), [first])
    assert difference.billable == later_row and difference.by_class["delivered"] == later_row
    assert difference.by_class["failed_after_payment"] == Fees(fee_eth=Decimal(0), fee_usd=None, row_count=0)
    assert difference.fees.fee_eth == later_row.fee_eth and difference.fees.fee_usd is None
    event = cost_event(job, entry_for(job, difference, 2), source="router", subject_attribute=None)
    assert (event.id, event.data.status, event.data.revision) == (f"job/{job.id}/cost/2", "corrected", 2)  # type: ignore[union-attr]
    assert cost_difference(cost_figures(a_cost(job, grown, FAILED_OVER)), [first, difference]).is_zero()


def test_only_a_recorded_cost_makes_a_cost_event() -> None:
    job = a_job()
    bare = UsageEventEntry(id=usage_event_id(job.id, "cost"), kind="cost", job_id=job.id, created_at=NOW)
    with pytest.raises(ValueError, match="no recorded cost"):
        cost_event(job, bare, source="s", subject_attribute=None)

"""What each job event says (docs/contracts/engine.md#job-events): pure functions from a job, and its
cost, to the CloudEvent the publisher sends. No I/O, no clock.

- ``livepeer.job.delivered``: the job's caller, what ran, for how long, and on which runner.
- ``livepeer.job.cost``: what the job's attempts cost the allocation, by cost class, and the billable
  part (D52). A fee the provider gave no USD price for stays ``null``, never zero.
"""

from datetime import datetime

from livepeer_builder.contracts import (
    USAGE_EVENT_TYPES,
    CostClass,
    DeliveredJob,
    Fees,
    Job,
    JobCost,
    JobCostReport,
    UsageEvent,
    UsageEventKind,
    add_fees,
    usage_event_id,
)


def delivered_event(job: Job, *, source: str, subject_attribute: str | None) -> UsageEvent:
    """The ``delivered`` event of a job that ended ``succeeded``."""
    if job.state != "succeeded" or job.completed_at is None:
        raise ValueError(f"job {job.id} did not deliver: it is {job.state}")
    started = job.started_at or job.created_at
    delivering = next((a for a in reversed(job.attempts) if a.outcome == "succeeded"), None)
    data = DeliveredJob(
        job_id=job.id,
        tenant_id=job.tenant_id,
        actor_id=job.actor_id,
        attributes=job.attributes,
        app=job.app,
        capability=job.capability,
        model=job.model,
        mode=job.mode,
        duration_ms=max(0, round((job.completed_at - started).total_seconds() * 1000)),
        attempts=max(1, len(job.attempts)),
        runner_url=delivering.runner_url if delivering else None,
        orchestrator_url=delivering.orchestrator_url if delivering else None,
        usage=dict(job.usage.quantities) if job.usage else None,
    )
    return _event(job, "delivered", job.completed_at, data, source, subject_attribute)


def cost_event(job: Job, cost: JobCost, *, source: str, subject_attribute: str | None) -> UsageEvent:
    """The ``cost`` event of a job whose cost was observed. ``time`` is when it was first observed."""
    if cost.status not in ("observed", "corrected") or cost.job_id != job.id:
        raise ValueError(f"job {job.id} has no observed cost")
    by_class: dict[CostClass, list[Fees]] = {}
    for attempt in cost.attempts:
        by_class.setdefault(attempt.cost_class, []).append(attempt.fees)
    data = JobCostReport(
        job_id=job.id,
        tenant_id=job.tenant_id,
        actor_id=job.actor_id,
        attributes=job.attributes,
        app=job.app,
        capability=job.capability,
        model=job.model,
        state=job.state,
        status=cost.status,
        fees=cost.fees,
        billable=cost.billable,
        by_class={cls: add_fees(fees) for cls, fees in sorted(by_class.items())},
    )
    at = cost.first_observed_at or cost.updated_at or job.completed_at or job.created_at
    return _event(job, "cost", at, data, source, subject_attribute)


def _event(
    job: Job,
    kind: UsageEventKind,
    at: datetime,
    data: DeliveredJob | JobCostReport,
    source: str,
    subject_attribute: str | None,
) -> UsageEvent:
    named = job.attributes.get(subject_attribute) if subject_attribute else None
    return UsageEvent(
        id=usage_event_id(job.id, kind),
        source=source,
        type=USAGE_EVENT_TYPES[kind],
        subject=named or job.actor_id,
        time=at,
        data=data,
    )

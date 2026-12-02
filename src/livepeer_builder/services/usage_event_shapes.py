"""What each job event says (docs/contracts/engine.md#job-events): pure functions from a job, and the
outbox entry of its cost, to the CloudEvent the publisher sends. No I/O, no clock.

- ``livepeer.job.delivered``: the job's caller, what ran, for how long, and on which runner.
- ``livepeer.job.cost``: what the job's attempts cost the allocation, by cost class, and the billable
  part (D52), as its outbox entry recorded it: the whole cost first, then each correction's difference.
  A fee the provider gave no USD price for stays ``null``, never zero.
"""

from datetime import datetime

from livepeer_builder.contracts import (
    USAGE_EVENT_TYPES,
    DeliveredJob,
    Job,
    JobCostReport,
    UsageEvent,
    UsageEventEntry,
    UsageEventKind,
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


def cost_event(job: Job, entry: UsageEventEntry, *, source: str, subject_attribute: str | None) -> UsageEvent:
    """A cost event, with the money its outbox entry recorded: the whole cost for revision 1, the
    difference a correction made for a later one. ``time`` is when that cost was stored."""
    if entry.kind != "cost" or entry.figures is None or entry.job_id != job.id:
        raise ValueError(f"job {job.id} has no recorded cost for {entry.id}")
    data = JobCostReport(
        job_id=job.id,
        tenant_id=job.tenant_id,
        actor_id=job.actor_id,
        attributes=job.attributes,
        app=job.app,
        capability=job.capability,
        model=job.model,
        state=job.state,
        status="observed" if entry.revision == 1 else "corrected",
        revision=entry.revision,
        fees=entry.figures.fees,
        billable=entry.figures.billable,
        by_class=entry.figures.by_class,
    )
    return _event(job, "cost", entry.created_at, data, source, subject_attribute, entry.revision)


def _event(
    job: Job,
    kind: UsageEventKind,
    at: datetime,
    data: DeliveredJob | JobCostReport,
    source: str,
    subject_attribute: str | None,
    revision: int = 1,
) -> UsageEvent:
    named = job.attributes.get(subject_attribute) if subject_attribute else None
    return UsageEvent(
        id=usage_event_id(job.id, kind, revision),
        source=source,
        type=USAGE_EVENT_TYPES[kind],
        subject=named or job.actor_id,
        time=at,
        data=data,
    )

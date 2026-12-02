"""Job events: what an engine tells a sink about each job it ran (docs/contracts/engine.md#job-events).

Two events per job at most, each a CloudEvent 1.0 in structured JSON:

- ``livepeer.job.delivered``, when a job ends ``succeeded``: what was delivered, and to whom;
- ``livepeer.job.cost``, when a job's cost leaves ``pending`` (``observed``), for a failed job too: what
  the network charged for it, by cost class.

The engine carries no prices: a quantity and the wholesale cost, never what a customer is charged. Each
event's ``id`` is fixed by its job and kind, so a sink that drops repeats by ``id`` (as OpenMeter does,
with ``source``) counts each once, however often it is sent.
"""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import Field

from livepeer_builder.contracts.common import Contract
from livepeer_builder.contracts.costs import CostClass, CostStatus, Fees
from livepeer_builder.contracts.jobs import ExecutionMode, JobState

UsageEventKind = Literal["delivered", "cost"]
USAGE_EVENT_TYPES: dict[UsageEventKind, str] = {
    "delivered": "livepeer.job.delivered",
    "cost": "livepeer.job.cost",
}


def usage_event_id(job_id: UUID, kind: UsageEventKind) -> str:
    """An event's id: one per job and kind, whoever sends it and however often."""
    return f"job/{job_id}/{kind}"


class UsageEventEntry(Contract):
    """An event the engine owes its sink, recorded in the transaction that ended the job (``delivered``)
    or that stored its first observed cost (``cost``). The event itself is built when it is sent, from
    the job and its cost as they are then."""

    id: str
    kind: UsageEventKind
    job_id: UUID
    created_at: datetime
    attempts: int = Field(default=0, ge=0)  # sends that failed and are to be tried again


class DeliveredJob(Contract):
    """``livepeer.job.delivered``'s data."""

    job_id: UUID
    tenant_id: str
    actor_id: str
    attributes: dict[str, str]  # what the job kept of its caller's credential (LPB_JWT_ATTRIBUTE_CLAIMS)
    app: str
    capability: str | None
    model: str | None
    mode: ExecutionMode
    duration_ms: int = Field(ge=0)  # from the job's start (its claim, for an async job) to its end
    attempts: int = Field(ge=1)  # runner calls, the one that delivered included
    runner_url: str | None  # the runner that delivered
    orchestrator_url: str | None
    usage: dict[str, int] | None  # the job's measured usage, in its capability's units, when reported


class JobCostReport(Contract):
    """``livepeer.job.cost``'s data: the job's cost once it is ``observed`` (or ``corrected``). Money is
    an exact decimal, sent as a string; a USD fee is ``null`` when the provider gave none."""

    job_id: UUID
    tenant_id: str
    actor_id: str
    attributes: dict[str, str]
    app: str
    capability: str | None
    model: str | None
    state: JobState
    status: CostStatus
    fees: Fees  # everything the job's attempts cost the allocation
    billable: Fees  # the delivered attempts only (D52)
    by_class: dict[CostClass, Fees]  # the classes the job's attempts fell in


class UsageEvent(Contract):
    """One CloudEvent 1.0, structured mode (https://github.com/cloudevents/spec)."""

    specversion: Literal["1.0"] = "1.0"
    id: str
    source: str  # the engine (LPB_ENGINE_ID): with ``id``, what a sink drops repeats by
    type: str
    subject: str = Field(min_length=1)  # the attribute LPB_USAGE_EVENTS_SUBJECT_ATTRIBUTE names, or the actor
    time: datetime  # the job's end, or when its cost was first observed
    datacontenttype: Literal["application/json"] = "application/json"
    data: DeliveredJob | JobCostReport

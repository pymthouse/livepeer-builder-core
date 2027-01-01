"""Job events: what an engine tells a sink about each job it ran (docs/contracts/engine.md#job-events).

Two events per job at most, each a CloudEvent 1.0 in structured JSON:

- ``livepeer.job.delivered``, when a job ends ``succeeded``: what was delivered, and to whom;
- ``livepeer.job.cost``, when a job's cost leaves ``pending`` (``observed``), for a failed job too: what
  the network charged for it, by cost class. When the cost is corrected later (``corrected``: a usage row
  arrived after it was observed), another ``livepeer.job.cost`` carries the difference, so the sum of a
  job's cost events is always its cost.

The engine carries no prices: a quantity and the wholesale cost, never what a customer is charged. Each
event's ``id`` is fixed by its job, its kind and, for a cost, its revision, so a sink that drops repeats
by ``id`` (as OpenMeter does, with ``source``) counts each once, however often it is sent.
"""

from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import Field

from livepeer_builder.contracts.common import Contract
from livepeer_builder.contracts.costs import CostClass, CostStatus, Fees, JobCost
from livepeer_builder.contracts.jobs import ExecutionMode, JobState

UsageEventKind = Literal["delivered", "cost"]
USAGE_EVENT_TYPES: dict[UsageEventKind, str] = {
    "delivered": "livepeer.job.delivered",
    "cost": "livepeer.job.cost",
}


def usage_event_id(job_id: UUID, kind: UsageEventKind, revision: int = 1) -> str:
    """An event's id: one per job and kind, and per revision of a cost, whoever sends it and however
    often. The first cost event of a job is ``job/<id>/cost``, a correction ``job/<id>/cost/<revision>``."""
    return f"job/{job_id}/{kind}" if revision == 1 else f"job/{job_id}/{kind}/{revision}"


class CostFigures(Contract):
    """The money one cost event carries: the job's whole cost for its first, and the difference from what
    the earlier events carried for a correction. A USD figure is ``None`` where the provider gave no USD
    price, on either side of a difference."""

    fees: Fees  # what the job's attempts cost the allocation
    billable: Fees  # of which the delivered attempts (D52)
    by_class: dict[CostClass, Fees]  # the classes the attempts fell in

    def is_zero(self) -> bool:
        return all(_is_zero(fees) for fees in (self.fees, self.billable, *self.by_class.values()))


def cost_figures(cost: JobCost) -> CostFigures:
    """A job's cost, as the figures its first cost event carries."""
    by_class: dict[CostClass, list[Fees]] = {}
    for attempt in cost.attempts:
        by_class.setdefault(attempt.cost_class, []).append(attempt.fees)
    return CostFigures(
        fees=cost.fees,
        billable=cost.billable,
        by_class={cls: _sum(each) for cls, each in sorted(by_class.items())},
    )


def cost_difference(current: CostFigures, reported: list[CostFigures]) -> CostFigures:
    """What a correction carries: ``current`` less every figure the job's earlier cost events carried."""

    def less(now: Fees, earlier: list[Fees]) -> Fees:
        return _minus(now, _sum(earlier))

    classes = sorted(set(current.by_class) | {cls for each in reported for cls in each.by_class})
    zero = Fees()
    return CostFigures(
        fees=less(current.fees, [each.fees for each in reported]),
        billable=less(current.billable, [each.billable for each in reported]),
        by_class={
            cls: less(current.by_class.get(cls, zero), [each.by_class.get(cls, zero) for each in reported])
            for cls in classes
        },
    )


def _sum(parts: list[Fees]) -> Fees:
    """Exact sums; the USD sum is ``None`` when any part has none (unlike ``add_fees``, a part with no
    rows still counts: a correction's difference can move a fee without adding a row)."""
    usd = [part.fee_usd for part in parts]
    return Fees(
        fee_eth=sum((part.fee_eth for part in parts), Decimal(0)),
        fee_usd=None if None in usd else sum((value for value in usd if value is not None), Decimal(0)),
        row_count=sum(part.row_count for part in parts),
    )


def _minus(a: Fees, b: Fees) -> Fees:
    usd = None if a.fee_usd is None or b.fee_usd is None else a.fee_usd - b.fee_usd
    return Fees(fee_eth=a.fee_eth - b.fee_eth, fee_usd=usd, row_count=a.row_count - b.row_count)


def _is_zero(fees: Fees) -> bool:
    return fees.fee_eth == 0 and fees.fee_usd in (0, None) and fees.row_count == 0


class UsageEventEntry(Contract):
    """An event the engine owes its sink, recorded in the transaction that ended the job (``delivered``)
    or that stored its cost (``cost``). A delivered event is built when it is sent, from the job as it is
    then. A cost event's money is fixed when it is recorded (``figures``), so each correction carries
    only what changed."""

    id: str
    kind: UsageEventKind
    job_id: UUID
    created_at: datetime
    attempts: int = Field(default=0, ge=0)  # sends that failed and are to be tried again
    revision: int = Field(default=1, ge=1)  # a cost's: 1 for the first, then one more per correction
    figures: CostFigures | None = None  # a cost's money; None for a delivered event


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
    """``livepeer.job.cost``'s data: the job's cost once it is ``observed`` (revision 1), or the change a
    correction made to it (revision 2 and on). Summed over a job's cost events, each figure is the job's
    cost. Money is an exact decimal, sent as a string, and may be negative in a correction; a USD fee is
    ``null`` when the provider gave none."""

    job_id: UUID
    tenant_id: str
    actor_id: str
    attributes: dict[str, str]
    app: str
    capability: str | None
    model: str | None
    state: JobState
    status: CostStatus  # observed for the first, corrected for a correction
    revision: int = Field(ge=1)
    fees: Fees  # what the job's attempts cost the allocation, or the change to it
    billable: Fees  # of which the delivered attempts (D52)
    by_class: dict[CostClass, Fees]  # by the class the attempts fell in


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

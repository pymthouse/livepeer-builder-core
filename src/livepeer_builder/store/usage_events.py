"""The outbox of job events in SQL (``lpb_usage_events``): ``UsageEventRepo`` for ``SqlStore``
(docs/contracts/engine.md#job-events).

An event is owed in the same transaction as the fact it reports, so none is lost and none is owed twice:

- ``delivered``: the transaction that ends a running job ``succeeded`` (``store/job_queue.py``);
- ``cost``: the transaction that stores a job's cost as ``observed`` or ``corrected``
  (``SqlStore.save_projection``). The first carries the whole cost; each later one carries what changed
  since, worked out in that transaction from the figures the earlier ones carry (``cost_difference``), so
  two syncs at once never both report one change. A save that changes no figure owes nothing.

Both write with an insert that leaves an event already owed as it is. The publisher reads what is due,
and marks each event sent, deferred or parked. Nothing here knows what a sink is.
"""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from livepeer_builder.contracts import (
    CostFigures,
    JobCost,
    UsageEventEntry,
    cost_difference,
    cost_figures,
    usage_event_id,
)
from livepeer_builder.store import schema as t
from livepeer_builder.store.rows import chunks, insert_once

_EVENTS = t.usage_events


async def owe_delivered(conn: AsyncConnection, job_id: UUID, at: datetime) -> None:
    """Record the job's delivered event, in the caller's transaction, once: a second call is a no-op,
    also from another transaction at the same moment."""
    values = {
        "id": usage_event_id(job_id, "delivered"),
        "kind": "delivered",
        "job_id": str(job_id),
        "created_at": at,
    }
    await conn.execute(insert_once(conn, _EVENTS).values(values))


async def owe_cost(conn: AsyncConnection, cost: JobCost, at: datetime) -> None:
    """Record the cost event this stored cost owes, in the caller's transaction: the whole cost when the
    job has none yet, else the difference from what its earlier cost events carry, when there is one."""
    earlier = select(_EVENTS.c.figures).where(_EVENTS.c.job_id == str(cost.job_id), _EVENTS.c.kind == "cost")
    reported = [CostFigures.model_validate(row) for row in (await conn.execute(earlier)).scalars()]
    figures = cost_figures(cost) if not reported else cost_difference(cost_figures(cost), reported)
    if reported and figures.is_zero():
        return
    revision = len(reported) + 1
    values = {
        "id": usage_event_id(cost.job_id, "cost", revision),
        "kind": "cost",
        "job_id": str(cost.job_id),
        "created_at": at,
        "revision": revision,
        "figures": figures.model_dump(mode="json"),
    }
    await conn.execute(insert_once(conn, _EVENTS).values(values))


class SqlUsageEvents:
    """``UsageEventRepo`` for ``SqlStore``."""

    engine: AsyncEngine

    async def due_usage_events(self, now: datetime, limit: int) -> list[UsageEventEntry]:
        """The oldest events neither sent nor parked, whose next attempt is due."""
        due = or_(_EVENTS.c.next_attempt_at.is_(None), _EVENTS.c.next_attempt_at <= now)
        query = (
            select(
                _EVENTS.c.id,
                _EVENTS.c.kind,
                _EVENTS.c.job_id,
                _EVENTS.c.created_at,
                _EVENTS.c.attempts,
                _EVENTS.c.revision,
                _EVENTS.c.figures,
            )
            .where(_EVENTS.c.sent_at.is_(None), _EVENTS.c.parked.is_(None), due)
            .order_by(_EVENTS.c.created_at, _EVENTS.c.id)
            .limit(limit)
        )
        async with self.engine.connect() as conn:
            rows = (await conn.execute(query)).mappings().all()
        return [
            UsageEventEntry(
                id=row["id"],
                kind=row["kind"],
                job_id=UUID(row["job_id"]),
                created_at=row["created_at"],
                attempts=row["attempts"],
                revision=row["revision"],
                figures=None if row["figures"] is None else CostFigures.model_validate(row["figures"]),
            )
            for row in rows
        ]

    async def usage_events_sent(self, ids: Sequence[str], at: datetime) -> None:
        await self._update(ids, {"sent_at": at, "next_attempt_at": None})

    async def usage_events_deferred(self, ids: Sequence[str], until: datetime) -> None:
        """Try these again at ``until``, one more failed attempt each."""
        await self._update(ids, {"next_attempt_at": until, "attempts": _EVENTS.c.attempts + 1})

    async def usage_events_parked(self, ids: Sequence[str], reason: str) -> None:
        """The sink refused these: they wait for an operator, and are not sent again until then."""
        await self._update(ids, {"parked": reason[:64], "attempts": _EVENTS.c.attempts + 1})

    async def parked_usage_events(self) -> int:
        query = select(func.count()).select_from(_EVENTS).where(_EVENTS.c.parked.is_not(None))
        async with self.engine.connect() as conn:
            return int((await conn.execute(query)).scalar_one())

    async def release_parked_usage_events(self) -> int:
        """Make every parked event due again, for an operator who fixed what the sink refused. How many."""
        values = {"parked": None, "next_attempt_at": None}
        async with self.engine.begin() as conn:
            released = await conn.execute(update(_EVENTS).where(_EVENTS.c.parked.is_not(None)).values(values))
        return int(released.rowcount)

    async def _update(self, ids: Sequence[str], values: dict[str, object]) -> None:
        async with self.engine.begin() as conn:
            for chunk in chunks(list(ids)):
                await conn.execute(update(_EVENTS).where(_EVENTS.c.id.in_(chunk)).values(values))

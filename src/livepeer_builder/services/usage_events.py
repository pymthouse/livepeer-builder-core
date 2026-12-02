"""The publisher of job events (docs/contracts/engine.md#job-events): reads the outbox, builds each event
from its job and cost as they are now, and sends them to the sink in batches.

- A batch the sink took is marked sent.
- A batch the sink could not take now (``ProviderUnavailable``) is due again after a backoff that doubles
  with each failed attempt, from ``interval_s`` up to five minutes.
- A batch the sink refused (``ProviderError``), or that failed any other way, is sent again one event at
  a time. An event the sink refuses on its own is parked: kept, with the status as the reason, and not
  sent again until an operator releases it (``lpb release-usage-events``). An event that fails alone in
  another way is due again after the backoff. Either way it never holds up the others.

An event is sent at least once. Its ``id`` and ``source`` are fixed, so a sink that drops repeats, as
OpenMeter does, counts it once. ``/readyz`` shows the last batch taken, the last failure's code (never
its text, which goes to the log) and how many events are parked.
"""

import asyncio
import contextlib
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from livepeer_builder.contracts import UsageEvent, UsageEventEntry, UsageEventsFailureCode
from livepeer_builder.errors import ProviderError, ProviderUnavailable
from livepeer_builder.protocols import Clock, CostRepo, JobRepo, UsageEventRepo, UsageEventSink
from livepeer_builder.services.usage_event_shapes import cost_event, delivered_event

_LOG = logging.getLogger(__name__)
MAX_BACKOFF_S = 300.0


class UsageEventStore(UsageEventRepo, JobRepo, CostRepo, Protocol):
    """What the publisher needs from persistence: the outbox, and the jobs and costs it reports."""


@dataclass(frozen=True)
class PublishLimits:
    source: str  # the engine's id (LPB_ENGINE_ID): with an event's id, what a sink drops repeats by
    subject_attribute: str | None = None  # LPB_USAGE_EVENTS_SUBJECT_ATTRIBUTE
    batch_size: int = 100
    interval_s: float = 5.0


class UsageEventPublisher:
    def __init__(
        self, store: UsageEventStore, sink: UsageEventSink, clock: Clock, limits: PublishLimits
    ) -> None:
        self._store = store
        self._sink = sink
        self._clock = clock
        self._limits = limits
        self.last_sent_at: datetime | None = None
        self.last_error: UsageEventsFailureCode | None = None
        self.parked: int | None = None  # events the sink refused, in all; None until the first pass
        self._failure: UsageEventsFailureCode | None = None  # of the pass under way

    async def run(self, stop: asyncio.Event) -> None:
        """Publish until ``stop``: a full batch is followed by the next at once, else by ``interval_s``."""
        while not stop.is_set():
            sent = 0
            with contextlib.suppress(Exception):  # publish_once noted it: keep publishing
                sent = await self.publish_once()
            if sent >= self._limits.batch_size:
                continue
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=self._limits.interval_s)

    async def publish_once(self) -> int:
        """One batch of what is due. How many events the sink took."""
        try:
            entries = await self._store.due_usage_events(self._clock.now(), self._limits.batch_size)
            if not entries:
                self.parked = await self._store.parked_usage_events()
                return 0
            self._failure = None
            events, unbuildable = await self._build(entries)
            if unbuildable:
                await self._store.usage_events_parked(unbuildable, "unbuildable")
            taken = await self._send(events, entries) if events else 0
            self.parked = await self._store.parked_usage_events()
            self.last_error = self._failure  # a pass that sent some and failed others shows the failure
            return taken
        except Exception as exc:
            self.last_error = "store_error"
            _LOG.warning(
                "job events could not be read or marked",
                extra={"event": "usage_events.store_failed", "error": str(exc)},
            )
            raise

    async def _build(self, entries: Sequence[UsageEventEntry]) -> tuple[list[UsageEvent], list[str]]:
        """Each entry's event, from its job and cost as stored now. An entry whose job or cost cannot make
        its event (no release writes one) is returned apart, to be parked: it would never send."""
        events: list[UsageEvent] = []
        unbuildable: list[str] = []
        limits = self._limits
        for entry in entries:
            job = await self._store.get_job(entry.job_id)
            cost = await self._store.get_projection(entry.job_id) if entry.kind == "cost" else None
            try:
                if job is None:
                    raise ValueError(f"job {entry.job_id} is gone")
                if entry.kind == "delivered":
                    event = delivered_event(
                        job, source=limits.source, subject_attribute=limits.subject_attribute
                    )
                else:
                    if cost is None:
                        raise ValueError(f"job {entry.job_id} has no stored cost")
                    event = cost_event(
                        job, cost, source=limits.source, subject_attribute=limits.subject_attribute
                    )
            except ValueError as exc:
                _LOG.warning(
                    "a job event cannot be built and is parked",
                    extra={"event": "usage_events.unbuildable", "event_id": entry.id, "error": str(exc)},
                )
                unbuildable.append(entry.id)
                continue
            events.append(event)
        return events, unbuildable

    async def _send(self, events: list[UsageEvent], entries: Sequence[UsageEventEntry]) -> int:
        attempts = {entry.id: entry.attempts for entry in entries}
        try:
            await self._sink.send(events)
        except ProviderUnavailable as exc:  # the sink cannot take events now: the whole batch, later
            await self._defer([event.id for event in events], max(attempts[e.id] for e in events), exc)
            return 0
        except Exception as exc:
            if len(events) > 1:  # one event may be the cause: send each alone, so it holds up no other
                return sum([await self._send([event], entries) for event in events])
            if isinstance(exc, ProviderError):  # the sink refused this event
                await self._park([events[0].id], f"http_{exc.status_code}")
            else:  # whatever a supplied sink raised: this event alone, again later
                await self._defer([events[0].id], attempts[events[0].id], exc)
            return 0
        now = self._clock.now()
        await self._store.usage_events_sent([event.id for event in events], now)
        self.last_sent_at = now
        return len(events)

    async def _defer(self, ids: list[str], attempts: int, error: Exception) -> None:
        delay = min(MAX_BACKOFF_S, self._limits.interval_s * 2**attempts)
        await self._store.usage_events_deferred(ids, self._clock.now() + timedelta(seconds=delay))
        self._failure = self._failure or "unavailable"
        _LOG.warning(
            "the usage event sink did not take a batch: it is sent again later",
            extra={
                "event": "usage_events.deferred",
                "events": len(ids),
                "retry_in_s": delay,
                "error": str(error) if isinstance(error, ProviderUnavailable) else type(error).__name__,
            },
        )

    async def _park(self, ids: list[str], reason: str) -> None:
        await self._store.usage_events_parked(ids, reason)
        self._failure = "refused"
        _LOG.warning(
            "the usage event sink refused events: they are parked until an operator releases them",
            extra={"event": "usage_events.parked", "event_ids": ids, "reason": reason},
        )

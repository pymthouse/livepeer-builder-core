"""Job events (docs/contracts/engine.md#job-events): where the engine keeps the events it owes, and the
sink it sends them to.

``UsageEventRepo`` is an optional store protocol, ``runtime_checkable`` as the ones of
``conditional_writes`` are: the packaged SQL store implements it, and an engine whose store does not
sends no job event. ``UsageEventSink`` is the port to the outside: the CloudEvents HTTP sink by default
(``LPB_USAGE_EVENTS_URL``), or any the deployment supplies. Neither reaches payments.
"""

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from livepeer_builder.contracts import UsageEvent, UsageEventEntry


@runtime_checkable
class UsageEventRepo(Protocol):
    """The outbox of job events. The store records an event in the transaction of the fact it reports
    (a job ended ``succeeded``, a job's cost observed), once; these read and mark what is owed."""

    async def due_usage_events(self, now: datetime, limit: int) -> list[UsageEventEntry]:
        """The oldest events neither sent nor parked whose next attempt is due, at most ``limit``."""
        ...

    async def usage_events_sent(self, ids: Sequence[str], at: datetime) -> None: ...

    async def usage_events_deferred(self, ids: Sequence[str], until: datetime) -> None:
        """Not taken this time: due again at ``until``, one more failed attempt each."""
        ...

    async def usage_events_parked(self, ids: Sequence[str], reason: str) -> None:
        """Refused by the sink: kept, and not sent again until an operator releases them."""
        ...

    async def parked_usage_events(self) -> int: ...

    async def release_parked_usage_events(self) -> int:
        """Every parked event due again. How many."""
        ...


class UsageEventSink(Protocol):
    """Where job events go. ``send`` returns once the sink took every event of the batch.

    It raises ``ProviderUnavailable`` when the batch may be sent again as it is (no answer, a timeout, 408,
    429 or a 5xx), and ``ProviderError`` with the status when the sink refused it (any other answer that is
    not 2xx). A sink must take an event it already took again without counting it twice: each event's
    ``id`` and ``source`` are the same on every send."""

    async def send(self, events: Sequence[UsageEvent]) -> None: ...

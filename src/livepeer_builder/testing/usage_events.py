"""``RecordingUsageSink``: a job event sink, in memory, for builders' own tests of job events."""

from collections.abc import Sequence

from livepeer_builder.contracts import UsageEvent
from livepeer_builder.errors import ProviderError, ProviderUnavailable


class RecordingUsageSink:
    """Takes every batch and keeps each event it took, once by ``id`` as a sink that drops repeats does.

    ``refuse`` names event ids it refuses (``ProviderError`` 400, for the whole batch that holds one), and
    ``unavailable`` makes the next sends fail as a sink that cannot take events now does, that many times."""

    def __init__(self) -> None:
        self.events: dict[str, UsageEvent] = {}
        self.batches: list[list[str]] = []  # the ids of each batch sent, taken or not
        self.refuse: set[str] = set()
        self.unavailable = 0

    async def send(self, events: Sequence[UsageEvent]) -> None:  # NOSONAR - async by protocol
        self.batches.append([event.id for event in events])
        if self.unavailable:
            self.unavailable -= 1
            raise ProviderUnavailable("the sink is not taking events now")
        if any(event.id in self.refuse for event in events):
            raise ProviderError(400, "the sink refused the batch")
        for event in events:
            self.events.setdefault(event.id, event)

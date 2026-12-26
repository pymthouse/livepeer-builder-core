"""Wiring of job events (docs/contracts/engine.md#job-events): the default sink, and the publisher.

Kept beside ``assembly.py``, which calls both, so each half of the wiring reads in one place:

- ``default_usage_sink``: the CloudEvents HTTP sink when ``LPB_USAGE_EVENTS_URL`` is set, else none. A
  deployment may supply its own (``EngineSupply.usage_sink``), with or without that setting.
- ``usage_publisher``: the publisher, when the engine runs jobs, has a sink, and its store keeps the
  outbox (``UsageEventRepo``). Otherwise ``None``, and no event is sent. The packaged store records each
  event either way, so a sink set later sends what is owed.
"""

from collections.abc import Awaitable, Callable

from livepeer_builder.config import EngineSettings
from livepeer_builder.protocols import Clock, EngineStore, UsageEventRepo, UsageEventSink
from livepeer_builder.services.usage_events import PublishLimits, UsageEventPublisher

Own = Callable[[object, Callable[[], Awaitable[None]]], None]


def default_usage_sink(settings: EngineSettings, own: Own) -> UsageEventSink | None:
    if settings.usage_events_url is None:
        return None
    from livepeer_builder.adapters.usage_sink import CloudEventsSink  # here: importing loads no httpx

    token = settings.usage_events_token
    sink = CloudEventsSink(
        settings.usage_events_url,
        None if token is None else token.get_secret_value(),
        timeout_s=settings.usage_events_timeout_s,
    )
    own(sink, sink.aclose)
    return sink


def usage_publisher(
    settings: EngineSettings, store: EngineStore, sink: UsageEventSink | None, clock: Clock
) -> UsageEventPublisher | None:
    if not settings.runs_jobs or sink is None or not isinstance(store, UsageEventRepo):
        return None
    limits = PublishLimits(
        source=settings.engine_id,
        subject_attribute=settings.usage_events_subject_attribute,
        batch_size=settings.usage_events_batch_size,
        interval_s=settings.usage_events_interval_s,
    )
    return UsageEventPublisher(store, sink, clock, limits)

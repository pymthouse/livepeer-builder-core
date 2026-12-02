"""Config layer: the settings of job events (``LPB_USAGE_EVENTS_*``) and of the token claims a job keeps
(``LPB_JWT_ATTRIBUTE_CLAIMS``), mixed into ``EngineSettings`` (docs/RELIABILITY.md#configuration).

Kept apart from ``config/__init__.py`` by responsibility: what an engine tells the outside about the jobs
it ran. Nothing here reaches payments.
"""

import re
from typing import Any
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator

from livepeer_builder.contracts import Contract

# An attribute's name, as a job keeps it and an event carries it: short, and safe in a JSON path such as
# OpenMeter's ``$.attributes.client_id``.
_ATTRIBUTE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,63}", re.ASCII)
_CLAIM_NAME = re.compile(r"[^\s=,]{1,200}")


class UsageEventSettings(Contract):
    """What a job keeps of its caller's token, and where the engine sends an event about each job."""

    # The claims of a caller's token a job keeps, as ``name=claim`` pairs separated by commas, such as
    # ``client_id=azp,external_user_id=sub``. Each is an ``ActorContext`` attribute: copied onto the job
    # and onto its events, never a secret. A claim the token lacks, or that is not text, is not kept.
    jwt_attribute_claims: dict[str, str] = Field(default_factory=dict)
    # Where the engine POSTs its job events, as batches of CloudEvents
    # (``application/cloudevents-batch+json``), such as OpenMeter's ``https://openmeter.cloud/api/v1/events``.
    # Unset: none is sent; each is still recorded, so a sink set later receives the ones its engine kept.
    usage_events_url: str | None = None
    usage_events_token: SecretStr | None = None  # sent as a bearer; never logged
    # The attribute whose value is each event's ``subject``, such as ``billing_subject``. Unset, or a job
    # without it: the job's actor.
    usage_events_subject_attribute: str | None = None
    usage_events_batch_size: int = Field(default=100, ge=1, le=1000)
    usage_events_interval_s: float = Field(default=5.0, gt=0)  # how often the outbox is read when idle
    usage_events_timeout_s: float = Field(default=10.0, gt=0)  # each POST to the sink

    @field_validator("jwt_attribute_claims", mode="before")
    @classmethod
    def _pairs(cls, value: Any) -> Any:
        """``name=claim,name=claim`` from the environment; a mapping is taken as it is."""
        if not isinstance(value, str):
            return value
        pairs: dict[str, str] = {}
        for part in (part.strip() for part in value.split(",")):
            if not part:
                continue
            name, sep, claim = (side.strip() for side in part.partition("="))
            if not sep or name in pairs:
                raise ValueError(
                    "LPB_JWT_ATTRIBUTE_CLAIMS takes name=claim pairs separated by commas, each name once, "
                    "such as client_id=azp,external_user_id=sub"
                )
            pairs[name] = claim
        return pairs

    @field_validator("jwt_attribute_claims")
    @classmethod
    def _names(cls, value: dict[str, str]) -> dict[str, str]:
        for name, claim in value.items():
            if not _ATTRIBUTE_NAME.fullmatch(name) or not _CLAIM_NAME.fullmatch(claim):
                raise ValueError(
                    "each LPB_JWT_ATTRIBUTE_CLAIMS name starts with a letter or _, then up to 63 letters, "
                    "digits, _, . or -; each claim is a claim name without spaces, = or ,"
                )
        return value

    @field_validator("usage_events_subject_attribute")
    @classmethod
    def _subject_name(cls, value: str | None) -> str | None:
        if value is not None and not _ATTRIBUTE_NAME.fullmatch(value):
            raise ValueError(
                "LPB_USAGE_EVENTS_SUBJECT_ATTRIBUTE must be an attribute's name, such as billing_subject"
            )
        return value

    @field_validator("usage_events_url")
    @classmethod
    def _sink_url(cls, value: str | None) -> str | None:
        """An http(s) URL with a host. Logs quote it, so it carries no userinfo, query or fragment: the
        sink's credential is ``LPB_USAGE_EVENTS_TOKEN``, sent as a header. The value is not echoed."""
        if value is None:
            return None
        value = value.strip()
        try:
            parts = urlsplit(value)
            valid = (
                parts.scheme in ("http", "https")
                and bool(parts.hostname)
                and not any(mark in value for mark in "@?#")
                and not any(char.isspace() for char in value)
            )
        except ValueError:  # an unclosed IPv6 literal, for example
            valid = False
        if not valid:
            raise ValueError(
                "LPB_USAGE_EVENTS_URL must be an http:// or https:// URL with a host and no userinfo, query, "
                "fragment or whitespace, such as https://openmeter.cloud/api/v1/events"
            )
        return value

    @model_validator(mode="after")
    def _token_needs_a_sink(self) -> "UsageEventSettings":
        if self.usage_events_token is not None and self.usage_events_url is None:
            raise ValueError("LPB_USAGE_EVENTS_TOKEN is set without LPB_USAGE_EVENTS_URL, the sink it is for")
        return self

"""The settings of job events and of the claims a job keeps (``config/events.py``), and the claims a
token's actor carries as attributes (``adapters/jwt_claims.py``)."""

from typing import Any

import pytest
from pydantic import ValidationError

from livepeer_builder.adapters.jwt_claims import JwtSettings, actor_from_claims
from livepeer_builder.config import EngineSettings


def settings(**env: str) -> EngineSettings:
    return EngineSettings.from_env({f"LPB_{name.upper()}": value for name, value in env.items()})


def test_attribute_claims_are_read_as_name_claim_pairs() -> None:
    read = settings(
        jwt_attribute_claims=" client_id=azp , external_user_id=sub,billing_subject=billing_subject_key"
    )
    assert read.jwt_attribute_claims == {
        "client_id": "azp",
        "external_user_id": "sub",
        "billing_subject": "billing_subject_key",
    }
    assert settings().jwt_attribute_claims == {}


@pytest.mark.parametrize(
    "value",
    ["client_id", "client_id=azp,client_id=sub", "1st=azp", "a b=azp", "name=a b", "=azp", "name="],
)
def test_attribute_claims_that_cannot_be_read_are_refused(value: str) -> None:
    with pytest.raises(ValidationError, match="LPB_JWT_ATTRIBUTE_CLAIMS"):
        settings(jwt_attribute_claims=value)


def test_the_sink_is_an_http_url_without_a_secret_in_it() -> None:
    assert settings(usage_events_url="https://openmeter.cloud/api/v1/events").usage_events_url
    for refused in (
        "sink.example/api/v1/events",
        "https://u:p@sink.example/e",
        "https://sink.example/e?k=1",
    ):
        with pytest.raises(ValidationError, match="LPB_USAGE_EVENTS_URL") as caught:
            settings(usage_events_url=refused)
        assert refused not in str(caught.value)


def test_a_token_without_a_sink_is_refused_and_the_subject_names_an_attribute() -> None:
    with pytest.raises(ValidationError, match="LPB_USAGE_EVENTS_TOKEN"):
        settings(usage_events_token="om_secret")
    with pytest.raises(ValidationError, match="LPB_USAGE_EVENTS_SUBJECT_ATTRIBUTE"):
        settings(usage_events_subject_attribute="not an attribute")
    read = settings(usage_events_url="https://sink.example/e", usage_events_token="om_secret")
    assert read.usage_events_token is not None and "om_secret" not in repr(read)


CLAIMS: dict[str, Any] = {
    "sub": "user-1",
    "azp": "app_123",
    "billing_subject_key": "cust_9",
    "count": 3,
    "huge": "x" * 201,
    "empty": "",
    "nul": "a\x00b",
    "surrogate": "a\ud800b",
}


def test_the_actor_carries_the_kept_claims_that_are_text() -> None:
    kept = (
        ("client_id", "azp"),
        ("billing_subject", "billing_subject_key"),
        ("count", "count"),  # not text: left out
        ("huge", "huge"),  # longer than a record keeps: left out, never cut
        ("empty", "empty"),
        ("nul", "nul"),  # no text a record stores: left out
        ("surrogate", "surrogate"),
        ("missing", "nope"),
    )
    config = JwtSettings(
        issuer="https://issuer.example", audience="engine", tenant_id="t", attribute_claims=kept
    )
    actor = actor_from_claims(config, CLAIMS)
    assert actor.actor_id == "user-1"
    assert actor.attributes == {"client_id": "app_123", "billing_subject": "cust_9"}


def test_no_attribute_is_kept_unless_one_is_named() -> None:
    config = JwtSettings(issuer="https://issuer.example", audience="engine", tenant_id="t")
    assert actor_from_claims(config, CLAIMS).attributes == {}

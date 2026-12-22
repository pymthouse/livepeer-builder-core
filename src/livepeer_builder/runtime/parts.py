"""App wiring, the first half: the engine's replaceable parts (``EngineParts``), what a caller supplies
(``EngineSupply``), and ``default_parts``, which builds every part not supplied. ``assembly.py`` builds the
services from the final parts. Split from it by responsibility; its names are re-exported there."""

import contextlib
import enum
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from typing import Final

from livepeer_builder.adapters.clock import SystemClock
from livepeer_builder.config import DISCOVERY_URL_REQUIRED, EngineSettings
from livepeer_builder.contracts import Runner
from livepeer_builder.protocols import (
    AccessPolicy,
    AllocationManager,
    AllowanceReader,
    Authenticator,
    Clock,
    CredentialResolver,
    DiscoverySource,
    EngineStore,
    EventFeed,
    KeyRepo,
    RunnerTransport,
    SecretStore,
    SelectionPolicy,
    ServedTenantKeys,
    SessionManager,
    UsageEventSink,
    UsageSource,
)
from livepeer_builder.runtime.issuer_check import refuse_an_unverified_issuer
from livepeer_builder.runtime.payment_defaults import payment_defaults
from livepeer_builder.runtime.usage_events import default_usage_sink
from livepeer_builder.services.discovery import MostCapacityFirst
from livepeer_builder.services.policy import DefaultPolicy
from livepeer_builder.services.reserved import ReservedEventFeed, ReservedSessions

_LOG = logging.getLogger(__name__)


class _Unset(enum.Enum):
    UNSET = "UNSET"

    def __repr__(self) -> str:
        return "UNSET"


UNSET: Final = _Unset.UNSET
"""Marks an ``EngineSupply`` field the caller did not supply. ``None`` is a value: it means "off"."""


@dataclass(frozen=True)
class ApiKeys:
    """Engine API keys (``Bearer lpk_...``): where they live and the realm to announce.

    ``assemble`` builds both the key authenticator and the key service from this one part, so
    accepting keys and issuing them cannot disagree. ``api_keys=None`` turns engine keys off.
    """

    store: KeyRepo
    realm: str = "livepeer-builder"


@dataclass(frozen=True)
class EngineParts:
    """Every replaceable port of the engine. Change one with ``dataclasses.replace``."""

    store: EngineStore
    clock: Clock
    policy: AccessPolicy
    authenticators: tuple[Authenticator, ...]  # the deployment's own, tried before API keys
    api_keys: ApiKeys | None  # None: engine API keys are off
    discovery_source: DiscoverySource
    transport: RunnerTransport
    selection: SelectionPolicy
    allocation_manager: AllocationManager | None  # None: Batteries is not configured
    grants_manager: AllocationManager | None  # None: the grant desk is off
    usage_source: UsageSource | None  # None: no cost sync
    secret_store: SecretStore
    events: EventFeed
    sessions: SessionManager
    # The two payment ports the engine answers from its own records unless it is given others (#168):
    # None is the engine's own, the payment key in its secret store and the allowance at its provider.
    credentials: CredentialResolver | None = None
    allowances: AllowanceReader | None = None
    usage_sink: UsageEventSink | None = None
    # The tenants an engine in its work role serves beside its own (D92, proposed); None in other roles
    served_tenants: ServedTenantKeys | None = None  # None: no job event is sent (LPB_USAGE_EVENTS_URL)


@dataclass(frozen=True)
class EngineSupply:
    """Parts the caller already has (Replace). Every field defaults to ``UNSET``; see ``EngineParts``."""

    store: EngineStore | _Unset = UNSET
    clock: Clock | _Unset = UNSET
    policy: AccessPolicy | _Unset = UNSET
    authenticators: tuple[Authenticator, ...] | _Unset = UNSET
    api_keys: ApiKeys | _Unset | None = UNSET
    transport: RunnerTransport | _Unset = UNSET
    selection: SelectionPolicy | _Unset = UNSET
    allocation_manager: AllocationManager | _Unset | None = UNSET
    grants_manager: AllocationManager | _Unset | None = UNSET
    usage_source: UsageSource | _Unset | None = UNSET
    secret_store: SecretStore | _Unset = UNSET
    events: EventFeed | _Unset = UNSET
    sessions: SessionManager | _Unset = UNSET
    credentials: CredentialResolver | _Unset | None = UNSET
    allowances: AllowanceReader | _Unset | None = UNSET
    usage_sink: UsageEventSink | _Unset | None = UNSET


Decorate = Callable[[EngineParts], EngineParts]


class NoDiscoveryAddress:
    """The discovery source of an engine built without ``LPB_DISCOVERY_URL`` (#154): it has no address
    to read. ``lpb purge`` and ``lpb bootstrap-admin`` build such an engine and never start it; ``start()``
    refuses it before anything polls (D63). Asked anyway, it gives no answer, in the refusal's words."""

    async def fetch(self) -> tuple[Runner, ...]:  # NOSONAR - async by protocol (DiscoverySource)
        raise RuntimeError(DISCOVERY_URL_REQUIRED)


def own(stack: contextlib.AsyncExitStack, resource: object, close: Callable[[], Awaitable[None]]) -> None:
    """Register ``close`` on ``stack``; a failure is logged, never raised, so the rest still close."""

    async def close_logged() -> None:
        try:
            await close()
        except Exception:
            _LOG.exception(
                "close failed", extra={"event": "engine.close_failed", "resource": type(resource).__name__}
            )

    stack.push_async_callback(close_logged)


async def default_parts(
    settings: EngineSettings, stack: contextlib.AsyncExitStack, supply: EngineSupply | None = None
) -> EngineParts:
    """Build every part that was not supplied. Resources go on ``stack`` the moment they open.

    The default adapters and the SQL store are imported where they are built, not at module level, so
    importing the package loads no database, HTTP, crypto or SDK library
    (tests/structure/test_import_weight.py).
    """
    supply = supply or EngineSupply()
    # Before anything is opened: an issuer the engine would name to MCP clients and no part would verify.
    refuse_an_unverified_issuer(settings, supplied=not isinstance(supply.authenticators, _Unset))
    clock = _supplied(supply.clock, SystemClock)
    policy = _supplied(supply.policy, DefaultPolicy)
    store = await _sql_store(settings, stack) if isinstance(supply.store, _Unset) else supply.store
    api_keys = _supplied(supply.api_keys, lambda: _engine_keys(settings, store))
    authenticators = _supplied(supply.authenticators, lambda: _own_authenticators(settings, stack))
    secret_store = _supplied(supply.secret_store, lambda: _built_in_secret_store(settings, store, clock))

    # Each payment part the caller did not supply: Batteries and the signer, or a payment clearinghouse
    # (runtime/payment_defaults.py). Asked for one by one, so a supplied part is never built.
    defaults = payment_defaults(
        settings, lambda resource, close: own(stack, resource, close), store, secret_store
    )
    allocation_manager = _supplied(supply.allocation_manager, defaults.allocation_manager)
    grants_manager = _supplied(supply.grants_manager, defaults.grants_manager)
    usage_source = _supplied(supply.usage_source, defaults.usage_source)

    return EngineParts(
        store=store,
        clock=clock,
        policy=policy,
        authenticators=authenticators,
        api_keys=api_keys,
        discovery_source=_discovery_source(settings, stack),
        transport=_supplied(supply.transport, defaults.transport),
        selection=_supplied(supply.selection, MostCapacityFirst),
        allocation_manager=allocation_manager,
        grants_manager=grants_manager,
        usage_source=usage_source,
        secret_store=secret_store,
        events=_supplied(supply.events, ReservedEventFeed),
        sessions=_supplied(supply.sessions, ReservedSessions),
        credentials=_supplied(supply.credentials, defaults.credentials),
        allowances=_supplied(supply.allowances, defaults.allowances),
        # They come with the default remote allocation manager, and only with it: a supplied one is not
        # built over, and serves the tenants it serves.
        served_tenants=defaults.served_tenants() if isinstance(supply.allocation_manager, _Unset) else None,
        usage_sink=_supplied(supply.usage_sink, lambda: default_usage_sink(settings, partial(own, stack))),
    )


def _discovery_source(settings: EngineSettings, stack: contextlib.AsyncExitStack) -> DiscoverySource:
    """Always the HTTP reader (D63). Callers wrap it through decorate; there is no other source. It
    carries the tenant admin key only when the address is the clearinghouse's runner list (D87). It
    does not ask whose key that is: the list is the same for every tenant (#165). Without the address
    there is nothing to read: the engine is built, and ``start()`` refuses it (#154)."""
    from livepeer_builder.adapters.sdk import HttpDiscoverySource  # here: see default_parts

    if settings.discovery_url is None:
        return NoDiscoveryAddress()
    http_source = HttpDiscoverySource(settings.discovery_url, bearer=settings.clearinghouse_runner_list_token)
    own(stack, http_source, http_source.aclose)
    return http_source


def _supplied[T](part: T | _Unset, default: Callable[[], T]) -> T:
    """The part the caller supplied, or its default, which is built only when none was supplied."""
    return default() if isinstance(part, _Unset) else part


async def _sql_store(settings: EngineSettings, stack: contextlib.AsyncExitStack) -> EngineStore:
    from livepeer_builder.store import SqlStore

    sql = await SqlStore.connect(settings.database_url, migrate=settings.auto_migrate)
    own(stack, sql, sql.close)
    return sql


def _engine_keys(settings: EngineSettings, store: EngineStore) -> ApiKeys | None:
    return ApiKeys(store) if "api_keys" in settings.auth else None  # LPB_AUTH=jwt replaces keys


def _own_authenticators(
    settings: EngineSettings, stack: contextlib.AsyncExitStack
) -> tuple[Authenticator, ...]:
    """The deployment's own authenticators when it supplies none: the JWT bearer, with LPB_AUTH=jwt."""
    built: list[Authenticator] = []
    if "jwt" in settings.auth:
        from livepeer_builder.adapters.jwt import jwt_authenticator

        bearer = jwt_authenticator(settings)
        own(stack, bearer, bearer.aclose)
        built.append(bearer)
    return tuple(built)


def _built_in_secret_store(settings: EngineSettings, store: EngineStore, clock: Clock) -> SecretStore:
    from livepeer_builder.adapters.secrets import EncryptedDbSecretStore, RoutingSecretStore

    database = (
        EncryptedDbSecretStore(store, settings.secret_key.get_secret_value(), clock)
        if settings.secret_key
        else None
    )
    return RoutingSecretStore(database)

"""Construction as data: the engine's replaceable parts, their defaults, and the wiring step.

``BuilderEngine.create`` runs three stages (docs/design-docs/extending-the-engine.md):

1. **Supply (Replace).** ``EngineSupply`` names parts the caller already has. ``default_parts``
   builds only what was not supplied, in dependency order, so a supplied part is never built and the
   defaults that depend on it (API keys and the encrypted secret store use the store) are built from
   the supplied one. Supplied parts are borrowed: the engine never closes them.
2. **Decorate.** A synchronous ``(EngineParts) -> EngineParts`` function wraps parts at the point of
   use. A decorated part is not seen by parts built before decoration; supply a part when other
   parts depend on it.
3. **Assemble.** ``assemble`` builds every service from the final parts. It does no I/O, so it cannot
   leave anything half-open, and a decorated policy reaches every service.

The engine's role (``LPB_ROLE``, D84) is wired here and in ``payment_defaults``: an engine in its ``work``
role uses a payment clearinghouse and is nobody's clearinghouse, and one in its ``clearinghouse`` role
runs no jobs, stores no allocation's key, and must be able to allot and onboard.

Parts are ports (behaviour). Tuning values stay in ``EngineSettings``.
"""

import contextlib
import logging
from dataclasses import dataclass

from livepeer_builder.adapters.auth import ApiKeyAuthenticator, AuthenticatorChain
from livepeer_builder.config import EngineSettings
from livepeer_builder.protocols import (
    AccessPolicy,
    Authenticator,
    Clock,
    DiscoveryDocumentSource,
    EngineStore,
    EscrowSource,
    EventFeed,
    SessionManager,
    SignerProbe,
    TenantUsageSource,
)
from livepeer_builder.runtime.parts import (
    UNSET,
    ApiKeys,
    Decorate,
    EngineParts,
    EngineSupply,
    default_parts,
)
from livepeer_builder.runtime.session_parts import built_events, built_sessions, checked
from livepeer_builder.runtime.usage_events import usage_publisher
from livepeer_builder.services.admission import AdmissionLimiter
from livepeer_builder.services.async_jobs import AsyncJobWorker, AsyncLimits
from livepeer_builder.services.costs import CostService, CostSyncWorker
from livepeer_builder.services.discovery import DiscoveryService
from livepeer_builder.services.dispatch import Dispatcher
from livepeer_builder.services.jobs import JobService
from livepeer_builder.services.keys import KeyService
from livepeer_builder.services.ledger import OperationLedger
from livepeer_builder.services.own_allocations import OwnTenantAllocations
from livepeer_builder.services.payments import PaymentsService
from livepeer_builder.services.redaction import ManifestRedaction
from livepeer_builder.services.runner_list import RunnerList
from livepeer_builder.services.served_tenants import ServedTenants
from livepeer_builder.services.sightings import SightingRecorder
from livepeer_builder.services.streams import StreamLimits
from livepeer_builder.services.tenant_usage import TenantUsage
from livepeer_builder.services.tenants import TenantDesk
from livepeer_builder.services.usage_events import UsageEventPublisher
from livepeer_builder.services.wallet import Wallet

_LOG = logging.getLogger(__name__)

# The parts' names, for their importers since before the split (runtime/parts.py).
__all__ = [
    "UNSET",
    "ApiKeys",
    "Decorate",
    "EngineParts",
    "EngineServices",
    "EngineSupply",
    "assemble",
    "build",
    "default_parts",
]


@dataclass(frozen=True)
class EngineServices:
    """Every service, built from the final parts by ``assemble``. ``BuilderEngine`` holds them."""

    store: EngineStore
    clock: Clock
    policy: AccessPolicy
    authenticator: Authenticator  # the chain, recording the people an identity provider signs in (D48)
    discovery: DiscoveryService
    jobs: JobService
    payments: PaymentsService
    costs: CostService
    keys: KeyService | None
    runner_list: RunnerList | None  # None: the discovery source holds no document to serve (#166)
    own_allocations: OwnTenantAllocations | None  # None: the engine is no clearinghouse's tenant (T41)
    served_tenants: ServedTenants | None  # None: it serves no tenant beside its own (D95, proposed)
    admission: AdmissionLimiter
    events: EventFeed
    sessions: SessionManager
    own_authenticators: int  # the deployment's, tried before API keys
    usage_events: UsageEventPublisher | None = None  # None: the engine sends no job event


def assemble(settings: EngineSettings, parts: EngineParts) -> EngineServices:
    """Build every service from the final parts. No I/O: it opens nothing, so it leaves nothing open."""
    # The role (D84, #169). An engine in its work role uses a clearinghouse and is not one: it reports no
    # wallet and publishes no runner list, whatever its parts could do. One in its clearinghouse role
    # runs no jobs and syncs no job's cost.
    is_clearinghouse = not settings.uses_clearinghouse
    runs_jobs = settings.runs_jobs
    discovery = DiscoveryService(
        parts.discovery_source,
        parts.policy,
        parts.clock,
        settings.discovery_interval_s,
        rate_max_age_s=settings.rate_max_age_s,
    )
    ledger = OperationLedger(parts.store, parts.clock, settings.operation_stale_s)  # one, for every command
    authenticators: list[Authenticator] = list(parts.authenticators)
    keys: KeyService | None = None
    if parts.api_keys is not None:
        authenticators.append(ApiKeyAuthenticator(parts.api_keys.store, parts.api_keys.realm))
        keys = KeyService(parts.api_keys.store, parts.policy, parts.clock)
    tenants: TenantDesk | None = None
    if parts.grants_manager is not None:  # otherwise the tenant desk is off
        tenants = TenantDesk(
            parts.grants_manager, parts.policy, settings.default_currency, ledger, settings.engine_id, keys
        )
    usage: TenantUsage | None = None
    if isinstance(parts.usage_source, TenantUsageSource):  # otherwise no tenant's usage is served (#166)
        usage = TenantUsage(parts.usage_source, parts.policy)
    runner_list, wallet = _offered_as_a_clearinghouse(parts) if is_clearinghouse else (None, None)
    payments = PaymentsService(
        store=parts.store,
        secrets=parts.secret_store,
        policy=parts.policy,
        clock=parts.clock,
        engine_id=settings.engine_id,
        ledger=ledger,
        manager=parts.allocation_manager,
        tenants=tenants,
        usage=usage,
        wallet=wallet,
        currency=settings.default_currency,
        allowances=parts.allowances,
    )
    if not runs_jobs:
        _require_a_whole_clearinghouse(parts, tenants)
    # An engine in its work role is one tenant of a clearinghouse, and allots that tenant's actors (T41)
    own_allocations: OwnTenantAllocations | None = None
    if settings.uses_clearinghouse and settings.clearinghouse_tenant_id is not None:
        own_allocations = OwnTenantAllocations(payments, settings.clearinghouse_tenant_id)
    admission = AdmissionLimiter(
        settings.max_concurrent_jobs,
        settings.max_concurrent_jobs_per_app,
        runs_jobs=runs_jobs,
        async_workers=settings.async_workers,  # the async worker's lane, inside the two limits (ISS-26)
    )
    stream_limits = StreamLimits(
        finalize_timeout_s=settings.stream_finalize_timeout_s,
        drain_timeout_s=settings.stream_drain_timeout_s,
        settle_s=settings.stream_settle_s,
        open_grace_s=settings.stream_open_grace_s,
    )
    dispatcher = Dispatcher(  # the paid call, one for every way a job runs
        parts.store,
        discovery,
        parts.transport,
        parts.selection,
        parts.credentials or payments,
        parts.clock,
        stream_limits,
        max_paid_attempts=settings.max_paid_attempts,
    )
    worker = AsyncJobWorker(  # one, built here: the job service queues for it and the engine starts it
        parts.store,
        dispatcher,
        admission,
        parts.clock,
        AsyncLimits(
            max_queued=settings.async_max_queued,
            queue_ttl_s=settings.async_queue_ttl_s,
            result_max_bytes=settings.async_result_max_bytes,
            results_days=settings.retention_results_days,
            poll_s=settings.async_poll_s,
            drain_timeout_s=settings.async_drain_timeout_s,
        ),
    )
    secret_key = settings.secret_key.get_secret_value() if settings.secret_key else None
    redaction = ManifestRedaction.keyed_by(secret_key)  # what a reader sees of a session job (P2)
    jobs = JobService(
        parts.store, dispatcher, parts.transport, parts.policy, admission, parts.clock, stream_limits, worker,
        redaction,
    )  # fmt: skip
    session_service = built_sessions(settings, parts, dispatcher, runs_jobs, redaction)
    # Cost sync attributes the provider's usage to this engine's jobs: an engine that runs none has no
    # worker. A tenant's usage route reads the provider itself (TenantUsage, above).
    source = parts.usage_source if runs_jobs else None
    cost_sync = CostSyncWorker(source, parts.store) if source is not None else None
    costs = CostService(
        parts.store, parts.policy, parts.clock, cost_sync, payments, settings.cost_sync_interval_s,
        settings.cost_pending_alert_s,
    )  # fmt: skip
    dispatcher.on_end = costs.schedule.job_ended  # a job's cost is looked at soon after it ended (D88)
    return EngineServices(
        store=parts.store,
        clock=parts.clock,
        policy=parts.policy,
        authenticator=SightingRecorder(AuthenticatorChain(authenticators), parts.store, parts.clock),
        discovery=discovery,
        jobs=jobs,
        payments=payments,
        costs=costs,
        keys=keys,
        runner_list=runner_list,
        own_allocations=own_allocations,
        served_tenants=(
            ServedTenants(parts.served_tenants, payments, parts.policy) if parts.served_tenants else None
        ),
        admission=admission,
        events=built_events(parts, runs_jobs, redaction) or checked(parts.events, parts.policy),
        sessions=session_service or checked(parts.sessions, parts.policy),
        own_authenticators=len(parts.authenticators),
        usage_events=usage_publisher(settings, parts.store, parts.usage_sink, parts.clock),
    )


def _offered_as_a_clearinghouse(parts: EngineParts) -> tuple[RunnerList | None, Wallet | None]:
    """What an engine offers as a clearinghouse, each only when its parts can: the runner list it
    publishes and the wallet report. It signs for nobody: its tenants' engines sign at the signer
    themselves (D85 point 1)."""
    runner_list: RunnerList | None = None
    if isinstance(parts.discovery_source, DiscoveryDocumentSource):  # otherwise no list is served (#166)
        runner_list = RunnerList(parts.discovery_source, parts.policy)
    wallet: Wallet | None = None
    # otherwise no wallet report is served (#167): the grants manager reports the escrow and the grants,
    # and the transport asks the signer at LPB_SIGNER_URL for its identity
    if isinstance(parts.grants_manager, EscrowSource) and isinstance(parts.transport, SignerProbe):
        wallet = Wallet(parts.grants_manager, parts.grants_manager, parts.transport, parts.policy)
    return runner_list, wallet


def _require_a_whole_clearinghouse(parts: EngineParts, tenants: TenantDesk | None) -> None:
    """A payment clearinghouse allots from its tenants' grants and onboards them (#169). One that cannot
    would serve routes that do nothing, so it does not start. Judged on the parts the engine will run
    with, as the secret store is: a supplied part counts. Only settings are named.

    The signer is not asked for here. The engine signs nothing in this role, and its tenants' engines
    reach the signer at its published address, not through this engine: ``LPB_SIGNER_URL`` is only
    where the wallet report reads the signer's readiness, and ``lpb payments check`` says when it is
    missing."""
    missing = [
        needed
        for needed, absent in (
            (
                "LPB_BATTERIES_URL and LPB_BATTERIES_TOKEN (the allocations it allots)",
                parts.allocation_manager is None,
            ),
            (
                "LPB_BATTERIES_URL and LPB_BATTERIES_GRANTS_TOKEN (the tenant desk, which onboards tenants)",
                tenants is None,
            ),
        )
        if absent
    ]
    if missing:
        raise ValueError(
            f"LPB_ROLE=clearinghouse needs {'; '.join(missing)}, or the part supplied in its place"
        )


async def build(
    settings: EngineSettings, *, supply: EngineSupply | None = None, decorate: Decorate | None = None
) -> tuple[EngineServices, contextlib.AsyncExitStack]:
    """Supply, then decorate, then assemble: the services, and the stack of what construction opened.

    ``BuilderEngine.create`` owns the stack from here. A failure part-way closes whatever was opened.
    """
    async with contextlib.AsyncExitStack() as stack:
        parts = await default_parts(settings, stack, supply)
        if decorate is not None:
            parts = decorate(parts)
        if settings.runs_jobs:  # a clearinghouse hands each key to the caller and stores none (#169)
            await _require_storable_payment_keys(parts)  # the final parts, after decoration
        resources = stack.pop_all()  # out of the stack: the caller takes them with the services
    try:
        return assemble(settings, parts), resources
    except BaseException:
        await resources.aclose()  # assemble failed: nothing owns them yet
        raise


async def _require_storable_payment_keys(parts: EngineParts) -> None:
    """Allotment would fund an allocation, then fail to keep its key (#112, C2): asked of every engine
    that stores allocation keys, which is every role that runs jobs. In its ``both`` role an engine
    stores the keys its Batteries mints, and in its ``work`` role the keys its clearinghouse hands
    over. An engine in its ``clearinghouse`` role stores none and is not asked; a command that would
    store one there is refused when it is made (``PaymentKeys.require_writable``). Judged on the parts the
    engine will run with, so a decorator that turns the provider off or installs its own store is not
    refused, and one that adds a provider is. Only the built-in store is asked here: a plug-in store that
    cannot write at boot (a sealed vault) still starts, and is asked per request."""
    from livepeer_builder.adapters.secrets import RoutingSecretStore

    if (
        parts.allocation_manager is not None
        and isinstance(parts.secret_store, RoutingSecretStore)
        and not await parts.secret_store.writable()
    ):
        raise ValueError(
            "LPB_SECRET_KEY is required with a payment provider: the built-in secret store needs it to keep "
            "each actor's payment key (lpb gen-secret-key), or supply a secret_store"
        )

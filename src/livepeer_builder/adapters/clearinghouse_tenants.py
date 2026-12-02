"""The tenants an engine in its ``work`` role serves at its payment clearinghouse (D89, proposed).

An engine in its ``work`` role was one tenant of its clearinghouse, ``LPB_CLEARINGHOUSE_TENANT_ID``, whose
admin key is ``LPB_CLEARINGHOUSE_TOKEN``. It may now serve more: its admin registers another tenant's admin
key, and the engine keeps it in its secret store. A request's tenant is its caller's. Each tenant has a wire
of its own (``TenantWire``), held to that tenant exactly as the one wire was (``clearinghouse_tenant.py``):
it sends nothing until the clearinghouse has said whose key it holds, and takes no answer about another.
Every wire shares one HTTP client, so serving more tenants opens no more connection pools.

A served tenant's key is read from the store when its wire sends its first request, not when the wire is
built, so a port's synchronous calls (``for_actor``) read nothing. A key the clearinghouse refuses is read
again for the next request (``ClearinghouseWire``), so a rotation on another replica is picked up.

``ServedTenantsUsage`` is the ``UsageSource`` over every tenant served. Each page reads one page of each
tenant, and its cursor is each tenant's position, so the cost sync's one checkpoint covers them all. A
tenant whose key is refused is left out of that page, its position kept, and the others go on.
"""

import json
import logging
from datetime import UTC, datetime
from functools import partial
from typing import Protocol

from livepeer_builder.adapters.clearinghouse_tenant import USAGE_PATH, TenantWire
from livepeer_builder.adapters.clearinghouse_wire import ClearinghouseWire, shared_client
from livepeer_builder.contracts import ServedTenant, SetAsideUsage, UsagePage, UsageRow
from livepeer_builder.errors import InvalidRequest, NotProvisioned, ProviderError, ProviderUnavailable
from livepeer_builder.protocols import SecretStore, ServedTenantRepo

_LOG = logging.getLogger(__name__)
_REFUSED = frozenset({401, 403})  # a key the clearinghouse will not take, or one that is another tenant's


class Tenants(Protocol):
    """The tenants a remote adapter serves: ``TenantWires``, or one wire alone (``tenants_of``)."""

    @property
    def home(self) -> TenantWire: ...

    def wire(self, tenant_id: str) -> TenantWire: ...

    async def tenant_ids(self) -> list[str]: ...


class _OneTenant:
    """One wire, as the remote adapters were before D89: every tenant is that wire's, which then refuses
    any other (``own_tenant``)."""

    def __init__(self, wire: "ClearinghouseWire | TenantWire") -> None:
        self.home = TenantWire.over(wire)

    def wire(self, tenant_id: str) -> TenantWire:
        del tenant_id
        return self.home

    async def tenant_ids(self) -> list[str]:  # NOSONAR - async by protocol (Tenants)
        return [self.home.tenant_id]


def tenants_of(given: "ClearinghouseWire | TenantWire | Tenants") -> Tenants:
    return _OneTenant(given) if isinstance(given, ClearinghouseWire | TenantWire) else given


class TenantWires:
    """A ``TenantWire`` for each tenant the engine serves (``ServedTenantKeys``). The caller closes it
    (``aclose``)."""

    def __init__(
        self,
        base_url: str,
        home_tenant_id: str,
        home_token: str,
        *,
        secrets: SecretStore,
        store: ServedTenantRepo | None,
        timeout_s: float = 20.0,
    ) -> None:
        self._base_url = base_url
        self._timeout_s = timeout_s
        self._secrets = secrets
        self._store = store
        self._client = shared_client(timeout_s)
        self.home = TenantWire(self._wire(home_tenant_id, token=home_token))
        self._wires: dict[str, TenantWire] = {home_tenant_id: self.home}

    def wire(self, tenant_id: str) -> TenantWire:
        """The wire held to ``tenant_id``. It reads nothing now: a tenant the engine holds no key for is
        refused, ``NotProvisioned``, when its first request would be sent."""
        found = self._wires.get(tenant_id)
        if found is None:
            found = self._wires[tenant_id] = TenantWire(self._wire(tenant_id, key=True))
        return found

    async def tenant_ids(self) -> list[str]:
        """The home tenant, then every tenant registered."""
        return [served.tenant_id for served in await self.served()]

    async def register(self, tenant_id: str, key: str) -> ServedTenant:
        if tenant_id == self.home.tenant_id:
            raise InvalidRequest(
                "the engine's own tenant's key is LPB_CLEARINGHOUSE_TOKEN, not a registration"
            )
        store = self._require_store()
        await self._confirmed(tenant_id, key)
        ref = await self._secrets.put(f"served-tenant/{tenant_id}", key)
        at = datetime.now(UTC)
        replaced = await store.save_served_tenant(tenant_id, ref, at)
        if replaced is not None:
            await self._secrets.delete(replaced)
        self._wires.pop(tenant_id, None)  # the next request reads the key registered now
        _LOG.info(
            "a served tenant's key was registered", extra={"event": "tenants.served", "tenant_id": tenant_id}
        )
        return ServedTenant(tenant_id=tenant_id, home=False, registered_at=at)

    async def _confirmed(self, tenant_id: str, key: str) -> None:
        """The clearinghouse reads the grant with ``key``: the key must be ``tenant_id``'s admin key. A key it
        refuses, or one of another tenant, is the caller's mistake (400), in words that hold no key."""
        try:
            await TenantWire(self._wire(tenant_id, token=key)).confirm()
        except ProviderError as refused:
            if refused.status_code not in _REFUSED:
                raise
            refusal = refused.status_code
        else:
            return
        what = "refuses that key" if refusal == 401 else "answers that key for another tenant"
        raise InvalidRequest(f"the clearinghouse {what}: it is not tenant {tenant_id!r}'s admin key")

    async def forget(self, tenant_id: str) -> None:
        if tenant_id == self.home.tenant_id:
            raise InvalidRequest("the engine's own tenant is a setting, LPB_CLEARINGHOUSE_TENANT_ID")
        removed = await self._require_store().forget_served_tenant(tenant_id)
        if removed is not None:
            await self._secrets.delete(removed)
        self._wires.pop(tenant_id, None)
        _LOG.info(
            "a served tenant's key was forgotten",
            extra={"event": "tenants.forgotten", "tenant_id": tenant_id},
        )

    async def served(self) -> list[ServedTenant]:
        home = ServedTenant(tenant_id=self.home.tenant_id, home=True, registered_at=None)
        if self._store is None:
            return [home]
        registered = await self._store.served_tenants()
        return [home, *(ServedTenant(tenant_id=t, home=False, registered_at=at) for t, at in registered)]

    async def aclose(self) -> None:
        await self._client.aclose()

    def _wire(self, tenant_id: str, *, token: str | None = None, key: bool = False) -> ClearinghouseWire:
        source = partial(self._key, tenant_id) if key else None
        return ClearinghouseWire(
            self._base_url, token, tenant_id, self._client, timeout_s=self._timeout_s, key=source
        )

    async def _key(self, tenant_id: str) -> str | None:
        if self._store is None:
            return None
        ref = await self._store.served_tenant_ref(tenant_id)
        return None if ref is None else await self._secrets.get(ref)

    def _require_store(self) -> ServedTenantRepo:
        if self._store is None:
            raise ProviderUnavailable("this engine's store keeps no served tenants")
        return self._store


class ServedTenantsUsage:
    """``UsageSource`` over every tenant served: one page of each per call, under one cursor that holds
    each tenant's position (sorted, so a repeat reads the same). The cost sync keeps that cursor as it
    keeps any: a page with a next cursor is followed, and the cursor a final page was read with is the one
    stored, which reads each tenant's last page again next time. A cursor that is not such a map is the
    home tenant's own, as the engine stored it before it served more."""

    def __init__(self, wires: TenantWires) -> None:
        self._wires = wires

    async def page(self, cursor: str | None, limit: int = 1000) -> UsagePage:
        at = _positions(cursor, self._wires.home.tenant_id)
        rows: list[UsageRow] = []
        aside: list[SetAsideUsage] = []
        next_at: dict[str, str | None] = {}
        more = False
        for tenant_id in await self._wires.tenant_ids():
            position = at.get(tenant_id)
            params = {"limit": str(limit)} | ({"cursor": position} if position else {})
            try:
                page = await self._wires.wire(tenant_id).read_as(UsagePage, USAGE_PATH, params)
            except (NotProvisioned, ProviderError) as refused:
                if tenant_id == self._wires.home.tenant_id or not _is_refusal(refused):
                    raise
                _LOG.warning(
                    "a served tenant's usage was not read: its key is refused, and its position is kept",
                    extra={"event": "costs.tenant_skipped", "tenant_id": tenant_id, "error": str(refused)},
                )
                next_at[tenant_id] = position
                continue
            rows += page.items
            aside += page.set_aside
            next_at[tenant_id] = page.next_cursor or position
            more = more or bool(page.next_cursor)
        return UsagePage(
            items=tuple(rows),
            set_aside=tuple(aside),
            next_cursor=json.dumps(next_at, sort_keys=True) if more else "",
        )


def _positions(cursor: str | None, home_tenant_id: str) -> dict[str, str | None]:
    if not cursor:
        return {}
    try:
        read = json.loads(cursor)
    except ValueError:
        read = None
    if not isinstance(read, dict) or not all(isinstance(v, str | None) for v in read.values()):
        return {home_tenant_id: cursor}  # the home tenant's own cursor, stored before D89
    return {str(tenant): value for tenant, value in read.items()}


def _is_refusal(error: Exception) -> bool:
    return isinstance(error, NotProvisioned) or (
        isinstance(error, ProviderError) and error.status_code in _REFUSED
    )

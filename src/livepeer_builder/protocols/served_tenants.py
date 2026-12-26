"""Served tenants (docs/contracts/payments.md#serving-several-tenants): where a work engine keeps the
secret-store reference of each tenant admin key it serves beside its own (D95, proposed).

``ServedTenantRepo`` is an optional store protocol, ``runtime_checkable`` as the ones of
``conditional_writes`` and ``usage_events`` are: the packaged SQL store implements it, and an engine in
any other role serves its own tenant alone and has no row. It reaches no payment: a key's secret stays in
the ``SecretStore``, and a record holds only the reference."""

from datetime import datetime
from typing import Protocol, runtime_checkable

from livepeer_builder.contracts import SecretRef


@runtime_checkable
class ServedTenantRepo(Protocol):
    """Where the tenants an engine serves are kept, by their admin keys' references.

    ``save_served_tenant`` replaces the tenant's reference and returns the one it replaced, which the
    caller deletes from the secret store; ``forget_served_tenant`` returns the one it removed."""

    async def served_tenant_ref(self, tenant_id: str) -> SecretRef | None: ...

    async def save_served_tenant(self, tenant_id: str, ref: SecretRef, at: datetime) -> SecretRef | None: ...

    async def forget_served_tenant(self, tenant_id: str) -> SecretRef | None: ...

    async def served_tenants(self) -> list[tuple[str, datetime]]: ...

"""The tenants a work engine serves beside its own (``lpb_served_tenants``): ``ServedTenantRepo`` for
``SqlStore`` (D89, proposed). Each row names where the tenant admin key is in the secret store."""

from datetime import datetime

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from livepeer_builder.contracts import SecretRef
from livepeer_builder.store import schema as t
from livepeer_builder.store.rows import insert_once

_SERVED = t.served_tenants


class SqlServedTenants:
    """``ServedTenantRepo`` for ``SqlStore``."""

    engine: AsyncEngine

    async def served_tenant_ref(self, tenant_id: str) -> SecretRef | None:
        query = select(_SERVED.c.secret_ref).where(_SERVED.c.tenant_id == tenant_id)
        async with self.engine.connect() as conn:
            ref = (await conn.execute(query)).scalar_one_or_none()
        return None if ref is None else SecretRef(ref=ref)

    async def save_served_tenant(self, tenant_id: str, ref: SecretRef, at: datetime) -> SecretRef | None:
        """Keep ``ref`` for the tenant, in one transaction: the reference it replaced is returned."""
        key = _SERVED.c.tenant_id == tenant_id
        async with self.engine.begin() as conn:
            before = (await conn.execute(select(_SERVED.c.secret_ref).where(key))).scalar_one_or_none()
            values = {"secret_ref": ref.ref, "registered_at": at}
            if not (await conn.execute(update(_SERVED).where(key).values(values))).rowcount:
                await conn.execute(insert_once(conn, _SERVED).values(tenant_id=tenant_id, **values))
        return None if before is None or before == ref.ref else SecretRef(ref=before)

    async def forget_served_tenant(self, tenant_id: str) -> SecretRef | None:
        key = _SERVED.c.tenant_id == tenant_id
        async with self.engine.begin() as conn:
            before = (await conn.execute(select(_SERVED.c.secret_ref).where(key))).scalar_one_or_none()
            await conn.execute(delete(_SERVED).where(key))
        return None if before is None else SecretRef(ref=before)

    async def served_tenants(self) -> list[tuple[str, datetime]]:
        query = select(_SERVED.c.tenant_id, _SERVED.c.registered_at).order_by(_SERVED.c.tenant_id)
        async with self.engine.connect() as conn:
            return [(row[0], row[1]) for row in await conn.execute(query)]

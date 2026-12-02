"""Where a work engine keeps the references of the tenant admin keys it serves (``lpb_served_tenants``,
revision 0019; D89, proposed), on SQLite and PostgreSQL."""

from collections.abc import AsyncIterator

import pytest

from livepeer_builder.contracts import SecretRef
from livepeer_builder.store import SqlStore, create_engine, current_revision, upgrade
from livepeer_builder.store.migrate import downgrade
from livepeer_builder.testing import FixedClock


@pytest.fixture
async def store(database_url: str) -> AsyncIterator[SqlStore]:
    opened = await SqlStore.connect(database_url)
    yield opened
    await opened.close()


async def test_a_registration_replaces_the_one_before_and_hands_it_back(
    store: SqlStore, clock: FixedClock
) -> None:
    assert await store.served_tenant_ref("grant_2") is None
    assert await store.save_served_tenant("grant_2", SecretRef(ref="ref-1"), clock.now()) is None
    clock.advance(60)
    assert await store.save_served_tenant("grant_2", SecretRef(ref="ref-2"), clock.now()) == SecretRef(
        ref="ref-1"
    )
    assert await store.save_served_tenant("grant_2", SecretRef(ref="ref-2"), clock.now()) is None  # the same
    assert await store.served_tenant_ref("grant_2") == SecretRef(ref="ref-2")
    await store.save_served_tenant("grant_3", SecretRef(ref="ref-3"), clock.now())
    assert [tenant for tenant, _ in await store.served_tenants()] == ["grant_2", "grant_3"]


async def test_forgetting_a_tenant_hands_back_its_reference_once(store: SqlStore, clock: FixedClock) -> None:
    await store.save_served_tenant("grant_2", SecretRef(ref="ref-1"), clock.now())
    assert await store.forget_served_tenant("grant_2") == SecretRef(ref="ref-1")
    assert await store.forget_served_tenant("grant_2") is None
    assert await store.served_tenants() == []


async def test_the_revision_downgrades_and_upgrades_again(database_url: str, clock: FixedClock) -> None:
    engine = create_engine(database_url)
    try:
        await upgrade(engine)
        await SqlStore(engine).save_served_tenant("grant_2", SecretRef(ref="ref-1"), clock.now())
        await downgrade(engine, "0018")
        assert await current_revision(engine) == "0018"
        await upgrade(engine)
        assert await SqlStore(engine).served_tenants() == []  # the table went with the step back
    finally:
        await engine.dispose()

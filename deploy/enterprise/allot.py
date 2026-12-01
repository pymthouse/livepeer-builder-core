"""Allot one actor of this engine's tenant, through the engine's embedded API.

The engine allots its own tenant's actors through ``engine.own_allocations.allot``, which calls the
clearinghouse with the tenant admin key and stores the key the clearinghouse hands over in this engine's
secret store, where its jobs find it. The served engine offers the same command as a route,
``POST /v1/actors/{ACTOR_ID}/allocation`` with this engine's admin key (README.md, "Use"; T41). This
script runs it once, in the engine's own container, from the engine's own settings, with no key:

    docker compose exec engine python /opt/enterprise/allot.py ACTOR_ID AMOUNT OPERATION_REF

It moves the amount from the tenant's grant to the actor's allocation at the clearinghouse. A repeat with
the same reference allots nothing more. Nothing secret is printed: the handed key is stored and shown
nowhere. ``key_kept_by`` in the output says where the key is: ``secret_store`` is this engine's own.
"""

import asyncio
import json
import sys
from decimal import Decimal

from livepeer_builder import BuilderEngine, EngineSettings
from livepeer_builder.contracts import ActorContext, Money


async def allot(actor_id: str, amount: str, operation_ref: str) -> dict[str, object]:
    settings = EngineSettings.from_env()
    if settings.role != "work" or settings.clearinghouse_tenant_id is None:  # before any database is opened
        raise SystemExit("this script is for an engine in its work role (LPB_ROLE=work)")
    money = Money(amount=Decimal(amount), currency=settings.default_currency)
    engine = await BuilderEngine.create(settings)  # built, never started: no loop runs and no job is touched
    try:
        own = engine.own_allocations
        if own is None:  # an engine in its work role has one; never expected here
            raise SystemExit("this engine allots no actor of a clearinghouse tenant")
        admin = ActorContext(actor_id="allot-script", credential_kind="clearinghouse_admin")
        allotted = await own.allot(admin, actor_id, money, operation_ref=operation_ref)
    finally:
        await engine.stop()
    return {
        "tenant_id": allotted.tenant_id,
        "actor_id": allotted.actor_id,
        "allocation_id": allotted.allocation_id,
        "status": allotted.status,
        "key_kept_by": allotted.credential_custody,
    }


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit("usage: allot.py ACTOR_ID AMOUNT OPERATION_REF")
    print(json.dumps(asyncio.run(allot(*sys.argv[1:])), indent=2))  # noqa: T201

"""Tenants a work engine serves beside its own (D89, proposed).

Revision ID: 0019
Revises: 0018
Create Date: 2026-12-02

``lpb_served_tenants`` holds, for each tenant whose admin key the engine's admin registered, where that key
is in the engine's secret store. The engine's own tenant is a setting and has no row. The revision adds a
table and changes no row. A downgrade drops it: the keys it names stay in the secret store, and the earlier
release serves its own tenant alone.
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0019"
down_revision: str | None = "0018"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "lpb_served_tenants",
        sa.Column("tenant_id", sa.String(200), primary_key=True),
        sa.Column("secret_ref", sa.Text(), nullable=False),
        sa.Column("registered_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("lpb_served_tenants")

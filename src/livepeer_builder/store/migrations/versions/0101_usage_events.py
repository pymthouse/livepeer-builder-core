"""Job events: the caller's attributes on each job, and the outbox of events owed to a sink.

Revision ID: 0101
Revises: 0100
Create Date: 2026-12-01

``lpb_jobs.attributes`` holds what a job kept of its caller's credential (``ActorContext.attributes``,
such as the claims ``LPB_JWT_ATTRIBUTE_CLAIMS`` names), as JSON, or null when it kept none. Every job
already stored has none.

``lpb_usage_events`` is the outbox of job events (docs/contracts/engine.md#job-events): one row per event,
written in the transaction that ended the job or stored its cost, and deleted with its job. A cost event
keeps the money it carries (``figures``) and its ``revision``: the first observation, then one per
correction, which carries the difference. No row is written for a job that ended before this revision,
so no event is owed for one.

A run is one transaction: on SQLite the upgrade starts with a ``DELETE`` that matches no row, so the
driver opens its transaction before the ``ALTER TABLE``. As with ``0100``, there is no downgrade: a
database steps forward only.
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0101"
down_revision: str | None = "0100"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    if op.get_bind().dialect.name == "sqlite":  # open the driver's transaction before the ALTER TABLE
        op.execute("DELETE FROM lpb_jobs WHERE 1 = 0")
    op.add_column("lpb_jobs", sa.Column("attributes", sa.JSON(), nullable=True))
    op.create_table(
        "lpb_usage_events",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("job_id", sa.String(36), sa.ForeignKey("lpb_jobs.id", ondelete="CASCADE"), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("figures", sa.JSON(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("sent_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("parked", sa.String(64), nullable=True),
    )
    op.create_index("lpb_usage_events_due", "lpb_usage_events", ["sent_at", "parked", "created_at"])
    op.create_index("lpb_usage_events_job", "lpb_usage_events", ["job_id"])

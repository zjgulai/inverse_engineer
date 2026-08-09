"""Add durable runtime recovery leases and correlation identifiers.

Revision ID: 0003_runtime_recovery
Revises: 0002_evidence_reports_audit
Create Date: 2026-07-29
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0003_runtime_recovery"
down_revision: str | None = "0002_evidence_reports_audit"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
NOW = sa.text("now()")
UUID_DEFAULT = sa.text("gen_random_uuid()")


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()")).scalar_one()
    if not str(database_name).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def upgrade() -> None:
    op.add_column(
        "inbound_events",
        sa.Column(
            "correlation_id",
            UUID,
            server_default=UUID_DEFAULT,
            nullable=False,
        ),
    )
    op.add_column(
        "research_tasks",
        sa.Column(
            "correlation_id",
            UUID,
            server_default=UUID_DEFAULT,
            nullable=False,
        ),
    )

    op.add_column(
        "task_stage_runs",
        sa.Column("lease_owner", sa.String(255), nullable=True),
    )
    op.add_column(
        "task_stage_runs",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "task_stage_runs",
        sa.Column("last_heartbeat_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "task_stage_runs",
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_task_stage_runs_recovery",
        "task_stage_runs",
        ["tenant_key", "state", "lease_expires_at", "next_retry_at"],
    )

    op.add_column(
        "outbox_events",
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=NOW,
            nullable=False,
        ),
    )
    op.add_column(
        "outbox_events",
        sa.Column("lease_owner", sa.String(255), nullable=True),
    )
    op.add_column(
        "outbox_events",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "outbox_events",
        sa.Column("last_error_code", sa.String(128), nullable=True),
    )
    op.add_column(
        "outbox_events",
        sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "outbox_events",
        sa.Column(
            "max_publish_attempts",
            sa.Integer(),
            server_default="8",
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "outbox_max_publish_attempts_positive",
        "outbox_events",
        "max_publish_attempts > 0",
    )
    op.create_index(
        "ix_outbox_events_dispatch",
        "outbox_events",
        [
            "tenant_key",
            "published_at",
            "dead_lettered_at",
            "available_at",
            "lease_expires_at",
        ],
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.drop_index("ix_outbox_events_dispatch", table_name="outbox_events")
    op.drop_constraint(
        "outbox_max_publish_attempts_positive",
        "outbox_events",
        type_="check",
    )
    op.drop_column("outbox_events", "max_publish_attempts")
    op.drop_column("outbox_events", "dead_lettered_at")
    op.drop_column("outbox_events", "last_error_code")
    op.drop_column("outbox_events", "lease_expires_at")
    op.drop_column("outbox_events", "lease_owner")
    op.drop_column("outbox_events", "available_at")

    op.drop_index("ix_task_stage_runs_recovery", table_name="task_stage_runs")
    op.drop_column("task_stage_runs", "next_retry_at")
    op.drop_column("task_stage_runs", "last_heartbeat_at")
    op.drop_column("task_stage_runs", "lease_expires_at")
    op.drop_column("task_stage_runs", "lease_owner")

    op.drop_column("research_tasks", "correlation_id")
    op.drop_column("inbound_events", "correlation_id")

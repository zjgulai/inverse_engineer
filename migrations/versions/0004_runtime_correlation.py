"""Persist runtime correlation through outbox and audit records.

Revision ID: 0004_runtime_correlation
Revises: 0003_runtime_recovery
Create Date: 2026-07-29
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0004_runtime_correlation"
down_revision: str | None = "0003_runtime_recovery"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
UUID_DEFAULT = sa.text("gen_random_uuid()")


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def upgrade() -> None:
    op.add_column(
        "outbox_events",
        sa.Column(
            "correlation_id",
            UUID,
            server_default=UUID_DEFAULT,
            nullable=False,
        ),
    )
    op.add_column(
        "audit_events",
        sa.Column(
            "correlation_id",
            UUID,
            server_default=UUID_DEFAULT,
            nullable=False,
        ),
    )
    op.create_index(
        "ix_audit_events_correlation",
        "audit_events",
        ["tenant_key", "correlation_id", "tenant_sequence"],
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.drop_index("ix_audit_events_correlation", table_name="audit_events")
    op.drop_column("audit_events", "correlation_id")
    op.drop_column("outbox_events", "correlation_id")

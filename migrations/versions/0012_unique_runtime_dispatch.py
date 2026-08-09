"""Make each stage/work-item logical dispatch unique.

Revision ID: 0012_unique_runtime_dispatch
Revises: 0011_task3_stamp_hardening
Create Date: 2026-08-02
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0012_unique_runtime_dispatch"
down_revision: str | None = "0011_task3_stamp_hardening"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def upgrade() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM outbox_events
                WHERE event_type IN (
                    'task.stage.dispatch',
                    'research.work_item.dispatch'
                )
                GROUP BY tenant_key, aggregate_type, aggregate_id, event_type
                HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION
                    '0012 requires manual resolution of duplicate logical dispatches'
                    USING ERRCODE = '55000';
            END IF;
        END;
        $$
        """
    )
    op.create_index(
        "uq_outbox_logical_runtime_dispatch",
        "outbox_events",
        ["tenant_key", "aggregate_type", "aggregate_id", "event_type"],
        unique=True,
        postgresql_where=sa.text(
            "event_type IN ('task.stage.dispatch', "
            "'research.work_item.dispatch')"
        ),
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.drop_index(
        "uq_outbox_logical_runtime_dispatch",
        table_name="outbox_events",
    )

"""Replay the stage result-hash constraint for databases stamped at 0013.

Revision ID: 0014_stage_hash_replay
Revises: 0013_task3_guard_replay
Create Date: 2026-08-03
"""

from collections.abc import Sequence
from importlib import import_module
from typing import Protocol, cast

from alembic import op

revision: str = "0014_stage_hash_replay"
down_revision: str | None = "0013_task3_guard_replay"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


class _InitialTask3Revision(Protocol):
    def _assert_test_database_for_downgrade(self) -> None: ...


def _initial_task3_revision() -> _InitialTask3Revision:
    return cast(
        _InitialTask3Revision,
        import_module("migrations.versions.0009_recoverable_work_items"),
    )


def upgrade() -> None:
    op.execute(
        "ALTER TABLE task_stage_runs DROP CONSTRAINT IF EXISTS "
        "ck_task_stage_runs_task_stage_result_hash_sha256"
    )
    op.create_check_constraint(
        "task_stage_result_hash_sha256",
        "task_stage_runs",
        "result_hash IS NULL OR result_hash ~ '^[0-9a-f]{64}$'",
    )


def downgrade() -> None:
    _initial_task3_revision()._assert_test_database_for_downgrade()
    # Security constraints are monotonic.  Keep the canonical hash guard when
    # a disposable test database steps back to the 0013 stamp.

"""Replay final Task 3 fences for databases already stamped at 0010.

Revision ID: 0011_task3_stamp_hardening
Revises: 0010_task3_runtime_hardening
Create Date: 2026-08-02
"""

from collections.abc import Sequence
from importlib import import_module
from typing import Protocol, cast

revision: str = "0011_task3_stamp_hardening"
down_revision: str | None = "0010_task3_runtime_hardening"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


class _Task3HardeningRevision(Protocol):
    def _assert_test_database_for_downgrade(self) -> None: ...

    def _harden_work_item_fence(self) -> None: ...

    def _harden_outbox_fence(self) -> None: ...


def _hardening() -> _Task3HardeningRevision:
    # 0010 is frozen as the canonical SQL definition.  Replaying only the two
    # functions changed after an early local 0010 stamp gives existing databases
    # a real forward-upgrade path without maintaining divergent SQL copies.
    return cast(
        _Task3HardeningRevision,
        import_module("migrations.versions.0010_task3_runtime_hardening"),
    )


def upgrade() -> None:
    hardening = _hardening()
    hardening._harden_work_item_fence()
    hardening._harden_outbox_fence()


def downgrade() -> None:
    _hardening()._assert_test_database_for_downgrade()
    # Security fences are monotonic; 0010 owns their canonical definitions.

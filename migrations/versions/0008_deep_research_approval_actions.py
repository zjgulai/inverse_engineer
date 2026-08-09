"""Add immutable Deep Research plan action tokens and receipts.

Revision ID: 0008_research_approval_actions
Revises: 0007_deep_research_runtime
Create Date: 2026-07-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0008_research_approval_actions"
down_revision: str | None = "0007_deep_research_runtime"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
UUID_DEFAULT = sa.text("gen_random_uuid()")


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def upgrade() -> None:
    op.create_table(
        "research_plan_action_tokens",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("action_token_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("contract_id", UUID, nullable=False),
        sa.Column("contract_revision", sa.Integer(), nullable=False),
        sa.Column("contract_hash", sa.String(64), nullable=False),
        sa.Column("task_row_version", sa.Integer(), nullable=False),
        sa.Column("action", sa.String(16), nullable=False),
        sa.Column("actor_principal_id", UUID, nullable=False),
        sa.Column("token_digest", sa.String(64), nullable=False),
        sa.Column("pepper_key_id", sa.String(64), nullable=False),
        sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "contract_revision > 0",
            name="research_plan_action_token_revision_positive",
        ),
        sa.CheckConstraint(
            "contract_hash ~ '^[0-9a-f]{64}$'",
            name="research_plan_action_token_contract_hash",
        ),
        sa.CheckConstraint(
            "task_row_version > 0",
            name="research_plan_action_token_row_version_positive",
        ),
        sa.CheckConstraint(
            "action IN ('approve', 'modify', 'cancel')",
            name="research_plan_action_token_action",
        ),
        sa.CheckConstraint(
            "token_digest ~ '^[0-9a-f]{64}$'",
            name="research_plan_action_token_digest",
        ),
        sa.CheckConstraint(
            "expires_at > issued_at AND "
            "expires_at <= issued_at + interval '14 days'",
            name="research_plan_action_token_expiry",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "contract_id", "contract_revision"],
            [
                "research_contract_revisions.tenant_key",
                "research_contract_revisions.task_id",
                "research_contract_revisions.contract_id",
                "research_contract_revisions.revision",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "actor_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "action_token_id"),
        sa.UniqueConstraint("tenant_key", "token_digest"),
        sa.UniqueConstraint(
            "tenant_key",
            "action_token_id",
            "task_id",
            "contract_id",
            "contract_revision",
            "contract_hash",
            "task_row_version",
            "action",
            "actor_principal_id",
            name="uq_research_plan_action_token_scope",
        ),
    )
    op.create_table(
        "research_plan_action_receipts",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("action_receipt_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("action_token_id", UUID, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("contract_id", UUID, nullable=False),
        sa.Column("contract_revision", sa.Integer(), nullable=False),
        sa.Column("contract_hash", sa.String(64), nullable=False),
        sa.Column("task_row_version", sa.Integer(), nullable=False),
        sa.Column("action", sa.String(16), nullable=False),
        sa.Column("actor_principal_id", UUID, nullable=False),
        sa.Column("result_state", sa.String(32), nullable=False),
        sa.Column("result_revision", sa.Integer(), nullable=False),
        sa.Column("correlation_id", UUID, nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "result_revision > 0",
            name="research_plan_action_receipt_revision_positive",
        ),
        sa.CheckConstraint(
            "(action = 'approve' AND result_state = 'QUEUED' "
            "AND result_revision = contract_revision) OR "
            "(action = 'modify' AND result_state = 'AWAITING_APPROVAL' "
            "AND result_revision = contract_revision + 1) OR "
            "(action = 'cancel' AND result_state = 'CANCELLED' "
            "AND result_revision = contract_revision)",
            name="research_plan_action_receipt_result",
        ),
        sa.ForeignKeyConstraint(
            [
                "tenant_key",
                "action_token_id",
                "task_id",
                "contract_id",
                "contract_revision",
                "contract_hash",
                "task_row_version",
                "action",
                "actor_principal_id",
            ],
            [
                "research_plan_action_tokens.tenant_key",
                "research_plan_action_tokens.action_token_id",
                "research_plan_action_tokens.task_id",
                "research_plan_action_tokens.contract_id",
                "research_plan_action_tokens.contract_revision",
                "research_plan_action_tokens.contract_hash",
                "research_plan_action_tokens.task_row_version",
                "research_plan_action_tokens.action",
                "research_plan_action_tokens.actor_principal_id",
            ],
            name="fk_research_plan_action_receipt_scope",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "action_receipt_id"),
        sa.UniqueConstraint("tenant_key", "action_token_id"),
    )
    op.execute(
        """
        CREATE FUNCTION reject_research_plan_action_mutation()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RAISE EXCEPTION 'research plan action evidence is append-only'
                USING ERRCODE = '55000';
        END;
        $$
        """
    )
    for table_name in (
        "research_plan_action_tokens",
        "research_plan_action_receipts",
    ):
        op.execute(
            f"CREATE TRIGGER {table_name}_append_only "
            f"BEFORE UPDATE OR DELETE ON {table_name} "
            "FOR EACH ROW EXECUTE FUNCTION reject_research_plan_action_mutation()"
        )
        op.execute(f"REVOKE ALL ON TABLE {table_name} FROM PUBLIC")
    op.execute(
        "GRANT SELECT, INSERT ON TABLE research_plan_action_tokens, "
        "research_plan_action_receipts TO gtm_agent_app"
    )
    op.execute(
        "REVOKE ALL ON FUNCTION reject_research_plan_action_mutation() FROM PUBLIC"
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.execute(
        "REVOKE ALL ON TABLE research_plan_action_tokens, "
        "research_plan_action_receipts FROM gtm_agent_app"
    )
    for table_name in (
        "research_plan_action_receipts",
        "research_plan_action_tokens",
    ):
        op.execute(f"DROP TRIGGER {table_name}_append_only ON {table_name}")
    op.execute("DROP FUNCTION reject_research_plan_action_mutation()")
    op.drop_table("research_plan_action_receipts")
    op.drop_table("research_plan_action_tokens")

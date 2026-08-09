"""Create tenant identity, ACL, session and task runtime tables.

Revision ID: 0001_identity_runtime
Revises:
Create Date: 2026-07-29
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_identity_runtime"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


UUID = postgresql.UUID(as_uuid=True)
JSONB = postgresql.JSONB(astext_type=sa.Text())
UUID_DEFAULT = sa.text("gen_random_uuid()")
NOW = sa.text("now()")


def _tenant_primary_key(id_column: str) -> sa.PrimaryKeyConstraint:
    return sa.PrimaryKeyConstraint("tenant_key", id_column)


def _timestamps() -> tuple[sa.Column[object], sa.Column[object]]:
    return (
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
    )


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()")).scalar_one()
    if not str(database_name).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def upgrade() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'gtm_agent_app') THEN
                CREATE ROLE gtm_agent_app NOLOGIN;
            END IF;
        END
        $$
        """
    )

    op.create_table(
        "tenants",
        sa.Column("tenant_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("display_name", sa.String(255), nullable=False),
        sa.Column("active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        *_timestamps(),
        sa.PrimaryKeyConstraint("tenant_id"),
        sa.UniqueConstraint("tenant_key"),
    )
    op.create_table(
        "principals",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("principal_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("external_key", sa.String(255), nullable=True),
        sa.Column("active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("row_version", sa.Integer(), server_default="1", nullable=False),
        *_timestamps(),
        sa.CheckConstraint(
            "kind IN ('user', 'group', 'chat', 'service')",
            name="principal_kind",
        ),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        _tenant_primary_key("principal_id"),
        sa.UniqueConstraint("tenant_key", "kind", "external_key"),
    )
    op.create_table(
        "principal_memberships",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("membership_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("group_principal_id", UUID, nullable=False),
        sa.Column("member_principal_id", UUID, nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
        sa.CheckConstraint(
            "group_principal_id <> member_principal_id",
            name="membership_no_self_reference",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "group_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "member_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("membership_id"),
        sa.UniqueConstraint("tenant_key", "group_principal_id", "member_principal_id"),
    )
    op.create_table(
        "principal_acl_epochs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("principal_id", UUID, nullable=False),
        sa.Column("acl_epoch", sa.Integer(), server_default="0", nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("acl_epoch >= 0", name="acl_epoch_nonnegative"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("principal_id"),
    )
    op.create_table(
        "user_identities",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("identity_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("principal_id", UUID, nullable=False),
        sa.Column("provider", sa.String(64), nullable=False),
        sa.Column("app_scoped_open_id", sa.String(255), nullable=False),
        sa.Column("active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        *_timestamps(),
        sa.ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("identity_id"),
        sa.UniqueConstraint("tenant_key", "provider", "app_scoped_open_id"),
    )
    op.create_table(
        "resources",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("resource_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("connector_name", sa.String(128), nullable=False),
        sa.Column("external_id", sa.String(512), nullable=False),
        sa.Column("resource_type", sa.String(64), nullable=False),
        sa.Column("status", sa.String(32), server_default="active", nullable=False),
        sa.Column("row_version", sa.Integer(), server_default="1", nullable=False),
        *_timestamps(),
        sa.CheckConstraint(
            "status IN ('active', 'deleted', 'revoked')",
            name="resource_status",
        ),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        _tenant_primary_key("resource_id"),
        sa.UniqueConstraint("tenant_key", "connector_name", "external_id"),
    )
    op.create_table(
        "resource_acl",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("acl_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("resource_id", UUID, nullable=False),
        sa.Column("principal_id", UUID, nullable=False),
        sa.Column("permission", sa.String(32), server_default="read", nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
        sa.CheckConstraint("permission IN ('read')", name="resource_acl_permission"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("acl_id"),
        sa.UniqueConstraint("tenant_key", "resource_id", "principal_id", "permission"),
    )
    op.create_table(
        "sessions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("session_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("chat_id", sa.String(255), nullable=False),
        sa.Column("thread_key", sa.String(255), nullable=False),
        sa.Column("user_id", UUID, nullable=False),
        sa.Column("agent_profile", sa.String(128), nullable=False),
        sa.Column("working_context", JSONB, server_default=sa.text("'{}'::jsonb"), nullable=False),
        sa.Column("row_version", sa.Integer(), server_default="1", nullable=False),
        sa.Column("stale_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
        sa.ForeignKeyConstraint(
            ["tenant_key", "user_id"],
            ["principals.tenant_key", "principals.principal_id"],
        ),
        _tenant_primary_key("session_id"),
        sa.UniqueConstraint(
            "tenant_key", "chat_id", "thread_key", "user_id", "agent_profile"
        ),
    )
    op.create_table(
        "session_decisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("decision_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("session_id", UUID, nullable=False),
        sa.Column("decision_key", sa.String(255), nullable=False),
        sa.Column("decision_value", JSONB, nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.ForeignKeyConstraint(
            ["tenant_key", "session_id"],
            ["sessions.tenant_key", "sessions.session_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("decision_id"),
    )
    op.create_table(
        "inbound_events",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("inbound_event_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("ingress_event_key", sa.String(512), nullable=False),
        sa.Column("handler_version", sa.String(128), nullable=False),
        sa.Column("event_kind", sa.String(64), nullable=False),
        sa.Column("message_id", sa.String(255), nullable=True),
        sa.Column("actor_principal_id", UUID, nullable=False),
        sa.Column("chat_id", sa.String(255), nullable=True),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("status", sa.String(32), server_default="received", nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "event_kind IN ('message', 'card_action', 'document_comment')",
            name="inbound_event_kind",
        ),
        sa.CheckConstraint(
            "status IN ('received', 'accepted', 'duplicate', 'rejected')",
            name="inbound_event_status",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "actor_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
        ),
        _tenant_primary_key("inbound_event_id"),
        sa.UniqueConstraint("tenant_key", "ingress_event_key", "handler_version"),
    )
    op.create_table(
        "research_tasks",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("session_id", UUID, nullable=False),
        sa.Column("ingress_event_key", sa.String(512), nullable=False),
        sa.Column("task_kind", sa.String(64), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("row_version", sa.Integer(), server_default="1", nullable=False),
        sa.Column("retry_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("max_retries", sa.Integer(), server_default="0", nullable=False),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cancel_requested_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
        sa.CheckConstraint(
            "state IN ('RECEIVED', 'AWAITING_APPROVAL', 'QUEUED', 'RUNNING', "
            "'VERIFYING', 'COMPLETED', 'CANCELLED', 'PARTIAL', "
            "'FAILED_RETRYABLE', 'FAILED_FINAL', 'STALE')",
            name="research_task_state",
        ),
        sa.CheckConstraint(
            "task_kind IN ('knowledge_qa', 'deep_research')",
            name="research_task_kind",
        ),
        sa.CheckConstraint("row_version >= 1", name="research_task_row_version"),
        sa.CheckConstraint("retry_count >= 0", name="research_task_retry_count"),
        sa.CheckConstraint("max_retries >= 0", name="research_task_max_retries"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "session_id"],
            ["sessions.tenant_key", "sessions.session_id"],
        ),
        _tenant_primary_key("task_id"),
        sa.UniqueConstraint("tenant_key", "ingress_event_key", "task_kind"),
    )
    op.create_table(
        "task_stage_runs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("stage_run_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("stage_name", sa.String(128), nullable=False),
        sa.Column("stage_revision", sa.Integer(), nullable=False),
        sa.Column("attempt", sa.Integer(), server_default="1", nullable=False),
        sa.Column("state", sa.String(32), server_default="pending", nullable=False),
        sa.Column("retryable", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("cancel_requested_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("result_hash", sa.String(64), nullable=True),
        sa.Column("safe_error_code", sa.String(128), nullable=True),
        sa.CheckConstraint(
            "state IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')",
            name="task_stage_state",
        ),
        sa.CheckConstraint("stage_revision >= 1", name="task_stage_revision"),
        sa.CheckConstraint("attempt >= 1", name="task_stage_attempt"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("stage_run_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "stage_name", "stage_revision"),
    )
    op.create_table(
        "outbox_events",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("outbox_event_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("aggregate_type", sa.String(128), nullable=False),
        sa.Column("aggregate_id", sa.String(255), nullable=False),
        sa.Column("event_type", sa.String(128), nullable=False),
        sa.Column("idempotency_key", sa.String(512), nullable=False),
        sa.Column("payload", JSONB, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("publish_attempts", sa.Integer(), server_default="0", nullable=False),
        sa.CheckConstraint("publish_attempts >= 0", name="outbox_publish_attempts"),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        _tenant_primary_key("outbox_event_id"),
        sa.UniqueConstraint("tenant_key", "idempotency_key"),
    )

    op.execute("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC")
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public "
        "TO gtm_agent_app"
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.execute("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM gtm_agent_app")
    for table_name in (
        "outbox_events",
        "task_stage_runs",
        "research_tasks",
        "inbound_events",
        "session_decisions",
        "sessions",
        "resource_acl",
        "resources",
        "user_identities",
        "principal_acl_epochs",
        "principal_memberships",
        "principals",
        "tenants",
    ):
        op.drop_table(table_name)

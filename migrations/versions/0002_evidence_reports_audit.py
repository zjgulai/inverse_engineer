"""Create evidence, report access and append-only audit tables.

Revision ID: 0002_evidence_reports_audit
Revises: 0001_identity_runtime
Create Date: 2026-07-29
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from pgvector.sqlalchemy import VECTOR
from sqlalchemy.dialects import postgresql

revision: str = "0002_evidence_reports_audit"
down_revision: str | None = "0001_identity_runtime"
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


def _create_vector_extension_and_assert_version() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute(
        """
        DO $$
        DECLARE
            installed_version text;
            major_version integer;
            minor_version integer;
        BEGIN
            SELECT extversion INTO installed_version
            FROM pg_extension
            WHERE extname = 'vector';

            major_version := split_part(installed_version, '.', 1)::integer;
            minor_version := split_part(installed_version, '.', 2)::integer;
            IF major_version = 0 AND minor_version < 8 THEN
                RAISE EXCEPTION 'pgvector >= 0.8 is required';
            END IF;
        END
        $$
        """
    )


def upgrade() -> None:
    _create_vector_extension_and_assert_version()

    op.create_table(
        "sources",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("source_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("connector_name", sa.String(128), nullable=False),
        sa.Column("external_id", sa.String(512), nullable=False),
        sa.Column("source_locator", sa.String(2048), nullable=False),
        sa.Column("source_tier", sa.String(8), nullable=False),
        sa.Column("resource_id", UUID, nullable=True),
        sa.Column("root_source_id", UUID, nullable=True),
        sa.Column("status", sa.String(32), server_default="active", nullable=False),
        sa.Column("acl_lineage", JSONB, server_default=sa.text("'{}'::jsonb"), nullable=False),
        *_timestamps(),
        sa.CheckConstraint(
            "source_tier IN ('T0', 'T1', 'T2', 'T3', 'T4')",
            name="source_tier",
        ),
        sa.CheckConstraint(
            "status IN ('active', 'deleted', 'forbidden')",
            name="source_status",
        ),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
        ),
        _tenant_primary_key("source_id"),
        sa.UniqueConstraint("tenant_key", "connector_name", "external_id", "source_locator"),
    )
    op.create_table(
        "source_revisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("source_revision_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("source_id", UUID, nullable=False),
        sa.Column("source_hash", sa.String(64), nullable=False),
        sa.Column("native_revision", sa.String(512), nullable=True),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=True),
        sa.Column("captured_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("status", sa.String(32), server_default="active", nullable=False),
        sa.Column("media_type", sa.String(255), nullable=False),
        sa.Column("artifact_key", sa.String(2048), nullable=True),
        sa.CheckConstraint(
            "status IN ('active', 'deleted', 'forbidden')",
            name="source_revision_status",
        ),
        sa.CheckConstraint("char_length(source_hash) = 64", name="source_revision_hash_length"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("source_revision_id"),
        sa.UniqueConstraint("tenant_key", "source_id", "source_hash"),
    )
    op.create_table(
        "chunks",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("chunk_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("source_revision_id", UUID, nullable=False),
        sa.Column("locator", JSONB, nullable=False),
        sa.Column("locator_hash", sa.String(64), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("content_text", sa.Text(), nullable=False),
        sa.Column("embedding", VECTOR(), nullable=True),
        sa.Column("embedding_model", sa.String(255), nullable=True),
        sa.Column("embedding_dimensions", sa.Integer(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("char_length(content_hash) = 64", name="chunk_content_hash_length"),
        sa.CheckConstraint("char_length(locator_hash) = 64", name="chunk_locator_hash_length"),
        sa.CheckConstraint(
            "(embedding IS NULL AND embedding_dimensions IS NULL AND embedding_model IS NULL) "
            "OR (embedding IS NOT NULL AND embedding_dimensions > 0 "
            "AND embedding_model IS NOT NULL "
            "AND vector_dims(embedding) = embedding_dimensions)",
            name="chunk_embedding_dimensions",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_revision_id"],
            ["source_revisions.tenant_key", "source_revisions.source_revision_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("chunk_id"),
        sa.UniqueConstraint("tenant_key", "source_revision_id", "content_hash", "locator_hash"),
    )
    op.create_table(
        "metric_definitions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("metric_definition_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("unit", sa.String(128), nullable=False),
        sa.Column("grain", sa.String(128), nullable=False),
        sa.Column("window", sa.String(255), nullable=False),
        sa.Column("formula", sa.Text(), nullable=False),
        *_timestamps(),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        _tenant_primary_key("metric_definition_id"),
        sa.UniqueConstraint("tenant_key", "name", "unit", "grain", "window"),
    )
    op.create_table(
        "model_runs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("model_run_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("request_id", UUID, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("provider", sa.String(128), nullable=False),
        sa.Column("model_name", sa.String(255), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("prompt_template_version", sa.String(128), nullable=False),
        sa.Column("input_source_ids", postgresql.ARRAY(UUID), server_default="{}", nullable=False),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("output_hash", sa.String(64), nullable=True),
        sa.Column("input_tokens", sa.Integer(), server_default="0", nullable=False),
        sa.Column("output_tokens", sa.Integer(), server_default="0", nullable=False),
        sa.Column("cost_usd", sa.Numeric(18, 6), server_default="0", nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', 'cancelled')",
            name="model_run_status",
        ),
        sa.CheckConstraint("input_tokens >= 0", name="model_run_input_tokens"),
        sa.CheckConstraint("output_tokens >= 0", name="model_run_output_tokens"),
        sa.CheckConstraint("cost_usd >= 0", name="model_run_cost"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("model_run_id"),
        sa.UniqueConstraint("tenant_key", "request_id"),
    )
    op.create_table(
        "observations",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("observation_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("source_revision_id", UUID, nullable=False),
        sa.Column("source_locator", sa.String(2048), nullable=False),
        sa.Column("statement", sa.Text(), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=True),
        sa.Column("captured_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_revision_id"],
            ["source_revisions.tenant_key", "source_revisions.source_revision_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("observation_id"),
    )
    op.create_table(
        "claims",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("claim_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("claim_type", sa.String(32), nullable=False),
        sa.Column("statement", sa.Text(), nullable=False),
        sa.Column(
            "subject_entity_ids",
            postgresql.ARRAY(UUID),
            server_default="{}",
            nullable=False,
        ),
        sa.Column("metric_definition_id", UUID, nullable=True),
        sa.Column("event_time_start", sa.DateTime(timezone=True), nullable=True),
        sa.Column("event_time_end", sa.DateTime(timezone=True), nullable=True),
        sa.Column("valid_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("confidence_level", sa.String(32), nullable=False),
        sa.Column("validation_state", sa.String(32), nullable=False),
        sa.Column("created_by_worker", sa.String(255), nullable=False),
        sa.Column("model_run_id", UUID, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "claim_type IN ('fact', 'calculation', 'inference', 'forecast', 'recommendation')",
            name="claim_type",
        ),
        sa.CheckConstraint(
            "confidence_level IN ('high', 'medium', 'low', 'insufficient')",
            name="claim_confidence",
        ),
        sa.CheckConstraint(
            "validation_state IN ('draft', 'supported', 'contested', 'rejected', 'stale')",
            name="claim_validation_state",
        ),
        sa.CheckConstraint(
            "event_time_end IS NULL OR event_time_start IS NULL "
            "OR event_time_end >= event_time_start",
            name="claim_event_time_order",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "metric_definition_id"],
            ["metric_definitions.tenant_key", "metric_definitions.metric_definition_id"],
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "model_run_id"],
            ["model_runs.tenant_key", "model_runs.model_run_id"],
        ),
        _tenant_primary_key("claim_id"),
    )
    op.create_table(
        "claim_evidence",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("claim_evidence_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("claim_id", UUID, nullable=False),
        sa.Column("chunk_id", UUID, nullable=False),
        sa.Column("relation", sa.String(32), nullable=False),
        sa.Column("root_source_id", UUID, nullable=False),
        sa.Column("entailment_verified", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("evidence_valid", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("numeric_reproduced", sa.Boolean(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "relation IN ('supports', 'contradicts')",
            name="claim_evidence_relation",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "claim_id"],
            ["claims.tenant_key", "claims.claim_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "chunk_id"],
            ["chunks.tenant_key", "chunks.chunk_id"],
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
        ),
        _tenant_primary_key("claim_evidence_id"),
        sa.UniqueConstraint("tenant_key", "claim_id", "chunk_id", "relation"),
    )
    op.create_table(
        "reports",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("report_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("title", sa.String(512), nullable=False),
        sa.Column("status", sa.String(32), server_default="draft", nullable=False),
        sa.Column("current_version", sa.Integer(), server_default="0", nullable=False),
        sa.Column("row_version", sa.Integer(), server_default="1", nullable=False),
        *_timestamps(),
        sa.CheckConstraint(
            "status IN ('draft', 'ready', 'partial', 'failed', 'stale')",
            name="report_status",
        ),
        sa.CheckConstraint("current_version >= 0", name="report_current_version"),
        sa.CheckConstraint("row_version >= 1", name="report_row_version"),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("report_id"),
        sa.UniqueConstraint("tenant_key", "task_id"),
    )
    op.create_table(
        "report_versions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("report_version_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("artifact_key", sa.String(2048), nullable=False),
        sa.Column("media_type", sa.String(255), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("summary", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("version > 0", name="report_version_positive"),
        sa.CheckConstraint("char_length(content_hash) = 64", name="report_content_hash_length"),
        sa.CheckConstraint(
            "status IN ('draft', 'ready', 'partial', 'failed', 'stale')",
            name="report_version_status",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id"],
            ["reports.tenant_key", "reports.report_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("report_version_id"),
        sa.UniqueConstraint("tenant_key", "report_id", "version"),
    )
    op.create_table(
        "report_grants",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("grant_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("principal_id", UUID, nullable=False),
        sa.Column("scope", sa.String(32), nullable=False),
        sa.Column("acl_epoch_at_issue", sa.Integer(), nullable=False),
        sa.Column("granted_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("scope IN ('metadata', 'content')", name="report_grant_scope"),
        sa.CheckConstraint("acl_epoch_at_issue >= 0", name="report_grant_acl_epoch"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id"],
            ["reports.tenant_key", "reports.report_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("grant_id"),
        sa.UniqueConstraint("tenant_key", "report_id", "principal_id", "scope"),
    )
    op.create_table(
        "report_access_tokens",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("token_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("token_digest", sa.String(64), nullable=False),
        sa.Column("pepper_key_id", sa.String(128), nullable=False),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("report_version", sa.Integer(), nullable=False),
        sa.Column("principal_id", UUID, nullable=False),
        sa.Column("scope", sa.String(32), nullable=False),
        sa.Column("grant_id", UUID, nullable=False),
        sa.Column("acl_epoch_at_issue", sa.Integer(), nullable=False),
        sa.Column("issued_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("report_version > 0", name="report_token_version_positive"),
        sa.CheckConstraint("scope IN ('metadata', 'content')", name="report_token_scope"),
        sa.CheckConstraint("char_length(token_digest) = 64", name="report_token_digest_length"),
        sa.CheckConstraint("expires_at > issued_at", name="report_token_expiry"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "grant_id"],
            ["report_grants.tenant_key", "report_grants.grant_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("token_id"),
        sa.UniqueConstraint("tenant_key", "token_digest"),
    )
    op.create_table(
        "audit_chain_heads",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("last_sequence", sa.Integer(), server_default="0", nullable=False),
        sa.Column("last_event_hash", sa.String(64), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("last_sequence >= 0", name="audit_chain_sequence"),
        sa.CheckConstraint(
            "(last_sequence = 0 AND last_event_hash IS NULL) "
            "OR (last_sequence > 0 AND last_event_hash IS NOT NULL)",
            name="audit_chain_hash_state",
        ),
        sa.ForeignKeyConstraint(["tenant_key"], ["tenants.tenant_key"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("tenant_key"),
    )
    op.create_table(
        "audit_events",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("audit_event_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("tenant_sequence", sa.Integer(), nullable=False),
        sa.Column("prior_event_hash", sa.String(64), nullable=True),
        sa.Column("event_hash", sa.String(64), nullable=False),
        sa.Column("actor_principal_id", UUID, nullable=True),
        sa.Column("action", sa.String(255), nullable=False),
        sa.Column("object_type", sa.String(128), nullable=False),
        sa.Column("object_id", sa.String(512), nullable=False),
        sa.Column("task_id", UUID, nullable=True),
        sa.Column("session_id", UUID, nullable=True),
        sa.Column("model_run_id", UUID, nullable=True),
        sa.Column("prompt_template_version", sa.String(128), nullable=True),
        sa.Column("input_source_ids", postgresql.ARRAY(UUID), server_default="{}", nullable=False),
        sa.Column("parameters_summary_hash", sa.String(64), nullable=True),
        sa.Column("result_hash", sa.String(64), nullable=True),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("outcome", sa.String(32), nullable=False),
        sa.Column("safe_error_code", sa.String(128), nullable=True),
        sa.Column("canonical_payload", sa.Text(), nullable=False),
        sa.Column("inserted_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("tenant_sequence >= 1", name="audit_event_sequence"),
        sa.CheckConstraint(
            "outcome IN ('allow', 'deny', 'success', 'failure')",
            name="audit_event_outcome",
        ),
        sa.CheckConstraint("char_length(event_hash) = 64", name="audit_event_hash_length"),
        sa.CheckConstraint(
            "prior_event_hash IS NULL OR char_length(prior_event_hash) = 64",
            name="audit_prior_hash_length",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "actor_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "session_id"],
            ["sessions.tenant_key", "sessions.session_id"],
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "model_run_id"],
            ["model_runs.tenant_key", "model_runs.model_run_id"],
        ),
        _tenant_primary_key("audit_event_id"),
        sa.UniqueConstraint("tenant_key", "tenant_sequence"),
        sa.UniqueConstraint("tenant_key", "event_hash"),
    )

    op.execute(
        """
        CREATE FUNCTION reject_append_only_mutation()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RAISE EXCEPTION '% is append-only', TG_TABLE_NAME
                USING ERRCODE = '55000';
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER audit_events_append_only
        BEFORE UPDATE OR DELETE ON audit_events
        FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation()
        """
    )
    op.execute(
        """
        CREATE TRIGGER report_versions_append_only
        BEFORE UPDATE OR DELETE ON report_versions
        FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation()
        """
    )

    op.execute("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC")
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public "
        "TO gtm_agent_app"
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.execute("DROP TRIGGER report_versions_append_only ON report_versions")
    op.execute("DROP TRIGGER audit_events_append_only ON audit_events")
    op.execute("DROP FUNCTION reject_append_only_mutation()")
    for table_name in (
        "audit_events",
        "audit_chain_heads",
        "report_access_tokens",
        "report_grants",
        "report_versions",
        "reports",
        "claim_evidence",
        "claims",
        "observations",
        "model_runs",
        "metric_definitions",
        "chunks",
        "source_revisions",
        "sources",
    ):
        op.drop_table(table_name)

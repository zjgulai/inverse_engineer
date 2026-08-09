"""Add fail-closed Knowledge QA lineage, ACL snapshots and exact search.

Revision ID: 0005_knowledge_qa
Revises: 0004_runtime_correlation
Create Date: 2026-07-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0005_knowledge_qa"
down_revision: str | None = "0004_runtime_correlation"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
JSONB = postgresql.JSONB(astext_type=sa.Text())
UUID_DEFAULT = sa.text("gen_random_uuid()")
NOW = sa.text("now()")
FTS_EXPRESSION = (
    "setweight(to_tsvector('simple'::regconfig, "
    "coalesce(title_lexemes, '')), 'A') || "
    "setweight(to_tsvector('simple'::regconfig, "
    "coalesce(heading, '')), 'B') || "
    "setweight(to_tsvector('simple'::regconfig, "
    "coalesce(body_lexemes, '')), 'C')"
)


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _assert_pgvector_version_and_exact_search() -> None:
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

            IF installed_version IS NULL THEN
                RAISE EXCEPTION 'pgvector extension is required';
            END IF;

            major_version := split_part(installed_version, '.', 1)::integer;
            minor_version := split_part(installed_version, '.', 2)::integer;
            IF major_version = 0 AND minor_version < 8 THEN
                RAISE EXCEPTION 'pgvector >= 0.8 is required';
            END IF;

            IF EXISTS (
                SELECT 1
                FROM pg_class index_relation
                JOIN pg_namespace namespace
                    ON namespace.oid = index_relation.relnamespace
                JOIN pg_am access_method
                    ON access_method.oid = index_relation.relam
                WHERE namespace.nspname = current_schema()
                  AND index_relation.relkind = 'i'
                  AND access_method.amname IN ('hnsw', 'ivfflat')
            ) THEN
                RAISE EXCEPTION 'Knowledge QA Phase 1 requires exact vector search';
            END IF;
        END
        $$
        """
    )


def _preflight_source_identity() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM sources
                GROUP BY tenant_key, connector_name, external_id
                HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION
                    'duplicate source identity requires cleanup before Knowledge QA migration'
                    USING ERRCODE = '23505';
            END IF;
        END
        $$
        """
    )


def _create_evidence_immutability_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION enforce_source_stable_identity()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF ROW(
                OLD.tenant_key,
                OLD.source_id,
                OLD.connector_name,
                OLD.external_id,
                OLD.root_source_id
            ) IS DISTINCT FROM ROW(
                NEW.tenant_key,
                NEW.source_id,
                NEW.connector_name,
                NEW.external_id,
                NEW.root_source_id
            ) THEN
                RAISE EXCEPTION 'source identity fields are immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.resource_id IS NOT NULL
               AND NEW.resource_id IS DISTINCT FROM OLD.resource_id THEN
                RAISE EXCEPTION 'source resource binding is immutable'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER sources_stable_identity
        BEFORE UPDATE ON sources
        FOR EACH ROW EXECUTE FUNCTION enforce_source_stable_identity()
        """
    )
    op.execute(
        """
        CREATE FUNCTION enforce_source_revision_evidence_immutability()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'source_revisions evidence is immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF ROW(
                OLD.tenant_key,
                OLD.source_revision_id,
                OLD.source_id,
                OLD.revision_fingerprint,
                OLD.source_hash,
                OLD.native_revision,
                OLD.modified_at,
                OLD.event_time,
                OLD.captured_at,
                OLD.media_type,
                OLD.artifact_key
            ) IS DISTINCT FROM ROW(
                NEW.tenant_key,
                NEW.source_revision_id,
                NEW.source_id,
                NEW.revision_fingerprint,
                NEW.source_hash,
                NEW.native_revision,
                NEW.modified_at,
                NEW.event_time,
                NEW.captured_at,
                NEW.media_type,
                NEW.artifact_key
            ) THEN
                RAISE EXCEPTION 'source_revisions evidence fields are immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF NOT (
                NEW.status = OLD.status
                OR (OLD.status = 'active' AND NEW.status = 'stale')
            ) THEN
                RAISE EXCEPTION 'illegal source revision status transition'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER source_revisions_immutable_evidence
        BEFORE UPDATE OR DELETE ON source_revisions
        FOR EACH ROW EXECUTE FUNCTION enforce_source_revision_evidence_immutability()
        """
    )
    op.execute(
        """
        CREATE FUNCTION enforce_chunk_evidence_immutability()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'chunks evidence is immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF ROW(
                OLD.tenant_key,
                OLD.chunk_id,
                OLD.source_revision_id,
                OLD.locator,
                OLD.heading,
                OLD.spans,
                OLD.locator_hash,
                OLD.content_hash,
                OLD.content_text,
                OLD.title_lexemes,
                OLD.body_lexemes,
                OLD.untrusted_content,
                OLD.created_at
            ) IS DISTINCT FROM ROW(
                NEW.tenant_key,
                NEW.chunk_id,
                NEW.source_revision_id,
                NEW.locator,
                NEW.heading,
                NEW.spans,
                NEW.locator_hash,
                NEW.content_hash,
                NEW.content_text,
                NEW.title_lexemes,
                NEW.body_lexemes,
                NEW.untrusted_content,
                NEW.created_at
            ) THEN
                RAISE EXCEPTION 'chunk evidence fields are immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF NOT (
                NEW.status = OLD.status
                OR (OLD.status = 'active' AND NEW.status = 'stale')
            ) THEN
                RAISE EXCEPTION 'illegal chunk status transition'
                    USING ERRCODE = '55000';
            END IF;

            IF OLD.embedding IS NULL THEN
                IF NEW.embedding IS NULL AND (
                    NEW.embedding_model IS DISTINCT FROM OLD.embedding_model
                    OR NEW.embedding_dimensions IS DISTINCT FROM OLD.embedding_dimensions
                ) THEN
                    RAISE EXCEPTION 'embedding metadata cannot change without embedding'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF (
                NEW.embedding IS DISTINCT FROM OLD.embedding
                OR NEW.embedding_model IS DISTINCT FROM OLD.embedding_model
                OR NEW.embedding_dimensions IS DISTINCT FROM OLD.embedding_dimensions
            ) THEN
                RAISE EXCEPTION 'populated embedding is immutable'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER chunks_immutable_evidence
        BEFORE UPDATE OR DELETE ON chunks
        FOR EACH ROW EXECUTE FUNCTION enforce_chunk_evidence_immutability()
        """
    )


def _drop_evidence_immutability_triggers() -> None:
    op.execute("DROP TRIGGER IF EXISTS chunks_immutable_evidence ON chunks")
    op.execute("DROP FUNCTION IF EXISTS enforce_chunk_evidence_immutability()")
    op.execute(
        "DROP TRIGGER IF EXISTS source_revisions_immutable_evidence "
        "ON source_revisions"
    )
    op.execute(
        "DROP FUNCTION IF EXISTS enforce_source_revision_evidence_immutability()"
    )
    op.execute("DROP TRIGGER IF EXISTS sources_stable_identity ON sources")
    op.execute("DROP FUNCTION IF EXISTS enforce_source_stable_identity()")


def _create_acl_snapshot_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION acl_allowed_set_fingerprint(
            requested_tenant_key text,
            requested_run_id uuid
        )
        RETURNS text
        LANGUAGE sql
        STABLE
        AS $$
            SELECT encode(
                sha256(
                    convert_to(
                        coalesce(
                            string_agg(
                                resource_id::text,
                                ',' ORDER BY resource_id::text
                            ) FILTER (WHERE allowed IS TRUE),
                            ''
                        ),
                        'UTF8'
                    )
                ),
                'hex'
            )
            FROM acl_check_entries
            WHERE tenant_key = requested_tenant_key
              AND acl_check_run_id = requested_run_id
        $$
        """
    )
    op.execute(
        """
        CREATE FUNCTION enforce_acl_check_entry_lifecycle()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        DECLARE
            run_status text;
        BEGIN
            IF TG_OP <> 'INSERT' THEN
                RAISE EXCEPTION 'ACL snapshot entries are append-only'
                    USING ERRCODE = '55000';
            END IF;

            SELECT status INTO run_status
            FROM acl_check_runs
            WHERE tenant_key = NEW.tenant_key
              AND acl_check_run_id = NEW.acl_check_run_id
            FOR UPDATE;

            IF run_status IS DISTINCT FROM 'running' THEN
                RAISE EXCEPTION 'ACL entries require a running snapshot'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER acl_check_entries_append_only
        BEFORE INSERT OR UPDATE OR DELETE ON acl_check_entries
        FOR EACH ROW EXECUTE FUNCTION enforce_acl_check_entry_lifecycle()
        """
    )
    op.execute(
        """
        CREATE FUNCTION enforce_acl_check_run_lifecycle()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        DECLARE
            expected_fingerprint text;
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.status <> 'running' THEN
                    RAISE EXCEPTION 'ACL snapshot must start in running state'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'ACL snapshot runs are immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF OLD.status <> 'running'
               OR NEW.status NOT IN ('succeeded', 'failed') THEN
                RAISE EXCEPTION 'ACL snapshot allows one terminal transition'
                    USING ERRCODE = '55000';
            END IF;
            IF ROW(
                OLD.tenant_key,
                OLD.acl_check_run_id,
                OLD.user_id,
                OLD.credential_id,
                OLD.acl_epoch,
                OLD.started_at
            ) IS DISTINCT FROM ROW(
                NEW.tenant_key,
                NEW.acl_check_run_id,
                NEW.user_id,
                NEW.credential_id,
                NEW.acl_epoch,
                NEW.started_at
            ) THEN
                RAISE EXCEPTION 'ACL snapshot identity fields are immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF NEW.status = 'succeeded' THEN
                expected_fingerprint := acl_allowed_set_fingerprint(
                    NEW.tenant_key,
                    NEW.acl_check_run_id
                );
                IF NEW.fingerprint IS DISTINCT FROM expected_fingerprint THEN
                    RAISE EXCEPTION 'ACL fingerprint does not bind the allowed set'
                        USING ERRCODE = '55000';
                END IF;
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER acl_check_runs_snapshot_lifecycle
        BEFORE INSERT OR UPDATE OR DELETE ON acl_check_runs
        FOR EACH ROW EXECUTE FUNCTION enforce_acl_check_run_lifecycle()
        """
    )


def _drop_acl_snapshot_triggers() -> None:
    op.execute(
        "DROP TRIGGER IF EXISTS acl_check_runs_snapshot_lifecycle ON acl_check_runs"
    )
    op.execute("DROP FUNCTION IF EXISTS enforce_acl_check_run_lifecycle()")
    op.execute(
        "DROP TRIGGER IF EXISTS acl_check_entries_append_only ON acl_check_entries"
    )
    op.execute("DROP FUNCTION IF EXISTS enforce_acl_check_entry_lifecycle()")
    op.execute("DROP FUNCTION IF EXISTS acl_allowed_set_fingerprint(text, uuid)")


def upgrade() -> None:
    _assert_pgvector_version_and_exact_search()
    _preflight_source_identity()

    op.drop_constraint(
        op.f("uq_sources_tenant_key_connector_name_external_id_source_locator"),
        "sources",
        type_="unique",
    )
    op.create_unique_constraint(
        op.f("uq_sources_tenant_key_connector_name_external_id"),
        "sources",
        ["tenant_key", "connector_name", "external_id"],
    )

    op.drop_constraint(
        op.f("ck_source_revisions_source_revision_status"),
        "source_revisions",
        type_="check",
    )
    op.add_column(
        "source_revisions",
        sa.Column("modified_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "source_revisions",
        sa.Column("revision_fingerprint", sa.String(64), nullable=True),
    )
    op.execute(
        """
        WITH fingerprint_source AS (
            SELECT
                tenant_key,
                source_revision_id,
                source_hash,
                count(*) OVER (
                    PARTITION BY tenant_key, source_id, source_hash
                ) AS same_hash_count
            FROM source_revisions
        )
        UPDATE source_revisions AS revision
        SET revision_fingerprint = CASE
            WHEN fingerprint_source.same_hash_count = 1
                THEN fingerprint_source.source_hash
            ELSE md5(
                fingerprint_source.source_hash
                || fingerprint_source.source_revision_id::text
            ) || md5(
                fingerprint_source.source_revision_id::text
                || fingerprint_source.source_hash
            )
        END
        FROM fingerprint_source
        WHERE revision.tenant_key = fingerprint_source.tenant_key
          AND revision.source_revision_id = fingerprint_source.source_revision_id
        """
    )
    op.alter_column("source_revisions", "revision_fingerprint", nullable=False)
    op.execute(
        "ALTER TABLE source_revisions DROP CONSTRAINT IF EXISTS "
        "uq_source_revisions_tenant_key_source_id_source_hash"
    )
    op.create_unique_constraint(
        op.f("uq_source_revisions_tenant_key_source_id_revision_fingerprint"),
        "source_revisions",
        ["tenant_key", "source_id", "revision_fingerprint"],
    )
    op.create_unique_constraint(
        op.f("uq_source_revisions_tenant_key_source_id_source_revision_id"),
        "source_revisions",
        ["tenant_key", "source_id", "source_revision_id"],
    )
    op.create_check_constraint(
        op.f("ck_source_revisions_source_revision_status"),
        "source_revisions",
        "status IN ('active', 'stale', 'deleted', 'forbidden')",
    )
    op.create_check_constraint(
        op.f("ck_source_revisions_source_revision_fingerprint_length"),
        "source_revisions",
        "char_length(revision_fingerprint) = 64",
    )
    op.create_index(
        "ix_source_revisions_tenant_source_hash",
        "source_revisions",
        ["tenant_key", "source_id", "source_hash"],
    )
    op.create_index(
        "ix_source_revisions_tenant_source_status",
        "source_revisions",
        ["tenant_key", "source_id", "status"],
    )

    op.add_column(
        "chunks",
        sa.Column("status", sa.String(32), server_default="stale", nullable=False),
    )
    op.add_column("chunks", sa.Column("heading", sa.Text(), nullable=True))
    op.add_column(
        "chunks",
        sa.Column(
            "spans",
            JSONB,
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
    )
    op.add_column(
        "chunks",
        sa.Column(
            "title_lexemes",
            sa.Text(),
            server_default=sa.text("''"),
            nullable=False,
        ),
    )
    op.add_column(
        "chunks",
        sa.Column(
            "body_lexemes",
            sa.Text(),
            server_default=sa.text("''"),
            nullable=False,
        ),
    )
    op.add_column(
        "chunks",
        sa.Column(
            "untrusted_content",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
    )
    op.add_column(
        "chunks",
        sa.Column(
            "fts_document",
            postgresql.TSVECTOR(),
            sa.Computed(FTS_EXPRESSION, persisted=True),
            nullable=False,
        ),
    )
    op.alter_column("chunks", "status", server_default="active")
    op.create_check_constraint(
        op.f("ck_chunks_chunk_status"),
        "chunks",
        "status IN ('active', 'stale', 'deleted', 'forbidden')",
    )
    op.create_check_constraint(
        op.f("ck_chunks_chunk_spans_array"),
        "chunks",
        "jsonb_typeof(spans) = 'array'",
    )
    op.create_check_constraint(
        op.f("ck_chunks_chunk_active_citable"),
        "chunks",
        "status <> 'active' OR ("
        "jsonb_typeof(locator) = 'object' AND locator <> '{}'::jsonb "
        "AND jsonb_array_length(spans) > 0 "
        "AND btrim(content_text) <> '' AND untrusted_content IS TRUE)",
    )
    op.create_check_constraint(
        op.f("ck_chunks_chunk_untrusted_content"),
        "chunks",
        "untrusted_content IS TRUE",
    )
    op.create_index(
        "ix_chunks_fts_document",
        "chunks",
        ["fts_document"],
        postgresql_using="gin",
    )
    op.create_index(
        "ix_chunks_tenant_status_revision",
        "chunks",
        ["tenant_key", "status", "source_revision_id"],
    )

    op.create_table(
        "source_sync_state",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("source_id", UUID, nullable=False),
        sa.Column("current_source_revision_id", UUID, nullable=True),
        sa.Column("sync_status", sa.String(32), server_default="pending", nullable=False),
        sa.Column(
            "revision_cursor",
            JSONB,
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("last_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_succeeded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_code", sa.String(128), nullable=True),
        sa.Column("row_version", sa.Integer(), server_default="1", nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=NOW,
            nullable=False,
        ),
        sa.CheckConstraint(
            "sync_status IN ('pending', 'running', 'succeeded', "
            "'retryable_failed', 'blocked')",
            name="source_sync_status",
        ),
        sa.CheckConstraint("row_version >= 1", name="source_sync_row_version"),
        sa.CheckConstraint(
            "jsonb_typeof(revision_cursor) = 'object'",
            name="source_sync_revision_cursor_object",
        ),
        sa.CheckConstraint(
            "(sync_status = 'pending' AND next_retry_at IS NULL "
            "AND last_error_code IS NULL) OR "
            "(sync_status = 'running' AND last_attempt_at IS NOT NULL "
            "AND next_retry_at IS NULL AND last_error_code IS NULL) OR "
            "(sync_status = 'succeeded' AND current_source_revision_id IS NOT NULL "
            "AND last_attempt_at IS NOT NULL AND last_succeeded_at IS NOT NULL "
            "AND next_retry_at IS NULL "
            "AND last_error_code IS NULL) OR "
            "(sync_status = 'retryable_failed' AND last_attempt_at IS NOT NULL "
            "AND next_retry_at IS NOT NULL "
            "AND last_error_code IS NOT NULL) OR "
            "(sync_status = 'blocked' AND last_attempt_at IS NOT NULL "
            "AND next_retry_at IS NULL "
            "AND last_error_code IS NOT NULL)",
            name="source_sync_state_consistency",
        ),
        sa.CheckConstraint(
            "last_succeeded_at IS NULL OR last_attempt_at IS NULL "
            "OR last_succeeded_at >= last_attempt_at",
            name="source_sync_success_time_order",
        ),
        sa.CheckConstraint(
            "next_retry_at IS NULL OR last_attempt_at IS NULL "
            "OR next_retry_at > last_attempt_at",
            name="source_sync_retry_time_order",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id", "current_source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
        ),
        sa.PrimaryKeyConstraint("tenant_key", "source_id"),
    )
    op.create_index(
        "ix_source_sync_state_due",
        "source_sync_state",
        ["tenant_key", "sync_status", "next_retry_at"],
    )

    op.create_table(
        "acl_check_runs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column(
            "acl_check_run_id",
            UUID,
            server_default=UUID_DEFAULT,
            nullable=False,
        ),
        sa.Column("user_id", UUID, nullable=False),
        sa.Column("credential_id", UUID, nullable=True),
        sa.Column("acl_epoch", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(32), server_default="running", nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=True),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=NOW,
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("safe_error_code", sa.String(128), nullable=True),
        sa.CheckConstraint("acl_epoch >= 0", name="acl_check_epoch"),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name="acl_check_run_status",
        ),
        sa.CheckConstraint(
            "(status = 'running' AND completed_at IS NULL "
            "AND fingerprint IS NULL AND safe_error_code IS NULL) OR "
            "(status = 'succeeded' AND completed_at IS NOT NULL "
            "AND credential_id IS NOT NULL AND fingerprint IS NOT NULL "
            "AND safe_error_code IS NULL) OR "
            "(status = 'failed' AND completed_at IS NOT NULL "
            "AND fingerprint IS NULL AND safe_error_code IS NOT NULL)",
            name="acl_check_completion",
        ),
        sa.CheckConstraint(
            "fingerprint IS NULL OR char_length(fingerprint) = 64",
            name="acl_check_fingerprint_length",
        ),
        sa.CheckConstraint(
            "completed_at IS NULL OR completed_at >= started_at",
            name="acl_check_time_order",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "user_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "acl_check_run_id"),
    )
    op.create_index(
        "ix_acl_check_runs_user_epoch",
        "acl_check_runs",
        ["tenant_key", "user_id", "acl_epoch", "started_at"],
    )

    op.create_table(
        "acl_check_entries",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column(
            "acl_check_entry_id",
            UUID,
            server_default=UUID_DEFAULT,
            nullable=False,
        ),
        sa.Column("acl_check_run_id", UUID, nullable=False),
        sa.Column("resource_id", UUID, nullable=False),
        sa.Column("permission", sa.String(32), server_default="view", nullable=False),
        sa.Column("allowed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("decision_code", sa.String(32), nullable=False),
        sa.Column("safe_error_code", sa.String(128), nullable=True),
        sa.Column(
            "checked_at",
            sa.DateTime(timezone=True),
            server_default=NOW,
            nullable=False,
        ),
        sa.CheckConstraint("permission = 'view'", name="acl_check_permission"),
        sa.CheckConstraint(
            "decision_code IN ('allowed', 'denied', 'error')",
            name="acl_check_decision",
        ),
        sa.CheckConstraint(
            "(allowed IS TRUE AND decision_code = 'allowed' "
            "AND safe_error_code IS NULL) OR "
            "(allowed IS FALSE AND decision_code = 'denied' "
            "AND safe_error_code IS NULL) OR "
            "(allowed IS FALSE AND decision_code = 'error' "
            "AND safe_error_code IS NOT NULL)",
            name="acl_check_fail_closed",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "acl_check_run_id"],
            ["acl_check_runs.tenant_key", "acl_check_runs.acl_check_run_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "acl_check_entry_id"),
        sa.UniqueConstraint("tenant_key", "acl_check_run_id", "resource_id"),
    )
    op.create_index(
        "ix_acl_check_entries_run_allowed",
        "acl_check_entries",
        ["tenant_key", "acl_check_run_id", "allowed", "resource_id"],
    )

    _create_evidence_immutability_triggers()
    _create_acl_snapshot_triggers()

    op.execute(
        "REVOKE ALL ON TABLE source_sync_state, acl_check_runs, "
        "acl_check_entries FROM PUBLIC"
    )
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE source_sync_state "
        "TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT, UPDATE ON TABLE acl_check_runs TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE acl_check_entries TO gtm_agent_app"
    )

    _assert_pgvector_version_and_exact_search()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM source_revisions
                GROUP BY tenant_key, source_id, source_hash
                HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION
                    'cannot downgrade: duplicate content revisions are not representable in 0004'
                    USING ERRCODE = '55000';
            END IF;
        END
        $$
        """
    )
    _drop_acl_snapshot_triggers()
    _drop_evidence_immutability_triggers()

    op.drop_index("ix_acl_check_entries_run_allowed", table_name="acl_check_entries")
    op.drop_table("acl_check_entries")
    op.drop_index("ix_acl_check_runs_user_epoch", table_name="acl_check_runs")
    op.drop_table("acl_check_runs")
    op.drop_index("ix_source_sync_state_due", table_name="source_sync_state")
    op.drop_table("source_sync_state")

    op.drop_index("ix_chunks_tenant_status_revision", table_name="chunks")
    op.drop_index("ix_chunks_fts_document", table_name="chunks")
    op.drop_constraint(
        op.f("ck_chunks_chunk_untrusted_content"),
        "chunks",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_chunks_chunk_active_citable"),
        "chunks",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_chunks_chunk_spans_array"),
        "chunks",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_chunks_chunk_status"),
        "chunks",
        type_="check",
    )
    op.drop_column("chunks", "fts_document")
    op.drop_column("chunks", "untrusted_content")
    op.drop_column("chunks", "body_lexemes")
    op.drop_column("chunks", "title_lexemes")
    op.drop_column("chunks", "spans")
    op.drop_column("chunks", "heading")
    op.drop_column("chunks", "status")

    op.drop_index(
        "ix_source_revisions_tenant_source_status",
        table_name="source_revisions",
    )
    op.drop_index(
        "ix_source_revisions_tenant_source_hash",
        table_name="source_revisions",
    )
    op.drop_constraint(
        op.f("uq_source_revisions_tenant_key_source_id_source_revision_id"),
        "source_revisions",
        type_="unique",
    )
    op.drop_constraint(
        op.f("uq_source_revisions_tenant_key_source_id_revision_fingerprint"),
        "source_revisions",
        type_="unique",
    )
    op.drop_constraint(
        op.f("ck_source_revisions_source_revision_fingerprint_length"),
        "source_revisions",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_source_revisions_source_revision_status"),
        "source_revisions",
        type_="check",
    )
    op.execute("UPDATE source_revisions SET status = 'deleted' WHERE status = 'stale'")
    op.create_check_constraint(
        op.f("ck_source_revisions_source_revision_status"),
        "source_revisions",
        "status IN ('active', 'deleted', 'forbidden')",
    )
    op.drop_column("source_revisions", "revision_fingerprint")
    op.drop_column("source_revisions", "modified_at")
    op.create_unique_constraint(
        op.f("uq_source_revisions_tenant_key_source_id_source_hash"),
        "source_revisions",
        ["tenant_key", "source_id", "source_hash"],
    )

    op.drop_constraint(
        op.f("uq_sources_tenant_key_connector_name_external_id"),
        "sources",
        type_="unique",
    )
    op.create_unique_constraint(
        op.f("uq_sources_tenant_key_connector_name_external_id_source_locator"),
        "sources",
        ["tenant_key", "connector_name", "external_id", "source_locator"],
    )

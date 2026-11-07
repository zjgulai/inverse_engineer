"""Add immutable source-failure, output-membership and dossier integrity facts.

Revision ID: 0017_m1a_dossier_integrity
Revises: 0016_m1a_evidence_integrity
Create Date: 2026-08-13
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0017_m1a_dossier_integrity"
down_revision: str | None = "0016_m1a_evidence_integrity"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
NOW = sa.text("now()")


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _create_source_failure_table() -> None:
    op.create_table(
        "research_source_failures",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("source_failure_id", UUID, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("source_id", UUID, nullable=False),
        sa.Column("source_locator", sa.String(2048), nullable=False),
        sa.Column("connector_name", sa.String(128), nullable=False),
        sa.Column("code", sa.String(32), nullable=False),
        sa.Column("detail", sa.String(4096), nullable=False),
        sa.Column("failed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "evidence_bundle_version > 0",
            name="research_source_failure_bundle_version_positive",
        ),
        sa.CheckConstraint(
            "code IN ('SOURCE_UNAVAILABLE', 'FORBIDDEN', 'EMPTY', 'NETWORK')",
            name="research_source_failure_code",
        ),
        sa.CheckConstraint(
            "btrim(source_locator) <> '' "
            "AND btrim(connector_name) <> '' "
            "AND btrim(code) <> '' "
            "AND btrim(detail) <> ''",
            name="research_source_failure_text_nonempty",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "evidence_bundle_version"],
            [
                "research_evidence_bundle_versions.tenant_key",
                "research_evidence_bundle_versions.task_id",
                "research_evidence_bundle_versions.evidence_bundle_version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "source_failure_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "task_id",
            "evidence_bundle_version",
            "source_id",
            name="uq_research_source_failure_task_bundle_source",
        ),
    )


def _create_worker_output_commit_manifest_table() -> None:
    membership_keys = (
        "observation_ids",
        "claim_ids",
        "claim_evidence_ids",
        "metric_request_ids",
        "metric_operand_keys",
        "gap_ids",
        "contradiction_ids",
    )
    membership_key_array = "ARRAY[" + ", ".join(
        f"'{key}'" for key in membership_keys
    ) + "]"
    membership_array_checks = " AND ".join(
        f"jsonb_typeof(membership_payload->'{key}') = 'array'"
        for key in membership_keys
    )
    op.create_table(
        "worker_output_commit_manifests",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("schema_version", sa.String(64), nullable=False),
        sa.Column("membership_payload", postgresql.JSONB(), nullable=False),
        sa.Column("manifest_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "schema_version = 'worker-output-membership-v1'",
            name="worker_output_manifest_schema_version",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(membership_payload) = 'object' "
            f"AND membership_payload ?& {membership_key_array} "
            f"AND membership_payload - {membership_key_array} = '{{}}'::jsonb "
            f"AND {membership_array_checks}",
            name="worker_output_manifest_payload_shape",
        ),
        sa.CheckConstraint(
            "manifest_hash ~ '^[0-9a-f]{64}$'",
            name="worker_output_manifest_hash_sha256",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "worker_run_id"],
            [
                "worker_output_commits.tenant_key",
                "worker_output_commits.task_id",
                "worker_output_commits.worker_run_id",
            ],
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "worker_run_id"),
    )


def _add_dossier_bundle_foreign_key() -> None:
    op.create_foreign_key(
        "fk_research_dossier_exact_evidence_bundle",
        "research_dossier_versions",
        "research_evidence_bundle_versions",
        ["tenant_key", "task_id", "evidence_bundle_version"],
        ["tenant_key", "task_id", "evidence_bundle_version"],
        ondelete="RESTRICT",
        source_schema="public",
        referent_schema="public",
        postgresql_not_valid=True,
    )
    op.execute(
        "ALTER TABLE public.research_dossier_versions "
        "VALIDATE CONSTRAINT fk_research_dossier_exact_evidence_bundle"
    )


def _create_append_only_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION public.enforce_m1a_source_failure_snapshot()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.sources AS source
                 WHERE source.tenant_key = NEW.tenant_key
                   AND source.source_id = NEW.source_id
                   AND source.source_locator IS NOT DISTINCT FROM NEW.source_locator
                   AND source.connector_name IS NOT DISTINCT FROM NEW.connector_name
            ) THEN
                RAISE EXCEPTION
                    'source failure snapshot does not match exact Source coordinates'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION public.enforce_m1a_source_failure_snapshot() FROM PUBLIC"
    )
    op.execute(
        "CREATE TRIGGER research_source_failures_exact_snapshot "
        "BEFORE INSERT ON public.research_source_failures FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_source_failure_snapshot()"
    )
    op.execute(
        "CREATE TRIGGER research_source_failures_append_only "
        "BEFORE UPDATE OR DELETE ON public.research_source_failures FOR EACH ROW "
        "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
    )
    op.execute(
        "CREATE TRIGGER research_dossier_versions_append_only "
        "BEFORE UPDATE OR DELETE ON public.research_dossier_versions FOR EACH ROW "
        "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
    )
    op.execute(
        "CREATE TRIGGER worker_output_commit_manifests_append_only "
        "BEFORE UPDATE OR DELETE ON public.worker_output_commit_manifests "
        "FOR EACH ROW EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
    )


def _create_worker_output_manifest_completeness_trigger() -> None:
    op.execute(
        """
        CREATE FUNCTION public.reject_late_worker_output_manifest()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF EXISTS (
                SELECT 1
                  FROM public.worker_output_commits AS output_commit
                 WHERE output_commit.tenant_key = NEW.tenant_key
                   AND output_commit.task_id = NEW.task_id
                   AND output_commit.worker_run_id = NEW.worker_run_id
            ) THEN
                RAISE EXCEPTION
                    'worker output manifest cannot authenticate an existing commit'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.reject_late_worker_output_manifest() FROM PUBLIC"
    )
    op.execute(
        "CREATE TRIGGER worker_output_commit_manifests_no_late_binding "
        "BEFORE INSERT ON public.worker_output_commit_manifests FOR EACH ROW "
        "EXECUTE FUNCTION public.reject_late_worker_output_manifest()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_output_commit_manifest()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.worker_output_commit_manifests AS manifest
                 WHERE manifest.tenant_key = NEW.tenant_key
                   AND manifest.task_id = NEW.task_id
                   AND manifest.worker_run_id = NEW.worker_run_id
            ) THEN
                RAISE EXCEPTION
                    'worker output commit requires exact membership manifest'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NULL;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_output_commit_manifest() FROM PUBLIC"
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER worker_output_commit_manifest_required "
        "AFTER INSERT ON public.worker_output_commits "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_output_commit_manifest()"
    )


def _revoke_table_and_column_privileges(table_name: str) -> None:
    bind = op.get_bind()
    preparer = bind.dialect.identifier_preparer
    quoted_table = preparer.quote(table_name)
    columns = tuple(
        str(column_name)
        for column_name in bind.execute(
            sa.text(
                "SELECT attribute.attname FROM pg_attribute AS attribute "
                "WHERE attribute.attrelid = CAST(:table_name AS regclass) "
                "AND attribute.attnum > 0 AND NOT attribute.attisdropped "
                "ORDER BY attribute.attnum"
            ),
            {"table_name": table_name},
        ).scalars()
    )
    quoted_columns = ", ".join(preparer.quote(column_name) for column_name in columns)
    for role_name in ("gtm_agent_app", "PUBLIC"):
        op.execute(
            "REVOKE ALL PRIVILEGES "
            f"({quoted_columns}) ON TABLE {quoted_table} FROM {role_name} CASCADE"
        )
        op.execute(
            f"REVOKE ALL PRIVILEGES ON TABLE {quoted_table} FROM {role_name} CASCADE"
        )


def _canonicalize_permissions() -> None:
    for table_name in (
        "research_source_failures",
        "research_dossier_versions",
        "worker_output_commit_manifests",
    ):
        _revoke_table_and_column_privileges(table_name)
    op.execute("REVOKE ALL ON TABLE public.research_source_failures FROM PUBLIC")
    op.execute("REVOKE ALL ON TABLE public.research_dossier_versions FROM PUBLIC")
    op.execute(
        "REVOKE ALL ON TABLE public.worker_output_commit_manifests FROM PUBLIC"
    )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE public.research_source_failures TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE public.research_dossier_versions "
        "TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE public.worker_output_commit_manifests "
        "TO gtm_agent_app"
    )


def _assert_downgrade_safe() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM public.worker_output_commit_manifests)
               OR EXISTS (SELECT 1 FROM public.research_source_failures)
               OR EXISTS (SELECT 1 FROM public.research_dossier_versions) THEN
                RAISE EXCEPTION
                    '0017 downgrade refused: dossier facts require forward fix'
                    USING ERRCODE = '55000';
            END IF;
        END;
        $$
        """
    )


def upgrade() -> None:
    _create_source_failure_table()
    _create_worker_output_commit_manifest_table()
    _add_dossier_bundle_foreign_key()
    _create_append_only_triggers()
    _create_worker_output_manifest_completeness_trigger()
    _canonicalize_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    _assert_downgrade_safe()
    op.execute(
        "REVOKE ALL ON TABLE public.worker_output_commit_manifests "
        "FROM gtm_agent_app"
    )
    op.execute(
        "REVOKE ALL ON TABLE public.research_source_failures FROM gtm_agent_app"
    )
    op.execute(
        "DROP TRIGGER research_dossier_versions_append_only "
        "ON public.research_dossier_versions"
    )
    op.execute(
        "DROP TRIGGER research_source_failures_append_only "
        "ON public.research_source_failures"
    )
    op.execute(
        "DROP TRIGGER research_source_failures_exact_snapshot "
        "ON public.research_source_failures"
    )
    op.execute(
        "DROP TRIGGER worker_output_commit_manifest_required "
        "ON public.worker_output_commits"
    )
    op.execute(
        "DROP TRIGGER worker_output_commit_manifests_append_only "
        "ON public.worker_output_commit_manifests"
    )
    op.execute(
        "DROP TRIGGER worker_output_commit_manifests_no_late_binding "
        "ON public.worker_output_commit_manifests"
    )
    op.execute("DROP FUNCTION public.enforce_worker_output_commit_manifest()")
    op.execute("DROP FUNCTION public.reject_late_worker_output_manifest()")
    op.execute("DROP FUNCTION public.enforce_m1a_source_failure_snapshot()")
    op.drop_constraint(
        "fk_research_dossier_exact_evidence_bundle",
        "research_dossier_versions",
        type_="foreignkey",
    )
    op.execute("DROP TABLE worker_output_commit_manifests")
    op.execute("DROP TABLE research_source_failures")

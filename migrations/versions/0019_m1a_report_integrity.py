"""Add immutable report version lineage and state events.

Revision ID: 0019_m1a_report_integrity
Revises: 0018_m1a_worker_execution
Create Date: 2026-08-14
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0019_m1a_report_integrity"
down_revision: str | None = "0018_m1a_worker_execution"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
NOW = sa.text("now()")

_LINEAGE_TABLES = (
    "report_version_manifests",
    "report_version_claims",
    "report_version_evidence",
    "report_version_state_events",
)

_APPEND_ONLY_TRIGGERS = (
    ("report_version_manifests", "report_version_manifests_append_only"),
    ("report_version_claims", "report_version_claims_append_only"),
    ("report_version_evidence", "report_version_evidence_append_only"),
    ("report_version_state_events", "report_version_state_events_append_only"),
)

_REPORT_INTEGRITY_PREFLIGHT_SQL = """
DO $$
BEGIN
    IF to_regclass('public.report_version_manifests') IS NOT NULL
       OR to_regclass('public.report_version_claims') IS NOT NULL
       OR to_regclass('public.report_version_evidence') IS NOT NULL
       OR to_regclass('public.report_version_state_events') IS NOT NULL THEN
        RAISE EXCEPTION
            '0019 requires manual resolution of pre-existing report lineage objects'
            USING ERRCODE = '55000';
    END IF;
    RAISE NOTICE
        '0019 preflight: % report_versions rows stay LEGACY_NOT_REVALIDATED '
        '(no lineage will be fabricated)',
        (SELECT count(*) FROM public.report_versions);
END;
$$
"""

_REPORT_LINEAGE_BINDING_GUARD_SQL = """
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM public.report_version_manifests AS manifest
         WHERE NOT EXISTS (
             SELECT 1
               FROM public.report_versions AS version
              WHERE version.tenant_key = manifest.tenant_key
                AND version.report_id = manifest.report_id
                AND version.version = manifest.report_version
         )
    ) OR EXISTS (
        SELECT 1
          FROM public.report_version_claims AS claim
         WHERE NOT EXISTS (
             SELECT 1
               FROM public.report_versions AS version
              WHERE version.tenant_key = claim.tenant_key
                AND version.report_id = claim.report_id
                AND version.version = claim.report_version
         )
    ) OR EXISTS (
        SELECT 1
          FROM public.report_version_evidence AS evidence
         WHERE NOT EXISTS (
             SELECT 1
               FROM public.report_versions AS version
              WHERE version.tenant_key = evidence.tenant_key
                AND version.report_id = evidence.report_id
                AND version.version = evidence.report_version
         )
    ) OR EXISTS (
        SELECT 1
          FROM public.report_version_state_events AS event
         WHERE NOT EXISTS (
             SELECT 1
               FROM public.report_versions AS version
              WHERE version.tenant_key = event.tenant_key
                AND version.report_id = event.report_id
                AND version.version = event.report_version
         )
    ) THEN
        RAISE EXCEPTION
            '0019 requires manual resolution of report lineage without a report version'
            USING ERRCODE = '55000';
    END IF;
END;
$$
"""


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _create_report_version_manifests() -> None:
    op.create_table(
        "report_version_manifests",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("report_version", sa.Integer(), nullable=False),
        sa.Column("bundle_hash", sa.String(64), nullable=False),
        sa.Column("rendered_manifest_hash", sa.String(64), nullable=False),
        sa.Column("executive_summary", sa.Text(), nullable=False),
        sa.Column("dossier_id", UUID, nullable=False),
        sa.Column("dossier_revision", sa.Integer(), nullable=False),
        sa.Column("contract_revision", sa.Integer(), nullable=False),
        sa.Column("generated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "report_version > 0",
            name="report_version_manifest_version_positive",
        ),
        sa.CheckConstraint(
            "bundle_hash ~ '^[0-9a-f]{64}$'",
            name="report_version_manifest_bundle_hash_sha256",
        ),
        sa.CheckConstraint(
            "rendered_manifest_hash ~ '^[0-9a-f]{64}$'",
            name="report_version_manifest_rendered_hash_sha256",
        ),
        sa.CheckConstraint(
            "btrim(executive_summary) <> ''",
            name="report_version_manifest_summary_nonempty",
        ),
        sa.CheckConstraint(
            "dossier_revision > 0 AND contract_revision > 0",
            name="report_version_manifest_revision_positive",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "report_id", "report_version"),
    )


def _create_report_version_claims() -> None:
    op.create_table(
        "report_version_claims",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("report_version", sa.Integer(), nullable=False),
        sa.Column("claim_id", UUID, nullable=False),
        sa.Column("section", sa.Text(), nullable=False),
        sa.Column("claim_order", sa.Integer(), nullable=False),
        sa.Column("is_executive", sa.Boolean(), nullable=False),
        sa.CheckConstraint(
            "report_version > 0",
            name="report_version_claim_version_positive",
        ),
        sa.CheckConstraint(
            "btrim(section) <> ''",
            name="report_version_claim_section_nonempty",
        ),
        sa.CheckConstraint(
            "claim_order >= 0",
            name="report_version_claim_order_nonnegative",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "claim_id"],
            ["claims.tenant_key", "claims.claim_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "report_id", "report_version", "claim_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "report_id",
            "report_version",
            "section",
            "claim_order",
            name="uq_report_version_claim_order",
        ),
    )


def _create_report_version_evidence() -> None:
    op.create_table(
        "report_version_evidence",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("report_version", sa.Integer(), nullable=False),
        sa.Column("claim_evidence_id", UUID, nullable=False),
        sa.Column("claim_id", UUID, nullable=False),
        sa.Column("chunk_id", UUID, nullable=False),
        sa.Column("source_id", UUID, nullable=False),
        sa.Column("source_revision_id", UUID, nullable=False),
        sa.Column("resource_id", UUID, nullable=True),
        sa.Column("root_source_id", UUID, nullable=False),
        sa.CheckConstraint(
            "report_version > 0",
            name="report_version_evidence_version_positive",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version", "claim_id"],
            [
                "report_version_claims.tenant_key",
                "report_version_claims.report_id",
                "report_version_claims.report_version",
                "report_version_claims.claim_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "claim_evidence_id"],
            ["claim_evidence.tenant_key", "claim_evidence.claim_evidence_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "chunk_id", "source_revision_id"],
            ["chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id", "source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "report_id", "report_version", "claim_evidence_id"),
    )


def _create_report_version_state_events() -> None:
    op.create_table(
        "report_version_state_events",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column(
            "state_event_id",
            UUID,
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("report_version", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("reason_code", sa.String(128), nullable=False),
        sa.Column("source_id", UUID, nullable=True),
        sa.Column("source_revision_id", UUID, nullable=True),
        sa.Column("superseding_report_id", UUID, nullable=True),
        sa.Column("superseding_report_version", sa.Integer(), nullable=True),
        sa.Column("idempotency_key", sa.String(255), nullable=False),
        sa.Column("correlation_id", UUID, nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "report_version > 0",
            name="report_version_state_event_version_positive",
        ),
        sa.CheckConstraint(
            "state IN ('stale', 'superseded')",
            name="report_version_state_event_state",
        ),
        sa.CheckConstraint(
            "btrim(reason_code) <> ''",
            name="report_version_state_event_reason_nonempty",
        ),
        sa.CheckConstraint(
            "(state = 'superseded' AND superseding_report_id IS NOT NULL "
            "AND superseding_report_version IS NOT NULL "
            "AND superseding_report_version > 0) OR "
            "(state <> 'superseded' AND superseding_report_id IS NULL "
            "AND superseding_report_version IS NULL)",
            name="report_version_state_event_superseding_consistency",
        ),
        sa.CheckConstraint(
            "superseding_report_id IS DISTINCT FROM report_id "
            "OR superseding_report_version > report_version",
            name="report_version_state_event_superseding_version_later",
        ),
        sa.CheckConstraint(
            "(source_id IS NULL AND source_revision_id IS NULL) OR "
            "(source_id IS NOT NULL AND source_revision_id IS NOT NULL)",
            name="report_version_state_event_source_pair",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "superseding_report_id", "superseding_report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id", "source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "state_event_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "idempotency_key",
            name="uq_report_version_state_event_idempotency",
        ),
    )


def _create_report_lineage_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION public.enforce_report_version_evidence_exact_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.reports AS report
                  JOIN public.claims AS claim
                    ON claim.tenant_key = report.tenant_key
                   AND claim.task_id = report.task_id
                 WHERE report.tenant_key = NEW.tenant_key
                   AND report.report_id = NEW.report_id
                   AND claim.claim_id = NEW.claim_id
            ) THEN
                RAISE EXCEPTION 'report evidence claim is outside the report task'
                    USING ERRCODE = '55000';
            END IF;
            IF NOT EXISTS (
                SELECT 1
                  FROM public.claim_evidence AS link
                 WHERE link.tenant_key = NEW.tenant_key
                   AND link.claim_evidence_id = NEW.claim_evidence_id
                   AND link.claim_id = NEW.claim_id
                   AND link.chunk_id = NEW.chunk_id
                   AND link.root_source_id = NEW.root_source_id
            ) THEN
                RAISE EXCEPTION 'report evidence does not match exact ClaimEvidence material'
                    USING ERRCODE = '55000';
            END IF;
            IF NOT EXISTS (
                SELECT 1
                  FROM public.chunks AS chunk
                  JOIN public.source_revisions AS revision
                    ON revision.tenant_key = chunk.tenant_key
                   AND revision.source_revision_id = chunk.source_revision_id
                 WHERE chunk.tenant_key = NEW.tenant_key
                   AND chunk.chunk_id = NEW.chunk_id
                   AND chunk.source_revision_id = NEW.source_revision_id
                   AND revision.source_id = NEW.source_id
            ) THEN
                RAISE EXCEPTION 'report evidence does not match exact chunk revision lineage'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_report_version_evidence_exact_binding() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER report_version_evidence_exact_binding "
        "BEFORE INSERT ON public.report_version_evidence FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_report_version_evidence_exact_binding()"
    )
    for table_name, trigger_name in _APPEND_ONLY_TRIGGERS:
        op.execute(
            f"CREATE TRIGGER {trigger_name} "
            f"BEFORE UPDATE OR DELETE ON public.{table_name} FOR EACH ROW "
            "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
        )


def _grant_exact_permissions() -> None:
    for table_name in _LINEAGE_TABLES:
        op.execute(
            f"REVOKE ALL ON TABLE public.{table_name} FROM PUBLIC, gtm_agent_app"
        )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE public.report_version_manifests, "
        "public.report_version_claims, public.report_version_evidence, "
        "public.report_version_state_events TO gtm_agent_app"
    )


def upgrade() -> None:
    op.execute(_REPORT_INTEGRITY_PREFLIGHT_SQL)
    _create_report_version_manifests()
    _create_report_version_claims()
    _create_report_version_evidence()
    _create_report_version_state_events()
    _create_report_lineage_triggers()
    op.execute(_REPORT_LINEAGE_BINDING_GUARD_SQL)
    _grant_exact_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    bind = op.get_bind()
    facts = bind.execute(
        sa.text(
            "SELECT "
            "(SELECT count(*) FROM public.report_version_manifests) + "
            "(SELECT count(*) FROM public.report_version_claims) + "
            "(SELECT count(*) FROM public.report_version_evidence) + "
            "(SELECT count(*) FROM public.report_version_state_events)"
        )
    ).scalar_one()
    if int(facts) != 0:
        raise RuntimeError("0019 report lineage facts are nonempty; forward fix is required")
    op.execute(
        "DROP TRIGGER report_version_evidence_exact_binding "
        "ON public.report_version_evidence"
    )
    op.execute("DROP FUNCTION public.enforce_report_version_evidence_exact_binding()")
    for table_name in reversed(_LINEAGE_TABLES):
        op.drop_table(table_name)

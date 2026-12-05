"""M1-B reverse core lineage tables.

Revision ID: 0020_m1b_reverse_core
Revises: 0019_m1a_report_integrity

Creates the append-only Reverse Core lineage (cases, contract revisions,
artifact snapshots, evidence units, capability graph revisions with node/edge
tables, methodology revisions, workflow revisions, evaluation runs, expert
lesson status timelines and skill releases). App-role grants are SELECT/INSERT
only; UPDATE/DELETE are rejected by the shared append-only trigger from 0016.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql as pg

revision: str = "0020_m1b_reverse_core"
down_revision: str | None = "0019_m1a_report_integrity"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CASE_COLUMNS = (
    sa.Column("tenant_key", sa.String(128), nullable=False),
    sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
    sa.Column("title", sa.Text(), nullable=False),
    sa.Column(
        "created_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("now()"),
    ),
    sa.PrimaryKeyConstraint("tenant_key", "case_id", name="reverse_cases_pk"),
)

_CASE_FK = sa.ForeignKeyConstraint(
    ["tenant_key", "case_id"],
    ["reverse_cases.tenant_key", "reverse_cases.case_id"],
    name="reverse_lineage_case_fk",
)

_SNAPSHOT_FK = sa.ForeignKeyConstraint(
    ["tenant_key", "case_id", "artifact_snapshot_id"],
    [
        "reverse_artifact_snapshots.tenant_key",
        "reverse_artifact_snapshots.case_id",
        "reverse_artifact_snapshots.artifact_snapshot_id",
    ],
    name="reverse_evidence_snapshot_fk",
)

_GRAPH_FK = sa.ForeignKeyConstraint(
    ["tenant_key", "case_id", "graph_revision"],
    [
        "reverse_capability_graph_revisions.tenant_key",
        "reverse_capability_graph_revisions.case_id",
        "reverse_capability_graph_revisions.graph_revision",
    ],
    name="reverse_graph_child_fk",
)

_APPEND_ONLY_TABLES = (
    "reverse_cases",
    "reverse_contract_revisions",
    "reverse_artifact_snapshots",
    "reverse_evidence_units",
    "reverse_capability_graph_revisions",
    "reverse_capability_nodes",
    "reverse_capability_edges",
    "reverse_methodology_revisions",
    "reverse_workflow_revisions",
    "reverse_evaluation_runs",
    "reverse_expert_lessons",
    "reverse_skill_releases",
)


def _create_reverse_cases() -> None:
    op.create_table("reverse_cases", *_CASE_COLUMNS)


def _create_reverse_contract_revisions() -> None:
    op.create_table(
        "reverse_contract_revisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("contract_revision", sa.Integer(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.Column("approved_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "expert_approver_user_id",
            pg.UUID(as_uuid=True),
            nullable=False,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.CheckConstraint(
            "contract_revision >= 1", name="reverse_contract_revision_positive"
        ),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key", "case_id", "contract_revision", name="reverse_contract_revisions_pk"
        ),
    )


def _create_reverse_artifact_snapshots() -> None:
    op.create_table(
        "reverse_artifact_snapshots",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("artifact_snapshot_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("content_sha256", sa.String(64), nullable=False),
        sa.Column("artifact_format", sa.Text(), nullable=False),
        sa.Column("size_bytes", sa.Integer(), nullable=False),
        sa.Column("native_revision", sa.Text(), nullable=False),
        sa.Column("captured_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_locator", sa.Text(), nullable=False),
        sa.Column("permission_snapshot_id", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("license_classification", sa.Text(), nullable=False),
        sa.Column("retention_class", sa.Text(), nullable=False),
        sa.Column("sharing_level", sa.Text(), nullable=False),
        sa.Column("trust_level", sa.Text(), nullable=False),
        sa.Column("sensitivity_level", sa.Text(), nullable=False),
        sa.Column("untrusted_content", sa.Boolean(), nullable=False),
        sa.Column("object_storage_key", sa.Text(), nullable=False),
        sa.Column("parser_name", sa.Text(), nullable=False),
        sa.Column("parser_version", sa.Text(), nullable=False),
        sa.Column("parser_schema_version", sa.Text(), nullable=False),
        sa.CheckConstraint("size_bytes > 0", name="reverse_snapshot_size_positive"),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "artifact_snapshot_id",
            name="reverse_artifact_snapshots_pk",
        ),
        sa.UniqueConstraint(
            "tenant_key",
            "case_id",
            "content_sha256",
            "native_revision",
            name="reverse_snapshot_content_native_revision_identity",
        ),
    )


def _create_reverse_evidence_units() -> None:
    op.create_table(
        "reverse_evidence_units",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("evidence_unit_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("artifact_snapshot_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("span_kind", sa.Text(), nullable=False),
        sa.Column("span_payload", pg.JSONB(), nullable=False),
        sa.Column("span_content_sha256", sa.String(64), nullable=False),
        sa.Column("normalized_content", sa.Text(), nullable=True),
        sa.Column("controlled_reference", sa.Text(), nullable=True),
        sa.Column("evidence_kind", sa.Text(), nullable=False),
        sa.Column("epistemic_status", sa.Text(), nullable=False),
        sa.Column("trust_level", sa.Text(), nullable=False),
        sa.Column("lineage", pg.ARRAY(pg.UUID(as_uuid=True)), nullable=False),
        sa.CheckConstraint(
            "epistemic_status IN ('observed', 'inferred')",
            name="reverse_evidence_epistemic_status",
        ),
        sa.CheckConstraint(
            "normalized_content IS NOT NULL OR controlled_reference IS NOT NULL",
            name="reverse_evidence_content_or_reference",
        ),
        _SNAPSHOT_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "evidence_unit_id",
            "artifact_snapshot_id",
            name="reverse_evidence_units_pk",
        ),
    )


def _create_reverse_capability_graph_revisions() -> None:
    op.create_table(
        "reverse_capability_graph_revisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("graph_revision", sa.Integer(), nullable=False),
        sa.Column("lineage_kind", sa.Text(), nullable=False),
        sa.Column("projection", pg.JSONB(), nullable=False),
        sa.Column("projection_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint("graph_revision >= 1", name="reverse_graph_revision_positive"),
        sa.CheckConstraint(
            "lineage_kind IN ('as_is', 'improved')", name="reverse_graph_lineage_kind"
        ),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key", "case_id", "graph_revision", name="reverse_capability_graph_pk"
        ),
    )


def _create_reverse_capability_nodes() -> None:
    op.create_table(
        "reverse_capability_nodes",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("graph_revision", sa.Integer(), nullable=False),
        sa.Column("node_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        _GRAPH_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "graph_revision",
            "node_id",
            name="reverse_capability_nodes_pk",
        ),
    )


def _create_reverse_capability_edges() -> None:
    op.create_table(
        "reverse_capability_edges",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("graph_revision", sa.Integer(), nullable=False),
        sa.Column("edge_ordinal", sa.Integer(), nullable=False),
        sa.Column("source_node_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("target_node_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("edge_type", sa.Text(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        _GRAPH_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "graph_revision",
            "edge_ordinal",
            name="reverse_capability_edges_pk",
        ),
    )


def _create_reverse_methodology_revisions() -> None:
    op.create_table(
        "reverse_methodology_revisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("methodology_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint("revision >= 1", name="reverse_methodology_revision_positive"),
        sa.CheckConstraint(
            "status IN ('candidate', 'verified', 'promoted', 'deprecated')",
            name="reverse_methodology_status",
        ),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "methodology_id",
            "revision",
            name="reverse_methodology_revisions_pk",
        ),
    )


def _create_reverse_workflow_revisions() -> None:
    op.create_table(
        "reverse_workflow_revisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("workflow_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint("revision >= 1", name="reverse_workflow_revision_positive"),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "workflow_id",
            "revision",
            name="reverse_workflow_revisions_pk",
        ),
    )


def _create_reverse_evaluation_runs() -> None:
    op.create_table(
        "reverse_evaluation_runs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("evaluation_run_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("evaluation_type", sa.Text(), nullable=False),
        sa.Column("release_allowed", sa.Boolean(), nullable=False),
        sa.Column("weighted_total", sa.Numeric(12, 4), nullable=True),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint(
            "weighted_total IS NULL OR (weighted_total >= 0 AND weighted_total <= 100)",
            name="reverse_evaluation_total_range",
        ),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "evaluation_run_id",
            name="reverse_evaluation_runs_pk",
        ),
    )


def _create_reverse_expert_lessons() -> None:
    op.create_table(
        "reverse_expert_lessons",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("lesson_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("status_seq", sa.Integer(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint("status_seq >= 0", name="reverse_lesson_status_seq_positive"),
        sa.CheckConstraint(
            "status IN ('candidate', 'verified', 'promoted', 'deprecated')",
            name="reverse_lesson_status",
        ),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key",
            "case_id",
            "lesson_id",
            "status_seq",
            name="reverse_expert_lessons_pk",
        ),
    )
    op.create_index(
        "reverse_expert_lessons_latest",
        "reverse_expert_lessons",
        ["tenant_key", "case_id", "lesson_id", "status_seq"],
        unique=True,
    )


def _create_reverse_skill_releases() -> None:
    op.create_table(
        "reverse_skill_releases",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("case_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("release_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("version", sa.Text(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        _CASE_FK,
        sa.PrimaryKeyConstraint(
            "tenant_key", "case_id", "release_id", name="reverse_skill_releases_pk"
        ),
    )


def _attach_append_only_triggers() -> None:
    for table_name in _APPEND_ONLY_TABLES:
        op.execute(
            f"CREATE TRIGGER {table_name}_append_only "
            f"BEFORE UPDATE OR DELETE ON public.{table_name} FOR EACH ROW "
            "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
        )


def _grant_exact_permissions() -> None:
    for table_name in _APPEND_ONLY_TABLES:
        op.execute(f"REVOKE ALL ON TABLE public.{table_name} FROM PUBLIC, gtm_agent_app")
    op.execute(
        "GRANT SELECT, INSERT ON TABLE "
        + ", ".join(f"public.{name}" for name in _APPEND_ONLY_TABLES)
        + " TO gtm_agent_app"
    )


def upgrade() -> None:
    _create_reverse_cases()
    _create_reverse_contract_revisions()
    _create_reverse_artifact_snapshots()
    _create_reverse_evidence_units()
    _create_reverse_capability_graph_revisions()
    _create_reverse_capability_nodes()
    _create_reverse_capability_edges()
    _create_reverse_methodology_revisions()
    _create_reverse_workflow_revisions()
    _create_reverse_evaluation_runs()
    _create_reverse_expert_lessons()
    _create_reverse_skill_releases()
    _attach_append_only_triggers()
    _grant_exact_permissions()


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS public.reverse_expert_lessons_latest")
    for table_name in reversed(_APPEND_ONLY_TABLES):
        op.drop_table(table_name)

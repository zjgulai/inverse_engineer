"""Reverse Core persistence models (M1-B plan B2, spec §6).

Append-only lineage rows; the canonical contracts live in app/reverse_core and
are stored as sealed jsonb payloads plus query-facing columns.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base
from app.db.models.identity import UUID_DEFAULT


class ReverseCase(Base):
    """Stable aggregate identity; current contract revision resolves as max revision."""

    __tablename__ = "reverse_cases"
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ReverseContractRevision(Base):
    __tablename__ = "reverse_contract_revisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        CheckConstraint("contract_revision >= 1", name="reverse_contract_revision_positive"),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    contract_revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    approved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expert_approver_user_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), nullable=False, server_default=UUID_DEFAULT
    )


class ReverseArtifactSnapshot(Base):
    __tablename__ = "reverse_artifact_snapshots"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        UniqueConstraint(
            "tenant_key",
            "case_id",
            "content_sha256",
            "native_revision",
            name="reverse_snapshot_content_native_revision_identity",
        ),
        CheckConstraint("size_bytes > 0", name="reverse_snapshot_size_positive"),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    artifact_snapshot_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    content_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    artifact_format: Mapped[str] = mapped_column(Text, nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    native_revision: Mapped[str] = mapped_column(Text, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_locator: Mapped[str] = mapped_column(Text, nullable=False)
    permission_snapshot_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    license_classification: Mapped[str] = mapped_column(Text, nullable=False)
    retention_class: Mapped[str] = mapped_column(Text, nullable=False)
    sharing_level: Mapped[str] = mapped_column(Text, nullable=False)
    trust_level: Mapped[str] = mapped_column(Text, nullable=False)
    sensitivity_level: Mapped[str] = mapped_column(Text, nullable=False)
    untrusted_content: Mapped[bool] = mapped_column(Boolean, nullable=False)
    object_storage_key: Mapped[str] = mapped_column(Text, nullable=False)
    parser_name: Mapped[str] = mapped_column(Text, nullable=False)
    parser_version: Mapped[str] = mapped_column(Text, nullable=False)
    parser_schema_version: Mapped[str] = mapped_column(Text, nullable=False)


class ReverseEvidenceUnit(Base):
    __tablename__ = "reverse_evidence_units"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id", "artifact_snapshot_id"],
            [
                "reverse_artifact_snapshots.tenant_key",
                "reverse_artifact_snapshots.case_id",
                "reverse_artifact_snapshots.artifact_snapshot_id",
            ],
        ),
        CheckConstraint(
            "epistemic_status IN ('observed', 'inferred')",
            name="reverse_evidence_epistemic_status",
        ),
        CheckConstraint(
            "normalized_content IS NOT NULL OR controlled_reference IS NOT NULL",
            name="reverse_evidence_content_or_reference",
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    evidence_unit_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    artifact_snapshot_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    span_kind: Mapped[str] = mapped_column(Text, nullable=False)
    span_payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    span_content_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    normalized_content: Mapped[str | None] = mapped_column(Text)
    controlled_reference: Mapped[str | None] = mapped_column(Text)
    evidence_kind: Mapped[str] = mapped_column(Text, nullable=False)
    epistemic_status: Mapped[str] = mapped_column(Text, nullable=False)
    trust_level: Mapped[str] = mapped_column(Text, nullable=False)
    lineage: Mapped[list[UUID]] = mapped_column(ARRAY(PGUUID(as_uuid=True)), nullable=False)


class ReverseCapabilityGraphRevision(Base):
    __tablename__ = "reverse_capability_graph_revisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        CheckConstraint("graph_revision >= 1", name="reverse_graph_revision_positive"),
        CheckConstraint(
            "lineage_kind IN ('as_is', 'improved')", name="reverse_graph_lineage_kind"
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    graph_revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    lineage_kind: Mapped[str] = mapped_column(Text, nullable=False)
    projection: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    projection_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class ReverseCapabilityNode(Base):
    __tablename__ = "reverse_capability_nodes"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id", "graph_revision"],
            [
                "reverse_capability_graph_revisions.tenant_key",
                "reverse_capability_graph_revisions.case_id",
                "reverse_capability_graph_revisions.graph_revision",
            ],
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    graph_revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    node_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)


class ReverseCapabilityEdge(Base):
    __tablename__ = "reverse_capability_edges"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id", "graph_revision"],
            [
                "reverse_capability_graph_revisions.tenant_key",
                "reverse_capability_graph_revisions.case_id",
                "reverse_capability_graph_revisions.graph_revision",
            ],
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    graph_revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    edge_ordinal: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_node_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    target_node_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    edge_type: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)


class ReverseMethodologyRevision(Base):
    __tablename__ = "reverse_methodology_revisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        CheckConstraint("revision >= 1", name="reverse_methodology_revision_positive"),
        CheckConstraint(
            "status IN ('candidate', 'verified', 'promoted', 'deprecated')",
            name="reverse_methodology_status",
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    methodology_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class ReverseWorkflowRevision(Base):
    __tablename__ = "reverse_workflow_revisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        CheckConstraint("revision >= 1", name="reverse_workflow_revision_positive"),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    workflow_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class ReverseEvaluationRun(Base):
    __tablename__ = "reverse_evaluation_runs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        CheckConstraint(
            "weighted_total IS NULL OR (weighted_total >= 0 AND weighted_total <= 100)",
            name="reverse_evaluation_total_range",
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    evaluation_run_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    evaluation_type: Mapped[str] = mapped_column(Text, nullable=False)
    release_allowed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    weighted_total: Mapped[float | None] = mapped_column(Numeric(12, 4))
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class ReverseExpertLesson(Base):
    """Status timeline rows; latest status_seq per lesson is the current status."""

    __tablename__ = "reverse_expert_lessons"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
        CheckConstraint("status_seq >= 0", name="reverse_lesson_status_seq_positive"),
        CheckConstraint(
            "status IN ('candidate', 'verified', 'promoted', 'deprecated')",
            name="reverse_lesson_status",
        ),
        Index(
            "reverse_expert_lessons_latest",
            "tenant_key",
            "case_id",
            "lesson_id",
            "status_seq",
            unique=True,
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    lesson_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    status_seq: Mapped[int] = mapped_column(Integer, primary_key=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class ReverseSkillRelease(Base):
    __tablename__ = "reverse_skill_releases"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "case_id"],
            ["reverse_cases.tenant_key", "reverse_cases.case_id"],
        ),
    )
    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    case_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    release_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    version: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin
from app.db.models.identity import UUID_DEFAULT


class Report(TimestampMixin, Base):
    __tablename__ = "reports"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "task_id"),
        CheckConstraint(
            "status IN ('draft', 'ready', 'partial', 'failed', 'stale')",
            name="report_status",
        ),
        CheckConstraint("current_version >= 0", name="report_current_version"),
        CheckConstraint("row_version >= 1", name="report_row_version"),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    report_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    task_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    title: Mapped[str] = mapped_column(String(512), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="draft")
    current_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    row_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))


class ReportVersion(Base):
    __tablename__ = "report_versions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "report_id"],
            ["reports.tenant_key", "reports.report_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "report_id", "version"),
        CheckConstraint("version > 0", name="report_version_positive"),
        CheckConstraint("char_length(content_hash) = 64", name="report_content_hash_length"),
        CheckConstraint(
            "status IN ('draft', 'ready', 'partial', 'failed', 'stale')",
            name="report_version_status",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    report_version_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    artifact_key: Mapped[str] = mapped_column(String(2048), nullable=False)
    media_type: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    summary: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ReportGrant(Base):
    __tablename__ = "report_grants"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "report_id"],
            ["reports.tenant_key", "reports.report_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "report_id", "principal_id", "scope"),
        CheckConstraint("scope IN ('metadata', 'content')", name="report_grant_scope"),
        CheckConstraint("acl_epoch_at_issue >= 0", name="report_grant_acl_epoch"),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    grant_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    scope: Mapped[str] = mapped_column(String(32), nullable=False)
    acl_epoch_at_issue: Mapped[int] = mapped_column(Integer, nullable=False)
    granted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ReportAccessToken(Base):
    __tablename__ = "report_access_tokens"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "grant_id"],
            ["report_grants.tenant_key", "report_grants.grant_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "token_digest"),
        CheckConstraint("report_version > 0", name="report_token_version_positive"),
        CheckConstraint("scope IN ('metadata', 'content')", name="report_token_scope"),
        CheckConstraint(
            "char_length(token_digest) = 64",
            name="report_token_digest_length",
        ),
        CheckConstraint("expires_at > issued_at", name="report_token_expiry"),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    token_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    token_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    pepper_key_id: Mapped[str] = mapped_column(String(128), nullable=False)
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    report_version: Mapped[int] = mapped_column(Integer, nullable=False)
    principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    scope: Mapped[str] = mapped_column(String(32), nullable=False)
    grant_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    acl_epoch_at_issue: Mapped[int] = mapped_column(Integer, nullable=False)
    issued_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ReportVersionManifest(Base):
    __tablename__ = "report_version_manifests"
    __table_args__ = (
        CheckConstraint(
            "report_version > 0",
            name="report_version_manifest_version_positive",
        ),
        CheckConstraint(
            "bundle_hash ~ '^[0-9a-f]{64}$'",
            name="report_version_manifest_bundle_hash_sha256",
        ),
        CheckConstraint(
            "rendered_manifest_hash ~ '^[0-9a-f]{64}$'",
            name="report_version_manifest_rendered_hash_sha256",
        ),
        CheckConstraint(
            "btrim(executive_summary) <> ''",
            name="report_version_manifest_summary_nonempty",
        ),
        CheckConstraint(
            "dossier_revision > 0 AND contract_revision > 0",
            name="report_version_manifest_revision_positive",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    report_version: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    rendered_manifest_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    executive_summary: Mapped[str] = mapped_column(Text, nullable=False)
    dossier_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    dossier_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    contract_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ReportVersionClaim(Base):
    __tablename__ = "report_version_claims"
    __table_args__ = (
        CheckConstraint(
            "report_version > 0",
            name="report_version_claim_version_positive",
        ),
        CheckConstraint(
            "btrim(section) <> ''",
            name="report_version_claim_section_nonempty",
        ),
        CheckConstraint(
            "claim_order >= 0",
            name="report_version_claim_order_nonnegative",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "claim_id"],
            ["claims.tenant_key", "claims.claim_id"],
            ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "tenant_key",
            "report_id",
            "report_version",
            "section",
            "claim_order",
            name="uq_report_version_claim_order",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    report_version: Mapped[int] = mapped_column(Integer, primary_key=True)
    claim_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    section: Mapped[str] = mapped_column(Text, nullable=False)
    claim_order: Mapped[int] = mapped_column(Integer, nullable=False)
    is_executive: Mapped[bool] = mapped_column(Boolean, nullable=False)


class ReportVersionEvidence(Base):
    __tablename__ = "report_version_evidence"
    __table_args__ = (
        CheckConstraint(
            "report_version > 0",
            name="report_version_evidence_version_positive",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version", "claim_id"],
            [
                "report_version_claims.tenant_key",
                "report_version_claims.report_id",
                "report_version_claims.report_version",
                "report_version_claims.claim_id",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "claim_evidence_id"],
            ["claim_evidence.tenant_key", "claim_evidence.claim_evidence_id"],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "chunk_id", "source_revision_id"],
            ["chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "source_id", "source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="RESTRICT",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    report_version: Mapped[int] = mapped_column(Integer, primary_key=True)
    claim_evidence_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    claim_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    chunk_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    source_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    source_revision_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    resource_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    root_source_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)


class ReportVersionStateEvent(Base):
    __tablename__ = "report_version_state_events"
    __table_args__ = (
        CheckConstraint(
            "report_version > 0",
            name="report_version_state_event_version_positive",
        ),
        CheckConstraint(
            "state IN ('stale', 'superseded')",
            name="report_version_state_event_state",
        ),
        CheckConstraint(
            "btrim(reason_code) <> ''",
            name="report_version_state_event_reason_nonempty",
        ),
        CheckConstraint(
            "(state = 'superseded' AND superseding_report_id IS NOT NULL "
            "AND superseding_report_version IS NOT NULL "
            "AND superseding_report_version > 0) OR "
            "(state <> 'superseded' AND superseding_report_id IS NULL "
            "AND superseding_report_version IS NULL)",
            name="report_version_state_event_superseding_consistency",
        ),
        CheckConstraint(
            "superseding_report_id IS DISTINCT FROM report_id "
            "OR superseding_report_version > report_version",
            name="report_version_state_event_superseding_version_later",
        ),
        CheckConstraint(
            "(source_id IS NULL AND source_revision_id IS NULL) OR "
            "(source_id IS NOT NULL AND source_revision_id IS NOT NULL)",
            name="report_version_state_event_source_pair",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "report_id", "report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "superseding_report_id", "superseding_report_version"],
            [
                "report_versions.tenant_key",
                "report_versions.report_id",
                "report_versions.version",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "source_id", "source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
            ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "tenant_key",
            "idempotency_key",
            name="uq_report_version_state_event_idempotency",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    state_event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    report_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    report_version: Mapped[int] = mapped_column(Integer, nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    reason_code: Mapped[str] = mapped_column(String(128), nullable=False)
    source_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    source_revision_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    superseding_report_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    superseding_report_version: Mapped[int | None] = mapped_column(Integer)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False)
    correlation_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

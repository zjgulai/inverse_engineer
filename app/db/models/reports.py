from datetime import datetime
from uuid import UUID

from sqlalchemy import (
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

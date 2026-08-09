from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    ARRAY,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base
from app.db.models.identity import UUID_DEFAULT


class AuditChainHead(Base):
    __tablename__ = "audit_chain_heads"
    __table_args__ = (
        CheckConstraint("last_sequence >= 0", name="audit_chain_sequence"),
        CheckConstraint(
            "(last_sequence = 0 AND last_event_hash IS NULL) "
            "OR (last_sequence > 0 AND last_event_hash IS NOT NULL)",
            name="audit_chain_hash_state",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    last_sequence: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    last_event_hash: Mapped[str | None] = mapped_column(String(64))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class AuditEvent(Base):
    __tablename__ = "audit_events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "actor_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
        ),
        ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
        ),
        ForeignKeyConstraint(
            ["tenant_key", "session_id"],
            ["sessions.tenant_key", "sessions.session_id"],
        ),
        ForeignKeyConstraint(
            ["tenant_key", "model_run_id"],
            ["model_runs.tenant_key", "model_runs.model_run_id"],
        ),
        UniqueConstraint("tenant_key", "tenant_sequence"),
        UniqueConstraint("tenant_key", "event_hash"),
        CheckConstraint("tenant_sequence >= 1", name="audit_event_sequence"),
        CheckConstraint(
            "outcome IN ('allow', 'deny', 'success', 'failure')",
            name="audit_event_outcome",
        ),
        CheckConstraint("char_length(event_hash) = 64", name="audit_event_hash_length"),
        CheckConstraint(
            "prior_event_hash IS NULL OR char_length(prior_event_hash) = 64",
            name="audit_prior_hash_length",
        ),
        Index(
            "ix_audit_events_correlation",
            "tenant_key",
            "correlation_id",
            "tenant_sequence",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    audit_event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    correlation_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), nullable=False, server_default=UUID_DEFAULT
    )
    tenant_sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    prior_event_hash: Mapped[str | None] = mapped_column(String(64))
    event_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    actor_principal_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    action: Mapped[str] = mapped_column(String(255), nullable=False)
    object_type: Mapped[str] = mapped_column(String(128), nullable=False)
    object_id: Mapped[str] = mapped_column(String(512), nullable=False)
    task_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    session_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    model_run_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    prompt_template_version: Mapped[str | None] = mapped_column(String(128))
    input_source_ids: Mapped[list[UUID]] = mapped_column(
        ARRAY(PGUUID(as_uuid=True)), nullable=False, server_default=text("'{}'::uuid[]")
    )
    parameters_summary_hash: Mapped[str | None] = mapped_column(String(64))
    result_hash: Mapped[str | None] = mapped_column(String(64))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    outcome: Mapped[str] = mapped_column(String(32), nullable=False)
    safe_error_code: Mapped[str | None] = mapped_column(String(128))
    canonical_payload: Mapped[str] = mapped_column(Text, nullable=False)
    inserted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

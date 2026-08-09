from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin
from app.db.models.identity import UUID_DEFAULT

TASK_STATES_SQL = (
    "'RECEIVED', 'AWAITING_APPROVAL', 'QUEUED', 'RUNNING', 'VERIFYING', "
    "'COMPLETED', 'CANCELLED', 'PARTIAL', 'FAILED_RETRYABLE', "
    "'FAILED_FINAL', 'STALE'"
)
TASK_KINDS_SQL = "'knowledge_qa', 'deep_research'"
STAGE_STATES_SQL = "'pending', 'running', 'succeeded', 'failed', 'cancelled'"


class Session(TimestampMixin, Base):
    __tablename__ = "sessions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "user_id"],
            ["principals.tenant_key", "principals.principal_id"],
        ),
        UniqueConstraint(
            "tenant_key",
            "chat_id",
            "thread_key",
            "user_id",
            "agent_profile",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    session_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    chat_id: Mapped[str] = mapped_column(String(255), nullable=False)
    thread_key: Mapped[str] = mapped_column(String(255), nullable=False)
    user_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    agent_profile: Mapped[str] = mapped_column(String(128), nullable=False)
    working_context: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    row_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    stale_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SessionDecision(Base):
    __tablename__ = "session_decisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "session_id"],
            ["sessions.tenant_key", "sessions.session_id"],
            ondelete="CASCADE",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    decision_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    session_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    decision_key: Mapped[str] = mapped_column(String(255), nullable=False)
    decision_value: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class InboundEvent(Base):
    __tablename__ = "inbound_events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "actor_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
        ),
        UniqueConstraint("tenant_key", "ingress_event_key", "handler_version"),
        CheckConstraint(
            "event_kind IN ('message', 'card_action', 'document_comment')",
            name="inbound_event_kind",
        ),
        CheckConstraint(
            "status IN ('received', 'accepted', 'duplicate', 'rejected')",
            name="inbound_event_status",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    inbound_event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    correlation_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), nullable=False, server_default=UUID_DEFAULT
    )
    ingress_event_key: Mapped[str] = mapped_column(String(512), nullable=False)
    handler_version: Mapped[str] = mapped_column(String(128), nullable=False)
    event_kind: Mapped[str] = mapped_column(String(64), nullable=False)
    message_id: Mapped[str | None] = mapped_column(String(255))
    actor_principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    chat_id: Mapped[str | None] = mapped_column(String(255))
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="received")
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class ResearchTask(TimestampMixin, Base):
    __tablename__ = "research_tasks"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "session_id"],
            ["sessions.tenant_key", "sessions.session_id"],
        ),
        UniqueConstraint("tenant_key", "ingress_event_key", "task_kind"),
        CheckConstraint(f"state IN ({TASK_STATES_SQL})", name="research_task_state"),
        CheckConstraint(f"task_kind IN ({TASK_KINDS_SQL})", name="research_task_kind"),
        CheckConstraint("row_version >= 1", name="research_task_row_version"),
        CheckConstraint("retry_count >= 0", name="research_task_retry_count"),
        CheckConstraint("max_retries >= 0", name="research_task_max_retries"),
        CheckConstraint(
            "retry_count <= max_retries",
            name="research_task_retry_bounds",
        ),
        CheckConstraint(
            "(state = 'FAILED_RETRYABLE' AND next_retry_at IS NOT NULL) OR "
            "(state <> 'FAILED_RETRYABLE' AND next_retry_at IS NULL)",
            name="research_task_retry_runtime_consistency",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    task_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    correlation_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), nullable=False, server_default=UUID_DEFAULT
    )
    session_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    ingress_event_key: Mapped[str] = mapped_column(String(512), nullable=False)
    task_kind: Mapped[str] = mapped_column(String(64), nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    row_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cancel_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TaskStageRun(Base):
    __tablename__ = "task_stage_runs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "task_id", "stage_name", "stage_revision"),
        UniqueConstraint("stage_run_id", name="uq_task_stage_runs_global_id"),
        CheckConstraint(f"state IN ({STAGE_STATES_SQL})", name="task_stage_state"),
        CheckConstraint("stage_revision >= 1", name="task_stage_revision"),
        CheckConstraint("attempt >= 1", name="task_stage_attempt"),
        CheckConstraint(
            "result_hash IS NULL OR result_hash ~ '^[0-9a-f]{64}$'",
            name="task_stage_result_hash_sha256",
        ),
        CheckConstraint(
            "(state = 'pending' AND retryable = false AND started_at IS NULL "
            "AND finished_at IS NULL AND result_hash IS NULL "
            "AND safe_error_code IS NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND last_heartbeat_at IS NULL AND next_retry_at IS NULL) OR "
            "(state = 'running' AND retryable = false AND started_at IS NOT NULL "
            "AND finished_at IS NULL AND result_hash IS NULL "
            "AND safe_error_code IS NULL AND lease_owner IS NOT NULL "
            "AND lease_generation IS NOT NULL AND lease_expires_at IS NOT NULL "
            "AND last_heartbeat_at IS NOT NULL AND next_retry_at IS NULL "
            "AND lease_expires_at > last_heartbeat_at) OR "
            "(state = 'succeeded' AND retryable = false AND started_at IS NOT NULL "
            "AND finished_at IS NOT NULL AND result_hash IS NOT NULL "
            "AND safe_error_code IS NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND next_retry_at IS NULL) OR "
            "(state = 'failed' AND retryable = true AND started_at IS NOT NULL "
            "AND finished_at IS NOT NULL AND result_hash IS NULL "
            "AND safe_error_code IS NOT NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND next_retry_at IS NOT NULL) OR "
            "(state = 'failed' AND retryable = false AND finished_at IS NOT NULL "
            "AND result_hash IS NULL AND safe_error_code IS NOT NULL "
            "AND lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL AND next_retry_at IS NULL) OR "
            "(state = 'cancelled' AND retryable = false "
            "AND cancel_requested_at IS NOT NULL AND finished_at IS NOT NULL "
            "AND result_hash IS NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND next_retry_at IS NULL)",
            name="task_stage_runtime_consistency",
        ),
        Index(
            "ix_task_stage_runs_recovery",
            "tenant_key",
            "state",
            "lease_expires_at",
            "next_retry_at",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    stage_run_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    task_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    stage_name: Mapped[str] = mapped_column(String(128), nullable=False)
    stage_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    state: Mapped[str] = mapped_column(String(32), nullable=False, server_default="pending")
    retryable: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    cancel_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    result_hash: Mapped[str | None] = mapped_column(String(64))
    safe_error_code: Mapped[str | None] = mapped_column(String(128))
    lease_owner: Mapped[str | None] = mapped_column(String(255))
    lease_generation: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        UniqueConstraint("tenant_key", "idempotency_key"),
        CheckConstraint("publish_attempts >= 0", name="outbox_publish_attempts"),
        CheckConstraint(
            "max_publish_attempts > 0",
            name="outbox_max_publish_attempts_positive",
        ),
        CheckConstraint(
            "publish_attempts <= max_publish_attempts",
            name="outbox_publish_attempt_bounds",
        ),
        CheckConstraint(
            "((lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL) OR "
            "(lease_owner IS NOT NULL AND lease_generation IS NOT NULL "
            "AND lease_expires_at IS NOT NULL AND published_at IS NULL "
            "AND dead_lettered_at IS NULL AND cancelled_at IS NULL)) "
            "AND (dead_lettered_at IS NULL OR "
            "(lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL)) "
            "AND (cancelled_at IS NULL OR "
            "(lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL))",
            name="outbox_runtime_consistency",
        ),
        Index(
            "ix_outbox_events_dispatch",
            "tenant_key",
            "published_at",
            "dead_lettered_at",
            "available_at",
            "lease_expires_at",
        ),
        Index(
            "uq_outbox_logical_runtime_dispatch",
            "tenant_key",
            "aggregate_type",
            "aggregate_id",
            "event_type",
            unique=True,
            postgresql_where=text(
                "event_type IN ('task.stage.dispatch', "
                "'research.work_item.dispatch')"
            ),
        ),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    outbox_event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    correlation_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), nullable=False, server_default=UUID_DEFAULT
    )
    aggregate_type: Mapped[str] = mapped_column(String(128), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(255), nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(512), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    publish_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )
    max_publish_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("8")
    )
    lease_owner: Mapped[str | None] = mapped_column(String(255))
    lease_generation: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_code: Mapped[str | None] = mapped_column(String(128))
    dead_lettered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

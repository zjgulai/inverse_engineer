from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pgvector.sqlalchemy import VECTOR
from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    CheckConstraint,
    Computed,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, TSVECTOR
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin
from app.db.models.identity import UUID_DEFAULT


class Source(TimestampMixin, Base):
    __tablename__ = "sources"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
        ),
        ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
        ),
        UniqueConstraint("tenant_key", "connector_name", "external_id"),
        CheckConstraint("source_tier IN ('T0', 'T1', 'T2', 'T3', 'T4')", name="source_tier"),
        CheckConstraint(
            "status IN ('active', 'deleted', 'forbidden')",
            name="source_status",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    source_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    connector_name: Mapped[str] = mapped_column(String(128), nullable=False)
    external_id: Mapped[str] = mapped_column(String(512), nullable=False)
    source_locator: Mapped[str] = mapped_column(String(2048), nullable=False)
    source_tier: Mapped[str] = mapped_column(String(8), nullable=False)
    resource_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    root_source_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="active")
    acl_lineage: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )


class SourceRevision(Base):
    __tablename__ = "source_revisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "source_id", "revision_fingerprint"),
        UniqueConstraint("tenant_key", "source_id", "source_revision_id"),
        CheckConstraint(
            "status IN ('active', 'stale', 'deleted', 'forbidden')",
            name="source_revision_status",
        ),
        CheckConstraint("char_length(source_hash) = 64", name="source_revision_hash_length"),
        CheckConstraint(
            "char_length(revision_fingerprint) = 64",
            name="source_revision_fingerprint_length",
        ),
        Index(
            "ix_source_revisions_tenant_source_hash",
            "tenant_key",
            "source_id",
            "source_hash",
        ),
        Index(
            "ix_source_revisions_tenant_source_status",
            "tenant_key",
            "source_id",
            "status",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    source_revision_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    source_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    revision_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    native_revision: Mapped[str | None] = mapped_column(String(512))
    modified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    captured_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="active")
    media_type: Mapped[str] = mapped_column(String(255), nullable=False)
    artifact_key: Mapped[str | None] = mapped_column(String(2048))


class Chunk(Base):
    __tablename__ = "chunks"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "source_revision_id"],
            ["source_revisions.tenant_key", "source_revisions.source_revision_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "source_revision_id", "content_hash", "locator_hash"),
        UniqueConstraint(
            "tenant_key",
            "chunk_id",
            "source_revision_id",
            name="uq_chunks_tenant_chunk_revision",
        ),
        CheckConstraint(
            "status IN ('active', 'stale', 'deleted', 'forbidden')",
            name="chunk_status",
        ),
        CheckConstraint("jsonb_typeof(spans) = 'array'", name="chunk_spans_array"),
        CheckConstraint(
            "status <> 'active' OR ("
            "jsonb_typeof(locator) = 'object' AND locator <> '{}'::jsonb "
            "AND jsonb_array_length(spans) > 0 "
            "AND btrim(content_text) <> '' "
            "AND untrusted_content IS TRUE)",
            name="chunk_active_citable",
        ),
        CheckConstraint("untrusted_content IS TRUE", name="chunk_untrusted_content"),
        CheckConstraint("char_length(content_hash) = 64", name="chunk_content_hash_length"),
        CheckConstraint("char_length(locator_hash) = 64", name="chunk_locator_hash_length"),
        CheckConstraint(
            "(embedding IS NULL AND embedding_dimensions IS NULL AND embedding_model IS NULL) "
            "OR (embedding IS NOT NULL AND embedding_dimensions > 0 "
            "AND embedding_model IS NOT NULL "
            "AND vector_dims(embedding) = embedding_dimensions)",
            name="chunk_embedding_dimensions",
        ),
        Index("ix_chunks_fts_document", "fts_document", postgresql_using="gin"),
        Index(
            "ix_chunks_tenant_status_revision",
            "tenant_key",
            "status",
            "source_revision_id",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    chunk_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    source_revision_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="active")
    locator: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    heading: Mapped[str | None] = mapped_column(Text)
    spans: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, server_default=text("'[]'::jsonb")
    )
    locator_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_text: Mapped[str] = mapped_column(Text, nullable=False)
    title_lexemes: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("''")
    )
    body_lexemes: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("''")
    )
    untrusted_content: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("true")
    )
    fts_document: Mapped[str] = mapped_column(
        TSVECTOR,
        Computed(
            "setweight(to_tsvector('simple'::regconfig, "
            "coalesce(title_lexemes, '')), 'A') || "
            "setweight(to_tsvector('simple'::regconfig, "
            "coalesce(heading, '')), 'B') || "
            "setweight(to_tsvector('simple'::regconfig, "
            "coalesce(body_lexemes, '')), 'C')",
            persisted=True,
        ),
        nullable=False,
    )
    embedding: Mapped[list[float] | None] = mapped_column(VECTOR())
    embedding_model: Mapped[str | None] = mapped_column(String(255))
    embedding_dimensions: Mapped[int | None] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SourceSyncState(Base):
    __tablename__ = "source_sync_state"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "source_id", "current_source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
        ),
        CheckConstraint(
            "sync_status IN ('pending', 'running', 'succeeded', "
            "'retryable_failed', 'blocked')",
            name="source_sync_status",
        ),
        CheckConstraint("row_version >= 1", name="source_sync_row_version"),
        CheckConstraint(
            "jsonb_typeof(revision_cursor) = 'object'",
            name="source_sync_revision_cursor_object",
        ),
        CheckConstraint(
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
        CheckConstraint(
            "last_succeeded_at IS NULL OR last_attempt_at IS NULL "
            "OR last_succeeded_at >= last_attempt_at",
            name="source_sync_success_time_order",
        ),
        CheckConstraint(
            "next_retry_at IS NULL OR last_attempt_at IS NULL "
            "OR next_retry_at > last_attempt_at",
            name="source_sync_retry_time_order",
        ),
        Index(
            "ix_source_sync_state_due",
            "tenant_key",
            "sync_status",
            "next_retry_at",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    source_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    current_source_revision_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    sync_status: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="pending"
    )
    revision_cursor: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_succeeded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_code: Mapped[str | None] = mapped_column(String(128))
    row_version: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ACLCheckRun(Base):
    __tablename__ = "acl_check_runs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "user_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="RESTRICT",
        ),
        CheckConstraint("acl_epoch >= 0", name="acl_check_epoch"),
        CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name="acl_check_run_status",
        ),
        CheckConstraint(
            "(status = 'running' AND completed_at IS NULL "
            "AND fingerprint IS NULL AND safe_error_code IS NULL) OR "
            "(status = 'succeeded' AND completed_at IS NOT NULL "
            "AND credential_id IS NOT NULL AND fingerprint IS NOT NULL "
            "AND safe_error_code IS NULL) OR "
            "(status = 'failed' AND completed_at IS NOT NULL "
            "AND fingerprint IS NULL AND safe_error_code IS NOT NULL)",
            name="acl_check_completion",
        ),
        CheckConstraint(
            "fingerprint IS NULL OR char_length(fingerprint) = 64",
            name="acl_check_fingerprint_length",
        ),
        CheckConstraint(
            "completed_at IS NULL OR completed_at >= started_at",
            name="acl_check_time_order",
        ),
        Index(
            "ix_acl_check_runs_user_epoch",
            "tenant_key",
            "user_id",
            "acl_epoch",
            "started_at",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    acl_check_run_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    user_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    credential_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    acl_epoch: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="running")
    fingerprint: Mapped[str | None] = mapped_column(String(64))
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    safe_error_code: Mapped[str | None] = mapped_column(String(128))


class ACLCheckEntry(Base):
    __tablename__ = "acl_check_entries"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "acl_check_run_id"],
            ["acl_check_runs.tenant_key", "acl_check_runs.acl_check_run_id"],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="RESTRICT",
        ),
        UniqueConstraint("tenant_key", "acl_check_run_id", "resource_id"),
        CheckConstraint("permission = 'view'", name="acl_check_permission"),
        CheckConstraint(
            "decision_code IN ('allowed', 'denied', 'error')",
            name="acl_check_decision",
        ),
        CheckConstraint(
            "(allowed IS TRUE AND decision_code = 'allowed' "
            "AND safe_error_code IS NULL) OR "
            "(allowed IS FALSE AND decision_code = 'denied' "
            "AND safe_error_code IS NULL) OR "
            "(allowed IS FALSE AND decision_code = 'error' "
            "AND safe_error_code IS NOT NULL)",
            name="acl_check_fail_closed",
        ),
        Index(
            "ix_acl_check_entries_run_allowed",
            "tenant_key",
            "acl_check_run_id",
            "allowed",
            "resource_id",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    acl_check_entry_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    acl_check_run_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    resource_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    permission: Mapped[str] = mapped_column(String(32), nullable=False, server_default="view")
    allowed: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    decision_code: Mapped[str] = mapped_column(String(32), nullable=False)
    safe_error_code: Mapped[str | None] = mapped_column(String(128))
    checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class MetricDefinition(TimestampMixin, Base):
    __tablename__ = "metric_definitions"
    __table_args__ = (UniqueConstraint("tenant_key", "name", "unit", "grain", "window"),)

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    metric_definition_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    unit: Mapped[str] = mapped_column(String(128), nullable=False)
    grain: Mapped[str] = mapped_column(String(128), nullable=False)
    window: Mapped[str] = mapped_column(String(255), nullable=False)
    formula: Mapped[str] = mapped_column(Text, nullable=False)


class ModelRun(Base):
    __tablename__ = "model_runs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "request_id"),
        UniqueConstraint(
            "tenant_key",
            "task_id",
            "model_run_id",
            name="uq_model_runs_tenant_task_run",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "task_id", "work_item_id"],
            [
                "research_work_items.tenant_key",
                "research_work_items.task_id",
                "research_work_items.work_item_id",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "task_id", "budget_reservation_id"],
            [
                "budget_reservations.tenant_key",
                "budget_reservations.task_id",
                "budget_reservations.reservation_id",
            ],
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "(work_item_id IS NULL AND execution_spec_hash IS NULL "
            "AND budget_reservation_id IS NULL) OR "
            "(work_item_id IS NOT NULL "
            "AND execution_spec_hash ~ '^[0-9a-f]{64}$' "
            "AND budget_reservation_id IS NOT NULL)",
            name="model_run_worker_budget_binding_all_or_none",
        ),
        CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', 'cancelled')",
            name="model_run_status",
        ),
        CheckConstraint("input_tokens >= 0", name="model_run_input_tokens"),
        CheckConstraint("output_tokens >= 0", name="model_run_output_tokens"),
        CheckConstraint("cost_usd >= 0", name="model_run_cost"),
        CheckConstraint(
            "latency_ms IS NULL OR latency_ms >= 0",
            name="model_run_latency_nonnegative",
        ),
        CheckConstraint(
            "finished_at IS NULL OR finished_at >= started_at",
            name="model_run_finished_after_started",
        ),
        CheckConstraint(
            "(status = 'running' "
            "AND finished_at IS NULL "
            "AND model_revision IS NULL "
            "AND latency_ms IS NULL "
            "AND structured_output_valid IS NULL "
            "AND safe_error_code IS NULL "
            "AND output_hash IS NULL) "
            "OR (status = 'succeeded' "
            "AND finished_at IS NOT NULL "
            "AND model_revision IS NOT NULL "
            "AND latency_ms IS NOT NULL "
            "AND structured_output_valid IS TRUE "
            "AND safe_error_code IS NULL "
            "AND output_hash IS NOT NULL) "
            "OR (status IN ('failed', 'cancelled') "
            "AND finished_at IS NOT NULL "
            "AND latency_ms IS NOT NULL "
            "AND structured_output_valid IS FALSE "
            "AND safe_error_code IS NOT NULL "
            "AND output_hash IS NULL)",
            name="model_run_terminal_consistency",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    model_run_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    request_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    task_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    work_item_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    execution_spec_hash: Mapped[str | None] = mapped_column(String(64))
    budget_reservation_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    provider: Mapped[str] = mapped_column(String(128), nullable=False)
    model_name: Mapped[str] = mapped_column(String(255), nullable=False)
    model_revision: Mapped[str | None] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    prompt_template_version: Mapped[str] = mapped_column(String(128), nullable=False)
    input_source_ids: Mapped[list[UUID]] = mapped_column(
        ARRAY(PGUUID(as_uuid=True)), nullable=False, server_default=text("'{}'::uuid[]")
    )
    input_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    output_hash: Mapped[str | None] = mapped_column(String(64))
    input_tokens: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    output_tokens: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    cost_usd: Mapped[Decimal] = mapped_column(
        Numeric(24, 12), nullable=False, server_default=text("0")
    )
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    structured_output_valid: Mapped[bool | None] = mapped_column(Boolean)
    safe_error_code: Mapped[str | None] = mapped_column(String(128))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class KnowledgeIndexState(Base):
    __tablename__ = "knowledge_index_state"
    __table_args__ = (
        CheckConstraint(
            "generation >= 0",
            name="knowledge_index_generation_nonnegative",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("tenants.tenant_key", ondelete="CASCADE"),
        primary_key=True,
    )
    generation: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("0"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class Observation(Base):
    __tablename__ = "observations"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "source_id", "source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
            ondelete="CASCADE",
            name="fk_observations_exact_source_revision",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "source_revision_id"],
            ["source_revisions.tenant_key", "source_revisions.source_revision_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "chunk_id", "source_revision_id"],
            ["chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"],
            ondelete="CASCADE",
            name="fk_observations_exact_chunk_revision",
        ),
        CheckConstraint(
            "(lineage_status = 'legacy_unbound' AND source_id IS NULL "
            "AND chunk_id IS NULL) OR "
            "(lineage_status = 'bound' AND source_id IS NOT NULL "
            "AND chunk_id IS NOT NULL)",
            name="observation_lineage_status_consistency",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    observation_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    task_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    source_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    source_revision_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    chunk_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    lineage_status: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="legacy_unbound"
    )
    source_locator: Mapped[str] = mapped_column(String(2048), nullable=False)
    statement: Mapped[str] = mapped_column(Text, nullable=False)
    event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Claim(Base):
    __tablename__ = "claims"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "metric_definition_id"],
            ["metric_definitions.tenant_key", "metric_definitions.metric_definition_id"],
        ),
        ForeignKeyConstraint(
            ["tenant_key", "model_run_id"],
            ["model_runs.tenant_key", "model_runs.model_run_id"],
        ),
        CheckConstraint(
            "claim_type IN ('fact', 'calculation', 'inference', 'forecast', 'recommendation')",
            name="claim_type",
        ),
        CheckConstraint(
            "confidence_level IN ('high', 'medium', 'low', 'insufficient')",
            name="claim_confidence",
        ),
        CheckConstraint(
            "validation_state IN ('draft', 'supported', 'contested', 'rejected', 'stale')",
            name="claim_validation_state",
        ),
        CheckConstraint(
            "event_time_end IS NULL OR event_time_start IS NULL "
            "OR event_time_end >= event_time_start",
            name="claim_event_time_order",
        ),
        UniqueConstraint(
            "tenant_key",
            "task_id",
            "claim_id",
            name="uq_claims_tenant_task_claim",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    claim_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    task_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    claim_type: Mapped[str] = mapped_column(String(32), nullable=False)
    statement: Mapped[str] = mapped_column(Text, nullable=False)
    subject_entity_ids: Mapped[list[UUID]] = mapped_column(
        ARRAY(PGUUID(as_uuid=True)), nullable=False, server_default=text("'{}'::uuid[]")
    )
    metric_definition_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    event_time_start: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_time_end: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    valid_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    confidence_level: Mapped[str] = mapped_column(String(32), nullable=False)
    validation_state: Mapped[str] = mapped_column(String(32), nullable=False)
    created_by_worker: Mapped[str] = mapped_column(String(255), nullable=False)
    model_run_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ClaimEvidence(Base):
    __tablename__ = "claim_evidence"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "claim_id"],
            ["claims.tenant_key", "claims.claim_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "chunk_id"],
            ["chunks.tenant_key", "chunks.chunk_id"],
        ),
        ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
        ),
        UniqueConstraint("tenant_key", "claim_id", "chunk_id", "relation"),
        CheckConstraint(
            "relation IN ('supports', 'contradicts')",
            name="claim_evidence_relation",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    claim_evidence_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    claim_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    chunk_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    relation: Mapped[str] = mapped_column(String(32), nullable=False)
    root_source_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    entailment_verified: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    evidence_valid: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    numeric_reproduced: Mapped[bool | None] = mapped_column(Boolean)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

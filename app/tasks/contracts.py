from enum import StrEnum
from typing import Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class TaskState(StrEnum):
    RECEIVED = "RECEIVED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    VERIFYING = "VERIFYING"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    PARTIAL = "PARTIAL"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_FINAL = "FAILED_FINAL"
    STALE = "STALE"


class TaskStage(StrEnum):
    ROUTE_REQUEST = "route_request"
    RETRIEVE_KNOWLEDGE = "retrieve_knowledge"
    VERIFY_ANSWER = "verify_answer"
    PUBLISH_QA_CARD = "publish_qa_card"
    CREATE_PLAN = "create_plan"
    AWAIT_APPROVAL = "await_approval"
    DISPATCH_SUBQUESTIONS = "dispatch_subquestions"
    COLLECT_SOURCES = "collect_sources"
    NORMALIZE_EVIDENCE = "normalize_evidence"
    RUN_SPECIALIST_WORKERS = "run_specialist_workers"
    ADJUDICATE_CLAIMS = "adjudicate_claims"
    RENDER_REPORT = "render_report"
    PUBLISH_COMPLETION_CARD = "publish_completion_card"


class TaskStageDispatch(ContractModel):
    stage_run_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    correlation_id: UUID
    stage_name: TaskStage
    stage_revision: int = Field(ge=1)


class TaskKind(StrEnum):
    KNOWLEDGE_QA = "knowledge_qa"
    DEEP_RESEARCH = "deep_research"


class ResearchTaskView(ContractModel):
    task_id: UUID
    tenant_key: NonEmptyStr
    session_id: UUID
    ingress_event_key: NonEmptyStr
    task_kind: TaskKind
    state: TaskState
    row_version: int = Field(ge=1)
    retry_count: int = Field(ge=0)
    max_retries: int = Field(ge=0)
    next_retry_at: AwareUTCDateTime | None
    deadline_at: AwareUTCDateTime | None
    cancel_requested_at: AwareUTCDateTime | None
    created_at: AwareUTCDateTime
    updated_at: AwareUTCDateTime

    @model_validator(mode="after")
    def validate_timeline(self) -> Self:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot be earlier than created_at")
        if self.deadline_at is not None and self.deadline_at < self.created_at:
            raise ValueError("deadline_at cannot be earlier than created_at")
        return self


class TaskStageView(ContractModel):
    task_id: UUID
    stage_name: TaskStage
    stage_revision: int = Field(ge=1)
    attempt: int = Field(ge=1)
    state: Literal["pending", "running", "succeeded", "failed", "cancelled"]
    retryable: bool
    cancel_requested_at: AwareUTCDateTime | None
    started_at: AwareUTCDateTime | None
    finished_at: AwareUTCDateTime | None

    @model_validator(mode="after")
    def validate_timeline(self) -> Self:
        if (
            self.started_at is not None
            and self.finished_at is not None
            and self.finished_at < self.started_at
        ):
            raise ValueError("finished_at cannot be earlier than started_at")
        return self

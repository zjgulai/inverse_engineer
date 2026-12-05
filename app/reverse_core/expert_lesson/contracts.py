"""ExpertLesson contract (spec §6.8)."""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class LessonStatus(StrEnum):
    CANDIDATE = "candidate"
    VERIFIED = "verified"
    PROMOTED = "promoted"
    DEPRECATED = "deprecated"


class ExpertLesson(ContractModel):
    tenant_key: NonEmptyStr
    case_id: UUID
    lesson_id: UUID
    problem_signature: NonEmptyStr
    context: NonEmptyStr
    symptom: NonEmptyStr
    root_cause: NonEmptyStr
    decision: NonEmptyStr
    successful_action: NonEmptyStr
    failed_alternatives: tuple[NonEmptyStr, ...] = ()
    evidence_refs: tuple[UUID, ...] = Field(min_length=1)
    evaluation_run_ids: tuple[UUID, ...] = ()
    applicability: NonEmptyStr
    counterexamples: tuple[UUID, ...] = ()
    confidence: float = Field(ge=0.0, le=1.0)
    owner: NonEmptyStr
    review_at: AwareUTCDateTime
    independent_case_ids: tuple[UUID, ...] = ()
    expert_approval_receipt_id: UUID | None = None
    status: LessonStatus = LessonStatus.CANDIDATE

    @model_validator(mode="after")
    def _validate_status(self) -> ExpertLesson:
        if self.status is LessonStatus.VERIFIED and not self.evaluation_run_ids:
            raise ValueError("verified lesson requires at least one evaluation run")
        if self.status is LessonStatus.PROMOTED:
            if not self.evaluation_run_ids:
                raise ValueError("promoted lesson requires evaluation runs")
            if not self.independent_case_ids:
                raise ValueError("promoted lesson requires independent case evidence")
            if self.case_id in self.independent_case_ids:
                raise ValueError(
                    "single-case promotion is forbidden: the independent case "
                    "must differ from the lesson's own case"
                )
            if self.expert_approval_receipt_id is None:
                raise ValueError("promoted lesson requires an expert approval receipt")
        return self

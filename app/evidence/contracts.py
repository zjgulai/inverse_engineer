from enum import StrEnum
from typing import Self
from uuid import UUID

from pydantic import model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class ClaimType(StrEnum):
    FACT = "fact"
    CALCULATION = "calculation"
    INFERENCE = "inference"
    FORECAST = "forecast"
    RECOMMENDATION = "recommendation"


class ConfidenceLevel(StrEnum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    INSUFFICIENT = "insufficient"


class ValidationState(StrEnum):
    DRAFT = "draft"
    SUPPORTED = "supported"
    CONTESTED = "contested"
    REJECTED = "rejected"
    STALE = "stale"


class EvidenceRelation(StrEnum):
    SUPPORTS = "supports"
    CONTRADICTS = "contradicts"


class MetricDefinition(ContractModel):
    metric_definition_id: UUID
    tenant_key: NonEmptyStr
    name: NonEmptyStr
    unit: NonEmptyStr
    grain: NonEmptyStr
    window: NonEmptyStr
    formula: NonEmptyStr
    created_at: AwareUTCDateTime


class Observation(ContractModel):
    observation_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    source_revision_id: UUID
    source_locator: NonEmptyStr
    statement: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime


class ClaimRecord(ContractModel):
    claim_id: UUID
    task_id: UUID
    claim_type: ClaimType
    statement: NonEmptyStr
    subject_entity_ids: list[UUID]
    metric_definition_id: UUID | None
    event_time_start: AwareUTCDateTime | None
    event_time_end: AwareUTCDateTime | None
    valid_until: AwareUTCDateTime | None
    confidence_level: ConfidenceLevel
    validation_state: ValidationState
    created_by_worker: NonEmptyStr
    model_run_id: UUID

    @model_validator(mode="after")
    def validate_semantics(self) -> Self:
        if (
            self.validation_state is ValidationState.SUPPORTED
            and self.confidence_level is ConfidenceLevel.INSUFFICIENT
        ):
            raise ValueError("supported claim cannot have insufficient confidence")
        if (
            self.validation_state is ValidationState.REJECTED
            and self.confidence_level is not ConfidenceLevel.INSUFFICIENT
        ):
            raise ValueError("rejected claim must have insufficient confidence")
        if self.claim_type is ClaimType.CALCULATION and self.metric_definition_id is None:
            raise ValueError("calculation claim requires metric_definition_id")
        if (
            self.event_time_start is not None
            and self.event_time_end is not None
            and self.event_time_end < self.event_time_start
        ):
            raise ValueError("event_time_end cannot be earlier than event_time_start")
        return self


class ClaimEvidenceRecord(ContractModel):
    claim_evidence_id: UUID
    tenant_key: NonEmptyStr
    claim_id: UUID
    chunk_id: UUID
    relation: EvidenceRelation
    root_source_id: UUID
    entailment_verified: bool
    evidence_valid: bool
    numeric_reproduced: bool | None

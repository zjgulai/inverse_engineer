from enum import StrEnum
from importlib import import_module
from typing import Self
from uuid import UUID

from pydantic import ValidationError, model_validator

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


class CounterevidenceCategory(StrEnum):
    COMMON_ROOT = "common_root"
    ALTERNATIVE_EXPLANATION = "alternative_explanation"
    CAUSAL_LEAP = "causal_leap"
    TIME_METRIC_MISMATCH = "time_metric_mismatch"
    REGULATORY_RISK = "regulatory_risk"


def validate_counterevidence_reference(evidence_reference: str) -> None:
    """Require one protected, finding-specific payload that actually flags."""

    try:
        validator_module = import_module("app.validation.counterevidence")
        payload = validator_module.CounterevidencePayload.model_validate_json(
            evidence_reference
        )
        validator_module._assert_required_fields(
            payload.finding_code,
            payload.required_fields,
        )
        if not validator_module._is_flagged(payload):
            raise ValueError("counterevidence payload does not flag its finding")
    except (AttributeError, KeyError, TypeError, ValidationError, ValueError):
        raise ValueError(
            "counterevidence record must use a valid JSON evidence_reference"
        ) from None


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
    source_id: UUID
    chunk_id: UUID
    source_revision_id: UUID
    source_locator: NonEmptyStr
    statement: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime


class EvidenceGap(ContractModel):
    """A task-scoped evidence requirement that a Worker could not satisfy."""

    gap_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    subquestion_id: UUID
    description: NonEmptyStr
    caused_by: NonEmptyStr


class Contradiction(ContractModel):
    """Two task-scoped claims that conflict on an explicit dimension."""

    contradiction_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    subquestion_id: UUID
    claim_id_a: UUID
    claim_id_b: UUID
    dimension: NonEmptyStr
    detail: str = ""


class CounterevidenceRecord(ContractModel):
    """A typed Red Team review targeting one exact persisted Claim."""

    counterevidence_id: UUID
    task_id: UUID
    target_claim_id: UUID
    category: CounterevidenceCategory
    description: NonEmptyStr
    severity: NonEmptyStr
    evidence_reference: NonEmptyStr
    evidence_chunk_ids: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def validate_exact_evidence_identity(self) -> Self:
        if len(set(self.evidence_chunk_ids)) != len(self.evidence_chunk_ids):
            raise ValueError("counterevidence chunk IDs must be unique")
        validate_counterevidence_reference(self.evidence_reference)
        return self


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

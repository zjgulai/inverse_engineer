from __future__ import annotations

from enum import StrEnum
from typing import Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
)
from app.research.contracts import ConnectorKind, ResearchContract
from app.validation.citations import CitationVerificationResult


class SourceFailureCode(StrEnum):
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    FORBIDDEN = "FORBIDDEN"
    EMPTY = "EMPTY"
    NETWORK = "NETWORK"


class ReportSection(StrEnum):
    RESEARCH_CONTRACT = "research_contract"
    EXECUTIVE_SUMMARY = "executive_summary"
    EVIDENCE_MAP = "evidence_map"
    CHANNEL_ANALYSIS = "channel_analysis"
    VOC_JTBD = "voc_jtbd"
    REASONING_CHAIN = "reasoning_chain"
    ADVERSARIAL_AUDIT = "adversarial_audit"
    TRANSFERABILITY = "transferability"
    ACTION_VALIDATION_PLAN = "action_validation_plan"
    METHODS_APPENDIX = "methods_appendix"


class SourceFailure(ContractModel):
    source_id: UUID
    source_locator: NonEmptyStr
    connector_name: ConnectorKind
    code: SourceFailureCode
    detail: NonEmptyStr


class ReportClaim(ContractModel):
    claim: ClaimRecord
    section: ReportSection
    order: int = Field(ge=0)
    evidence: tuple[ClaimEvidenceRecord, ...] = ()
    counter_evidence: tuple[ClaimEvidenceRecord, ...] = ()
    citation_verification: CitationVerificationResult | None = None


class ReportRecommendation(ContractModel):
    recommendation_id: UUID
    hypothesis: NonEmptyStr
    owner: NonEmptyStr
    input_conditions: NonEmptyStr
    leading_kpi: NonEmptyStr
    lagging_kpi: NonEmptyStr
    experiment_method: NonEmptyStr
    stop_condition: NonEmptyStr
    risk_boundary: NonEmptyStr


class ReportEvidence(ContractModel):
    claim_id: UUID
    chunk_id: UUID
    source_id: UUID
    source_revision_id: UUID
    source_locator: NonEmptyStr
    locator_span: NonEmptyStr
    is_stale: bool = False
    quote: NonEmptyStr
    citation_id: UUID | None = None


class ValidationSummary(ContractModel):
    publishable_claims: int = Field(ge=0)
    supported_claims: int = Field(ge=0)
    contested_claims: int = Field(ge=0)
    insufficient_claims: int = Field(ge=0)
    rejected_claims: int = Field(ge=0)
    stale_claims: int = Field(ge=0)
    missing_sources: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_totals(self) -> Self:
        if (
            self.publishable_claims
            > self.supported_claims
            + self.contested_claims
            + self.insufficient_claims
            + self.rejected_claims
            + self.stale_claims
        ):
            raise ValueError("publishable claims cannot exceed total evaluated claims")
        return self


class ReportBundle(ContractModel):
    tenant_key: NonEmptyStr
    task_id: UUID
    report_id: UUID
    report_version: int = Field(ge=1)
    audit_id: UUID
    research_contract: ResearchContract
    generated_at: AwareUTCDateTime
    data_cutoff_at: AwareUTCDateTime | None
    executive_claim_ids: tuple[UUID, ...]
    claims: tuple[ReportClaim, ...]
    recommendations: tuple[ReportRecommendation, ...] = ()
    evidence_map: tuple[ReportEvidence, ...] = ()
    missing_sources: tuple[SourceFailure, ...] = ()
    validation_summary: ValidationSummary


class UnpublishableReportError(ValueError):
    """Report execution failed before rendering due to unsupported executive claims."""

    def __init__(self, invalid_claim_ids: tuple[UUID, ...]) -> None:
        if not invalid_claim_ids:
            raise ValueError("invalid_claim_ids must be non-empty")
        super().__init__(self._message(invalid_claim_ids))
        self.invalid_claim_ids = invalid_claim_ids

    @property
    def invalid_ids(self) -> tuple[UUID, ...]:
        return self.invalid_claim_ids

    @staticmethod
    def _message(invalid_claim_ids: tuple[UUID, ...]) -> str:
        rendered = ", ".join(str(identifier) for identifier in invalid_claim_ids)
        return (
            "Executive summary contains claims that are not publishable: "
            f"{rendered}"
        )


class RenderedReport(ContractModel):
    html: NonEmptyStr
    content_sha256: SHA256Hex
    manifest: dict[str, object]


class ReportClaimType(StrEnum):
    """Public claim type used by rendering policy checks."""

    FACT = ClaimType.FACT.value
    CALCULATION = ClaimType.CALCULATION.value
    INFERENCE = ClaimType.INFERENCE.value
    FORECAST = ClaimType.FORECAST.value
    RECOMMENDATION = ClaimType.RECOMMENDATION.value


__all__ = [
    "RenderedReport",
    "ReportBundle",
    "ReportClaim",
    "ReportClaimType",
    "ReportEvidence",
    "ReportRecommendation",
    "ReportSection",
    "SourceFailure",
    "SourceFailureCode",
    "UnpublishableReportError",
    "ValidationSummary",
]

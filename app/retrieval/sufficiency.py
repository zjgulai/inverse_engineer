from __future__ import annotations

from enum import StrEnum
from typing import Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.retrieval.contracts import (
    AnswerOutcome,
    RetrievalAccessSnapshot,
    RetrievalHit,
)
from app.retrieval.question_rewriter import ResolvedQuestion


class EvidenceReference(ContractModel):
    citation_handle: UUID
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID
    supported_facets: tuple[NonEmptyStr, ...] = Field(min_length=1)


class EvidenceItem(ContractModel):
    citation_handle: UUID
    hit: RetrievalHit
    supported_facets: tuple[NonEmptyStr, ...] = Field(min_length=1)
    current: bool
    active: bool
    authorized: bool
    numeric_grounded: bool | None
    conflicting_facets: tuple[NonEmptyStr, ...]

    @model_validator(mode="after")
    def validate_facet_sets(self) -> Self:
        if len(self.supported_facets) != len(set(self.supported_facets)):
            raise ValueError("supported facets must be unique")
        if len(self.conflicting_facets) != len(set(self.conflicting_facets)):
            raise ValueError("conflicting facets must be unique")
        return self

    def reference(self) -> EvidenceReference:
        if self.hit.resource_id is None:
            raise ValueError("enterprise evidence requires a resource ID")
        return EvidenceReference(
            citation_handle=self.citation_handle,
            chunk_id=self.hit.chunk_id,
            source_id=self.hit.source_id,
            resource_id=self.hit.resource_id,
            supported_facets=self.supported_facets,
        )


class EvidenceBundle(ContractModel):
    round_number: int = Field(ge=1, le=3)
    snapshot_id: UUID
    tenant_key: NonEmptyStr
    user_id: UUID
    acl_epoch: int = Field(ge=0)
    access_fingerprint: SHA256Hex
    allowed_resource_ids: frozenset[UUID]
    items: tuple[EvidenceItem, ...]

    @classmethod
    def from_snapshot(
        cls,
        *,
        round_number: int,
        snapshot: RetrievalAccessSnapshot,
        items: tuple[EvidenceItem, ...],
    ) -> EvidenceBundle:
        return cls(
            round_number=round_number,
            snapshot_id=snapshot.snapshot_id,
            tenant_key=snapshot.tenant_key,
            user_id=snapshot.user_id,
            acl_epoch=snapshot.acl_epoch,
            access_fingerprint=snapshot.fingerprint,
            allowed_resource_ids=snapshot.allowed_resource_ids,
            items=items,
        )

    @model_validator(mode="after")
    def validate_evidence_identity(self) -> Self:
        handles = [item.citation_handle for item in self.items]
        if len(handles) != len(set(handles)):
            raise ValueError("evidence citation handles must be unique")
        chunk_ids = [item.hit.chunk_id for item in self.items]
        if len(chunk_ids) != len(set(chunk_ids)):
            raise ValueError("evidence chunks must be unique")
        for item in self.items:
            if not item.authorized:
                raise ValueError("unauthorized evidence cannot enter a bundle")
            if (
                item.hit.resource_id is None
                or item.hit.resource_id not in self.allowed_resource_ids
            ):
                raise ValueError("evidence must belong to an allowed resource")
        return self


class SufficiencyReason(StrEnum):
    NO_ENTERPRISE_EVIDENCE = "NO_ENTERPRISE_EVIDENCE"
    MISSING_FACET = "MISSING_FACET"
    STALE_EVIDENCE = "STALE_EVIDENCE"
    FORBIDDEN_EVIDENCE = "FORBIDDEN_EVIDENCE"
    CONFLICTING_EVIDENCE = "CONFLICTING_EVIDENCE"
    UNSUPPORTED_NUMERIC = "UNSUPPORTED_NUMERIC"


class SufficiencyDecision(ContractModel):
    outcome: AnswerOutcome
    covered_facets: tuple[NonEmptyStr, ...]
    missing_facets: tuple[NonEmptyStr, ...]
    reason_codes: tuple[SufficiencyReason, ...]

    @model_validator(mode="after")
    def validate_outcome_consistency(self) -> Self:
        if len(self.covered_facets) != len(set(self.covered_facets)) or len(
            self.missing_facets
        ) != len(set(self.missing_facets)):
            raise ValueError("sufficiency outcome facet IDs must be unique")
        if set(self.covered_facets) & set(self.missing_facets):
            raise ValueError("sufficiency outcome facets cannot overlap")
        if self.outcome is AnswerOutcome.ANSWER:
            if not self.covered_facets or self.missing_facets or self.reason_codes:
                raise ValueError("sufficiency outcome answer is inconsistent")
        elif self.outcome is AnswerOutcome.PARTIAL:
            if (
                not self.covered_facets
                or not self.missing_facets
                or not self.reason_codes
            ):
                raise ValueError("sufficiency outcome partial is inconsistent")
        elif self.covered_facets or not self.missing_facets or not self.reason_codes:
            raise ValueError("sufficiency outcome refusal is inconsistent")
        return self


def _append_once(
    values: list[SufficiencyReason],
    value: SufficiencyReason,
) -> None:
    if value not in values:
        values.append(value)


def evaluate_sufficiency(
    question: ResolvedQuestion,
    bundle: EvidenceBundle,
) -> SufficiencyDecision:
    facet_by_id = {facet.facet_id: facet for facet in question.requested_facets}
    known_facet_ids = set(facet_by_id)
    for item in bundle.items:
        if (
            set(item.supported_facets) | set(item.conflicting_facets)
        ) - known_facet_ids:
            raise ValueError("evidence references an unknown requested facet")

    covered: list[str] = []
    missing: list[str] = []
    reasons: list[SufficiencyReason] = []
    if not bundle.items:
        _append_once(reasons, SufficiencyReason.NO_ENTERPRISE_EVIDENCE)

    for facet in question.requested_facets:
        supporting = [
            item for item in bundle.items if facet.facet_id in item.supported_facets
        ]
        if not supporting:
            missing.append(facet.facet_id)
            if bundle.items:
                _append_once(reasons, SufficiencyReason.MISSING_FACET)
            continue
        if any(not item.authorized for item in supporting):
            missing.append(facet.facet_id)
            _append_once(reasons, SufficiencyReason.FORBIDDEN_EVIDENCE)
            continue
        if any(not item.current or not item.active for item in supporting):
            missing.append(facet.facet_id)
            _append_once(reasons, SufficiencyReason.STALE_EVIDENCE)
            continue
        if any(facet.facet_id in item.conflicting_facets for item in bundle.items):
            missing.append(facet.facet_id)
            _append_once(reasons, SufficiencyReason.CONFLICTING_EVIDENCE)
            continue
        if facet.requires_numeric and not any(
            item.numeric_grounded is True for item in supporting
        ):
            missing.append(facet.facet_id)
            _append_once(reasons, SufficiencyReason.UNSUPPORTED_NUMERIC)
            continue
        covered.append(facet.facet_id)

    if not missing:
        outcome = AnswerOutcome.ANSWER
    elif covered:
        outcome = AnswerOutcome.PARTIAL
    else:
        outcome = AnswerOutcome.REFUSAL
    return SufficiencyDecision(
        outcome=outcome,
        covered_facets=tuple(covered),
        missing_facets=tuple(missing),
        reason_codes=tuple(reasons),
    )

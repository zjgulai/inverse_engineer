"""VOC/JTBD domain policy for exact-Evidence structured execution."""

from __future__ import annotations

from typing import Annotated, Any, Literal, Self, cast
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.evidence.contracts import ConfidenceLevel
from app.workers.base import BaseWorker, WorkerDraftError, pseudonymize_pii_payload
from app.workers.contracts import (
    WorkerDraftClaim,
    WorkerRunContext,
    WorkerStructuredDraft,
)


class VocSignalSemantics(ContractModel):
    kind: Literal["pain_point", "scenario", "need_language", "classification"]
    source_count: int = Field(ge=1)


class VocMetricSemantics(ContractModel):
    kind: Literal["metric"]
    metric_label: NonEmptyStr
    availability: Literal["available", "unavailable"]
    gap_ordinal: int | None = Field(default=None, ge=0, le=999)

    @model_validator(mode="after")
    def _validate_availability(self) -> Self:
        if (self.availability == "unavailable") is not (
            self.gap_ordinal is not None
        ):
            raise ValueError("unavailable VOC metric requires one exact gap ordinal")
        return self


VocJtbdClaimSemantics = Annotated[
    VocSignalSemantics | VocMetricSemantics,
    Field(discriminator="kind"),
]


class VocJtbdDraftClaim(WorkerDraftClaim):
    semantics: VocJtbdClaimSemantics


class VocJtbdDraft(WorkerStructuredDraft):
    proposed_claims: tuple[VocJtbdDraftClaim, ...] = ()
    voc_signal_kind: Literal[
        "pain_point",
        "scenario",
        "need_language",
        "classification",
        "metric",
    ]

    @model_validator(mode="before")
    @classmethod
    def _pseudonymize_direct_identifiers(cls, value: Any) -> Any:
        return pseudonymize_pii_payload(value)


class VocJtbdWorker(BaseWorker):
    draft_type = VocJtbdDraft
    requires_claim_or_explicit_gap = True

    @property
    def worker_name(self) -> str:
        return "voc_jtbd"

    @staticmethod
    def _validate_domain_draft(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
        prior_claim_ids: set[UUID],
    ) -> None:
        del context, prior_claim_ids
        typed = cast(VocJtbdDraft, draft)
        if any(
            claim.semantics.kind != typed.voc_signal_kind
            for claim in typed.proposed_claims
        ):
            raise WorkerDraftError(
                "VOC Claim semantics must match the bounded VOC operation"
            )
        for claim in typed.proposed_claims:
            semantics = claim.semantics
            if semantics.kind != "metric" or semantics.availability != "unavailable":
                continue
            assert semantics.gap_ordinal is not None
            if semantics.gap_ordinal >= len(typed.missing_evidence):
                raise WorkerDraftError(
                    "unavailable VOC metric requires its exact EvidenceGap ordinal"
                )

    @staticmethod
    def assert_coverage_rule(
        classified: int,
        total: int,
        misused_denominator: object = None,
    ) -> float:
        if total <= 0:
            raise ValueError("total must be positive")
        if misused_denominator is not None:
            raise ValueError("coverage denominator must be total, never a multi-label sum")
        return classified / total

    @staticmethod
    def assert_single_anecdote_confidence(source_count: int) -> ConfidenceLevel:
        if source_count <= 1:
            return ConfidenceLevel.LOW
        return ConfidenceLevel.MEDIUM

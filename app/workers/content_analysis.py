"""Content Analysis domain policy for exact-Evidence structured execution."""

from __future__ import annotations

from typing import Annotated, Literal, cast
from uuid import UUID

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr
from app.evidence.contracts import Observation
from app.workers.base import BaseWorker, WorkerDraftError
from app.workers.contracts import (
    WorkerDraftClaim,
    WorkerRunContext,
    WorkerStructuredDraft,
)


class CreativeCodingObservation(Observation):
    creative_format: NonEmptyStr
    theme: NonEmptyStr
    hook_type: NonEmptyStr
    cta_type: NonEmptyStr
    platform: NonEmptyStr


class ContentCreativeSemantics(ContractModel):
    kind: Literal["format", "theme", "hook", "cta"]
    platform: NonEmptyStr


class ContentPerformanceSemantics(ContractModel):
    kind: Literal["performance"]
    metric_label: NonEmptyStr
    platform_a: NonEmptyStr
    platform_b: NonEmptyStr
    metric_scope: Literal["platform_native", "cross_platform_normalized"]


ContentAnalysisClaimSemantics = Annotated[
    ContentCreativeSemantics | ContentPerformanceSemantics,
    Field(discriminator="kind"),
]


class ContentAnalysisDraftClaim(WorkerDraftClaim):
    semantics: ContentAnalysisClaimSemantics


class ContentAnalysisDraft(WorkerStructuredDraft):
    proposed_claims: tuple[ContentAnalysisDraftClaim, ...] = ()
    content_signal_kind: Literal[
        "format",
        "theme",
        "hook",
        "cta",
        "performance",
    ]


class ContentAnalysisWorker(BaseWorker):
    draft_type = ContentAnalysisDraft
    requires_claim_or_explicit_gap = True

    @property
    def worker_name(self) -> str:
        return "content_analysis"

    @staticmethod
    def _validate_domain_draft(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
        prior_claim_ids: set[UUID],
    ) -> None:
        del context, prior_claim_ids
        typed = cast(ContentAnalysisDraft, draft)
        if any(
            claim.semantics.kind != typed.content_signal_kind
            for claim in typed.proposed_claims
        ):
            raise WorkerDraftError(
                "Content Claim semantics must match the bounded content operation"
            )
        if any(
            claim.semantics.kind == "performance"
            and claim.semantics.metric_scope == "platform_native"
            and claim.semantics.platform_a != claim.semantics.platform_b
            for claim in typed.proposed_claims
        ):
            raise WorkerDraftError(
                "platform-native metrics cannot be compared cross-platform"
            )

    @staticmethod
    def _assert_coverage_reproducible(
        categories: list[str],
        total_creatives: int,
        classified_count: int,
        denominator_override: int | None = None,
    ) -> bool:
        del categories
        denominator = (
            denominator_override
            if denominator_override is not None
            else total_creatives
        )
        if denominator != total_creatives:
            raise ValueError(
                f"coverage denominator must be total creatives ({total_creatives}), "
                f"not override ({denominator}); multi-label sums cannot be the denominator"
            )
        if total_creatives <= 0:
            raise ValueError("total creatives must be positive")
        return classified_count / total_creatives <= 1.0

    @staticmethod
    def _reject_mean_without_pairing(
        *,
        has_mean: bool,
        has_median: bool,
        has_topk: bool,
    ) -> None:
        if has_mean and not (has_median or has_topk):
            raise ValueError(
                "mean requires median or top-k share pairing; "
                "mean alone cannot support a content performance claim"
            )

    @staticmethod
    def _reject_cross_platform_comparison(
        metric_label: str,
        platform_a: str,
        platform_b: str,
    ) -> None:
        if platform_a != platform_b:
            raise ValueError(
                f"platform-native metric '{metric_label}' cannot be compared "
                f"cross-platform ({platform_a} vs {platform_b}); "
                "platform semantics differ"
            )

    @staticmethod
    def _assert_unavailable_metric_not_zero(
        gap_count: int,
        unavailable_metrics: list[str],
    ) -> None:
        if unavailable_metrics and gap_count == 0:
            raise ValueError(
                f"unavailable metrics {unavailable_metrics} must produce EvidenceGap, "
                f"not silently treated as zero; gap_count is {gap_count}"
            )

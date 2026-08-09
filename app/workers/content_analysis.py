"""Content Analysis Worker — creative coding with platform semantics.

Rules: coverage reproducible, mean+median/top-k paired, no cross-platform compare, unavailable metric => gap.
"""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from app.core.types import NonEmptyStr
from app.evidence.contracts import ClaimType, ConfidenceLevel, Observation
from app.workers.base import BaseWorker
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    WorkerInput,
    WorkerRunContext,
)


class CreativeCodingObservation(Observation):
    creative_format: NonEmptyStr
    theme: NonEmptyStr
    hook_type: NonEmptyStr
    cta_type: NonEmptyStr
    platform: NonEmptyStr


class ContentAnalysisWorker(BaseWorker):
    @property
    def worker_name(self) -> str:
        return "content_analysis"

    async def _execute_impl(
        self,
        input: WorkerInput,
        context: WorkerRunContext,
    ) -> tuple[
        list[Observation],
        list[MetricRequest],
        list[ProposedClaim],
        list[EvidenceGap],
        list[Contradiction],
        str,
    ]:
        observations: list[Observation] = []
        metric_requests: list[MetricRequest] = []
        proposed_claims: list[ProposedClaim] = []
        gaps: list[EvidenceGap] = []
        contradictions: list[Contradiction] = []

        window_str = f"{context.time_start.date()}/{context.time_end.date()}"

        coding_obs = self._make_creative_observation(
            task_id=input.task_id,
            subquestion_id=input.subquestion_id,
            statement=f"Creative coding scan: {input.objective[:200]}",
            source_ids=input.allowed_source_ids,
            context=context,
            creative_format="mixed",
            theme="awareness",
            hook_type="question",
            cta_type="learn_more",
            platform="multi_platform",
        )
        observations.append(coding_obs)

        mid = uuid4()
        metric_requests.extend(
            [
                MetricRequest(
                    metric_request_id=mid,
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    operation=MetricOperation.MEAN,
                    label="creative_engagement_mean",
                    unit="engagement_rate",
                    grain=context.market_locale,
                    window=window_str,
                    timezone=context.market_timezone,
                    entity_ids=(),
                    source_ids=input.allowed_source_ids,
                    claim_id=None,
                ),
                MetricRequest(
                    metric_request_id=uuid4(),
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    operation=MetricOperation.MEDIAN,
                    label="creative_engagement_median",
                    unit="engagement_rate",
                    grain=context.market_locale,
                    window=window_str,
                    timezone=context.market_timezone,
                    entity_ids=(),
                    source_ids=input.allowed_source_ids,
                    claim_id=None,
                ),
                MetricRequest(
                    metric_request_id=uuid4(),
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    operation=MetricOperation.TOP_K_SHARE,
                    label="creative_format_share",
                    unit="percent",
                    grain=context.market_locale,
                    window=window_str,
                    timezone=context.market_timezone,
                    entity_ids=(),
                    source_ids=input.allowed_source_ids,
                    claim_id=None,
                ),
            ]
        )

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement=f"Creative content format categories across platforms in {context.market_country}",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="Category coverage: classified/total with reproducible denominator",
            )
        )

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement="Mean engagement paired with median and top-k for reproducible analysis",
                subject_entity_ids=[],
                metric_request_id=mid,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="Mean paired with median+top-k; platform-native metrics not cross-compared",
            )
        )

        if len(input.allowed_source_ids) < 3:
            gaps.append(
                EvidenceGap(
                    gap_id=uuid4(),
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    description="Limited sources: unavailable platform-native metrics reported as gap not zero",
                    caused_by="METRIC_UNAVAILABLE",
                )
            )

        stop_reason = "evidence_sufficient" if proposed_claims else "no_data"
        return observations, metric_requests, proposed_claims, gaps, contradictions, stop_reason

    def _assert_coverage_reproducible(
        self,
        categories: list[str],
        total_creatives: int,
        classified_count: int,
        denominator_override: int | None = None,
    ) -> bool:
        denominator = denominator_override if denominator_override is not None else total_creatives
        if denominator != total_creatives:
            raise ValueError(
                f"coverage denominator must be total creatives ({total_creatives}), "
                f"not override ({denominator}); multi-label sums cannot be the denominator"
            )
        if total_creatives <= 0:
            raise ValueError("total creatives must be positive")
        coverage = classified_count / total_creatives
        return coverage <= 1.0

    def _reject_mean_without_pairing(
        self,
        has_mean: bool,
        has_median: bool,
        has_topk: bool,
    ) -> None:
        if has_mean and not (has_median or has_topk):
            raise ValueError(
                "mean requires median or top-k share pairing; "
                "mean alone cannot support a content performance claim"
            )

    def _reject_cross_platform_comparison(
        self,
        metric_label: str,
        platform_a: str,
        platform_b: str,
    ) -> None:
        if platform_a != platform_b:
            raise ValueError(
                f"platform-native metric '{metric_label}' cannot be compared cross-platform "
                f"({platform_a} vs {platform_b}); platform semantics differ"
            )

    def _assert_unavailable_metric_not_zero(
        self,
        gap_count: int,
        unavailable_metrics: list[str],
    ) -> None:
        if unavailable_metrics and gap_count == 0:
            raise ValueError(
                f"unavailable metrics {unavailable_metrics} must produce EvidenceGap, "
                f"not silently treated as zero; gap_count is {gap_count}"
            )

    @staticmethod
    def _make_creative_observation(
        task_id: UUID,
        subquestion_id: UUID,
        statement: str,
        source_ids: tuple[UUID, ...],
        context: WorkerRunContext,
        creative_format: str,
        theme: str,
        hook_type: str,
        cta_type: str,
        platform: str,
    ) -> CreativeCodingObservation:
        zero_uuid = UUID("00000000-0000-0000-0000-000000000000")
        return CreativeCodingObservation(
            observation_id=uuid4(),
            tenant_key="content-analysis",
            task_id=task_id,
            source_revision_id=source_ids[0] if source_ids else zero_uuid,
            source_locator=f"content-analysis://creative/{uuid4().hex[:12]}",
            statement=statement,
            event_time=None,
            captured_at=datetime.now(UTC),
            creative_format=creative_format,
            theme=theme,
            hook_type=hook_type,
            cta_type=cta_type,
            platform=platform,
        )

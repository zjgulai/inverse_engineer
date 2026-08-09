"""Channel Radar Worker — channel change, rhythm, anomaly and time-window analysis."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    Observation,
)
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


class ChannelRadarWorker(BaseWorker):
    """Detects channel changes, rhythm shifts, anomalies, and time-window signals."""

    @property
    def worker_name(self) -> str:
        return "channel_radar"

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

        now_obs = self._make_observation(
            input.task_id,
            input.subquestion_id,
            f"Channel radar scan initiated for objective: {input.objective[:200]}",
            None,
            input.allowed_source_ids,
        )
        observations.append(now_obs)

        window_str = f"{context.time_start.date()}/{context.time_end.date()}"

        metric_requests.extend([
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=input.task_id,
                subquestion_id=input.subquestion_id,
                operation=MetricOperation.TOP_K_SHARE,
                label="channel_mix_share",
                unit="percent",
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
                operation=MetricOperation.MEAN,
                label="channel_performance_mean",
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
                label="channel_performance_median",
                unit="engagement_rate",
                grain=context.market_locale,
                window=window_str,
                timezone=context.market_timezone,
                entity_ids=(),
                source_ids=input.allowed_source_ids,
                claim_id=None,
            ),
        ])

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="Channel presence detected for the observation window",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note=(
                    "BASELINE: single-window detection; no trend claimed. "
                    "Two periods cannot establish a trend. "
                    "sum(followers) is potential audience sum, never reach."
                ),
            )
        )

        if len(input.allowed_source_ids) < 3:
            gaps.append(
                EvidenceGap(
                    gap_id=uuid4(),
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    description=(
                        "Insufficient sources for channel trend detection; "
                        "minimum 3 windows required to establish a trend"
                    ),
                    caused_by="INSUFFICIENT_SOURCES",
                )
            )

        stop_reason = "evidence_sufficient" if proposed_claims else "no_data"
        return observations, metric_requests, proposed_claims, gaps, contradictions, stop_reason

    def _reject_trend_from_two_periods(self, num_periods: int) -> None:
        if num_periods < 3:
            raise ValueError(
                f"trend requires at least 3 periods; received {num_periods}. "
                "Two periods cannot establish a trend."
            )

    def _reject_reach_claim(self, metric_label: str) -> None:
        if "follower" in metric_label.lower() and "reach" in metric_label.lower():
            raise ValueError(
                "sum(followers) is potential audience sum — never reach"
            )

    def _reject_mean_without_median_or_topk(
        self, metric_requests: list[MetricRequest]
    ) -> None:
        operations = {mr.operation for mr in metric_requests}
        has_mean = MetricOperation.MEAN in operations
        has_median = MetricOperation.MEDIAN in operations
        has_topk = MetricOperation.TOP_K_SHARE in operations
        if has_mean and not (has_median or has_topk):
            raise ValueError(
                "mean without median or top-k share cannot support a performance trend claim"
            )

    @staticmethod
    def _make_observation(
        task_id: UUID,
        subquestion_id: UUID,
        statement: str,
        event_time: object | None,
        source_ids: tuple[UUID, ...],
    ) -> Observation:
        return Observation(
            observation_id=uuid4(),
            tenant_key="channel-radar",
            task_id=task_id,
            source_revision_id=source_ids[0] if source_ids else UUID(
                "00000000-0000-0000-0000-000000000000"
            ),
            source_locator=f"channel-radar://{uuid4().hex[:12]}",
            statement=statement,
            event_time=event_time,
            captured_at=datetime.now(UTC),
        )

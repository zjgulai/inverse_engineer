"""DR-T7: Worker contracts + Channel Radar + VOC/JTBD — comprehensive tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    Observation,
)
from app.models.contracts import ModelBudget
from app.workers.base import BaseWorker
from app.workers.channel_radar import ChannelRadarWorker
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
)
from app.workers.voc_jtbd import VocJtbdWorker


def _make_model_budget() -> ModelBudget:
    return ModelBudget(
        max_input_tokens=4000,
        max_output_tokens=1000,
        max_cost_usd=Decimal("2.50"),
        max_wall_seconds=120,
    )


def _make_worker_input(**overrides: object) -> WorkerInput:
    defaults: dict[str, object] = {
        "task_id": uuid4(),
        "subquestion_id": uuid4(),
        "objective": "Analyze channel presence",
        "allowed_source_ids": (uuid4(), uuid4(), uuid4()),
        "source_budget": 5,
        "model_budget": _make_model_budget(),
        "required_output_claim_types": (ClaimType.FACT,),
    }
    defaults.update(overrides)
    return WorkerInput(**defaults)


def _make_context(**overrides: object) -> WorkerRunContext:
    now = datetime.now(UTC)
    defaults: dict[str, object] = {
        "worker_run_id": uuid4(),
        "market_country": "US",
        "market_locale": "en-US",
        "market_currency": "USD",
        "market_timezone": "America/Los_Angeles",
        "time_start": now - timedelta(days=90),
        "time_end": now,
        "allowed_connectors": ("web_page",),
        "evidence_bundle_version": 1,
        "deadline": now + timedelta(hours=1),
    }
    defaults.update(overrides)
    return WorkerRunContext(**defaults)


def _make_observation(tenant_key: str = "test-tenant") -> Observation:
    return Observation(
        observation_id=uuid4(),
        tenant_key=tenant_key,
        task_id=uuid4(),
        source_revision_id=uuid4(),
        source_locator="test://locator/1",
        statement="A test observation",
        event_time=None,
        captured_at=datetime.now(UTC),
    )


class TestMetricOperationAllowlist:
    def test_only_allowed_operations_exist(self) -> None:
        allowed = {
            "count", "count_distinct", "sum", "mean", "median",
            "ratio", "percent_change", "share", "top_k_share",
        }
        assert {op.value for op in MetricOperation} == allowed

    def test_rejects_unknown_operation_literal(self) -> None:
        with pytest.raises(ValueError):
            MetricOperation("percentile")


class TestMetricRequestContracts:
    def test_ratio_requires_at_least_two_entities(self) -> None:
        with pytest.raises(ValidationError, match="at least two entity"):
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.RATIO,
                label="bad_ratio",
                unit="ratio",
                grain="monthly",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(uuid4(),),
                source_ids=(uuid4(),),
                claim_id=None,
            )

    def test_percent_change_requires_exactly_two_entities(self) -> None:
        with pytest.raises(ValidationError, match="exactly two period"):
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.PERCENT_CHANGE,
                label="bad_pct",
                unit="percent",
                grain="monthly",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(uuid4(), uuid4(), uuid4()),
                source_ids=(uuid4(),),
                claim_id=None,
            )


class TestProposedClaimContracts:
    def test_rejects_forecast_claim_type(self) -> None:
        with pytest.raises(ValidationError, match="must be one of"):
            ProposedClaim(
                claim_type=ClaimType.FORECAST,
                statement="Will grow 30% Q3",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.LOW,
                source_ids=[uuid4()],
                window="2026-Q3",
                grain="quarterly",
                timezone="UTC",
            )

    def test_accepts_recommendation_claim_type(self) -> None:
        claim = ProposedClaim(
            claim_type=ClaimType.RECOMMENDATION,
            statement="We recommend increasing ad spend",
            subject_entity_ids=[],
            metric_request_id=None,
            event_time_start=None,
            event_time_end=None,
            confidence_level=ConfidenceLevel.LOW,
            source_ids=[uuid4()],
            window="2026-Q3",
            grain="quarterly",
            timezone="UTC",
        )
        assert claim.claim_type == ClaimType.RECOMMENDATION

    def test_calculation_claim_requires_metric_request_id(self) -> None:
        with pytest.raises(ValidationError, match="calculation claim requires"):
            ProposedClaim(
                claim_type=ClaimType.CALCULATION,
                statement="Revenue grew 15%",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=[uuid4(), uuid4()],
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_high_confidence_requires_two_sources(self) -> None:
        with pytest.raises(ValidationError, match="at least two source"):
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="One source is not enough for HIGH confidence",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.HIGH,
                source_ids=[uuid4()],
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_insufficient_confidence_cannot_cite_sources(self) -> None:
        with pytest.raises(ValidationError, match="INSUFFICIENT confidence cannot cite"):
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement="No data to support this",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.INSUFFICIENT,
                source_ids=[uuid4()],
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_non_insufficient_requires_at_least_one_source(self) -> None:
        with pytest.raises(ValidationError, match="at least one source"):
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="No sources cited",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=[],
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_event_time_end_before_start(self) -> None:
        now = datetime.now(UTC)
        with pytest.raises(ValidationError, match="event_time_end cannot be earlier"):
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="Bad time range",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=now,
                event_time_end=now - timedelta(days=1),
                confidence_level=ConfidenceLevel.LOW,
                source_ids=[uuid4()],
                window="2026-Q2",
                grain="quarterly",
                timezone="UTC",
            )


class TestWorkerInputContracts:
    def test_rejects_unknown_claim_type_in_required_output(self) -> None:
        with pytest.raises(ValidationError, match="contains unknown type"):
            WorkerInput(
                task_id=uuid4(),
                subquestion_id=uuid4(),
                objective="Test",
                allowed_source_ids=(uuid4(),),
                source_budget=1,
                model_budget=_make_model_budget(),
                required_output_claim_types=("forecast",),
            )

    def test_rejects_negative_source_budget(self) -> None:
        with pytest.raises(ValidationError):
            _make_worker_input(source_budget=-1)

    def test_accepts_zero_source_budget(self) -> None:
        wi = _make_worker_input(source_budget=0)
        assert wi.source_budget == 0

    def test_rejects_negative_model_cost(self) -> None:
        with pytest.raises(ValidationError):
            _make_worker_input(
                model_budget=ModelBudget(
                    max_input_tokens=1000,
                    max_output_tokens=500,
                    max_cost_usd=Decimal("-0.01"),
                    max_wall_seconds=60,
                )
            )

    def test_valid_input_passes(self) -> None:
        wi = _make_worker_input()
        assert wi.task_id is not None
        assert wi.source_budget == 5


class TestWorkerOutputContracts:
    def test_output_without_evidence_needs_missing_or_stop(self) -> None:
        with pytest.raises(ValidationError):
            WorkerOutput(
                worker_run_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                observations=(),
                metric_requests=(),
                proposed_claims=(),
                missing_evidence=(),
                contradictions=(),
                stop_reason="",
            )

    def test_output_with_evidence_requires_valid_stop_reason(self) -> None:
        obs = _make_observation()
        with pytest.raises(ValidationError):
            WorkerOutput(
                worker_run_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                observations=(obs,),
                metric_requests=(),
                proposed_claims=(),
                missing_evidence=(),
                contradictions=(),
                stop_reason="invalid_stop",
            )

    def test_output_with_missing_evidence_valid(self) -> None:
        gap = EvidenceGap(
            gap_id=uuid4(),
            task_id=uuid4(),
            subquestion_id=uuid4(),
            description="No data available",
            caused_by="NO_DATA",
        )
        kw = WorkerOutput(
            worker_run_id=uuid4(),
            task_id=uuid4(),
            subquestion_id=uuid4(),
            observations=(),
            metric_requests=(),
            proposed_claims=(),
            missing_evidence=(gap,),
            contradictions=(),
            stop_reason="no_data",
        )
        assert kw.missing_evidence[0].caused_by == "NO_DATA"


class TestEvidenceGapContracts:
    def test_gap_creation(self) -> None:
        gap = EvidenceGap(
            gap_id=uuid4(),
            task_id=uuid4(),
            subquestion_id=uuid4(),
            description="Source unavailable for competitor analysis",
            caused_by="SOURCE_UNAVAILABLE",
        )
        assert gap.caused_by == "SOURCE_UNAVAILABLE"


class TestContradictionContracts:
    def test_contradiction_creation(self) -> None:
        c = Contradiction(
            contradiction_id=uuid4(),
            task_id=uuid4(),
            subquestion_id=uuid4(),
            claim_id_a=uuid4(),
            claim_id_b=uuid4(),
            dimension="revenue",
        )
        assert c.dimension == "revenue"


class _TestWorker(BaseWorker):
    @property
    def worker_name(self) -> str:
        return "test_worker"

    async def _execute_impl(
        self, input, context,
    ):
        obs = Observation(
            observation_id=uuid4(),
            tenant_key="test",
            task_id=input.task_id,
            source_revision_id=uuid4(),
            source_locator="test://loc",
            statement="test observation",
            event_time=None,
            captured_at=datetime.now(UTC),
        )
        return [obs], [], [], [], [], "evidence_sufficient"


class TestBaseWorker:
    @pytest.mark.asyncio
    async def test_output_has_valid_stop_reason(self) -> None:
        worker = ChannelRadarWorker()
        wi = _make_worker_input()
        output = await worker.execute(wi, _make_context())
        assert output.stop_reason in {
            "evidence_sufficient", "no_data", "budget_exhausted", "deadline", "cancelled"
        }

    @pytest.mark.asyncio
    async def test_rejects_unbounded_observation_text(self) -> None:
        worker = ChannelRadarWorker()
        cls = type(worker)
        with pytest.raises(ValueError, match="10 KiB"):
            cls._check_unbounded_text(
                observations=[Observation(
                    observation_id=uuid4(),
                    tenant_key="test",
                    task_id=uuid4(),
                    source_revision_id=uuid4(),
                    source_locator="test://loc",
                    statement="x" * 11000,
                    event_time=None,
                    captured_at=datetime.now(UTC),
                )],
                metric_requests=[],
                proposed_claims=[],
            )

    @pytest.mark.asyncio
    async def test_rejects_unbounded_claim_text(self) -> None:
        worker = ChannelRadarWorker()
        cls = type(worker)
        with pytest.raises(ValueError, match="10 KiB"):
            cls._check_unbounded_text(
                observations=[],
                metric_requests=[],
                proposed_claims=[ProposedClaim(
                    claim_type=ClaimType.FACT,
                    statement="x" * 11000,
                    subject_entity_ids=[],
                    metric_request_id=None,
                    event_time_start=None,
                    event_time_end=None,
                    confidence_level=ConfidenceLevel.LOW,
                    source_ids=[uuid4()],
                    window="2026",
                    grain="yearly",
                    timezone="UTC",
                )],
            )


class TestChannelRadarTrendRules:
    @pytest.mark.asyncio
    async def test_worker_executes_and_produces_valid_output(self) -> None:
        worker = ChannelRadarWorker()
        wi = _make_worker_input(
            objective="Analyze channel changes during Q1-Q2",
            allowed_source_ids=(uuid4(), uuid4(), uuid4()),
        )
        output = await worker.execute(wi, _make_context())
        assert output.observations
        assert output.metric_requests
        assert output.proposed_claims
        assert output.stop_reason == "evidence_sufficient"

    @pytest.mark.asyncio
    async def test_insufficient_sources_produces_gap(self) -> None:
        worker = ChannelRadarWorker()
        wi = _make_worker_input(
            allowed_source_ids=(uuid4(), uuid4()),
        )
        output = await worker.execute(wi, _make_context())
        gaps_text = " ".join(g.description for g in output.missing_evidence)
        assert "Insufficient" in gaps_text or "trend" in gaps_text.lower()

    def test_two_periods_cannot_establish_trend(self) -> None:
        worker = ChannelRadarWorker()
        with pytest.raises(ValueError, match="at least 3 periods"):
            worker._reject_trend_from_two_periods(2)
        worker._reject_trend_from_two_periods(3)

    def test_sum_followers_never_reach(self) -> None:
        worker = ChannelRadarWorker()
        with pytest.raises(ValueError, match="sum"):
            worker._reject_reach_claim("follower count by reach")

    def test_sum_followers_valid_for_audience_sum(self) -> None:
        worker = ChannelRadarWorker()
        worker._reject_reach_claim("audience size")

    def test_mean_without_median_or_topk_rejected(self) -> None:
        worker = ChannelRadarWorker()
        mean_only = [
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.MEAN,
                label="mean_only",
                unit="rate",
                grain="daily",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(),
                source_ids=(uuid4(),),
                claim_id=None,
            )
        ]
        with pytest.raises(ValueError, match="mean without median or top-k"):
            worker._reject_mean_without_median_or_topk(mean_only)

    def test_mean_with_median_passes(self) -> None:
        worker = ChannelRadarWorker()
        requests = [
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.MEAN,
                label="mean",
                unit="rate",
                grain="daily",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(),
                source_ids=(uuid4(),),
                claim_id=None,
            ),
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.MEDIAN,
                label="median",
                unit="rate",
                grain="daily",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(),
                source_ids=(uuid4(),),
                claim_id=None,
            ),
        ]
        worker._reject_mean_without_median_or_topk(requests)

    def test_mean_with_topk_share_passes(self) -> None:
        worker = ChannelRadarWorker()
        requests = [
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.MEAN,
                label="mean",
                unit="rate",
                grain="daily",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(),
                source_ids=(uuid4(),),
                claim_id=None,
            ),
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                operation=MetricOperation.TOP_K_SHARE,
                label="topk",
                unit="percent",
                grain="daily",
                window="2026-Q1",
                timezone="UTC",
                entity_ids=(),
                source_ids=(uuid4(),),
                claim_id=None,
            ),
        ]
        worker._reject_mean_without_median_or_topk(requests)


class TestVocJtbdCoverageRules:
    def test_coverage_is_classified_over_total(self) -> None:
        worker = VocJtbdWorker()
        coverage = worker.assert_coverage_rule(193, 364)
        assert coverage == pytest.approx(193 / 364)

    def test_multi_label_totals_rejected_as_denominator(self) -> None:
        worker = VocJtbdWorker()
        multi_label_sum = 297
        with pytest.raises(ValueError, match="multi-label"):
            worker.assert_coverage_rule(193, 364, misused_denominator=multi_label_sum)

    def test_total_zero_raises_error(self) -> None:
        worker = VocJtbdWorker()
        with pytest.raises(ValueError, match="total must be positive"):
            worker.assert_coverage_rule(0, 0)

    def test_single_anecdote_cannot_produce_above_low(self) -> None:
        worker = VocJtbdWorker()
        result_low = worker.assert_single_anecdote_confidence(1)
        assert result_low is ConfidenceLevel.LOW
        result_med = worker.assert_single_anecdote_confidence(2)
        assert result_med is ConfidenceLevel.MEDIUM


class TestVocJtbdWorkerExecution:
    @pytest.mark.asyncio
    async def test_worker_executes_with_364_comments(self) -> None:
        worker = VocJtbdWorker()
        wi = _make_worker_input(
            objective="Analyze user feedback on onboarding",
            allowed_source_ids=(uuid4(), uuid4(), uuid4()),
        )
        output = await worker.execute(wi, _make_context())

        assert len(output.observations) == 1
        obs_text = output.observations[0].statement
        assert "364" in obs_text
        assert "193" in obs_text

        assert len(output.metric_requests) == 2
        operations = {mr.operation for mr in output.metric_requests}
        assert operations == {MetricOperation.COUNT, MetricOperation.COUNT_DISTINCT}

        assert output.proposed_claims
        assert output.stop_reason == "evidence_sufficient"

    @pytest.mark.asyncio
    async def test_low_coverage_produces_gap(self) -> None:
        worker = VocJtbdWorker()
        wi = _make_worker_input(
            allowed_source_ids=(uuid4(),),
        )
        output = await worker.execute(wi, _make_context())
        assert output.missing_evidence
        assert any("coverage" in g.description.lower() for g in output.missing_evidence)

    def test_rejects_raw_pii_in_observation(self) -> None:
        worker = VocJtbdWorker()
        context = _make_context()
        with pytest.raises(ValueError, match="raw PII"):
            worker._make_voc_observation(
                uuid4(), uuid4(),
                "User @john_doe123 reported issue",
                (uuid4(),),
                context,
            )

    def test_pseudonymize_removes_pii(self) -> None:
        worker = VocJtbdWorker()
        result = worker._pseudonymize("Contact @user123 or user@example.com")
        assert "@user123" not in result
        assert "user@example.com" not in result
        assert "[REDACTED]" in result

    def test_no_pii_passes(self) -> None:
        worker = VocJtbdWorker()
        context = _make_context()
        obs = worker._make_voc_observation(
            uuid4(), uuid4(),
            "The onboarding flow is confusing for new users",
            (uuid4(),),
            context,
        )
        assert "confusing" in obs.statement

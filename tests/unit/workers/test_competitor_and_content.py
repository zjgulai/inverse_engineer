"""DR-T8: Competitor Research + Content Analysis Workers — comprehensive tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.evidence.contracts import ClaimType, ConfidenceLevel, Observation
from app.models.contracts import ModelBudget
from app.workers.competitor_research import (
    CompetitorActionObservation,
    CompetitorResearchWorker,
    OrganizationSignal,
)
from app.workers.content_analysis import ContentAnalysisWorker, CreativeCodingObservation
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


def _make_model_budget() -> ModelBudget:
    return ModelBudget(
        max_input_tokens=4000, max_output_tokens=1000,
        max_cost_usd=Decimal("2.50"), max_wall_seconds=120,
    )


def _make_worker_input(**overrides: object) -> WorkerInput:
    defaults: dict[str, object] = {
        "task_id": uuid4(), "subquestion_id": uuid4(),
        "objective": "Research competitor landscape",
        "allowed_source_ids": (uuid4(), uuid4(), uuid4()),
        "source_budget": 5,
        "model_budget": _make_model_budget(),
        "required_output_claim_types": (ClaimType.FACT, ClaimType.INFERENCE),
    }
    defaults.update(overrides)
    return WorkerInput(**defaults)


def _make_context(**overrides: object) -> WorkerRunContext:
    now = datetime.now(UTC)
    defaults: dict[str, object] = {
        "worker_run_id": uuid4(), "market_country": "US", "market_locale": "en-US",
        "market_currency": "USD", "market_timezone": "America/Los_Angeles",
        "time_start": now - timedelta(days=90), "time_end": now,
        "allowed_connectors": ("web_page",), "evidence_bundle_version": 1,
        "deadline": now + timedelta(hours=1),
    }
    defaults.update(overrides)
    return WorkerRunContext(**defaults)


class TestCompetitorActionObservation:
    def test_valid_observation_requires_entity_market_platform(self) -> None:
        obs = CompetitorActionObservation(
            observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
            source_revision_id=uuid4(), source_locator="competitor://e/1",
            statement="Brand X launched new pricing", event_time=None, captured_at=datetime.now(UTC),
            entity="Brand X", market="US", window="2026-Q2", grain="quarterly", platform="web_page",
        )
        assert obs.entity == "Brand X"
        assert obs.market == "US"

    def test_missing_entity_raises(self) -> None:
        with pytest.raises(ValidationError):
            CompetitorActionObservation(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="competitor://e/1",
                statement="Launched new pricing", event_time=None, captured_at=datetime.now(UTC),
                entity="", market="US", window="2026-Q2", grain="quarterly", platform="web_page",
            )

    def test_missing_market_raises(self) -> None:
        with pytest.raises(ValidationError):
            CompetitorActionObservation(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="competitor://e/1",
                statement="Brand X launched", event_time=None, captured_at=datetime.now(UTC),
                entity="Brand X", market="", window="2026-Q2", grain="quarterly", platform="web_page",
            )

    def test_missing_platform_raises(self) -> None:
        with pytest.raises(ValidationError):
            CompetitorActionObservation(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="competitor://e/1",
                statement="Brand X launched", event_time=None, captured_at=datetime.now(UTC),
                entity="Brand X", market="US", window="2026-Q2", grain="quarterly", platform="",
            )


class TestOrganizationSignal:
    def test_job_listing_is_org_signal_not_fact(self) -> None:
        signal = OrganizationSignal(
            observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
            source_revision_id=uuid4(), source_locator="jobs://l/1",
            statement="Brand Y posted 15 AI roles", event_time=None, captured_at=datetime.now(UTC),
            entity="Brand Y", signal_type="job_listing", role_count=15,
            functional_area="AI Engineering", org_scope="team_level",
        )
        assert signal.signal_type == "job_listing"
        assert signal.org_scope == "team_level"

    def test_job_listing_cannot_be_company_wide(self) -> None:
        with pytest.raises(ValidationError):
            OrganizationSignal(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="jobs://l/1",
                statement="Brand Y posted AI roles", event_time=None, captured_at=datetime.now(UTC),
                entity="Brand Y", signal_type="job_listing", role_count=5,
                functional_area="AI Engineering", org_scope="company_wide",
            )

    def test_job_listing_cannot_be_strategic(self) -> None:
        with pytest.raises(ValidationError):
            OrganizationSignal(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="jobs://l/1",
                statement="Brand Y posted AI roles", event_time=None, captured_at=datetime.now(UTC),
                entity="Brand Y", signal_type="job_listing", role_count=5,
                functional_area="AI Engineering", org_scope="strategic_direction",
            )

    def test_job_listing_valid_scopes(self) -> None:
        for scope in ("team_level", "department_level"):
            signal = OrganizationSignal(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="jobs://l/1",
                statement="Brand Y posted roles", event_time=None, captured_at=datetime.now(UTC),
                entity="Brand Y", signal_type="job_listing", role_count=5,
                functional_area="Engineering", org_scope=scope,
            )
            assert signal.org_scope == scope


class TestCompetitorResearchDowngradeRules:
    def test_parent_spend_without_relationship_rejected(self) -> None:
        worker = CompetitorResearchWorker()
        with pytest.raises(ValueError, match="parent-company.*without.*relationship"):
            worker._reject_parent_spend_for_sub_brand("BigCorp", "LittleApp", has_explicit_relationship=False)

    def test_parent_spend_with_relationship_allowed(self) -> None:
        worker = CompetitorResearchWorker()
        worker._reject_parent_spend_for_sub_brand("BigCorp", "LittleApp", has_explicit_relationship=True)

    def test_job_listing_is_org_signal_only(self) -> None:
        worker = CompetitorResearchWorker()
        assert worker._classify_job_listing_signal("team_level") == "org_signal_only"
        assert worker._classify_job_listing_signal("department_level") == "org_signal_only"

    def test_job_listing_rejected_as_strategy_fact(self) -> None:
        worker = CompetitorResearchWorker()
        signal = OrganizationSignal(
            observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
            source_revision_id=uuid4(), source_locator="jobs://l/1",
            statement="Brand posted roles", event_time=None, captured_at=datetime.now(UTC),
            entity="Brand Y", signal_type="job_listing", role_count=3,
            functional_area="Engineering", org_scope="team_level",
        )
        with pytest.raises(ValueError, match="job listing.*not.*strategy fact"):
            worker._reject_job_listing_as_strategy_fact(signal, "Brand Y is pivoting to AI")

    def test_job_listing_as_org_signal_passes(self) -> None:
        worker = CompetitorResearchWorker()
        signal = OrganizationSignal(
            observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
            source_revision_id=uuid4(), source_locator="jobs://l/1",
            statement="Brand posted roles", event_time=None, captured_at=datetime.now(UTC),
            entity="Brand Y", signal_type="job_listing", role_count=3,
            functional_area="Engineering", org_scope="team_level",
        )
        worker._reject_job_listing_as_strategy_fact(signal, "Brand Y is expanding its engineering team")

    def test_campaign_requires_direct_attribution(self) -> None:
        worker = CompetitorResearchWorker()
        with pytest.raises(ValueError, match="campaign.*requires direct.*attribution"):
            worker._assert_campaign_attribution("Brand Z", "US", "2026-Q3", False, False, False)

    def test_campaign_full_attribution_passes(self) -> None:
        worker = CompetitorResearchWorker()
        worker._assert_campaign_attribution("Brand Z", "US", "2026-Q3", True, True, True)

    def test_campaign_missing_market_rejected(self) -> None:
        worker = CompetitorResearchWorker()
        with pytest.raises(ValueError, match="campaign.*requires direct.*attribution"):
            worker._assert_campaign_attribution("Brand Z", "US", "2026-Q3", True, False, True)


class TestCompetitorResearchWorkerExecution:
    @pytest.mark.asyncio
    async def test_worker_produces_valid_output(self) -> None:
        worker = CompetitorResearchWorker()
        wi = _make_worker_input(objective="Analyze competitor pricing", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        assert output.observations
        assert output.proposed_claims
        assert output.stop_reason == "evidence_sufficient"

    @pytest.mark.asyncio
    async def test_worker_never_produces_forecast(self) -> None:
        worker = CompetitorResearchWorker()
        wi = _make_worker_input(objective="Analyze competitor pricing", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        for claim in output.proposed_claims:
            assert claim.claim_type != ClaimType.FORECAST


class TestCreativeCodingObservation:
    def test_valid_observation(self) -> None:
        obs = CreativeCodingObservation(
            observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
            source_revision_id=uuid4(), source_locator="content://c/1",
            statement="Video ad", event_time=None, captured_at=datetime.now(UTC),
            creative_format="video_testimonial", theme="social_proof",
            hook_type="emotional_pain_point", cta_type="free_trial", platform="tiktok",
        )
        assert obs.creative_format == "video_testimonial"
        assert obs.platform == "tiktok"

    def test_missing_format_raises(self) -> None:
        with pytest.raises(ValidationError):
            CreativeCodingObservation(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="content://c/1",
                statement="Video ad", event_time=None, captured_at=datetime.now(UTC),
                creative_format="", theme="x", hook_type="x", cta_type="x", platform="tiktok",
            )

    def test_missing_platform_raises(self) -> None:
        with pytest.raises(ValidationError):
            CreativeCodingObservation(
                observation_id=uuid4(), tenant_key="test", task_id=uuid4(),
                source_revision_id=uuid4(), source_locator="content://c/1",
                statement="Video ad", event_time=None, captured_at=datetime.now(UTC),
                creative_format="video_testimonial", theme="x", hook_type="x", cta_type="x", platform="",
            )


class TestContentAnalysisCoverageRules:
    def test_coverage_reproducible(self) -> None:
        worker = ContentAnalysisWorker()
        result = worker._assert_coverage_reproducible(["a", "b", "c"], 100, 85)
        assert result is True

    def test_coverage_denominator_must_be_total(self) -> None:
        worker = ContentAnalysisWorker()
        with pytest.raises(ValueError, match="denominator must be total"):
            worker._assert_coverage_reproducible(["a", "b"], 100, 85, denominator_override=50)

    def test_mean_without_median_or_topk_rejected(self) -> None:
        worker = ContentAnalysisWorker()
        with pytest.raises(ValueError, match="mean.*requires median.*or.*top-k"):
            worker._reject_mean_without_pairing(has_mean=True, has_median=False, has_topk=False)

    def test_mean_with_median_passes(self) -> None:
        worker = ContentAnalysisWorker()
        worker._reject_mean_without_pairing(has_mean=True, has_median=True, has_topk=False)

    def test_mean_with_topk_passes(self) -> None:
        worker = ContentAnalysisWorker()
        worker._reject_mean_without_pairing(has_mean=True, has_median=False, has_topk=True)


class TestContentAnalysisCrossPlatformRules:
    def test_cross_platform_comparison_rejected(self) -> None:
        worker = ContentAnalysisWorker()
        with pytest.raises(ValueError, match="platform-native.*cross-platform"):
            worker._reject_cross_platform_comparison("engagement_rate", "tiktok", "linkedin")

    def test_same_platform_allowed(self) -> None:
        worker = ContentAnalysisWorker()
        worker._reject_cross_platform_comparison("engagement_rate", "tiktok", "tiktok")

    def test_unavailable_metric_produces_gap_not_zero(self) -> None:
        worker = ContentAnalysisWorker()
        with pytest.raises(ValueError, match=r"unavailable metric"):
            worker._assert_unavailable_metric_not_zero(gap_count=0, unavailable_metrics=["linkedin_sov"])

    def test_unavailable_metric_with_gap_passes(self) -> None:
        worker = ContentAnalysisWorker()
        worker._assert_unavailable_metric_not_zero(gap_count=1, unavailable_metrics=["linkedin_sov"])


class TestContentAnalysisWorkerExecution:
    @pytest.mark.asyncio
    async def test_worker_produces_valid_output(self) -> None:
        worker = ContentAnalysisWorker()
        wi = _make_worker_input(objective="Analyze creative content", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        assert output.observations
        assert output.proposed_claims
        assert output.stop_reason == "evidence_sufficient"

    @pytest.mark.asyncio
    async def test_worker_never_produces_forecast(self) -> None:
        worker = ContentAnalysisWorker()
        wi = _make_worker_input(objective="Analyze creative content", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        for claim in output.proposed_claims:
            assert claim.claim_type != ClaimType.FORECAST

    @pytest.mark.asyncio
    async def test_worker_produces_gaps_for_limited_sources(self) -> None:
        worker = ContentAnalysisWorker()
        wi = _make_worker_input(objective="Analyze content", allowed_source_ids=(uuid4(),), source_budget=1)
        output = await worker.execute(wi, _make_context())
        assert output.missing_evidence
        assert any("unavailable" in g.description.lower() or "metric" in g.description.lower()
                   for g in output.missing_evidence)

    def test_creative_observation_factory(self) -> None:
        worker = ContentAnalysisWorker()
        obs = worker._make_creative_observation(
            task_id=uuid4(), subquestion_id=uuid4(), statement="UGC format test",
            source_ids=(uuid4(),), context=_make_context(),
            creative_format="ugc", theme="transformation", hook_type="before_after",
            cta_type="shop_now", platform="instagram",
        )
        assert obs.creative_format == "ugc"
        assert obs.platform == "instagram"

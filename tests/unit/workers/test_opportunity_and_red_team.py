"""DR-T9: Opportunity Scoring + Red-team + Counterevidence — comprehensive tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from app.evidence.contracts import ClaimType, ConfidenceLevel, ValidationState
from app.models.contracts import ModelBudget
from app.validation.counterevidence import CounterevidenceCategory, CounterevidenceRecord
from app.workers.contracts import WorkerInput, WorkerRunContext
from app.workers.opportunity_scoring import (
    OpportunityDimension,
    OpportunityScoringWorker,
)
from app.workers.red_team import RedTeamWorker


def _make_model_budget() -> ModelBudget:
    return ModelBudget(
        max_input_tokens=4000, max_output_tokens=1000,
        max_cost_usd=Decimal("2.50"), max_wall_seconds=120,
    )


def _make_worker_input(**overrides: object) -> WorkerInput:
    defaults: dict[str, object] = {
        "task_id": uuid4(), "subquestion_id": uuid4(),
        "objective": "Score market opportunities",
        "allowed_source_ids": (uuid4(), uuid4(), uuid4()),
        "source_budget": 5,
        "model_budget": _make_model_budget(),
        "required_output_claim_types": (ClaimType.INFERENCE, ClaimType.RECOMMENDATION),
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


def _make_dimensions() -> list[OpportunityDimension]:
    cid = uuid4()
    return [
        OpportunityDimension(dimension="demand", weight=Decimal("0.25"), score=Decimal("0.70"), cited_claim_id=cid, rationale="a"),
        OpportunityDimension(dimension="whitespace", weight=Decimal("0.25"), score=Decimal("0.60"), cited_claim_id=cid, rationale="b"),
        OpportunityDimension(dimension="feasibility", weight=Decimal("0.20"), score=Decimal("0.75"), cited_claim_id=cid, rationale="c"),
        OpportunityDimension(dimension="evidence_quality", weight=Decimal("0.15"), score=Decimal("0.65"), cited_claim_id=cid, rationale="d"),
        OpportunityDimension(dimension="risk", weight=Decimal("0.15"), score=Decimal("0.55"), cited_claim_id=cid, rationale="e"),
    ]


class TestCounterevidenceRecord:
    def test_all_five_categories_exist(self) -> None:
        expected = {"common_root", "alternative_explanation", "causal_leap", "time_metric_mismatch", "regulatory_risk"}
        actual = {c.value for c in CounterevidenceCategory}
        assert actual == expected

    def test_record_creation(self) -> None:
        record = CounterevidenceRecord(
            counterevidence_id=uuid4(), task_id=uuid4(), target_claim_id=uuid4(),
            category=CounterevidenceCategory.CAUSAL_LEAP,
            description="Causal leap detected", severity="high", evidence_reference="ref://1",
        )
        assert record.category == CounterevidenceCategory.CAUSAL_LEAP
        assert record.severity == "high"

    def test_invalid_category_rejected(self) -> None:
        with pytest.raises(ValueError):
            CounterevidenceCategory("invalid_category")


class TestOpportunityScorerWeights:
    def test_weights_sum_exactly_one_passes(self) -> None:
        dims = _make_dimensions()
        OpportunityScoringWorker._validate_weights_sum_exactly_one(dims)

    def test_weights_sum_not_one_rejected(self) -> None:
        dims = _make_dimensions()
        dims[0] = OpportunityDimension(dimension="demand", weight=Decimal("0.30"), score=Decimal("0.70"), cited_claim_id=uuid4(), rationale="x")
        with pytest.raises(ValueError, match="decimal weights must sum exactly to 1"):
            OpportunityScoringWorker._validate_weights_sum_exactly_one(dims)

    def test_missing_required_dimension_no_total(self) -> None:
        dims = [
            OpportunityDimension(dimension="demand", weight=Decimal("1.00"), score=Decimal("0.70"), cited_claim_id=uuid4(), rationale="x"),
        ]
        with pytest.raises(ValueError, match="missing required dimensions"):
            OpportunityScoringWorker._validate_all_required_dimensions(dims)

    def test_all_five_dimensions_present_passes(self) -> None:
        dims = _make_dimensions()
        OpportunityScoringWorker._validate_all_required_dimensions(dims)

    def test_score_is_not_fact(self) -> None:
        with pytest.raises(ValueError, match="score is an inference/recommendation, never a fact"):
            OpportunityScoringWorker._reject_score_as_fact(ClaimType.FACT)

    def test_score_recommendation_passes(self) -> None:
        OpportunityScoringWorker._reject_score_as_fact(ClaimType.RECOMMENDATION)

    def test_score_inference_passes(self) -> None:
        OpportunityScoringWorker._reject_score_as_fact(ClaimType.INFERENCE)

    def test_weights_not_sum_one_helper(self) -> None:
        dims = _make_dimensions()
        dims[0] = OpportunityDimension(dimension="demand", weight=Decimal("0.26"), score=Decimal("0.70"), cited_claim_id=uuid4(), rationale="x")
        with pytest.raises(ValueError, match="decimal weights must sum exactly to 1"):
            OpportunityScoringWorker._reject_weights_not_sum_one(dims)

    def test_missing_dimension_helper(self) -> None:
        dims = [d for d in _make_dimensions() if d.dimension != "risk"]
        with pytest.raises(ValueError, match="missing required dimensions"):
            OpportunityScoringWorker._reject_missing_dimension(dims)

    def test_uncited_dimension_rejected(self) -> None:
        from pydantic import ValidationError
        with pytest.raises(ValidationError):
            OpportunityDimension(
                dimension="demand", weight=Decimal("1.00"), score=Decimal("0.70"),
                cited_claim_id=None, rationale="x",
            )


class TestOpportunityScorerExecution:
    @pytest.mark.asyncio
    async def test_worker_produces_valid_output(self) -> None:
        worker = OpportunityScoringWorker()
        wi = _make_worker_input(objective="Score opportunities", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        assert output.observations
        assert output.proposed_claims
        assert output.stop_reason == "evidence_sufficient"
        types = {c.claim_type for c in output.proposed_claims}
        assert ClaimType.FACT not in types
        recommendations = [c for c in output.proposed_claims if c.claim_type == ClaimType.RECOMMENDATION]
        assert len(recommendations) >= 1

    @pytest.mark.asyncio
    async def test_worker_never_produces_fact(self) -> None:
        worker = OpportunityScoringWorker()
        wi = _make_worker_input(objective="Score opportunities", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        for claim in output.proposed_claims:
            assert claim.claim_type != ClaimType.FACT


class TestRedTeamCounterSearch:
    def test_high_impact_inference_requires_counter_search(self) -> None:
        with pytest.raises(ValueError, match="high-impact inference requires completed counter-search"):
            RedTeamWorker._assert_counter_search_completed(
                "Market is shifting to mobile-first", has_counter_search=False, has_source_unavailable=False,
            )

    def test_counter_search_completed_passes(self) -> None:
        RedTeamWorker._assert_counter_search_completed(
            "Market is shifting to mobile-first", has_counter_search=True, has_source_unavailable=False,
        )

    def test_source_unavailable_passes(self) -> None:
        RedTeamWorker._assert_counter_search_completed(
            "Market is shifting to mobile-first", has_counter_search=False, has_source_unavailable=True,
        )

    def test_red_team_cannot_mark_self_supported(self) -> None:
        with pytest.raises(ValueError, match="red-team cannot mark its own Claim as supported"):
            RedTeamWorker._assert_not_self_supported(ValidationState.SUPPORTED)

    def test_red_team_contested_passes(self) -> None:
        RedTeamWorker._assert_not_self_supported(ValidationState.CONTESTED)

    def test_red_team_not_final_adjudicator(self) -> None:
        with pytest.raises(ValueError, match="red-team cannot mark its own FACT claim as supported"):
            RedTeamWorker._assert_not_final_adjudicator(ClaimType.FACT, ValidationState.SUPPORTED)

    def test_red_team_inference_passes(self) -> None:
        RedTeamWorker._assert_not_final_adjudicator(ClaimType.INFERENCE, ValidationState.SUPPORTED)

    def test_all_five_categories_required(self) -> None:
        all_cats = set(CounterevidenceCategory)
        RedTeamWorker._assert_all_five_categories_present(all_cats)

    def test_missing_categories_rejected(self) -> None:
        partial = {CounterevidenceCategory.COMMON_ROOT, CounterevidenceCategory.ALTERNATIVE_EXPLANATION}
        with pytest.raises(ValueError, match="red-team must cover all 5 counterevidence categories"):
            RedTeamWorker._assert_all_five_categories_present(partial)


class TestRedTeamWorkerExecution:
    @pytest.mark.asyncio
    async def test_worker_produces_valid_output(self) -> None:
        worker = RedTeamWorker()
        wi = _make_worker_input(objective="Red-team review", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        assert output.observations
        assert output.proposed_claims
        assert output.stop_reason == "evidence_sufficient"

    @pytest.mark.asyncio
    async def test_worker_produces_five_observations(self) -> None:
        worker = RedTeamWorker()
        wi = _make_worker_input(objective="Red-team review", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        red_team_obs = [o for o in output.observations if "[RED-TEAM]" in o.statement]
        assert len(red_team_obs) == 5

    @pytest.mark.asyncio
    async def test_worker_never_produces_fact(self) -> None:
        worker = RedTeamWorker()
        wi = _make_worker_input(objective="Red-team review", allowed_source_ids=(uuid4(), uuid4(), uuid4()))
        output = await worker.execute(wi, _make_context())
        for claim in output.proposed_claims:
            assert claim.claim_type != ClaimType.FACT
            assert claim.claim_type == ClaimType.INFERENCE

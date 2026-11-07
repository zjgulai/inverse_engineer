"""DR-T8: Competitor Research + Content Analysis Workers — comprehensive tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.evidence.contracts import ClaimType
from app.models.contracts import ModelBudget
from app.workers.base import WorkerDraftError
from app.workers.competitor_research import (
    CompetitorActionObservation,
    CompetitorOrganizationSemantics,
    CompetitorResearchWorker,
    OrganizationSignal,
)
from app.workers.content_analysis import ContentAnalysisWorker, CreativeCodingObservation
from app.workers.contracts import (
    WorkerInput,
    WorkerRunContext,
)
from tests.integration.workers.test_worker_evidence_pipeline import (
    _context,
    _draft,
    _EvidenceReader,
    _Gateway,
    _input,
    _material,
    _Replay,
)


def _wired(worker_type):
    replay = _Replay()
    return worker_type(
        evidence_reader=_EvidenceReader(()),
        model_gateway=_Gateway(replay, {}),
        typed_output_replay=replay,
    )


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
        "tenant_key": "test-tenant",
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


def _capture_constructors(monkeypatch: pytest.MonkeyPatch, module: object, *names: str) -> None:
    def constructor(**values: object) -> SimpleNamespace:
        return SimpleNamespace(**values)

    for name in names:
        monkeypatch.setattr(module, name, constructor)


class TestCompetitorActionObservation:
    def test_valid_observation_requires_entity_market_platform(self) -> None:
        obs = CompetitorActionObservation(
            observation_id=uuid4(),
            tenant_key="test",
            task_id=uuid4(),
            source_id=uuid4(),
            chunk_id=uuid4(),
            source_revision_id=uuid4(),
            source_locator="competitor://e/1",
            statement="Brand X launched new pricing",
            event_time=None,
            captured_at=datetime.now(UTC),
            entity="Brand X",
            market="US",
            window="2026-Q2",
            grain="quarterly",
            platform="web_page",
        )
        assert obs.entity == "Brand X"
        assert obs.market == "US"

    def test_missing_entity_raises(self) -> None:
        with pytest.raises(ValidationError):
            CompetitorActionObservation(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="competitor://e/1",
                statement="Launched new pricing",
                event_time=None,
                captured_at=datetime.now(UTC),
                entity="",
                market="US",
                window="2026-Q2",
                grain="quarterly",
                platform="web_page",
            )

    def test_missing_market_raises(self) -> None:
        with pytest.raises(ValidationError):
            CompetitorActionObservation(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="competitor://e/1",
                statement="Brand X launched",
                event_time=None,
                captured_at=datetime.now(UTC),
                entity="Brand X",
                market="",
                window="2026-Q2",
                grain="quarterly",
                platform="web_page",
            )

    def test_missing_platform_raises(self) -> None:
        with pytest.raises(ValidationError):
            CompetitorActionObservation(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="competitor://e/1",
                statement="Brand X launched",
                event_time=None,
                captured_at=datetime.now(UTC),
                entity="Brand X",
                market="US",
                window="2026-Q2",
                grain="quarterly",
                platform="",
            )


class TestOrganizationSignal:
    def test_job_listing_is_org_signal_not_fact(self) -> None:
        signal = OrganizationSignal(
            observation_id=uuid4(),
            tenant_key="test",
            task_id=uuid4(),
            source_id=uuid4(),
            chunk_id=uuid4(),
            source_revision_id=uuid4(),
            source_locator="jobs://l/1",
            statement="Brand Y posted 15 AI roles",
            event_time=None,
            captured_at=datetime.now(UTC),
            entity="Brand Y",
            signal_type="job_listing",
            role_count=15,
            functional_area="AI Engineering",
            org_scope="team_level",
        )
        assert signal.signal_type == "job_listing"
        assert signal.org_scope == "team_level"

    def test_job_listing_cannot_be_company_wide(self) -> None:
        with pytest.raises(ValidationError):
            OrganizationSignal(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="jobs://l/1",
                statement="Brand Y posted AI roles",
                event_time=None,
                captured_at=datetime.now(UTC),
                entity="Brand Y",
                signal_type="job_listing",
                role_count=5,
                functional_area="AI Engineering",
                org_scope="company_wide",
            )

    def test_job_listing_cannot_be_strategic(self) -> None:
        with pytest.raises(ValidationError):
            OrganizationSignal(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="jobs://l/1",
                statement="Brand Y posted AI roles",
                event_time=None,
                captured_at=datetime.now(UTC),
                entity="Brand Y",
                signal_type="job_listing",
                role_count=5,
                functional_area="AI Engineering",
                org_scope="strategic_direction",
            )

    def test_job_listing_valid_scopes(self) -> None:
        for scope in ("team_level", "department_level"):
            signal = OrganizationSignal(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="jobs://l/1",
                statement="Brand Y posted roles",
                event_time=None,
                captured_at=datetime.now(UTC),
                entity="Brand Y",
                signal_type="job_listing",
                role_count=5,
                functional_area="Engineering",
                org_scope=scope,
            )
            assert signal.org_scope == scope


class TestCompetitorResearchDowngradeRules:
    def test_parent_spend_without_relationship_rejected(self) -> None:
        worker = _wired(CompetitorResearchWorker)
        with pytest.raises(ValueError, match=r"parent-company.*without.*relationship"):
            worker._reject_parent_spend_for_sub_brand(
                "BigCorp", "LittleApp", has_explicit_relationship=False
            )

    def test_parent_spend_with_relationship_allowed(self) -> None:
        worker = _wired(CompetitorResearchWorker)
        worker._reject_parent_spend_for_sub_brand(
            "BigCorp", "LittleApp", has_explicit_relationship=True
        )

    def test_job_listing_is_org_signal_only(self) -> None:
        worker = _wired(CompetitorResearchWorker)
        assert worker._classify_job_listing_signal("team_level") == "org_signal_only"
        assert worker._classify_job_listing_signal("department_level") == "org_signal_only"

    def test_job_listing_as_org_signal_passes(self) -> None:
        semantics = CompetitorOrganizationSemantics(
            kind="organization_signal",
            signal_type="job_listing",
            org_scope="team_level",
            epistemic_scope="organization_signal_only",
            assertion_scope="organization_signal",
        )
        assert semantics.assertion_scope == "organization_signal"

    def test_campaign_requires_direct_attribution(self) -> None:
        worker = _wired(CompetitorResearchWorker)
        with pytest.raises(ValueError, match=r"campaign.*requires direct.*attribution"):
            worker._assert_campaign_attribution("Brand Z", "US", "2026-Q3", False, False, False)

    def test_campaign_full_attribution_passes(self) -> None:
        worker = _wired(CompetitorResearchWorker)
        worker._assert_campaign_attribution("Brand Z", "US", "2026-Q3", True, True, True)

    def test_campaign_missing_market_rejected(self) -> None:
        worker = _wired(CompetitorResearchWorker)
        with pytest.raises(ValueError, match=r"campaign.*requires direct.*attribution"):
            worker._assert_campaign_attribution("Brand Z", "US", "2026-Q3", True, False, True)


class TestCompetitorResearchWorkerExecution:
    @pytest.mark.asyncio
    async def test_public_execute_uses_exact_competitor_material(self) -> None:
        material = _material(content_text="Competitor changed public pricing")
        payload = _draft(material.chunk_id)
        payload["competitor_signal_kind"] = "action"
        del payload["channel_signal_kind"]
        payload["proposed_claims"][0]["statement"] = (
            "Competitor pricing changed in the approved market window."
        )
        payload["proposed_claims"][0]["semantics"] = {
            "kind": "action",
            "entity": "Competitor A",
        }
        replay = _Replay()
        worker = CompetitorResearchWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        output = await worker.execute(_input((material,)), _context())

        assert output.observations[0].chunk_id == material.chunk_id
        assert output.proposed_claims[0].claim_type is ClaimType.FACT
        assert worker.worker_name == "competitor_research"
        assert worker._model_gateway.calls[0].prompt_template_version == (
            "m1a-competitor-research-prompt-v1"
        )
        assert worker._model_gateway.calls[0].output_schema_version == (
            "m1a-competitor-research-draft-v1"
        )
        assert worker._model_gateway.output_types[0].__name__ == (
            "CompetitorResearchDraft"
        )
        assert ClaimType.FORECAST not in {
            claim.claim_type for claim in output.proposed_claims
        }

    @pytest.mark.asyncio
    async def test_invalid_competitor_domain_draft_fails_closed(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["competitor_signal_kind"] = "parent_spend_as_sub_brand_fact"
        del payload["channel_signal_kind"]
        replay = _Replay()
        worker = CompetitorResearchWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(ValueError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(_input((material,)), _context())

    @pytest.mark.asyncio
    async def test_public_execute_rejects_parent_signal_as_sub_brand_fact(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["competitor_signal_kind"] = "action"
        payload["proposed_claims"][0]["semantics"] = {
            "kind": "action",
            "entity": "LittleApp",
            "parent_entity": "BigCorp",
            "sub_brand": "LittleApp",
            "relationship_evidence_chunk_ids": [],
        }
        del payload["channel_signal_kind"]
        replay = _Replay()
        worker = CompetitorResearchWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(_input((material,)), _context())

    @pytest.mark.asyncio
    async def test_public_execute_rejects_job_listing_strategy_inference(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["competitor_signal_kind"] = "organization_signal"
        payload["proposed_claims"][0].update(
            {
                "claim_type": "inference",
                "semantics": {
                    "kind": "organization_signal",
                    "signal_type": "job_listing",
                    "org_scope": "team_level",
                    "epistemic_scope": "organization_signal_only",
                    "assertion_scope": "strategy",
                },
            }
        )
        del payload["channel_signal_kind"]
        replay = _Replay()
        worker = CompetitorResearchWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID") as error:
            await worker.execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

        assert error.value.safe_error_code == "WORKER_DRAFT_INVALID"


class TestCreativeCodingObservation:
    def test_valid_observation(self) -> None:
        obs = CreativeCodingObservation(
            observation_id=uuid4(),
            tenant_key="test",
            task_id=uuid4(),
            source_id=uuid4(),
            chunk_id=uuid4(),
            source_revision_id=uuid4(),
            source_locator="content://c/1",
            statement="Video ad",
            event_time=None,
            captured_at=datetime.now(UTC),
            creative_format="video_testimonial",
            theme="social_proof",
            hook_type="emotional_pain_point",
            cta_type="free_trial",
            platform="tiktok",
        )
        assert obs.creative_format == "video_testimonial"
        assert obs.platform == "tiktok"

    def test_missing_format_raises(self) -> None:
        with pytest.raises(ValidationError):
            CreativeCodingObservation(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="content://c/1",
                statement="Video ad",
                event_time=None,
                captured_at=datetime.now(UTC),
                creative_format="",
                theme="x",
                hook_type="x",
                cta_type="x",
                platform="tiktok",
            )

    def test_missing_platform_raises(self) -> None:
        with pytest.raises(ValidationError):
            CreativeCodingObservation(
                observation_id=uuid4(),
                tenant_key="test",
                task_id=uuid4(),
                source_id=uuid4(),
                chunk_id=uuid4(),
                source_revision_id=uuid4(),
                source_locator="content://c/1",
                statement="Video ad",
                event_time=None,
                captured_at=datetime.now(UTC),
                creative_format="video_testimonial",
                theme="x",
                hook_type="x",
                cta_type="x",
                platform="",
            )


class TestContentAnalysisCoverageRules:
    def test_coverage_reproducible(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        result = worker._assert_coverage_reproducible(["a", "b", "c"], 100, 85)
        assert result is True

    def test_coverage_denominator_must_be_total(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        with pytest.raises(ValueError, match=r"denominator must be total"):
            worker._assert_coverage_reproducible(["a", "b"], 100, 85, denominator_override=50)

    def test_mean_without_median_or_topk_rejected(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        with pytest.raises(ValueError, match=r"mean.*requires median.*or.*top-k"):
            worker._reject_mean_without_pairing(has_mean=True, has_median=False, has_topk=False)

    def test_mean_with_median_passes(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        worker._reject_mean_without_pairing(has_mean=True, has_median=True, has_topk=False)

    def test_mean_with_topk_passes(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        worker._reject_mean_without_pairing(has_mean=True, has_median=False, has_topk=True)


class TestContentAnalysisCrossPlatformRules:
    def test_cross_platform_comparison_rejected(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        with pytest.raises(ValueError, match=r"platform-native.*cross-platform"):
            worker._reject_cross_platform_comparison("engagement_rate", "tiktok", "linkedin")

    def test_same_platform_allowed(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        worker._reject_cross_platform_comparison("engagement_rate", "tiktok", "tiktok")

    def test_unavailable_metric_produces_gap_not_zero(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        with pytest.raises(ValueError, match=r"unavailable metric"):
            worker._assert_unavailable_metric_not_zero(
                gap_count=0, unavailable_metrics=["linkedin_sov"]
            )

    def test_unavailable_metric_with_gap_passes(self) -> None:
        worker = _wired(ContentAnalysisWorker)
        worker._assert_unavailable_metric_not_zero(
            gap_count=1, unavailable_metrics=["linkedin_sov"]
        )


class TestContentAnalysisWorkerExecution:
    @pytest.mark.asyncio
    async def test_public_execute_uses_exact_content_material(self) -> None:
        material = _material(content_text="Creative uses a testimonial hook")
        payload = _draft(material.chunk_id)
        payload["content_signal_kind"] = "hook"
        del payload["channel_signal_kind"]
        payload["proposed_claims"][0].update(
            {
                "claim_type": "inference",
                "statement": "The testimonial hook appears in exact creative material.",
                "semantics": {"kind": "hook", "platform": "tiktok"},
            }
        )
        replay = _Replay()
        worker = ContentAnalysisWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        output = await worker.execute(
            _input((material,), required_output_claim_types=("inference",)),
            _context(),
        )

        assert output.observations[0].chunk_id == material.chunk_id
        assert output.proposed_claims[0].claim_type is ClaimType.INFERENCE
        assert worker.worker_name == "content_analysis"
        assert worker._model_gateway.calls[0].prompt_template_version == (
            "m1a-content-analysis-prompt-v1"
        )
        assert worker._model_gateway.calls[0].output_schema_version == (
            "m1a-content-analysis-draft-v1"
        )
        assert worker._model_gateway.output_types[0].__name__ == "ContentAnalysisDraft"
        assert ClaimType.FORECAST not in {
            claim.claim_type for claim in output.proposed_claims
        }

    @pytest.mark.asyncio
    async def test_invalid_content_domain_draft_fails_closed(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["content_signal_kind"] = "cross_platform_metric_comparison"
        del payload["channel_signal_kind"]
        replay = _Replay()
        worker = ContentAnalysisWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(ValueError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

    @pytest.mark.asyncio
    async def test_public_execute_rejects_cross_platform_metric_comparison(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["content_signal_kind"] = "performance"
        del payload["channel_signal_kind"]
        payload["proposed_claims"][0]["claim_type"] = "inference"
        payload["proposed_claims"][0]["semantics"] = {
            "kind": "performance",
            "metric_label": "engagement_rate",
            "platform_a": "tiktok",
            "platform_b": "linkedin",
            "metric_scope": "platform_native",
        }
        replay = _Replay()
        worker = ContentAnalysisWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID") as error:
            await worker.execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

        assert "cross-platform" in error.value.detail

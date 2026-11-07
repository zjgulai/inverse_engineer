"""DR-T9: Opportunity Scoring + Red-team + Counterevidence — comprehensive tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.evidence.contracts import ClaimType, ValidationState
from app.models.contracts import ModelBudget
from app.validation.counterevidence import (
    CounterevidenceCategory,
    CounterevidenceRecord,
    validate_counterevidence,
)
from app.workers.base import WorkerDraftError
from app.workers.contracts import WorkerInput, WorkerRunContext
from app.workers.opportunity_scoring import (
    OpportunityDimension,
    OpportunityScoringWorker,
)
from app.workers.red_team import RedTeamDraft, RedTeamWorker
from tests.integration.workers.test_worker_evidence_pipeline import (
    _claim,
    _context,
    _draft,
    _EvidenceReader,
    _Gateway,
    _input,
    _material,
    _PriorClaimReader,
    _Replay,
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


_ALL_COUNTEREVIDENCE_CATEGORIES = tuple(
    category.value for category in CounterevidenceCategory
)


def _counterevidence_reference(claim_id: object) -> str:
    return json.dumps(
        {
            "case_id": f"red-team-{claim_id}",
            "finding_code": "causal_overreach",
            "disposition": "contested",
            "reason_code": "COUNTER_SEARCH_CAUSAL_OVERREACH",
            "epistemic_limitation": "The available material does not establish causality.",
            "required_fields": {"support_count": "1"},
        },
        sort_keys=True,
    )


def _red_team_payload(chunk_id: object, claim_ids: tuple[object, ...]) -> dict[str, object]:
    payload = _draft(chunk_id)  # type: ignore[arg-type]
    del payload["channel_signal_kind"]
    payload["review_mode"] = "counter_search"
    payload["counter_search_completed"] = True
    payload["categories_checked"] = list(_ALL_COUNTEREVIDENCE_CATEGORIES)
    payload["proposed_claims"] = []
    payload["counterevidence_reviews"] = [
        {
            "target_claim_id": str(claim_id),
            "category": "causal_leap",
            "description": "An exact counter-search found causal overreach.",
            "severity": "high",
            "evidence_reference": _counterevidence_reference(claim_id),
            "evidence_chunk_ids": [str(chunk_id)],
        }
        for claim_id in claim_ids
    ]
    return payload


def _capture_constructors(monkeypatch: pytest.MonkeyPatch, module: object, *names: str) -> None:
    def constructor(**values: object) -> SimpleNamespace:
        return SimpleNamespace(**values)

    for name in names:
        monkeypatch.setattr(module, name, constructor)


def _make_dimensions() -> list[OpportunityDimension]:
    cid = uuid4()
    return [
        OpportunityDimension(
            dimension="demand",
            weight=Decimal("0.25"),
            score=Decimal("0.70"),
            cited_claim_id=cid,
            rationale="a",
        ),
        OpportunityDimension(
            dimension="whitespace",
            weight=Decimal("0.25"),
            score=Decimal("0.60"),
            cited_claim_id=cid,
            rationale="b",
        ),
        OpportunityDimension(
            dimension="feasibility",
            weight=Decimal("0.20"),
            score=Decimal("0.75"),
            cited_claim_id=cid,
            rationale="c",
        ),
        OpportunityDimension(
            dimension="evidence_quality",
            weight=Decimal("0.15"),
            score=Decimal("0.65"),
            cited_claim_id=cid,
            rationale="d",
        ),
        OpportunityDimension(
            dimension="risk",
            weight=Decimal("0.15"),
            score=Decimal("0.55"),
            cited_claim_id=cid,
            rationale="e",
        ),
    ]


class TestCounterevidenceRecord:
    def test_all_five_categories_exist(self) -> None:
        expected = {
            "common_root",
            "alternative_explanation",
            "causal_leap",
            "time_metric_mismatch",
            "regulatory_risk",
        }
        actual = {c.value for c in CounterevidenceCategory}
        assert actual == expected

    def test_record_creation(self) -> None:
        target_claim_id = uuid4()
        record = CounterevidenceRecord(
            counterevidence_id=uuid4(),
            task_id=uuid4(),
            target_claim_id=target_claim_id,
            category=CounterevidenceCategory.CAUSAL_LEAP,
            description="Causal leap detected",
            severity="high",
            evidence_reference=_counterevidence_reference(target_claim_id),
        )
        assert record.category == CounterevidenceCategory.CAUSAL_LEAP
        assert record.severity == "high"

    def test_invalid_category_rejected(self) -> None:
        with pytest.raises(ValueError):
            CounterevidenceCategory("invalid_category")

    @pytest.mark.parametrize(
        "category",
        ("unsupported_assumption", "invented_category"),
    )
    def test_record_rejects_noncanonical_category(self, category: str) -> None:
        with pytest.raises(ValidationError):
            CounterevidenceRecord(
                counterevidence_id=uuid4(),
                task_id=uuid4(),
                target_claim_id=uuid4(),
                category=category,
                description="Invalid category",
                severity="high",
                evidence_reference=_counterevidence_reference(uuid4()),
            )

    @pytest.mark.parametrize(
        "evidence_reference",
        (
            "claim://legacy-target",
            "not-json",
            '{"case_id":"missing-required-payload-fields"}',
        ),
    )
    def test_record_rejects_noncanonical_payload(
        self,
        evidence_reference: str,
    ) -> None:
        with pytest.raises(ValidationError, match="valid JSON evidence_reference"):
            CounterevidenceRecord(
                counterevidence_id=uuid4(),
                task_id=uuid4(),
                target_claim_id=uuid4(),
                category="causal_leap",
                description="Invalid payload",
                severity="high",
                evidence_reference=evidence_reference,
            )

    @pytest.mark.parametrize(
        "required_fields",
        (
            {},
            {"reported_count": "not-an-integer", "evidence_count": "1"},
        ),
    )
    def test_record_runs_protected_finding_specific_semantics(
        self,
        required_fields: dict[str, str],
    ) -> None:
        finding_code = (
            "causal_overreach" if not required_fields else "numeric_conflict"
        )
        with pytest.raises(ValidationError):
            CounterevidenceRecord(
                counterevidence_id=uuid4(),
                task_id=uuid4(),
                target_claim_id=uuid4(),
                category="causal_leap",
                description="Invalid finding-specific payload.",
                severity="high",
                evidence_reference=json.dumps(
                    {
                        "case_id": "protected-semantic-check",
                        "finding_code": finding_code,
                        "disposition": "contested",
                        "reason_code": "COUNTER_SEARCH_INVALID",
                        "epistemic_limitation": "The typed finding is invalid.",
                        "required_fields": required_fields,
                    },
                    sort_keys=True,
                ),
            )

    def test_record_payload_is_accepted_by_protected_validator(self) -> None:
        task_id = uuid4()
        target_claim = _claim(task_id)
        record = CounterevidenceRecord(
            counterevidence_id=uuid4(),
            task_id=task_id,
            target_claim_id=target_claim.claim_id,
            category="causal_leap",
            description="Causal support is incomplete.",
            severity="high",
            evidence_reference=_counterevidence_reference(target_claim.claim_id),
        )

        findings = validate_counterevidence(
            target_claim=target_claim,
            observations=(record,),
        )

        assert len(findings) == 1
        assert findings[0].claim_id == target_claim.claim_id


class TestOpportunityScorerWeights:
    def test_weights_sum_exactly_one_passes(self) -> None:
        dims = _make_dimensions()
        OpportunityScoringWorker._validate_weights_sum_exactly_one(dims)

    def test_weights_sum_not_one_rejected(self) -> None:
        dims = _make_dimensions()
        dims[0] = OpportunityDimension(
            dimension="demand",
            weight=Decimal("0.30"),
            score=Decimal("0.70"),
            cited_claim_id=uuid4(),
            rationale="x",
        )
        with pytest.raises(ValueError, match=r"decimal weights must sum exactly to 1"):
            OpportunityScoringWorker._validate_weights_sum_exactly_one(dims)

    def test_missing_required_dimension_no_total(self) -> None:
        dims = [
            OpportunityDimension(
                dimension="demand",
                weight=Decimal("1.00"),
                score=Decimal("0.70"),
                cited_claim_id=uuid4(),
                rationale="x",
            ),
        ]
        with pytest.raises(ValueError, match=r"missing required dimensions"):
            OpportunityScoringWorker._validate_all_required_dimensions(dims)

    def test_all_five_dimensions_present_passes(self) -> None:
        dims = _make_dimensions()
        OpportunityScoringWorker._validate_all_required_dimensions(dims)

    def test_score_is_not_fact(self) -> None:
        with pytest.raises(ValueError, match=r"score is an inference/recommendation, never a fact"):
            OpportunityScoringWorker._reject_score_as_fact(ClaimType.FACT)

    def test_score_recommendation_passes(self) -> None:
        OpportunityScoringWorker._reject_score_as_fact(ClaimType.RECOMMENDATION)

    def test_score_inference_passes(self) -> None:
        OpportunityScoringWorker._reject_score_as_fact(ClaimType.INFERENCE)

    def test_weights_not_sum_one_helper(self) -> None:
        dims = _make_dimensions()
        dims[0] = OpportunityDimension(
            dimension="demand",
            weight=Decimal("0.26"),
            score=Decimal("0.70"),
            cited_claim_id=uuid4(),
            rationale="x",
        )
        with pytest.raises(ValueError, match=r"decimal weights must sum exactly to 1"):
            OpportunityScoringWorker._reject_weights_not_sum_one(dims)

    def test_missing_dimension_helper(self) -> None:
        dims = [d for d in _make_dimensions() if d.dimension != "risk"]
        with pytest.raises(ValueError, match=r"missing required dimensions"):
            OpportunityScoringWorker._reject_missing_dimension(dims)

    def test_uncited_dimension_rejected(self) -> None:

        with pytest.raises(ValidationError):
            OpportunityDimension(
                dimension="demand",
                weight=Decimal("1.00"),
                score=Decimal("0.70"),
                cited_claim_id=None,
                rationale="x",
            )


class TestOpportunityScorerExecution:
    @pytest.mark.asyncio
    async def test_public_execute_uses_every_exact_prior_claim(self) -> None:
        material = _material(content_text="Validated opportunity evidence")
        worker_input = _input(
            (material,),
            required_output_claim_types=("inference", "recommendation"),
        )
        prior_claims = (_claim(worker_input.task_id), _claim(worker_input.task_id))
        prior_ids = tuple(claim.claim_id for claim in prior_claims)
        payload = _draft(material.chunk_id)
        del payload["channel_signal_kind"]
        payload["opportunity_dimensions"] = [
            {
                "dimension": dimension,
                "weight": weight,
                "score": "0.60",
                "cited_claim_id": str(prior_ids[index % len(prior_ids)]),
                "rationale": "Bound to an exact validated prior Claim.",
            }
            for index, (dimension, weight) in enumerate(
                (
                    ("demand", "0.25"),
                    ("whitespace", "0.25"),
                    ("feasibility", "0.20"),
                    ("evidence_quality", "0.15"),
                    ("risk", "0.15"),
                )
            )
        ]
        payload["proposed_claims"][0].update(
            {
                "claim_type": "recommendation",
                "statement": "Prior evidence supports the scored opportunity.",
                "referenced_prior_claim_ids": [str(value) for value in prior_ids],
            }
        )
        payload["proposed_claims"][0].pop("semantics", None)
        payload["proposed_claims"].append(
            {
                **payload["proposed_claims"][0],
                "claim_type": "inference",
                "statement": "Prior evidence supports the opportunity inference.",
            }
        )
        replay = _Replay()
        gateway = _Gateway(replay, payload)
        prior_reader = _PriorClaimReader(prior_claims)
        worker = OpportunityScoringWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,
            typed_output_replay=replay,
            prior_claim_reader=prior_reader,
        )
        context = _context(prior_claim_ids=prior_ids)

        output = await worker.execute(worker_input, context)

        assert worker.worker_name == "opportunity_scoring"
        assert output.proposed_claims[0].claim_type is ClaimType.RECOMMENDATION
        assert {claim.claim_type for claim in output.proposed_claims} == {
            ClaimType.INFERENCE,
            ClaimType.RECOMMENDATION,
        }
        assert prior_reader.calls[0]["claim_ids"] == prior_ids
        assert all(str(value) in gateway.calls[0].prompt.get_secret_value() for value in prior_ids)
        assert gateway.calls[0].prompt_template_version == (
            "m1a-opportunity-scoring-prompt-v1"
        )
        assert gateway.calls[0].output_schema_version == (
            "m1a-opportunity-scoring-draft-v1"
        )
        assert gateway.output_types[0].__name__ == "OpportunityScoringDraft"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("attack", ("missing", "unknown"))
    async def test_prior_claim_reference_must_equal_context(
        self,
        attack: str,
    ) -> None:
        material = _material()
        worker_input = _input(
            (material,),
            required_output_claim_types=("recommendation",),
        )
        prior_claims = (_claim(worker_input.task_id), _claim(worker_input.task_id))
        prior_ids = tuple(claim.claim_id for claim in prior_claims)
        referenced = (prior_ids[0],) if attack == "missing" else (*prior_ids, uuid4())
        payload = _draft(material.chunk_id)
        del payload["channel_signal_kind"]
        payload["opportunity_dimensions"] = []
        payload["proposed_claims"][0].update(
            {
                "claim_type": "recommendation",
                "referenced_prior_claim_ids": [str(value) for value in referenced],
            }
        )
        replay = _Replay()
        worker = OpportunityScoringWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
            prior_claim_reader=_PriorClaimReader(prior_claims),
        )

        with pytest.raises(ValueError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(
                worker_input,
                _context(prior_claim_ids=prior_ids),
            )


class TestRedTeamCounterSearch:
    def test_high_impact_inference_requires_counter_search(self) -> None:
        with pytest.raises(
            ValueError, match=r"high-impact inference requires completed counter-search"
        ):
            RedTeamWorker._assert_counter_search_completed(
                "Market is shifting to mobile-first",
                has_counter_search=False,
                has_source_unavailable=False,
            )

    def test_counter_search_completed_passes(self) -> None:
        RedTeamWorker._assert_counter_search_completed(
            "Market is shifting to mobile-first",
            has_counter_search=True,
            has_source_unavailable=False,
        )

    def test_source_unavailable_passes(self) -> None:
        RedTeamWorker._assert_counter_search_completed(
            "Market is shifting to mobile-first",
            has_counter_search=False,
            has_source_unavailable=True,
        )

    def test_red_team_cannot_mark_self_supported(self) -> None:
        with pytest.raises(ValueError, match=r"red-team cannot mark its own Claim as supported"):
            RedTeamWorker._assert_not_self_supported(ValidationState.SUPPORTED)

    def test_red_team_contested_passes(self) -> None:
        RedTeamWorker._assert_not_self_supported(ValidationState.CONTESTED)

    def test_red_team_not_final_adjudicator(self) -> None:
        with pytest.raises(
            ValueError, match=r"red-team cannot mark its own FACT claim as supported"
        ):
            RedTeamWorker._assert_not_final_adjudicator(ClaimType.FACT, ValidationState.SUPPORTED)

    def test_red_team_inference_passes(self) -> None:
        RedTeamWorker._assert_not_final_adjudicator(ClaimType.INFERENCE, ValidationState.SUPPORTED)

    def test_all_five_categories_required(self) -> None:
        all_cats = set(CounterevidenceCategory)
        RedTeamWorker._assert_all_five_categories_present(all_cats)

    def test_missing_categories_rejected(self) -> None:
        partial = {
            CounterevidenceCategory.COMMON_ROOT,
            CounterevidenceCategory.ALTERNATIVE_EXPLANATION,
        }
        with pytest.raises(
            ValueError, match=r"red-team must cover all 5 counterevidence categories"
        ):
            RedTeamWorker._assert_all_five_categories_present(partial)


class TestRedTeamWorkerExecution:
    def test_duplicate_exact_five_category_attestation_is_rejected(self) -> None:
        payload = _red_team_payload(uuid4(), (uuid4(),))
        payload["categories_checked"] = [
            *_ALL_COUNTEREVIDENCE_CATEGORIES,
            _ALL_COUNTEREVIDENCE_CATEGORIES[0],
        ]

        with pytest.raises(ValidationError, match="all 5 counterevidence categories"):
            RedTeamDraft.model_validate(payload)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mutation", ("missing", "extra", "duplicate"))
    async def test_target_set_is_rejected_before_typed_output_audit(
        self,
        mutation: str,
    ) -> None:
        material = _material(content_text="Counter-search evidence")
        worker_input = _input((material,), required_output_claim_types=("inference",))
        prior_claims = (_claim(worker_input.task_id), _claim(worker_input.task_id))
        expected = tuple(claim.claim_id for claim in prior_claims)
        if mutation == "missing":
            produced = expected[:1]
        elif mutation == "extra":
            produced = (*expected, uuid4())
        else:
            produced = (*expected, expected[0])
        payload = _red_team_payload(material.chunk_id, produced)

        class ContextReplay:
            async def load(self, *args: object, **kwargs: object) -> None:
                return None

        class PreAuditGateway:
            def __init__(self) -> None:
                self.persisted: list[object] = []

            async def generate_structured(
                self,
                request: object,
                output_type: type[object],
                **binding: object,
            ) -> object:
                del request
                draft = output_type.model_validate(payload)  # type: ignore[attr-defined]
                validator = binding.get("context_validator")
                assert callable(validator), "Base must supply the context validator"
                validated = validator(draft)
                self.persisted.append(validated)
                return validated

        gateway = PreAuditGateway()
        worker = RedTeamWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,  # type: ignore[arg-type]
            typed_output_replay=ContextReplay(),  # type: ignore[arg-type]
            prior_claim_reader=_PriorClaimReader(prior_claims),
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(
                worker_input,
                _context(
                    prior_claim_ids=expected,
                    high_impact_claim_ids=expected,
                ),
            )
        assert gateway.persisted == []

    @pytest.mark.asyncio
    async def test_public_execute_reviews_every_exact_high_impact_claim(self) -> None:
        material = _material(content_text="Counter-search evidence")
        worker_input = _input((material,), required_output_claim_types=("inference",))
        prior_claims = (_claim(worker_input.task_id), _claim(worker_input.task_id))
        high_impact_ids = tuple(claim.claim_id for claim in prior_claims)
        payload = _red_team_payload(material.chunk_id, high_impact_ids)
        replay = _Replay()
        gateway = _Gateway(replay, payload)
        prior_reader = _PriorClaimReader(prior_claims)
        worker = RedTeamWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,
            typed_output_replay=replay,
            prior_claim_reader=prior_reader,
        )
        context = _context(
            execution_spec_hash="e" * 64,
            prior_claim_ids=high_impact_ids,
            high_impact_claim_ids=high_impact_ids,
        )

        output = await worker.execute(worker_input, context)

        assert worker.worker_name == "red_team"
        assert output.proposed_claims == ()
        assert {item.target_claim_id for item in output.counterevidence_reviews} == set(
            high_impact_ids
        )
        assert len(output.counterevidence_reviews) == len(high_impact_ids)
        assert output.counterreview_attestation is not None
        assert output.counterreview_attestation.execution_spec_hash == "e" * 64
        assert (
            output.counterreview_attestation.expected_target_claim_ids
            == high_impact_ids
        )
        assert set(
            output.counterreview_attestation.reviewed_target_claim_ids
        ) == set(high_impact_ids)
        assert output.counterreview_attestation.counter_search_completed is True
        assert set(output.counterreview_attestation.categories_checked) == set(
            CounterevidenceCategory
        )
        assert prior_reader.calls[0]["claim_ids"] == high_impact_ids
        assert gateway.calls[0].prompt_template_version == "m1a-red-team-prompt-v1"
        assert gateway.calls[0].output_schema_version == "m1a-red-team-draft-v1"
        assert gateway.output_types[0].__name__ == "RedTeamDraft"
        for target_claim in prior_claims:
            reviews = tuple(
                item
                for item in output.counterevidence_reviews
                if item.target_claim_id == target_claim.claim_id
            )
            findings = validate_counterevidence(
                target_claim=target_claim,
                observations=reviews,
            )
            assert len(findings) == 1
            assert findings[0].claim_id == target_claim.claim_id

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("mutation", "detail"),
        (
            ("unknown_category", "counterevidence category"),
            ("incomplete_categories", "all 5 counterevidence categories"),
            ("false_completion", "counter-search completion"),
            ("claim_uri", "JSON evidence_reference"),
            ("non_json", "JSON evidence_reference"),
        ),
    )
    async def test_invalid_producer_draft_writes_no_typed_output(
        self,
        mutation: str,
        detail: str,
    ) -> None:
        material = _material()
        worker_input = _input((material,), required_output_claim_types=("inference",))
        prior_claim = _claim(worker_input.task_id)
        claim_ids = (prior_claim.claim_id,)
        payload = _red_team_payload(material.chunk_id, claim_ids)
        if mutation == "unknown_category":
            payload["counterevidence_reviews"][0]["category"] = "invented_category"  # type: ignore[index]
        elif mutation == "incomplete_categories":
            payload["categories_checked"] = list(_ALL_COUNTEREVIDENCE_CATEGORIES[:-1])
        elif mutation == "false_completion":
            payload["counter_search_completed"] = False
        elif mutation == "claim_uri":
            payload["counterevidence_reviews"][0]["evidence_reference"] = (  # type: ignore[index]
                f"claim://{prior_claim.claim_id}"
            )
        else:
            payload["counterevidence_reviews"][0]["evidence_reference"] = "not-json"  # type: ignore[index]
        replay = _Replay()
        gateway = _Gateway(replay, payload)
        worker = RedTeamWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,
            typed_output_replay=replay,
            prior_claim_reader=_PriorClaimReader((prior_claim,)),
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID") as error:
            await worker.execute(
                worker_input,
                _context(
                    prior_claim_ids=claim_ids,
                    high_impact_claim_ids=claim_ids,
                ),
            )

        assert error.value.detail == "structured draft validation failed"
        assert replay.payload_by_request == {}
        with pytest.raises(ValidationError) as schema_error:
            gateway.output_types[0].model_validate(payload)
        assert detail in str(schema_error.value)

    @pytest.mark.asyncio
    async def test_missing_high_impact_review_rejects_entire_draft(self) -> None:
        material = _material()
        worker_input = _input((material,), required_output_claim_types=("inference",))
        prior_claims = (_claim(worker_input.task_id), _claim(worker_input.task_id))
        high_impact_ids = tuple(claim.claim_id for claim in prior_claims)
        payload = _red_team_payload(material.chunk_id, (high_impact_ids[0],))
        replay = _Replay()
        worker = RedTeamWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
            prior_claim_reader=_PriorClaimReader(prior_claims),
        )

        with pytest.raises(ValueError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(
                worker_input,
                _context(
                    prior_claim_ids=high_impact_ids,
                    high_impact_claim_ids=high_impact_ids,
                ),
            )

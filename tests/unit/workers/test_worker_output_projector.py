from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

import app.workers.base as worker_base
from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
    CounterevidenceCategory,
    CounterevidenceRecord,
    ValidationState,
)
from app.models.contracts import ModelBudget, ModelRequest
from app.models.gateway import ModelGatewayFailure
from app.validation import counterevidence as protected_counterevidence
from app.workers.channel_radar import ChannelRadarDraft, ChannelRadarWorker
from app.workers.competitor_research import (
    CompetitorResearchDraft,
    CompetitorResearchWorker,
)
from app.workers.content_analysis import ContentAnalysisDraft, ContentAnalysisWorker
from app.workers.contracts import (
    WorkerDraftCounterevidenceReview,
    WorkerInput,
    WorkerRunContext,
    WorkerStructuredDraft,
)
from app.workers.dependencies import WorkerEvidenceMaterial
from app.workers.opportunity_scoring import (
    OpportunityDimension,
    OpportunityScoringDraft,
    OpportunityScoringWorker,
)
from app.workers.red_team import RedTeamDraft, RedTeamWorker
from app.workers.voc_jtbd import VocJtbdDraft, VocJtbdWorker

_NOW = datetime(2026, 8, 16, 12, tzinfo=UTC)
_SPEC_HASH = "a" * 64
_ALL_CATEGORIES = tuple(CounterevidenceCategory)


def _material() -> WorkerEvidenceMaterial:
    return WorkerEvidenceMaterial(
        source_id=uuid4(),
        root_source_id=uuid4(),
        source_revision_id=uuid4(),
        chunk_id=uuid4(),
        resource_id=uuid4(),
        source_locator="https://example.test/exact",
        content_text="Exact frozen evidence material.",
        event_time=_NOW - timedelta(days=1),
        captured_at=_NOW,
    )


def _input(
    material: WorkerEvidenceMaterial,
    *,
    required_types: tuple[str, ...],
) -> WorkerInput:
    return WorkerInput(
        task_id=uuid4(),
        subquestion_id=uuid4(),
        objective="Project the exact typed Worker draft.",
        allowed_source_ids=(material.source_id,),
        source_budget=1,
        model_budget=ModelBudget(
            max_input_tokens=512,
            max_output_tokens=256,
            max_cost_usd=Decimal("0.25"),
            max_wall_seconds=30,
        ),
        required_output_claim_types=required_types,
    )


def _claim(task_id: UUID, *, claim_type: ClaimType = ClaimType.FACT) -> ClaimRecord:
    return ClaimRecord(
        claim_id=uuid4(),
        task_id=task_id,
        claim_type=claim_type,
        statement="Verified upstream draft Claim.",
        subject_entity_ids=[],
        metric_definition_id=None,
        event_time_start=_NOW - timedelta(days=7),
        event_time_end=_NOW,
        valid_until=_NOW + timedelta(days=30),
        confidence_level=ConfidenceLevel.LOW,
        validation_state=ValidationState.DRAFT,
        created_by_worker="content_analysis",
        model_run_id=uuid4(),
    )


def _context(
    *,
    prior_claim_ids: tuple[UUID, ...] = (),
    high_impact_claim_ids: tuple[UUID, ...] = (),
) -> WorkerRunContext:
    return WorkerRunContext(
        tenant_key="tenant-projector",
        worker_run_id=uuid4(),
        execution_spec_hash=_SPEC_HASH,
        market_country="US",
        market_locale="en-US",
        market_currency="USD",
        market_timezone="America/Los_Angeles",
        time_start=_NOW - timedelta(days=90),
        time_end=_NOW,
        allowed_connectors=("web_page",),
        evidence_bundle_version=1,
        deadline=_NOW + timedelta(hours=1),
        prior_claim_ids=prior_claim_ids,
        high_impact_claim_ids=high_impact_claim_ids,
    )


def _draft_claim(
    material: WorkerEvidenceMaterial,
    *,
    claim_type: str,
    semantics: dict[str, Any] | None = None,
    prior_claim_ids: tuple[UUID, ...] = (),
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "claim_type": claim_type,
        "statement": f"Exact {claim_type} statement.",
        "confidence_level": "low",
        "evidence_chunk_ids": [str(material.chunk_id)],
        "referenced_prior_claim_ids": [str(value) for value in prior_claim_ids],
        "worker_note": "Exact typed coordinates.",
    }
    if semantics is not None:
        payload["semantics"] = semantics
    return payload


def _flagged_reference(finding_code: str = "causal_overreach") -> str:
    fields_by_code = {
        "numeric_conflict": {"reported_count": "2", "evidence_count": "1"},
        "coverage_gap": {"covered_count": "1", "total_count": "2"},
        "metric_semantic_drift": {
            "metric_from_claim": "reach",
            "metric_from_evidence": "potential_audience",
        },
        "missing_attribution": {
            "parent_scope": "parent",
            "claim_scope": "sub_brand",
        },
        "causal_overreach": {"support_count": "1"},
        "outcome_gap": {"missing_metrics": "conversion"},
    }
    return json.dumps(
        {
            "case_id": f"root-c-{finding_code}",
            "finding_code": finding_code,
            "disposition": "contested",
            "reason_code": "ROOT_C_PROTECTED_FINDING",
            "epistemic_limitation": "The exact evidence triggers this finding.",
            "required_fields": fields_by_code[finding_code],
        },
        sort_keys=True,
    )


def _case(work_kind: str) -> tuple[
    WorkerInput,
    WorkerRunContext,
    tuple[WorkerEvidenceMaterial, ...],
    tuple[ClaimRecord, ...],
    WorkerStructuredDraft,
]:
    material = _material()
    observations = [
        {"chunk_id": str(material.chunk_id), "statement": "Exact observation."}
    ]
    if work_kind == "channel_radar":
        input_ = _input(material, required_types=("fact",))
        return (
            input_,
            _context(),
            (material,),
            (),
            ChannelRadarDraft.model_validate(
                {
                    "channel_signal_kind": "rhythm",
                    "observations": observations,
                    "proposed_claims": [
                        _draft_claim(
                            material,
                            claim_type="fact",
                            semantics={"kind": "rhythm", "window": "2026-Q2"},
                        )
                    ],
                }
            ),
        )
    if work_kind == "voc_jtbd":
        input_ = _input(material, required_types=("fact",))
        return (
            input_,
            _context(),
            (material,),
            (),
            VocJtbdDraft.model_validate(
                {
                    "voc_signal_kind": "pain_point",
                    "observations": observations,
                    "proposed_claims": [
                        _draft_claim(
                            material,
                            claim_type="fact",
                            semantics={"kind": "pain_point", "source_count": 1},
                        )
                    ],
                }
            ),
        )
    if work_kind == "competitor_research":
        input_ = _input(material, required_types=("fact", "inference"))
        claims = [
            _draft_claim(
                material,
                claim_type=claim_type,
                semantics={"kind": "action", "entity": "Competitor A"},
            )
            for claim_type in ("fact", "inference")
        ]
        return (
            input_,
            _context(),
            (material,),
            (),
            CompetitorResearchDraft.model_validate(
                {
                    "competitor_signal_kind": "action",
                    "observations": observations,
                    "proposed_claims": claims,
                }
            ),
        )
    if work_kind == "content_analysis":
        input_ = _input(material, required_types=("fact", "inference"))
        claims = [
            _draft_claim(
                material,
                claim_type=claim_type,
                semantics={"kind": "hook", "platform": "instagram"},
            )
            for claim_type in ("fact", "inference")
        ]
        return (
            input_,
            _context(),
            (material,),
            (),
            ContentAnalysisDraft.model_validate(
                {
                    "content_signal_kind": "hook",
                    "observations": observations,
                    "proposed_claims": claims,
                }
            ),
        )
    if work_kind == "opportunity_scoring":
        input_ = _input(material, required_types=("inference", "recommendation"))
        prior = _claim(input_.task_id)
        prior_ids = (prior.claim_id,)
        dimensions = tuple(
            OpportunityDimension(
                dimension=dimension,
                weight=Decimal("0.2"),
                score=Decimal("0.5"),
                cited_claim_id=prior.claim_id,
                rationale=f"Exact {dimension} rationale.",
            )
            for dimension in (
                "demand",
                "whitespace",
                "feasibility",
                "evidence_quality",
                "risk",
            )
        )
        claims = [
            _draft_claim(
                material,
                claim_type=claim_type,
                prior_claim_ids=prior_ids,
            )
            for claim_type in ("inference", "recommendation")
        ]
        return (
            input_,
            _context(prior_claim_ids=prior_ids),
            (material,),
            (prior,),
            OpportunityScoringDraft(
                observations=observations,
                proposed_claims=claims,
                opportunity_dimensions=dimensions,
            ),
        )
    if work_kind == "red_team":
        input_ = _input(material, required_types=())
        prior = _claim(input_.task_id, claim_type=ClaimType.INFERENCE)
        prior_ids = (prior.claim_id,)
        return (
            input_,
            _context(
                prior_claim_ids=prior_ids,
                high_impact_claim_ids=prior_ids,
            ),
            (material,),
            (prior,),
            RedTeamDraft.model_validate(
                {
                    "review_mode": "counter_search",
                    "counter_search_completed": True,
                    "categories_checked": [value.value for value in _ALL_CATEGORIES],
                    "observations": observations,
                    "counterevidence_reviews": [
                        {
                            "target_claim_id": str(prior.claim_id),
                            "category": "causal_leap",
                            "description": "Exact counter-search review.",
                            "severity": "high",
                            "evidence_reference": _flagged_reference(),
                            "evidence_chunk_ids": [str(material.chunk_id)],
                        }
                    ],
                }
            ),
        )
    raise AssertionError(f"unknown test work kind: {work_kind}")


_WORK_KINDS = (
    "channel_radar",
    "voc_jtbd",
    "competitor_research",
    "content_analysis",
    "opportunity_scoring",
    "red_team",
)


@pytest.mark.parametrize("work_kind", _WORK_KINDS)
def test_pure_projector_reconstructs_each_worker_output_deterministically(
    work_kind: str,
) -> None:
    input_, context, materials, prior_claims, draft = _case(work_kind)
    projector = worker_base.WorkerOutputProjector.for_work_kind(work_kind)

    first = projector.project(
        worker_input=input_,
        context=context,
        materials=materials,
        prior_claims=prior_claims,
        draft=draft,
    )
    second = projector.project(
        worker_input=input_,
        context=context,
        materials=materials,
        prior_claims=prior_claims,
        draft=draft,
    )

    assert first == second
    assert first.task_id == input_.task_id
    assert first.subquestion_id == input_.subquestion_id


@pytest.mark.parametrize("work_kind", _WORK_KINDS)
def test_projector_observation_statement_mutation_changes_exact_output(
    work_kind: str,
) -> None:
    input_, context, materials, prior_claims, draft = _case(work_kind)
    projector = worker_base.WorkerOutputProjector.for_work_kind(work_kind)
    original = projector.project(
        worker_input=input_,
        context=context,
        materials=materials,
        prior_claims=prior_claims,
        draft=draft,
    )
    first_observation = draft.observations[0]
    mutated = draft.model_copy(
        update={
            "observations": (
                first_observation.model_copy(update={"statement": "Altered statement."}),
            )
        }
    )

    altered = projector.project(
        worker_input=input_,
        context=context,
        materials=materials,
        prior_claims=prior_claims,
        draft=mutated,
    )

    assert altered != original


@pytest.mark.parametrize("work_kind", _WORK_KINDS)
def test_projector_rejects_per_work_kind_semantic_mutation(work_kind: str) -> None:
    input_, context, materials, prior_claims, draft = _case(work_kind)
    material = materials[0]
    if work_kind == "channel_radar":
        mutated = draft.model_copy(update={"channel_signal_kind": "anomaly"})
    elif work_kind == "voc_jtbd":
        mutated = draft.model_copy(update={"voc_signal_kind": "scenario"})
    elif work_kind == "competitor_research":
        mutated = draft.model_copy(update={"competitor_signal_kind": "organization_signal"})
    elif work_kind == "content_analysis":
        mutated = draft.model_copy(update={"content_signal_kind": "theme"})
    elif work_kind == "opportunity_scoring":
        unknown = uuid4()
        dimensions = tuple(
            item.model_copy(update={"cited_claim_id": unknown})
            for item in draft.opportunity_dimensions  # type: ignore[attr-defined]
        )
        mutated = draft.model_copy(update={"opportunity_dimensions": dimensions})
    else:
        extra_target = uuid4()
        mutated = draft.model_copy(
            update={
                "counterevidence_reviews": (
                    draft.counterevidence_reviews[0].model_copy(
                        update={"target_claim_id": extra_target}
                    ),
                )
            }
        )

    projector = worker_base.WorkerOutputProjector.for_work_kind(work_kind)
    with pytest.raises(worker_base.WorkerDraftError):
        projector.project(
            worker_input=input_,
            context=context,
            materials=(material,),
            prior_claims=prior_claims,
            draft=mutated,
        )


@pytest.mark.parametrize(
    "finding_code",
    (
        "numeric_conflict",
        "coverage_gap",
        "metric_semantic_drift",
        "missing_attribution",
        "causal_overreach",
        "outcome_gap",
    ),
)
def test_record_and_draft_reject_protected_unflagged_payload(
    monkeypatch: pytest.MonkeyPatch,
    finding_code: str,
) -> None:
    reference = _flagged_reference(finding_code)
    monkeypatch.setattr(protected_counterevidence, "_is_flagged", lambda payload: False)

    with pytest.raises(ValidationError, match="valid JSON evidence_reference"):
        CounterevidenceRecord(
            counterevidence_id=uuid4(),
            task_id=uuid4(),
            target_claim_id=uuid4(),
            category="causal_leap",
            description="Protected false finding.",
            severity="high",
            evidence_reference=reference,
        )
    with pytest.raises(ValidationError, match="valid JSON evidence_reference"):
        WorkerDraftCounterevidenceReview(
            target_claim_id=uuid4(),
            category="causal_leap",
            description="Protected false finding.",
            severity="high",
            evidence_reference=reference,
        )


class _EvidenceReader:
    def __init__(self, materials: tuple[WorkerEvidenceMaterial, ...]) -> None:
        self.materials = materials

    async def load(self, **_: object) -> tuple[WorkerEvidenceMaterial, ...]:
        return self.materials


class _PriorReader:
    def __init__(self, claims: tuple[ClaimRecord, ...]) -> None:
        self.claims = claims

    async def load_verified_membership(self, **_: object) -> tuple[ClaimRecord, ...]:
        return self.claims


class _Replay:
    async def load(
        self,
        request: ModelRequest,
        output_type: type[WorkerStructuredDraft],
        *,
        execution_spec_hash: str | None = None,
        context_validator: Callable[[Any], Any] | None = None,
    ) -> None:
        del request, output_type, execution_spec_hash, context_validator
        return None


class _NeverGateway:
    calls = 0

    async def generate_structured(self, *_: object, **__: object) -> Any:
        self.calls += 1
        raise AssertionError("provider must not be called")


class _FailingGateway:
    def __init__(self) -> None:
        self.calls = 0

    async def generate_structured(self, *_: object, **__: object) -> Any:
        self.calls += 1
        raise ModelGatewayFailure("MODEL_PROVIDER_ERROR")


@pytest.mark.asyncio
async def test_red_team_nonempty_targets_reject_no_material_without_audit_or_ledger() -> None:
    material = _material()
    input_ = _input(material, required_types=())
    prior = _claim(input_.task_id, claim_type=ClaimType.INFERENCE)
    context = _context(
        prior_claim_ids=(prior.claim_id,),
        high_impact_claim_ids=(prior.claim_id,),
    )
    gateway = _NeverGateway()
    worker = RedTeamWorker(
        evidence_reader=_EvidenceReader(()),
        model_gateway=gateway,
        typed_output_replay=_Replay(),
        prior_claim_reader=_PriorReader((prior,)),
    )

    with pytest.raises(worker_base.WorkerDraftError):
        await worker.execute(input_, context)

    assert gateway.calls == 0


@pytest.mark.asyncio
async def test_red_team_nonempty_targets_reject_provider_failure_without_succeeded_gap() -> None:
    material = _material()
    input_ = _input(material, required_types=())
    prior = _claim(input_.task_id, claim_type=ClaimType.INFERENCE)
    context = _context(
        prior_claim_ids=(prior.claim_id,),
        high_impact_claim_ids=(prior.claim_id,),
    )
    gateway = _FailingGateway()
    worker = RedTeamWorker(
        evidence_reader=_EvidenceReader((material,)),
        model_gateway=gateway,
        typed_output_replay=_Replay(),
        prior_claim_reader=_PriorReader((prior,)),
    )

    with pytest.raises(worker_base.WorkerDraftError):
        await worker.execute(input_, context)

    assert gateway.calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("worker_type", "required_types"),
    (
        (ChannelRadarWorker, ("fact",)),
        (VocJtbdWorker, ("fact",)),
        (CompetitorResearchWorker, ("fact", "inference")),
        (ContentAnalysisWorker, ("fact", "inference")),
        (OpportunityScoringWorker, ("inference", "recommendation")),
    ),
)
async def test_ordinary_workers_keep_no_material_gap(
    worker_type: type[Any],
    required_types: tuple[str, ...],
) -> None:
    material = _material()
    input_ = _input(material, required_types=required_types)
    gateway = _NeverGateway()
    worker = worker_type(
        evidence_reader=_EvidenceReader(()),
        model_gateway=gateway,
        typed_output_replay=_Replay(),
    )

    output = await worker.execute(input_, _context())

    assert output.stop_reason == "no_data"
    assert len(output.missing_evidence) == 1
    assert gateway.calls == 0

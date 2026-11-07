"""Pure typed-draft to canonical WorkerOutput projection."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from importlib import import_module
from typing import Any, cast
from uuid import UUID, uuid5

from pydantic import ValidationError

from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    Contradiction,
    CounterevidenceRecord,
    EvidenceGap,
    EvidenceRelation,
    Observation,
)
from app.evidence.identity import derive_output_id
from app.workers.contracts import (
    CounterreviewAttestation,
    MetricOperand,
    MetricRequest,
    ProposedClaim,
    ProposedEvidenceRef,
    WorkerDraftContradiction,
    WorkerDraftMetricRequest,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
    WorkerStructuredDraft,
)
from app.workers.dependencies import WorkerEvidenceMaterial


class WorkerDraftError(ValueError):
    safe_error_code = "WORKER_DRAFT_INVALID"

    def __init__(self, detail: str) -> None:
        super().__init__(self.safe_error_code)
        self.detail = detail


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _sha256(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _derived_id(worker_run_id: UUID, kind: str, ordinal: int, value: Any) -> UUID:
    return uuid5(worker_run_id, f"m1a-worker:{kind}:{ordinal}:{_sha256(value)}")


def _context_metric_scope(context: WorkerRunContext) -> tuple[str, str, str, str]:
    """The only trusted metric scope: derived from the execution context seed."""
    return (
        context.market_currency,
        context.market_locale,
        f"{context.time_start.date()}/{context.time_end.date()}",
        context.market_timezone,
    )


def _plan_metric_requests(
    draft: WorkerStructuredDraft,
    context: WorkerRunContext,
    material_by_chunk: dict[UUID, WorkerEvidenceMaterial],
) -> tuple[tuple[UUID, ...], dict[int, UUID]]:
    """Validate untrusted metric coordinates and derive each request identity."""
    scope = _context_metric_scope(context)
    observed_chunks = {item.chunk_id for item in draft.observations}
    request_ids = tuple(
        _derived_id(
            context.worker_run_id,
            "metric_request",
            ordinal,
            item.model_dump(mode="json"),
        )
        for ordinal, item in enumerate(draft.metric_requests)
    )
    bindings: dict[int, UUID] = {}
    for ordinal, item in enumerate(draft.metric_requests):
        echo = (item.result_unit, item.result_grain, item.result_window, item.timezone)
        if echo != scope:
            raise WorkerDraftError(
                "draft metric request scope does not match the execution context scope"
            )
        if item.calculation_claim_ordinal is not None:
            target = item.calculation_claim_ordinal
            if target >= len(draft.proposed_claims):
                raise WorkerDraftError(
                    "draft metric request binds an unknown draft Claim ordinal"
                )
            if draft.proposed_claims[target].claim_type is not ClaimType.CALCULATION:
                raise WorkerDraftError("draft metric request must bind a calculation Claim")
            if target in bindings:
                raise WorkerDraftError(
                    "one calculation Claim may bind at most one metric request"
                )
            bindings[target] = request_ids[ordinal]
        for operand in item.operands:
            if operand.chunk_id not in observed_chunks:
                raise WorkerDraftError("draft metric operand cites an unobserved chunk")
            if operand.source_id != material_by_chunk[operand.chunk_id].source_id:
                raise WorkerDraftError(
                    "draft metric operand source does not match the observed binding"
                )
    for ordinal, claim in enumerate(draft.proposed_claims):
        if claim.claim_type is ClaimType.CALCULATION and ordinal not in bindings:
            raise WorkerDraftError("calculation draft Claim requires one bound metric request")
    return request_ids, bindings


def _canonical_metric_request(
    item: WorkerDraftMetricRequest,
    metric_request_id: UUID,
    claim_id: UUID | None,
    context: WorkerRunContext,
    worker_input: WorkerInput,
    material_by_chunk: dict[UUID, WorkerEvidenceMaterial],
) -> MetricRequest:
    result_unit, result_grain, result_window, timezone = _context_metric_scope(context)
    try:
        return MetricRequest(
            metric_request_id=metric_request_id,
            metric_definition_id=item.metric_definition_id,
            task_id=worker_input.task_id,
            subquestion_id=worker_input.subquestion_id,
            operation=item.operation,
            operands=tuple(
                MetricOperand(
                    operand_id=_derived_id(
                        context.worker_run_id,
                        "metric_operand",
                        operand_ordinal,
                        operand.model_dump(mode="json"),
                    ),
                    value=operand.value,
                    distinct_key=operand.distinct_key,
                    role=operand.role,
                    entity_id=operand.entity_id,
                    source_id=material_by_chunk[operand.chunk_id].source_id,
                    chunk_id=operand.chunk_id,
                    unit=result_unit,
                    grain=result_grain,
                    window=result_window,
                    timezone=timezone,
                )
                for operand_ordinal, operand in enumerate(item.operands)
            ),
            result_unit=result_unit,
            result_grain=result_grain,
            result_window=result_window,
            timezone=timezone,
            top_k=item.top_k,
            claim_id=claim_id,
        )
    except ValidationError:
        raise WorkerDraftError("draft metric request is not canonical") from None


def _resolved_contradiction_side(
    ordinal: int | None,
    explicit_id: UUID | None,
    claim_ids: tuple[UUID, ...],
) -> UUID:
    if ordinal is not None:
        if ordinal >= len(claim_ids):
            raise WorkerDraftError(
                "draft contradiction references an unknown draft Claim ordinal"
            )
        return claim_ids[ordinal]
    if explicit_id is None:
        raise WorkerDraftError("draft contradiction side is not bound")
    return explicit_id


def _canonical_contradiction(
    item: WorkerDraftContradiction,
    ordinal: int,
    claim_ids: tuple[UUID, ...],
    context: WorkerRunContext,
    worker_input: WorkerInput,
) -> Contradiction:
    claim_id_a = _resolved_contradiction_side(item.claim_a_ordinal, item.claim_a_id, claim_ids)
    claim_id_b = _resolved_contradiction_side(item.claim_b_ordinal, item.claim_b_id, claim_ids)
    if claim_id_a == claim_id_b:
        raise WorkerDraftError("draft contradiction sides must resolve to distinct Claims")
    return Contradiction(
        contradiction_id=_derived_id(
            context.worker_run_id,
            "contradiction",
            ordinal,
            item.model_dump(mode="json"),
        ),
        tenant_key=context.tenant_key,
        task_id=worker_input.task_id,
        subquestion_id=worker_input.subquestion_id,
        claim_id_a=claim_id_a,
        claim_id_b=claim_id_b,
        dimension=item.dimension,
        detail=item.detail,
    )


DomainValidator = Callable[
    [WorkerStructuredDraft, WorkerRunContext, set[UUID]],
    None,
]
AttestationBuilder = Callable[
    [WorkerStructuredDraft, WorkerRunContext],
    CounterreviewAttestation | None,
]


@dataclass(frozen=True)
class _ProjectionPolicy:
    draft_type: type[WorkerStructuredDraft]
    requires_claim_or_explicit_gap: bool
    validate_domain: DomainValidator
    build_attestation: AttestationBuilder


_POLICY_TARGETS: dict[str, tuple[str, str]] = {
    "channel_radar": ("app.workers.channel_radar", "ChannelRadarWorker"),
    "voc_jtbd": ("app.workers.voc_jtbd", "VocJtbdWorker"),
    "competitor_research": (
        "app.workers.competitor_research",
        "CompetitorResearchWorker",
    ),
    "content_analysis": ("app.workers.content_analysis", "ContentAnalysisWorker"),
    "opportunity_scoring": (
        "app.workers.opportunity_scoring",
        "OpportunityScoringWorker",
    ),
    "red_team": ("app.workers.red_team", "RedTeamWorker"),
}


@cache
def _policy_for(work_kind: str) -> _ProjectionPolicy:
    try:
        module_name, class_name = _POLICY_TARGETS[work_kind]
    except KeyError:
        raise WorkerDraftError("logical Worker kind is not registered") from None
    worker_type = getattr(import_module(module_name), class_name)
    return _ProjectionPolicy(
        draft_type=worker_type.draft_type,
        requires_claim_or_explicit_gap=worker_type.requires_claim_or_explicit_gap,
        validate_domain=cast(DomainValidator, worker_type._validate_domain_draft),
        build_attestation=cast(
            AttestationBuilder,
            worker_type._build_counterreview_attestation,
        ),
    )


@dataclass(frozen=True)
class WorkerOutputProjector:
    """Reconstruct one complete WorkerOutput from trusted exact inputs."""

    work_kind: str

    @classmethod
    def for_work_kind(cls, work_kind: str) -> WorkerOutputProjector:
        _policy_for(work_kind)
        return cls(work_kind=work_kind)

    @property
    def draft_type(self) -> type[WorkerStructuredDraft]:
        return _policy_for(self.work_kind).draft_type

    def project(
        self,
        *,
        worker_input: WorkerInput,
        context: WorkerRunContext,
        materials: tuple[WorkerEvidenceMaterial, ...],
        prior_claims: tuple[ClaimRecord, ...],
        draft: WorkerStructuredDraft,
    ) -> WorkerOutput:
        policy = _policy_for(self.work_kind)
        if type(draft) is not policy.draft_type:
            raise WorkerDraftError("typed draft schema does not match logical Worker")
        self.validate_materials(materials, worker_input)
        prior_by_id = {claim.claim_id: claim for claim in prior_claims}
        if (
            len(prior_by_id) != len(prior_claims)
            or set(prior_by_id) != set(context.prior_claim_ids)
            or any(claim.task_id != worker_input.task_id for claim in prior_claims)
        ):
            raise WorkerDraftError("prior Claim set is not exact")

        material_by_chunk = {material.chunk_id: material for material in materials}
        observed_chunk_ids = [item.chunk_id for item in draft.observations]
        referenced_chunk_ids = {
            chunk_id
            for claim in draft.proposed_claims
            for chunk_id in claim.evidence_chunk_ids
        } | {
            chunk_id
            for review in draft.counterevidence_reviews
            for chunk_id in review.evidence_chunk_ids
        }
        if (
            len(set(observed_chunk_ids)) != len(observed_chunk_ids)
            or set(observed_chunk_ids) - set(material_by_chunk)
            or referenced_chunk_ids - set(material_by_chunk)
            or referenced_chunk_ids - set(observed_chunk_ids)
        ):
            raise WorkerDraftError("draft has an unknown or duplicate chunk")

        prior_claim_ids = set(prior_by_id)
        draft_prior_ids = {
            claim_id
            for claim in draft.proposed_claims
            for claim_id in claim.referenced_prior_claim_ids
        }
        if draft_prior_ids - prior_claim_ids:
            raise WorkerDraftError("draft references an unknown prior Claim")
        requested_claim_types = set(worker_input.required_output_claim_types)
        actual_claim_types = {
            claim.claim_type.value for claim in draft.proposed_claims
        }
        if (
            policy.requires_claim_or_explicit_gap
            and not draft.proposed_claims
            and not draft.missing_evidence
        ):
            raise WorkerDraftError(
                "domain draft requires at least one Claim or explicit EvidenceGap"
            )
        if actual_claim_types and actual_claim_types != requested_claim_types:
            raise WorkerDraftError(
                "nonempty draft Claim types must exactly match the required output "
                "Claim types"
            )
        policy.validate_domain(draft, context, prior_claim_ids)
        request_ids, request_bindings = _plan_metric_requests(draft, context, material_by_chunk)

        observations = tuple(
            Observation(
                observation_id=_derived_id(
                    context.worker_run_id,
                    "observation",
                    ordinal,
                    item.model_dump(mode="json"),
                ),
                tenant_key=context.tenant_key,
                task_id=worker_input.task_id,
                source_id=material_by_chunk[item.chunk_id].source_id,
                chunk_id=item.chunk_id,
                source_revision_id=material_by_chunk[item.chunk_id].source_revision_id,
                source_locator=material_by_chunk[item.chunk_id].source_locator,
                statement=item.statement,
                event_time=material_by_chunk[item.chunk_id].event_time,
                captured_at=material_by_chunk[item.chunk_id].captured_at,
            )
            for ordinal, item in enumerate(draft.observations)
        )
        window = f"{context.time_start.date()}/{context.time_end.date()}"
        claims = tuple(
            ProposedClaim(
                claim_type=item.claim_type,
                statement=item.statement,
                subject_entity_ids=[],
                metric_request_id=request_bindings.get(ordinal),
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=item.confidence_level,
                evidence_refs=tuple(
                    ProposedEvidenceRef(
                        chunk_id=chunk_id,
                        relation=EvidenceRelation.SUPPORTS,
                    )
                    for chunk_id in item.evidence_chunk_ids
                ),
                window=window,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note=item.worker_note,
            )
            for ordinal, item in enumerate(draft.proposed_claims)
        )
        claim_ids = tuple(
            derive_output_id(
                context.worker_run_id,
                output_class="claim",
                ordinal=ordinal,
                logical_value=claim.model_dump(mode="python"),
            )
            for ordinal, claim in enumerate(claims)
        )
        metric_requests = tuple(
            _canonical_metric_request(
                item,
                request_ids[ordinal],
                (
                    claim_ids[item.calculation_claim_ordinal]
                    if item.calculation_claim_ordinal is not None
                    else None
                ),
                context,
                worker_input,
                material_by_chunk,
            )
            for ordinal, item in enumerate(draft.metric_requests)
        )
        contradictions = tuple(
            _canonical_contradiction(item, ordinal, claim_ids, context, worker_input)
            for ordinal, item in enumerate(draft.contradictions)
        )
        gaps = tuple(
            EvidenceGap(
                gap_id=_derived_id(
                    context.worker_run_id,
                    "gap",
                    ordinal,
                    item.model_dump(mode="json"),
                ),
                tenant_key=context.tenant_key,
                task_id=worker_input.task_id,
                subquestion_id=worker_input.subquestion_id,
                description=item.description,
                caused_by=item.caused_by,
            )
            for ordinal, item in enumerate(draft.missing_evidence)
        )
        reviews = tuple(
            CounterevidenceRecord(
                counterevidence_id=_derived_id(
                    context.worker_run_id,
                    "counterevidence",
                    ordinal,
                    item.model_dump(mode="json"),
                ),
                task_id=worker_input.task_id,
                target_claim_id=item.target_claim_id,
                category=item.category,
                description=item.description,
                severity=item.severity,
                evidence_reference=item.evidence_reference,
                evidence_chunk_ids=item.evidence_chunk_ids,
            )
            for ordinal, item in enumerate(draft.counterevidence_reviews)
        )
        attestation = policy.build_attestation(draft, context)
        if not observations and not claims and not gaps and not reviews:
            return self.gap_output(
                worker_input=worker_input,
                context=context,
                caused_by="MODEL_NO_USABLE_OUTPUT",
                description="The structured model returned no usable Evidence facts.",
            )
        return WorkerOutput(
            worker_run_id=context.worker_run_id,
            task_id=worker_input.task_id,
            subquestion_id=worker_input.subquestion_id,
            observations=observations,
            metric_requests=metric_requests,
            proposed_claims=claims,
            missing_evidence=gaps,
            contradictions=contradictions,
            counterevidence_reviews=reviews,
            counterreview_attestation=attestation,
            stop_reason="evidence_sufficient" if observations or claims else "no_data",
        )

    def gap_output(
        self,
        *,
        worker_input: WorkerInput,
        context: WorkerRunContext,
        caused_by: str,
        description: str,
    ) -> WorkerOutput:
        if self.work_kind == "red_team" and context.high_impact_claim_ids:
            raise WorkerDraftError(
                "Red Team with high-impact targets cannot succeed with a gap"
            )
        gap = EvidenceGap(
            gap_id=_derived_id(
                context.worker_run_id,
                "gap",
                0,
                {"caused_by": caused_by, "description": description},
            ),
            tenant_key=context.tenant_key,
            task_id=worker_input.task_id,
            subquestion_id=worker_input.subquestion_id,
            description=description,
            caused_by=caused_by,
        )
        return WorkerOutput(
            worker_run_id=context.worker_run_id,
            task_id=worker_input.task_id,
            subquestion_id=worker_input.subquestion_id,
            observations=(),
            metric_requests=(),
            proposed_claims=(),
            missing_evidence=(gap,),
            contradictions=(),
            counterevidence_reviews=(),
            stop_reason="no_data",
        )

    @staticmethod
    def validate_materials(
        materials: tuple[WorkerEvidenceMaterial, ...],
        worker_input: WorkerInput,
    ) -> None:
        if len(set(worker_input.allowed_source_ids)) != len(
            worker_input.allowed_source_ids
        ):
            raise WorkerDraftError("allowed source IDs must be unique")
        chunk_ids = [material.chunk_id for material in materials]
        source_chunks = [
            (material.source_id, material.chunk_id) for material in materials
        ]
        if len(set(chunk_ids)) != len(chunk_ids) or len(set(source_chunks)) != len(
            source_chunks
        ):
            raise WorkerDraftError("Evidence material identity is duplicated")
        allowed_sources = set(worker_input.allowed_source_ids)
        if any(material.source_id not in allowed_sources for material in materials):
            raise WorkerDraftError("Evidence material source is not allowed")

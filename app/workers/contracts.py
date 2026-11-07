"""Canonical Worker wire contracts bound to exact Evidence and Decimal metrics."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from enum import StrEnum
from typing import Literal, Protocol, Self, cast
from uuid import UUID

from pydantic import Field, field_validator, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    Contradiction,
    CounterevidenceCategory,
    CounterevidenceRecord,
    EvidenceGap,
    EvidenceRelation,
    Observation,
    validate_counterevidence_reference,
)
from app.models.contracts import ModelBudget


class MetricOperation(StrEnum):
    COUNT = "count"
    COUNT_DISTINCT = "count_distinct"
    SUM = "sum"
    MEAN = "mean"
    MEDIAN = "median"
    RATIO = "ratio"
    PERCENT_CHANGE = "percent_change"
    SHARE = "share"
    TOP_K_SHARE = "top_k_share"


class MetricOperandRole(StrEnum):
    VALUE = "value"
    NUMERATOR = "numerator"
    DENOMINATOR = "denominator"
    BASELINE = "baseline"
    CURRENT = "current"


_NUMERIC_PRECISION = 38
_NUMERIC_SCALE = 12


def _normalized_decimal_scale(value: Decimal) -> int:
    """Return meaningful Decimal scale without applying ambient context rounding."""
    _, digits, raw_exponent = value.as_tuple()
    exponent = cast(int, raw_exponent)
    significant_digits = list(digits)
    while significant_digits and significant_digits[-1] == 0:
        significant_digits.pop()
        exponent += 1
    if not significant_digits:
        return 0
    return max(0, -exponent)


class MetricOperand(ContractModel):
    operand_id: UUID
    value: Decimal
    distinct_key: NonEmptyStr | None
    role: MetricOperandRole
    entity_id: UUID | None
    source_id: UUID
    chunk_id: UUID
    unit: NonEmptyStr
    grain: NonEmptyStr
    window: NonEmptyStr
    timezone: NonEmptyStr

    @model_validator(mode="after")
    def _validate_decimal(self) -> Self:
        if not self.value.is_finite():
            raise ValueError("metric operand value must be finite")
        scale = _normalized_decimal_scale(self.value)
        integer_digits = 0 if self.value.is_zero() else max(0, self.value.adjusted() + 1)
        if scale > _NUMERIC_SCALE or integer_digits > _NUMERIC_PRECISION - _NUMERIC_SCALE:
            raise ValueError("metric operand value must fit NUMERIC(38,12)")
        return self


class MetricRequest(ContractModel):
    metric_request_id: UUID
    metric_definition_id: UUID
    task_id: UUID
    subquestion_id: UUID
    operation: MetricOperation
    operands: tuple[MetricOperand, ...]
    result_unit: NonEmptyStr
    result_grain: NonEmptyStr
    result_window: NonEmptyStr
    timezone: NonEmptyStr
    top_k: int | None
    claim_id: UUID | None

    @model_validator(mode="after")
    def _validate_semantics(self) -> Self:
        if not self.operands:
            raise ValueError("metric request requires at least one operand")
        for operand in self.operands:
            if (
                operand.unit != self.result_unit
                or operand.grain != self.result_grain
                or operand.window != self.result_window
                or operand.timezone != self.timezone
            ):
                raise ValueError("result scope must exactly match every operand")

        if len({operand.operand_id for operand in self.operands}) != len(self.operands):
            raise ValueError("metric operand_id values must be unique")

        source_chunk_roles: dict[tuple[UUID, UUID], list[MetricOperand]] = {}
        for operand in self.operands:
            source_chunk_roles.setdefault((operand.source_id, operand.chunk_id), []).append(operand)
        for duplicates in source_chunk_roles.values():
            if len(duplicates) > 1 and (
                any(item.role is not MetricOperandRole.VALUE for item in duplicates)
                or len({item.operand_id for item in duplicates}) != len(duplicates)
            ):
                raise ValueError("operand source/chunk pairs must be unique")

        roles = [operand.role for operand in self.operands]
        if self.operation in {MetricOperation.RATIO, MetricOperation.SHARE}:
            if sorted(roles, key=str) != sorted(
                [MetricOperandRole.NUMERATOR, MetricOperandRole.DENOMINATOR], key=str
            ):
                raise ValueError("ratio/share requires one numerator and denominator")
            if self.top_k is not None:
                raise ValueError("only top_k_share accepts top_k")
        elif self.operation is MetricOperation.PERCENT_CHANGE:
            if sorted(roles, key=str) != sorted(
                [MetricOperandRole.BASELINE, MetricOperandRole.CURRENT], key=str
            ):
                raise ValueError("percent_change requires one baseline and current")
            if self.top_k is not None:
                raise ValueError("only top_k_share accepts top_k")
        elif self.operation is MetricOperation.TOP_K_SHARE:
            if self.top_k is None or self.top_k <= 0:
                raise ValueError("top_k_share requires a positive top_k")
            if any(role is not MetricOperandRole.VALUE for role in roles):
                raise ValueError("top_k_share uses VALUE operands")
        else:
            if self.top_k is not None:
                raise ValueError("only top_k_share accepts top_k")
            if any(role is not MetricOperandRole.VALUE for role in roles):
                raise ValueError("this metric operation uses VALUE operands")
        return self


class ProposedEvidenceRef(ContractModel):
    chunk_id: UUID
    relation: EvidenceRelation


ALLOWED_CLAIM_TYPES: frozenset[str] = frozenset(
    {ClaimType.FACT, ClaimType.CALCULATION, ClaimType.INFERENCE, ClaimType.RECOMMENDATION}
)


class ProposedClaim(ContractModel):
    claim_type: ClaimType
    statement: NonEmptyStr
    subject_entity_ids: list[UUID]
    metric_request_id: UUID | None
    event_time_start: AwareUTCDateTime | None
    event_time_end: AwareUTCDateTime | None
    confidence_level: ConfidenceLevel
    evidence_refs: tuple[ProposedEvidenceRef, ...]
    window: NonEmptyStr
    grain: NonEmptyStr
    timezone: NonEmptyStr
    worker_note: str = ""

    @model_validator(mode="after")
    def _validate_proposed_claim(self) -> Self:
        if self.claim_type not in ALLOWED_CLAIM_TYPES:
            raise ValueError(f"proposed claim type must be one of {sorted(ALLOWED_CLAIM_TYPES)}")
        if self.claim_type is ClaimType.CALCULATION and self.metric_request_id is None:
            raise ValueError("calculation claim requires metric_request_id")
        if self.claim_type is not ClaimType.CALCULATION and self.metric_request_id is not None:
            raise ValueError("only calculation Claim may carry metric_request_id")
        if self.confidence_level is ConfidenceLevel.INSUFFICIENT and self.evidence_refs:
            raise ValueError("INSUFFICIENT confidence cannot cite exact evidence")
        if self.confidence_level is not ConfidenceLevel.INSUFFICIENT and not self.evidence_refs:
            raise ValueError(
                "non-INSUFFICIENT confidence must cite at least one exact evidence ref"
            )
        if (
            self.confidence_level is ConfidenceLevel.HIGH
            and len({ref.chunk_id for ref in self.evidence_refs}) < 2
        ):
            raise ValueError("HIGH confidence requires at least two exact evidence refs")
        if (
            self.event_time_start is not None
            and self.event_time_end is not None
            and self.event_time_end < self.event_time_start
        ):
            raise ValueError("event_time_end cannot be earlier than event_time_start")
        return self


class WorkerInput(ContractModel):
    task_id: UUID
    subquestion_id: UUID
    objective: NonEmptyStr
    allowed_source_ids: tuple[UUID, ...]
    source_budget: int = Field(ge=0)
    model_budget: ModelBudget
    required_output_claim_types: tuple[str, ...]

    @model_validator(mode="after")
    def _validate_input_contract(self) -> Self:
        if len(set(self.required_output_claim_types)) != len(
            self.required_output_claim_types
        ):
            raise ValueError("required_output_claim_types must be unique")
        for claim_type in self.required_output_claim_types:
            if claim_type not in ALLOWED_CLAIM_TYPES:
                allowed = sorted(ALLOWED_CLAIM_TYPES)
                raise ValueError(
                    "required_output_claim_types contains unknown type "
                    f"'{claim_type}'; allowed: {allowed}"
                )
        return self


class WorkerExecutionContextSeed(ContractModel):
    market_country: NonEmptyStr
    market_locale: NonEmptyStr
    market_currency: NonEmptyStr
    market_timezone: NonEmptyStr
    time_start: AwareUTCDateTime
    time_end: AwareUTCDateTime
    allowed_connectors: tuple[str, ...]
    evidence_bundle_version: int = Field(ge=1)
    deadline: AwareUTCDateTime | None
    prior_claim_ids: tuple[UUID, ...] = ()
    high_impact_claim_ids: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def _validate_exact_coordinates(self) -> Self:
        if self.time_end < self.time_start:
            raise ValueError("execution context time_end cannot precede time_start")
        if len(set(self.allowed_connectors)) != len(self.allowed_connectors):
            raise ValueError("execution context connectors must be unique")
        if len(set(self.prior_claim_ids)) != len(self.prior_claim_ids):
            raise ValueError("execution context prior Claim IDs must be unique")
        if len(set(self.high_impact_claim_ids)) != len(self.high_impact_claim_ids):
            raise ValueError("execution context high-impact Claim IDs must be unique")
        if set(self.high_impact_claim_ids) - set(self.prior_claim_ids):
            raise ValueError("high-impact Claim IDs must be a subset of prior Claim IDs")
        return self


WorkerKind = Literal[
    "channel_radar",
    "voc_jtbd",
    "competitor_research",
    "content_analysis",
    "opportunity_scoring",
    "red_team",
]


class WorkerModelPolicy(ContractModel):
    schema_version: Literal["m1a-worker-model-policy-v1"]
    policy_id: UUID
    work_kind: WorkerKind
    max_input_tokens: int = Field(gt=0)
    max_output_tokens: int = Field(gt=0)
    single_call_cost_cap_usd: Decimal = Field(
        gt=0,
        max_digits=24,
        decimal_places=12,
    )
    wall_time_cap_seconds: int = Field(gt=0)


def _canonical_decimal(value: Decimal) -> str:
    return format(value.normalize(), "f")


def canonical_worker_model_policy_json(policy: WorkerModelPolicy) -> str:
    payload = policy.model_dump(mode="json")
    payload["single_call_cost_cap_usd"] = _canonical_decimal(
        policy.single_call_cost_cap_usd
    )
    return json.dumps(
        payload,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def canonical_worker_model_policy_hash(policy: WorkerModelPolicy) -> str:
    canonical = canonical_worker_model_policy_json(policy).encode("utf-8")
    return hashlib.sha256(b"m1a-worker-model-policy-v1\0" + canonical).hexdigest()


class WorkerExecutionSpec(ContractModel):
    schema_version: Literal["m1a-worker-execution-spec-v1"]
    task_id: UUID
    work_item_id: UUID
    work_kind: WorkerKind
    approved_subquestion_id: UUID
    worker_model_policy_id: UUID
    worker_model_policy_hash: SHA256Hex
    worker_input: WorkerInput
    context_seed: WorkerExecutionContextSeed

    @model_validator(mode="after")
    def _validate_exact_scope(self) -> Self:
        if self.worker_input.task_id != self.task_id:
            raise ValueError("execution spec task_id must match WorkerInput")
        if self.worker_input.subquestion_id != self.approved_subquestion_id:
            raise ValueError("execution spec subquestion must match WorkerInput")
        return self


def canonical_worker_execution_spec_json(spec: WorkerExecutionSpec) -> str:
    payload = spec.model_dump(mode="json")
    worker_input = payload["worker_input"]
    context_seed = payload["context_seed"]
    assert isinstance(worker_input, dict)
    assert isinstance(context_seed, dict)
    worker_input["allowed_source_ids"] = sorted(worker_input["allowed_source_ids"])
    worker_input["required_output_claim_types"] = sorted(
        worker_input["required_output_claim_types"]
    )
    context_seed["allowed_connectors"] = sorted(context_seed["allowed_connectors"])
    context_seed["prior_claim_ids"] = sorted(context_seed["prior_claim_ids"])
    context_seed["high_impact_claim_ids"] = sorted(
        context_seed["high_impact_claim_ids"]
    )
    return json.dumps(
        payload,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def canonical_worker_execution_spec_hash(spec: WorkerExecutionSpec) -> str:
    canonical = canonical_worker_execution_spec_json(spec).encode("utf-8")
    return hashlib.sha256(b"m1a-worker-execution-spec-v1\0" + canonical).hexdigest()


class WorkerDraftObservation(ContractModel):
    chunk_id: UUID
    statement: NonEmptyStr


class WorkerDraftClaim(ContractModel):
    claim_type: ClaimType
    statement: NonEmptyStr
    confidence_level: ConfidenceLevel
    evidence_chunk_ids: tuple[UUID, ...]
    referenced_prior_claim_ids: tuple[UUID, ...] = ()
    worker_note: str = ""

    @model_validator(mode="after")
    def _validate_exact_references(self) -> Self:
        if len(set(self.evidence_chunk_ids)) != len(self.evidence_chunk_ids):
            raise ValueError("draft Claim evidence chunk IDs must be unique")
        if len(set(self.referenced_prior_claim_ids)) != len(
            self.referenced_prior_claim_ids
        ):
            raise ValueError("draft Claim prior Claim IDs must be unique")
        return self


class WorkerDraftGap(ContractModel):
    description: NonEmptyStr
    caused_by: NonEmptyStr


class WorkerDraftMetricOperand(ContractModel):
    """Untrusted operand coordinates; trusted scope and source binding are derived."""

    chunk_id: UUID
    source_id: UUID
    value: Decimal
    role: MetricOperandRole
    distinct_key: NonEmptyStr | None = None
    entity_id: UUID | None = None


class WorkerDraftMetricRequest(ContractModel):
    """Untrusted metric coordinates; IDs and scope are derived during projection."""

    metric_definition_id: UUID
    operation: MetricOperation
    operands: tuple[WorkerDraftMetricOperand, ...]
    result_unit: NonEmptyStr
    result_grain: NonEmptyStr
    result_window: NonEmptyStr
    timezone: NonEmptyStr
    top_k: int | None = None
    calculation_claim_ordinal: int | None = Field(default=None, ge=0)


class WorkerDraftContradiction(ContractModel):
    """Untrusted conflict coordinates; claim sides bind by draft ordinal or exact ID."""

    dimension: NonEmptyStr
    detail: NonEmptyStr
    claim_a_ordinal: int | None = Field(default=None, ge=0)
    claim_a_id: UUID | None = None
    claim_b_ordinal: int | None = Field(default=None, ge=0)
    claim_b_id: UUID | None = None

    @model_validator(mode="after")
    def _validate_side_bindings(self) -> Self:
        for prefix in ("claim_a", "claim_b"):
            ordinal: int | None = getattr(self, f"{prefix}_ordinal")
            explicit_id: UUID | None = getattr(self, f"{prefix}_id")
            if (ordinal is None) is (explicit_id is None):
                raise ValueError(
                    "each contradiction side binds exactly one claim ordinal or Claim ID"
                )
        return self


class WorkerDraftCounterevidenceReview(ContractModel):
    target_claim_id: UUID
    category: CounterevidenceCategory
    description: NonEmptyStr
    severity: NonEmptyStr
    evidence_reference: NonEmptyStr
    evidence_chunk_ids: tuple[UUID, ...] = ()

    @field_validator("category", mode="before")
    @classmethod
    def _validate_category(cls, value: object) -> CounterevidenceCategory:
        if not isinstance(value, str):
            raise ValueError("counterevidence category is unknown")
        try:
            return CounterevidenceCategory(value)
        except ValueError:
            raise ValueError("counterevidence category is unknown") from None

    @model_validator(mode="after")
    def _validate_exact_references(self) -> Self:
        if len(set(self.evidence_chunk_ids)) != len(self.evidence_chunk_ids):
            raise ValueError("draft counterevidence chunk IDs must be unique")
        try:
            validate_counterevidence_reference(self.evidence_reference)
        except ValueError:
            raise ValueError(
                "counterevidence review must use a valid JSON evidence_reference"
            ) from None
        return self


class CounterreviewAttestation(ContractModel):
    attestation_id: UUID
    execution_spec_hash: SHA256Hex
    expected_target_claim_ids: tuple[UUID, ...]
    reviewed_target_claim_ids: tuple[UUID, ...]
    counter_search_completed: Literal[True]
    categories_checked: tuple[CounterevidenceCategory, ...]

    @model_validator(mode="after")
    def _validate_completion(self) -> Self:
        expected = set(self.expected_target_claim_ids)
        reviewed = set(self.reviewed_target_claim_ids)
        if len(expected) != len(self.expected_target_claim_ids):
            raise ValueError("expected counterreview target IDs must be unique")
        if len(reviewed) != len(self.reviewed_target_claim_ids):
            raise ValueError("reviewed counterreview target IDs must be unique")
        if reviewed != expected:
            raise ValueError("reviewed counterreview targets must equal expected targets")
        canonical_categories = set(CounterevidenceCategory)
        if len(self.categories_checked) != len(canonical_categories) or set(
            self.categories_checked
        ) != canonical_categories:
            raise ValueError("counterreview attestation requires all five categories")
        return self


class WorkerStructuredDraft(ContractModel):
    observations: tuple[WorkerDraftObservation, ...] = ()
    proposed_claims: tuple[WorkerDraftClaim, ...] = ()
    missing_evidence: tuple[WorkerDraftGap, ...] = ()
    counterevidence_reviews: tuple[WorkerDraftCounterevidenceReview, ...] = ()
    metric_requests: tuple[WorkerDraftMetricRequest, ...] = ()
    contradictions: tuple[WorkerDraftContradiction, ...] = ()

    @model_validator(mode="after")
    def _validate_unique_observation_chunks(self) -> Self:
        chunk_ids = [item.chunk_id for item in self.observations]
        if len(set(chunk_ids)) != len(chunk_ids):
            raise ValueError("draft observation chunk IDs must be unique")
        return self


_TERMINAL_STOP_REASONS: frozenset[str] = frozenset(
    {"evidence_sufficient", "budget_exhausted", "deadline", "no_data", "cancelled"}
)


class WorkerOutput(ContractModel):
    worker_run_id: UUID
    task_id: UUID
    subquestion_id: UUID
    observations: tuple[Observation, ...]
    metric_requests: tuple[MetricRequest, ...]
    proposed_claims: tuple[ProposedClaim, ...]
    missing_evidence: tuple[EvidenceGap, ...]
    contradictions: tuple[Contradiction, ...]
    counterevidence_reviews: tuple[CounterevidenceRecord, ...] = ()
    counterreview_attestation: CounterreviewAttestation | None = None
    stop_reason: NonEmptyStr

    @model_validator(mode="after")
    def _validate_output_sanity(self) -> Self:
        has_evidence = bool(self.observations or self.metric_requests or self.proposed_claims)
        if not has_evidence and not self.missing_evidence and not self.contradictions:
            raise ValueError("WorkerOutput must include evidence, a gap, or a contradiction")
        if has_evidence and self.stop_reason not in _TERMINAL_STOP_REASONS:
            raise ValueError("WorkerOutput with evidence requires a terminal stop_reason")
        if any(observation.task_id != self.task_id for observation in self.observations):
            raise ValueError("observation task_id must match WorkerOutput task_id")
        if any(
            request.task_id != self.task_id or request.subquestion_id != self.subquestion_id
            for request in self.metric_requests
        ):
            raise ValueError("metric request task/subquestion must match WorkerOutput")
        if any(
            gap.task_id != self.task_id or gap.subquestion_id != self.subquestion_id
            for gap in self.missing_evidence
        ):
            raise ValueError("evidence gap task/subquestion must match WorkerOutput")
        if any(
            item.task_id != self.task_id or item.subquestion_id != self.subquestion_id
            for item in self.contradictions
        ):
            raise ValueError("contradiction task/subquestion must match WorkerOutput")
        if any(item.task_id != self.task_id for item in self.counterevidence_reviews):
            raise ValueError("counterevidence task_id must match WorkerOutput")
        review_ids = [item.counterevidence_id for item in self.counterevidence_reviews]
        if len(set(review_ids)) != len(review_ids):
            raise ValueError("duplicate counterevidence review in WorkerOutput")
        if bool(self.counterevidence_reviews) is not (
            self.counterreview_attestation is not None
        ):
            raise ValueError(
                "counterevidence reviews and their attestation must appear together"
            )
        if self.counterreview_attestation is not None and {
            review.target_claim_id for review in self.counterevidence_reviews
        } != set(self.counterreview_attestation.reviewed_target_claim_ids):
            raise ValueError(
                "counterreview attestation targets must match WorkerOutput reviews"
            )

        if len({request.metric_request_id for request in self.metric_requests}) != len(
            self.metric_requests
        ):
            raise ValueError("duplicate metric_request_id in WorkerOutput")

        observed_chunks = {observation.chunk_id for observation in self.observations}
        if len(observed_chunks) != len(self.observations):
            raise ValueError("duplicate observation chunk_id in WorkerOutput")
        observed_pairs = {
            (observation.source_id, observation.chunk_id) for observation in self.observations
        }
        if len(observed_pairs) != len(self.observations):
            raise ValueError("duplicate observation source/chunk pair in WorkerOutput")
        for request in self.metric_requests:
            for operand in request.operands:
                if (operand.source_id, operand.chunk_id) not in observed_pairs:
                    raise ValueError(
                        "metric operand source/chunk must match an authoritative observation"
                    )
        for claim in self.proposed_claims:
            claim_chunks = [ref.chunk_id for ref in claim.evidence_refs]
            if len(set(claim_chunks)) != len(claim_chunks):
                raise ValueError("duplicate evidence chunk reference in proposed claim")
            unknown = set(claim_chunks) - observed_chunks
            if unknown:
                raise ValueError("unknown evidence chunk reference in proposed claim")
            if claim.claim_type is ClaimType.CALCULATION:
                matching = sum(
                    request.metric_request_id == claim.metric_request_id
                    for request in self.metric_requests
                )
                if matching != 1:
                    raise ValueError(
                        "calculation claim must reference exactly one same output metric_request"
                    )
        for review in self.counterevidence_reviews:
            if set(review.evidence_chunk_ids) - observed_chunks:
                raise ValueError("unknown evidence chunk reference in counterevidence review")
        calculation_request_ids = [
            claim.metric_request_id
            for claim in self.proposed_claims
            if claim.claim_type is ClaimType.CALCULATION
        ]
        if len(set(calculation_request_ids)) != len(calculation_request_ids):
            raise ValueError("one calculation Claim may bind each metric request")
        return self


class WorkerRunContext(ContractModel):
    tenant_key: NonEmptyStr
    worker_run_id: UUID
    execution_spec_hash: SHA256Hex | None = None
    market_country: NonEmptyStr
    market_locale: NonEmptyStr
    market_currency: NonEmptyStr
    market_timezone: NonEmptyStr
    time_start: AwareUTCDateTime
    time_end: AwareUTCDateTime
    allowed_connectors: tuple[str, ...]
    evidence_bundle_version: int = Field(ge=1)
    deadline: AwareUTCDateTime | None
    prior_claim_ids: tuple[UUID, ...] = ()
    high_impact_claim_ids: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def _validate_claim_coordinates(self) -> Self:
        if len(set(self.prior_claim_ids)) != len(self.prior_claim_ids):
            raise ValueError("prior_claim_ids must be unique")
        if len(set(self.high_impact_claim_ids)) != len(self.high_impact_claim_ids):
            raise ValueError("high_impact_claim_ids must be unique")
        if set(self.high_impact_claim_ids) - set(self.prior_claim_ids):
            raise ValueError("high_impact_claim_ids must be a subset of prior_claim_ids")
        return self


class AgentWorker(Protocol):
    async def execute(self, input: WorkerInput, context: WorkerRunContext) -> WorkerOutput: ...

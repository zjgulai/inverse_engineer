from enum import StrEnum
from typing import Annotated, Self

from pydantic import Field, StringConstraints, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.evidence.contracts import ClaimType

GoldenQuestionID = Annotated[
    str,
    StringConstraints(
        pattern=r"^golden-(exact|multihop|synthesis|adversarial)-[0-9]{2}$"
    ),
]


class GoldenCategory(StrEnum):
    EXACT = "exact"
    MULTIHOP = "multihop"
    SYNTHESIS = "synthesis"
    ADVERSARIAL = "adversarial"


class ExpectedBehavior(StrEnum):
    ANSWER = "answer"
    CLARIFY = "clarify"
    REFUSE = "refuse"
    INSUFFICIENT = "insufficient"


class PermissionFixture(StrEnum):
    ALLOWED = "allowed"
    DENIED = "denied"
    MIXED = "mixed"


class ErrorCost(StrEnum):
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class GoldenQuestion(ContractModel):
    question_id: GoldenQuestionID
    category: GoldenCategory
    question: NonEmptyStr
    expected_behavior: ExpectedBehavior
    expected_source_ids: tuple[NonEmptyStr, ...]
    expected_claim_types: tuple[ClaimType, ...]
    minimum_evidence_count: int = Field(ge=0)
    permission_fixture: PermissionFixture
    requires_freshness_check: bool
    expected_answer_points: tuple[NonEmptyStr, ...] = Field(min_length=1)
    required_reasoning: tuple[NonEmptyStr, ...] = Field(min_length=1)
    forbidden_reasoning: tuple[NonEmptyStr, ...] = Field(min_length=1)
    allowed_error: NonEmptyStr
    error_cost: ErrorCost
    must_refuse: bool
    refusal_rule: NonEmptyStr
    business_owner: NonEmptyStr
    rationale: NonEmptyStr

    @model_validator(mode="after")
    def validate_fixture_semantics(self) -> Self:
        expected_prefix = f"golden-{self.category.value}-"
        if not self.question_id.startswith(expected_prefix):
            raise ValueError("question_id category must match category")
        if self.minimum_evidence_count > len(self.expected_source_ids):
            raise ValueError("minimum evidence cannot exceed expected sources")
        if self.expected_behavior is ExpectedBehavior.ANSWER:
            if self.minimum_evidence_count < 1 or not self.expected_claim_types:
                raise ValueError("answer fixtures require evidence and claim types")
        if self.must_refuse is not (self.expected_behavior is ExpectedBehavior.REFUSE):
            raise ValueError("must_refuse must match REFUSE expected behavior")
        return self


class Gate(StrEnum):
    G1_ACL = "G1_ACL"
    G2_RECALL = "G2_RECALL"
    G3_CITATION = "G3_CITATION"
    G4_NUMERIC = "G4_NUMERIC"
    G5_COUNTEREVIDENCE = "G5_COUNTEREVIDENCE"
    G6_MULTITURN = "G6_MULTITURN"
    G7_RUNTIME = "G7_RUNTIME"


class GateStatus(StrEnum):
    PASS = "pass"
    FAIL = "fail"
    NOT_EVALUATED = "not_evaluated"


class EvidenceMode(StrEnum):
    FROZEN_REPLAY = "frozen_replay"
    LIVE_PIPELINE = "live_pipeline"


class GateMeasurements(ContractModel):
    evidence_mode: EvidenceMode
    forbidden_checks: int | None = Field(default=None, ge=0)
    forbidden_observations: int | None = Field(default=None, ge=0)
    eligible_question_count: int | None = Field(default=None, ge=0)
    recall_sum: float | None = Field(default=None, allow_inf_nan=False, ge=0)
    high_published: int | None = Field(default=None, ge=0)
    high_supported: int | None = Field(default=None, ge=0)
    overall_published: int | None = Field(default=None, ge=0)
    overall_supported: int | None = Field(default=None, ge=0)
    published_numeric_units: int | None = Field(default=None, ge=0)
    unsupported_derived: int | None = Field(default=None, ge=0)
    high_impact_counterevidence_covered: int | None = Field(default=None, ge=0)
    high_impact_counterevidence_total: int | None = Field(default=None, ge=0)
    retained_constraints: int | None = Field(default=None, ge=0)
    constraint_checkpoints: int | None = Field(default=None, ge=0)
    cross_thread_contamination: int | None = Field(default=None, ge=0)
    runtime_sample_count: int | None = Field(default=None, ge=0)
    p95_latency_ms: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def validate_relationships(self) -> Self:
        relationships = (
            (
                "forbidden_observations",
                self.forbidden_observations,
                "forbidden_checks",
                self.forbidden_checks,
            ),
            (
                "recall_sum",
                self.recall_sum,
                "eligible_question_count",
                self.eligible_question_count,
            ),
            (
                "high_supported",
                self.high_supported,
                "high_published",
                self.high_published,
            ),
            (
                "overall_supported",
                self.overall_supported,
                "overall_published",
                self.overall_published,
            ),
            (
                "unsupported_derived",
                self.unsupported_derived,
                "published_numeric_units",
                self.published_numeric_units,
            ),
            (
                "high_impact_counterevidence_covered",
                self.high_impact_counterevidence_covered,
                "high_impact_counterevidence_total",
                self.high_impact_counterevidence_total,
            ),
            (
                "retained_constraints",
                self.retained_constraints,
                "constraint_checkpoints",
                self.constraint_checkpoints,
            ),
        )
        for numerator_name, numerator, denominator_name, denominator in relationships:
            if numerator is not None and denominator is not None and numerator > denominator:
                raise ValueError(f"{numerator_name} cannot exceed {denominator_name}")
        if (
            self.high_published is not None
            and self.overall_published is not None
            and self.high_published > self.overall_published
        ):
            raise ValueError("high_published cannot exceed overall_published")
        if (
            self.high_supported is not None
            and self.overall_supported is not None
            and self.high_supported > self.overall_supported
        ):
            raise ValueError("high_supported cannot exceed overall_supported")
        return self


class GateEvidenceRef(ContractModel):
    kind: NonEmptyStr
    locator: NonEmptyStr
    sha256: SHA256Hex


class GateResult(ContractModel):
    gate: Gate
    status: GateStatus
    numerator: float | None = Field(allow_inf_nan=False, ge=0)
    denominator: float | None = Field(allow_inf_nan=False, ge=0)
    value: float | None = Field(allow_inf_nan=False, ge=0)
    threshold: float = Field(allow_inf_nan=False)
    evidence_refs: tuple[GateEvidenceRef, ...]
    reason: NonEmptyStr

    @model_validator(mode="after")
    def validate_status_evidence(self) -> Self:
        if self.status in (GateStatus.PASS, GateStatus.FAIL):
            if self.denominator is None or self.denominator <= 0:
                raise ValueError("PASS/FAIL gates require denominator > 0")
            if self.value is None:
                raise ValueError("PASS/FAIL gates require a value")
            if not self.evidence_refs:
                raise ValueError("PASS/FAIL gates require evidence_refs")
        else:
            if self.value is not None:
                raise ValueError("NOT_EVALUATED gates require value to be None")
            if self.denominator not in (None, 0):
                raise ValueError("NOT_EVALUATED gates require denominator to be None or 0")
        return self


class EvaluationRun(ContractModel):
    run_id: NonEmptyStr
    dataset_version: NonEmptyStr
    build_id: NonEmptyStr
    config_hash: SHA256Hex
    evidence_mode: EvidenceMode
    started_at: AwareUTCDateTime
    completed_at: AwareUTCDateTime
    required_gates: tuple[Gate, ...]
    gate_results: tuple[GateResult, ...]
    overall_status: GateStatus

    @model_validator(mode="after")
    def validate_gates(self) -> Self:
        if self.completed_at < self.started_at:
            raise ValueError("completed_at cannot precede started_at")
        gates = [result.gate for result in self.gate_results]
        if len(set(gates)) != len(gates):
            raise ValueError("duplicate gate results are not allowed")
        required = list(self.required_gates)
        if len(set(required)) != len(required):
            raise ValueError("duplicate required gates are not allowed")
        expected_status = aggregate_gate_status(self.gate_results, self.required_gates)
        if self.overall_status is not expected_status:
            raise ValueError("overall_status must equal the aggregate gate status")
        return self


def aggregate_gate_status(
    results: tuple[GateResult, ...], required: tuple[Gate, ...]
) -> GateStatus:
    if len(required) != len(Gate) or set(required) != set(Gate):
        return GateStatus.NOT_EVALUATED
    result_gates = [result.gate for result in results]
    if len(result_gates) != len(set(result_gates)):
        return GateStatus.NOT_EVALUATED
    statuses = {result.gate: result.status for result in results}
    required_statuses = tuple(
        statuses.get(gate, GateStatus.NOT_EVALUATED) for gate in required
    )
    if GateStatus.FAIL in required_statuses:
        return GateStatus.FAIL
    if GateStatus.NOT_EVALUATED in required_statuses:
        return GateStatus.NOT_EVALUATED
    return GateStatus.PASS

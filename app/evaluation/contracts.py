from enum import StrEnum
from typing import Annotated, Self

from pydantic import Field, StringConstraints, model_validator

from app.core.types import ContractModel, NonEmptyStr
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


class GateResult(ContractModel):
    gate: Gate
    passed: bool
    numerator: float = Field(allow_inf_nan=False)
    denominator: float = Field(allow_inf_nan=False, default=1.0)
    threshold: float = Field(allow_inf_nan=False)
    detail: tuple[NonEmptyStr, ...] = ()

    @model_validator(mode="after")
    def validate_division(self) -> Self:
        if self.denominator <= 0:
            raise ValueError("denominator must be positive")
        return self


class EvaluationRun(ContractModel):
    run_id: NonEmptyStr
    timestamp: NonEmptyStr
    gates: tuple[GateResult, ...]
    overall_pass: bool
    dataset_version: NonEmptyStr

    @model_validator(mode="after")
    def validate_gates(self) -> Self:
        if self.overall_pass and any(not gate.passed for gate in self.gates):
            raise ValueError("overall_pass cannot be true when any gate fails")
        return self

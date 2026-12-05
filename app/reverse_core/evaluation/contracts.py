"""EvaluationRun contracts: three-state gates and the weighted score (spec §14)."""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from pydantic import Field, computed_field, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_core.base import EvaluationStatus
from app.reverse_core.case.contracts import HardGateId, ScoringWeights


class EvaluationType(StrEnum):
    ORIGINAL_DIFFERENTIAL = "original_differential"
    MUTATION = "mutation"
    COUNTEREXAMPLE = "counterexample"
    ABLATION = "ablation"
    DETERMINISTIC_REPLAY = "deterministic_replay"
    FAILURE_INJECTION = "failure_injection"
    HOLDOUT = "holdout"
    FRESH_AGENT = "fresh_agent"
    CROSS_VERSION_REGRESSION = "cross_version_regression"
    SECURITY_ADVERSARIAL = "security_adversarial"


class Dimension(StrEnum):
    CAPABILITY = "capability"
    EVIDENCE = "evidence"
    GENERALIZATION = "generalization"
    EXECUTABILITY = "executability"
    FIDELITY = "fidelity"


class GateResult(ContractModel):
    gate_id: NonEmptyStr
    status: EvaluationStatus
    detail: NonEmptyStr
    evidence_refs: tuple[UUID, ...] = ()


class DimensionScore(ContractModel):
    dimension: Dimension
    status: EvaluationStatus
    score: float | None = None

    @model_validator(mode="after")
    def _validate_score(self) -> DimensionScore:
        if self.status is EvaluationStatus.NOT_EVALUATED:
            if self.score is not None:
                raise ValueError("NOT_EVALUATED dimension must not carry a score")
            return self
        if self.score is None:
            raise ValueError(f"dimension {self.dimension!r} with {self.status} requires a score")
        if self.score != self.score or self.score in (float("inf"), float("-inf")):
            raise ValueError("dimension score must be finite")
        if not 0.0 <= self.score <= 100.0:
            raise ValueError("dimension score must be within [0, 100]")
        return self


class EvaluationRun(ContractModel):
    tenant_key: NonEmptyStr
    case_id: UUID
    evaluation_run_id: UUID
    evaluation_type: EvaluationType
    weights: ScoringWeights = ScoringWeights()
    gate_results: tuple[GateResult, ...] = ()
    dimension_scores: tuple[DimensionScore, ...] = Field(min_length=1)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def weighted_total(self) -> float | None:
        """None when any dimension is NOT_EVALUATED; otherwise the weighted mean."""
        weights = {
            Dimension.CAPABILITY: self.weights.capability,
            Dimension.EVIDENCE: self.weights.evidence,
            Dimension.GENERALIZATION: self.weights.generalization,
            Dimension.EXECUTABILITY: self.weights.executability,
            Dimension.FIDELITY: self.weights.fidelity,
        }
        total = 0.0
        for score in self.dimension_scores:
            if score.status is EvaluationStatus.NOT_EVALUATED or score.score is None:
                return None
            total += weights[score.dimension] * score.score
        return round(total, 4)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def release_allowed(self) -> bool:
        """Spec §14.2: any hard gate FAIL or NOT_EVALUATED blocks release;
        §14.3: the weighted total must reach 85 and safety/license/provenance
        failures can never be compensated by other high scores."""
        results = {result.gate_id: result.status for result in self.gate_results}
        for gate_id in HardGateId:
            if results.get(gate_id.value) is not EvaluationStatus.PASS:
                return False
        total = self.weighted_total
        return total is not None and total >= 85.0

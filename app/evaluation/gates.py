from __future__ import annotations

from typing import Protocol

from app.evaluation.contracts import Gate, GateResult


class GateEvaluator(Protocol):
    async def evaluate_all(self) -> tuple[GateResult, ...]: ...


class OfflineGateEvaluator:
    def __init__(
        self,
        *,
        forbidden_checks: int = 0,
        forbidden_observations: int = 0,
        eligible_question_count: int = 0,
        recall_sum: float = 0.0,
        relevant_chunks: int = 0,
        retrieved_relevant: int = 0,
        high_published: int = 0,
        high_supported: int = 0,
        overall_published: int = 0,
        overall_supported: int = 0,
        published_numeric_units: int = 0,
        unsupported_derived: int = 0,
        high_impact_counterevidence_covered: int = 0,
        high_impact_counterevidence_total: int = 0,
        retained_constraints: int = 0,
        constraint_checkpoints: int = 0,
        cross_thread_contamination: int = 0,
        p95_latency_ms: int = 0,
    ) -> None:
        self._forbidden_checks = forbidden_checks
        self._forbidden_observations = forbidden_observations
        self._eligible_question_count = eligible_question_count
        self._recall_sum = recall_sum
        self._relevant_chunks = relevant_chunks
        self._retrieved_relevant = retrieved_relevant
        self._high_published = high_published
        self._high_supported = high_supported
        self._overall_published = overall_published
        self._overall_supported = overall_supported
        self._published_numeric_units = published_numeric_units
        self._unsupported_derived = unsupported_derived
        self._high_impact_counterevidence_covered = high_impact_counterevidence_covered
        self._high_impact_counterevidence_total = high_impact_counterevidence_total
        self._retained_constraints = retained_constraints
        self._constraint_checkpoints = constraint_checkpoints
        self._cross_thread_contamination = cross_thread_contamination
        self._p95_latency_ms = p95_latency_ms

    async def evaluate_all(self) -> tuple[GateResult, ...]:
        return (
            self._evaluate_g1(),
            self._evaluate_g2(),
            self._evaluate_g3(),
            self._evaluate_g4(),
            self._evaluate_g5(),
            self._evaluate_g6(),
            self._evaluate_g7(),
        )

    def _evaluate_g1(self) -> GateResult:
        checks = max(self._forbidden_checks, 1)
        passed = self._forbidden_observations == 0
        return GateResult(
            gate=Gate.G1_ACL,
            passed=passed,
            numerator=float(self._forbidden_observations),
            denominator=float(checks),
            threshold=0.0,
            detail=(
                f"forbidden_observations={self._forbidden_observations}",
                f"forbidden_checks={self._forbidden_checks}",
            ),
        )

    def _evaluate_g2(self) -> GateResult:
        if self._relevant_chunks == 0:
            return GateResult(
                gate=Gate.G2_RECALL,
                passed=False,
                numerator=0.0,
                denominator=float(max(self._eligible_question_count, 1)),
                threshold=0.85,
                detail=("no relevant chunks to evaluate recall",),
            )
        recall = self._recall_sum / float(max(self._eligible_question_count, 1))
        passed = recall >= 0.85
        return GateResult(
            gate=Gate.G2_RECALL,
            passed=passed,
            numerator=recall,
            denominator=float(self._eligible_question_count),
            threshold=0.85,
            detail=(
                f"recall={recall:.4f}",
                f"relevant_chunks={self._relevant_chunks}",
                f"retrieved_relevant={self._retrieved_relevant}",
            ),
        )

    def _evaluate_g3(self) -> GateResult:
        high_entailment = (
            self._high_supported / max(self._high_published, 1)
            if self._high_published > 0
            else 1.0
        )
        overall_entailment = (
            self._overall_supported / max(self._overall_published, 1)
            if self._overall_published > 0
            else 1.0
        )
        passed = high_entailment >= 1.0 and overall_entailment >= 0.95
        return GateResult(
            gate=Gate.G3_CITATION,
            passed=passed,
            numerator=overall_entailment,
            denominator=float(max(self._overall_published, 1)),
            threshold=0.95,
            detail=(
                f"high_entailment={high_entailment:.4f}",
                f"overall_entailment={overall_entailment:.4f}",
                f"high_published={self._high_published}",
                f"high_supported={self._high_supported}",
            ),
        )

    def _evaluate_g4(self) -> GateResult:
        passed = self._unsupported_derived == 0 and self._published_numeric_units >= 0
        return GateResult(
            gate=Gate.G4_NUMERIC,
            passed=passed,
            numerator=float(self._unsupported_derived),
            denominator=float(max(self._published_numeric_units, 1)),
            threshold=0.0,
            detail=(
                f"unsupported_derived={self._unsupported_derived}",
                f"published_numeric_units={self._published_numeric_units}",
            ),
        )

    def _evaluate_g5(self) -> GateResult:
        if self._high_impact_counterevidence_total == 0:
            return GateResult(
                gate=Gate.G5_COUNTEREVIDENCE,
                passed=True,
                numerator=0.0,
                denominator=1.0,
                threshold=1.0,
                detail=("no high-impact counterevidence cases",),
            )
        coverage = self._high_impact_counterevidence_covered / float(
            max(self._high_impact_counterevidence_total, 1)
        )
        passed = coverage >= 1.0
        return GateResult(
            gate=Gate.G5_COUNTEREVIDENCE,
            passed=passed,
            numerator=coverage,
            denominator=float(self._high_impact_counterevidence_total),
            threshold=1.0,
            detail=(
                f"covered={self._high_impact_counterevidence_covered}",
                f"total={self._high_impact_counterevidence_total}",
            ),
        )

    def _evaluate_g6(self) -> GateResult:
        retention = (
            self._retained_constraints / max(self._constraint_checkpoints, 1)
            if self._constraint_checkpoints > 0
            else 1.0
        )
        zero_crosstalk = self._cross_thread_contamination == 0
        passed = retention >= 0.95 and zero_crosstalk
        return GateResult(
            gate=Gate.G6_MULTITURN,
            passed=passed,
            numerator=retention,
            denominator=float(max(self._constraint_checkpoints, 1)),
            threshold=0.95,
            detail=(
                f"retention={retention:.4f}",
                f"cross_thread_contamination={self._cross_thread_contamination}",
            ),
        )

    def _evaluate_g7(self) -> GateResult:
        p95_seconds = self._p95_latency_ms / 1000.0
        passed = p95_seconds < 2.0
        return GateResult(
            gate=Gate.G7_RUNTIME,
            passed=passed,
            numerator=p95_seconds,
            denominator=1.0,
            threshold=2.0,
            detail=(f"p95_latency_ms={self._p95_latency_ms}",),
        )

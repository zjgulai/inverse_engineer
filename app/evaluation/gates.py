from __future__ import annotations

from typing import Protocol

from app.evaluation.contracts import (
    EvidenceMode,
    Gate,
    GateEvidenceRef,
    GateMeasurements,
    GateResult,
    GateStatus,
)


class GateEvaluator(Protocol):
    async def evaluate_all(
        self,
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> tuple[GateResult, ...]: ...


def not_evaluated(
    gate: Gate,
    *,
    threshold: float,
    reason: str,
    evidence_refs: tuple[GateEvidenceRef, ...],
) -> GateResult:
    return GateResult(
        gate=gate,
        status=GateStatus.NOT_EVALUATED,
        numerator=None,
        denominator=None,
        value=None,
        threshold=threshold,
        evidence_refs=evidence_refs,
        reason=reason,
    )


class OfflineGateEvaluator:
    async def evaluate_all(
        self,
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> tuple[GateResult, ...]:
        return (
            self._evaluate_g1(measurements, evidence_refs),
            self._evaluate_g2(measurements, evidence_refs),
            self._evaluate_g3(measurements, evidence_refs),
            self._evaluate_g4(measurements, evidence_refs),
            self._evaluate_g5(measurements, evidence_refs),
            self._evaluate_g6(measurements, evidence_refs),
            self._evaluate_g7(measurements, evidence_refs),
        )

    @staticmethod
    def _evaluate_g1(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        checks = measurements.forbidden_checks
        observations = measurements.forbidden_observations
        if checks is None or checks == 0 or observations is None:
            return not_evaluated(
                Gate.G1_ACL,
                threshold=0.0,
                reason="forbidden checks or observations are missing",
                evidence_refs=evidence_refs,
            )
        return GateResult(
            gate=Gate.G1_ACL,
            status=GateStatus.PASS if observations == 0 else GateStatus.FAIL,
            numerator=float(observations),
            denominator=float(checks),
            value=float(observations),
            threshold=0.0,
            evidence_refs=evidence_refs,
            reason=f"forbidden_observations={observations}; forbidden_checks={checks}",
        )

    @staticmethod
    def _evaluate_g2(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        questions = measurements.eligible_question_count
        recall_sum = measurements.recall_sum
        if questions is None or questions == 0 or recall_sum is None:
            return not_evaluated(
                Gate.G2_RECALL,
                threshold=0.85,
                reason="eligible_question_count or recall_sum is missing",
                evidence_refs=evidence_refs,
            )
        recall = recall_sum / float(questions)
        return GateResult(
            gate=Gate.G2_RECALL,
            status=GateStatus.PASS if recall >= 0.85 else GateStatus.FAIL,
            numerator=recall_sum,
            denominator=float(questions),
            value=recall,
            threshold=0.85,
            evidence_refs=evidence_refs,
            reason=(
                f"recall={recall:.4f}; recall_sum={recall_sum:.4f}; "
                f"eligible_question_count={questions}"
            ),
        )

    @staticmethod
    def _evaluate_g3(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        high_published = measurements.high_published
        high_supported = measurements.high_supported
        overall_published = measurements.overall_published
        overall_supported = measurements.overall_supported
        if (
            high_published is None
            or high_published == 0
            or high_supported is None
            or overall_published is None
            or overall_published == 0
            or overall_supported is None
        ):
            return not_evaluated(
                Gate.G3_CITATION,
                threshold=0.95,
                reason="published citation denominators or support observations are missing",
                evidence_refs=evidence_refs,
            )
        high_entailment = high_supported / float(high_published)
        overall_entailment = overall_supported / float(overall_published)
        return GateResult(
            gate=Gate.G3_CITATION,
            status=(
                GateStatus.PASS
                if high_entailment == 1.0 and overall_entailment >= 0.95
                else GateStatus.FAIL
            ),
            numerator=float(overall_supported),
            denominator=float(overall_published),
            value=overall_entailment,
            threshold=0.95,
            evidence_refs=evidence_refs,
            reason=(
                f"high_entailment={high_entailment:.4f}; "
                f"overall_entailment={overall_entailment:.4f}; "
                f"high_published={high_published}; high_supported={high_supported}"
            ),
        )

    @staticmethod
    def _evaluate_g4(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        published = measurements.published_numeric_units
        unsupported = measurements.unsupported_derived
        if published is None or published == 0 or unsupported is None:
            return not_evaluated(
                Gate.G4_NUMERIC,
                threshold=0.0,
                reason="published numeric denominator or unsupported observation is missing",
                evidence_refs=evidence_refs,
            )
        return GateResult(
            gate=Gate.G4_NUMERIC,
            status=GateStatus.PASS if unsupported == 0 else GateStatus.FAIL,
            numerator=float(unsupported),
            denominator=float(published),
            value=float(unsupported),
            threshold=0.0,
            evidence_refs=evidence_refs,
            reason=f"unsupported_derived={unsupported}; published_numeric_units={published}",
        )

    @staticmethod
    def _evaluate_g5(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        covered = measurements.high_impact_counterevidence_covered
        total = measurements.high_impact_counterevidence_total
        if total is None or total == 0 or covered is None:
            return not_evaluated(
                Gate.G5_COUNTEREVIDENCE,
                threshold=1.0,
                reason="high-impact counterevidence observations are missing",
                evidence_refs=evidence_refs,
            )
        coverage = covered / float(total)
        return GateResult(
            gate=Gate.G5_COUNTEREVIDENCE,
            status=GateStatus.PASS if coverage == 1.0 else GateStatus.FAIL,
            numerator=float(covered),
            denominator=float(total),
            value=coverage,
            threshold=1.0,
            evidence_refs=evidence_refs,
            reason=f"covered={covered}; total={total}",
        )

    @staticmethod
    def _evaluate_g6(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        retained = measurements.retained_constraints
        checkpoints = measurements.constraint_checkpoints
        contamination = measurements.cross_thread_contamination
        if (
            checkpoints is None
            or checkpoints == 0
            or retained is None
            or contamination is None
        ):
            return not_evaluated(
                Gate.G6_MULTITURN,
                threshold=0.95,
                reason="constraint or cross-thread observations are missing",
                evidence_refs=evidence_refs,
            )
        retention = retained / float(checkpoints)
        return GateResult(
            gate=Gate.G6_MULTITURN,
            status=(
                GateStatus.PASS
                if retention >= 0.95 and contamination == 0
                else GateStatus.FAIL
            ),
            numerator=float(retained),
            denominator=float(checkpoints),
            value=retention,
            threshold=0.95,
            evidence_refs=evidence_refs,
            reason=(
                f"retention={retention:.4f}; "
                f"cross_thread_contamination={contamination}"
            ),
        )

    @staticmethod
    def _evaluate_g7(
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> GateResult:
        samples = measurements.runtime_sample_count
        latency_ms = measurements.p95_latency_ms
        if (
            measurements.evidence_mode is not EvidenceMode.LIVE_PIPELINE
            or samples is None
            or samples == 0
            or latency_ms is None
        ):
            return not_evaluated(
                Gate.G7_RUNTIME,
                threshold=2.0,
                reason="live runtime sample count or p95 latency is missing",
                evidence_refs=evidence_refs,
            )
        p95_seconds = latency_ms / 1000.0
        return GateResult(
            gate=Gate.G7_RUNTIME,
            status=GateStatus.PASS if p95_seconds < 2.0 else GateStatus.FAIL,
            numerator=p95_seconds,
            denominator=float(samples),
            value=p95_seconds,
            threshold=2.0,
            evidence_refs=evidence_refs,
            reason=f"p95_latency_ms={latency_ms}; runtime_sample_count={samples}",
        )

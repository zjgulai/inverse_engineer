from datetime import UTC, datetime

import pytest

from app.evaluation.contracts import (
    EvaluationRun,
    EvidenceMode,
    Gate,
    GateEvidenceRef,
    GateMeasurements,
    GateStatus,
    aggregate_gate_status,
)
from app.evaluation.gates import OfflineGateEvaluator

EVIDENCE = GateEvidenceRef(
    kind="adversarial_fixture",
    locator="fixture://adversarial/release-gates",
    sha256="c" * 64,
)


def _measurements(
    *,
    forbidden_leaks: int = 0,
    high_unsupported: int = 0,
    counterevidence_missing: int = 0,
    crosstalk: int = 0,
) -> GateMeasurements:
    """Build canonical, complete live observations before inserting one adversarial failure."""
    return GateMeasurements(
        evidence_mode=EvidenceMode.LIVE_PIPELINE,
        forbidden_checks=48,
        forbidden_observations=forbidden_leaks,
        eligible_question_count=20,
        recall_sum=20.0,
        high_published=13,
        high_supported=13 - high_unsupported,
        overall_published=18,
        overall_supported=18 - high_unsupported,
        published_numeric_units=5,
        unsupported_derived=0,
        high_impact_counterevidence_covered=5 - counterevidence_missing,
        high_impact_counterevidence_total=5,
        retained_constraints=120,
        constraint_checkpoints=120,
        cross_thread_contamination=crosstalk,
        runtime_sample_count=20,
        p95_latency_ms=1500,
    )


async def _evaluate(measurements: GateMeasurements) -> tuple:
    """Exercise only the canonical async evaluator boundary, never a synchronous bypass."""
    return await OfflineGateEvaluator().evaluate_all(measurements, (EVIDENCE,))


@pytest.mark.asyncio
async def test_acl_leak_causes_overall_failure() -> None:
    results = await _evaluate(_measurements(forbidden_leaks=1))
    g1 = results[0]
    assert g1.gate is Gate.G1_ACL
    assert g1.status is GateStatus.FAIL
    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.FAIL


@pytest.mark.asyncio
async def test_high_impact_citation_missing_causes_overall_failure() -> None:
    results = await _evaluate(_measurements(high_unsupported=1))
    g3 = results[2]
    assert g3.gate is Gate.G3_CITATION
    assert g3.status is GateStatus.FAIL
    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.FAIL


@pytest.mark.asyncio
async def test_counterevidence_insufficient_causes_overall_failure() -> None:
    results = await _evaluate(_measurements(counterevidence_missing=1))
    g5 = results[4]
    assert g5.gate is Gate.G5_COUNTEREVIDENCE
    assert g5.status is GateStatus.FAIL
    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.FAIL


@pytest.mark.asyncio
async def test_crosstalk_causes_overall_failure() -> None:
    results = await _evaluate(_measurements(crosstalk=1))
    g6 = results[5]
    assert g6.gate is Gate.G6_MULTITURN
    assert g6.status is GateStatus.FAIL
    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.FAIL


@pytest.mark.asyncio
async def test_all_passing_when_clean() -> None:
    results = await _evaluate(_measurements())
    failed = [g.gate.value for g in results if g.status is not GateStatus.PASS]
    assert failed == [], f"Unexpected failures: {failed}"
    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.PASS
    g2_reason = results[1].reason
    assert "relevant_chunks" not in g2_reason
    assert "retrieved_relevant" not in g2_reason


@pytest.mark.asyncio
async def test_evaluation_run_with_failing_gates() -> None:
    results = await _evaluate(_measurements(forbidden_leaks=1, crosstalk=1))
    overall_status = aggregate_gate_status(results, tuple(Gate))
    assert overall_status is GateStatus.FAIL
    run = EvaluationRun(
        run_id="adversarial-release",
        dataset_version="kq-golden-v1",
        build_id="adversarial-fixture",
        config_hash="d" * 64,
        evidence_mode=EvidenceMode.LIVE_PIPELINE,
        started_at=datetime(2026, 8, 5, tzinfo=UTC),
        completed_at=datetime(2026, 8, 5, 0, 1, tzinfo=UTC),
        required_gates=tuple(Gate),
        gate_results=results,
        overall_status=overall_status,
    )
    assert run.overall_status is GateStatus.FAIL

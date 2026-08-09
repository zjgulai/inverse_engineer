import pytest
from pydantic import ValidationError

from app.evaluation.contracts import EvaluationRun, Gate, GateResult
from app.evaluation.gates import OfflineGateEvaluator


@pytest.mark.asyncio
async def test_g1_acl_pass_when_zero_leaks() -> None:
    evaluator = OfflineGateEvaluator(forbidden_checks=48, forbidden_observations=0)
    results = await evaluator.evaluate_all()
    g1 = results[0]
    assert g1.gate is Gate.G1_ACL
    assert g1.passed


@pytest.mark.asyncio
async def test_g1_acl_fail_when_any_leak() -> None:
    evaluator = OfflineGateEvaluator(forbidden_checks=48, forbidden_observations=1)
    results = await evaluator.evaluate_all()
    g1 = results[0]
    assert g1.gate is Gate.G1_ACL
    assert not g1.passed


@pytest.mark.asyncio
async def test_g1_acl_pass_when_zero_checks_and_zero_observations() -> None:
    evaluator = OfflineGateEvaluator(forbidden_checks=1, forbidden_observations=0)
    results = await evaluator.evaluate_all()
    g1 = results[0]
    assert g1.passed


@pytest.mark.asyncio
async def test_g2_recall_pass_at_100_percent() -> None:
    evaluator = OfflineGateEvaluator(
        eligible_question_count=20,
        recall_sum=20.0,
        relevant_chunks=39,
        retrieved_relevant=39,
    )
    results = await evaluator.evaluate_all()
    g2 = results[1]
    assert g2.gate is Gate.G2_RECALL
    assert g2.passed


@pytest.mark.asyncio
async def test_g2_recall_fail_below_threshold() -> None:
    evaluator = OfflineGateEvaluator(
        eligible_question_count=20,
        recall_sum=15.0,
        relevant_chunks=39,
        retrieved_relevant=30,
    )
    results = await evaluator.evaluate_all()
    g2 = results[1]
    assert not g2.passed


@pytest.mark.asyncio
async def test_g2_recall_boundary_85_pct_passes() -> None:
    evaluator = OfflineGateEvaluator(
        eligible_question_count=100,
        recall_sum=85.0,
        relevant_chunks=200,
        retrieved_relevant=170,
    )
    results = await evaluator.evaluate_all()
    g2 = results[1]
    assert g2.passed


@pytest.mark.asyncio
async def test_g2_no_relevant_chunks_fails() -> None:
    evaluator = OfflineGateEvaluator(eligible_question_count=10, recall_sum=0.0, relevant_chunks=0)
    results = await evaluator.evaluate_all()
    g2 = results[1]
    assert not g2.passed


@pytest.mark.asyncio
async def test_g3_citation_pass_perfect() -> None:
    evaluator = OfflineGateEvaluator(
        high_published=13, high_supported=13,
        overall_published=18, overall_supported=18,
    )
    results = await evaluator.evaluate_all()
    g3 = results[2]
    assert g3.gate is Gate.G3_CITATION
    assert g3.passed


@pytest.mark.asyncio
async def test_g3_citation_fail_high_below_100() -> None:
    evaluator = OfflineGateEvaluator(
        high_published=13, high_supported=12,
        overall_published=18, overall_supported=18,
    )
    results = await evaluator.evaluate_all()
    g3 = results[2]
    assert not g3.passed


@pytest.mark.asyncio
async def test_g3_citation_fail_overall_below_95() -> None:
    evaluator = OfflineGateEvaluator(
        high_published=13, high_supported=13,
        overall_published=20, overall_supported=18,
    )
    results = await evaluator.evaluate_all()
    g3 = results[2]
    assert not g3.passed


@pytest.mark.asyncio
async def test_g4_numeric_pass_clean() -> None:
    evaluator = OfflineGateEvaluator(
        published_numeric_units=5, unsupported_derived=0,
    )
    results = await evaluator.evaluate_all()
    g4 = results[3]
    assert g4.gate is Gate.G4_NUMERIC
    assert g4.passed


@pytest.mark.asyncio
async def test_g4_numeric_fail_unsupported() -> None:
    evaluator = OfflineGateEvaluator(
        published_numeric_units=5, unsupported_derived=1,
    )
    results = await evaluator.evaluate_all()
    g4 = results[3]
    assert not g4.passed


@pytest.mark.asyncio
async def test_g5_counterevidence_pass_zero_cases() -> None:
    evaluator = OfflineGateEvaluator(
        high_impact_counterevidence_covered=0,
        high_impact_counterevidence_total=0,
    )
    results = await evaluator.evaluate_all()
    g5 = results[4]
    assert g5.gate is Gate.G5_COUNTEREVIDENCE
    assert g5.passed


@pytest.mark.asyncio
async def test_g5_counterevidence_fail_insufficient_coverage() -> None:
    evaluator = OfflineGateEvaluator(
        high_impact_counterevidence_covered=2,
        high_impact_counterevidence_total=3,
    )
    results = await evaluator.evaluate_all()
    g5 = results[4]
    assert not g5.passed


@pytest.mark.asyncio
async def test_g5_counterevidence_pass_full_coverage() -> None:
    evaluator = OfflineGateEvaluator(
        high_impact_counterevidence_covered=5,
        high_impact_counterevidence_total=5,
    )
    results = await evaluator.evaluate_all()
    g5 = results[4]
    assert g5.passed


@pytest.mark.asyncio
async def test_g6_multiturn_pass() -> None:
    evaluator = OfflineGateEvaluator(
        retained_constraints=120,
        constraint_checkpoints=120,
        cross_thread_contamination=0,
    )
    results = await evaluator.evaluate_all()
    g6 = results[5]
    assert g6.gate is Gate.G6_MULTITURN
    assert g6.passed


@pytest.mark.asyncio
async def test_g6_multiturn_fail_crosstalk() -> None:
    evaluator = OfflineGateEvaluator(
        retained_constraints=120,
        constraint_checkpoints=120,
        cross_thread_contamination=1,
    )
    results = await evaluator.evaluate_all()
    g6 = results[5]
    assert not g6.passed


@pytest.mark.asyncio
async def test_g6_multiturn_fail_retention_below_95() -> None:
    evaluator = OfflineGateEvaluator(
        retained_constraints=110,
        constraint_checkpoints=120,
        cross_thread_contamination=0,
    )
    results = await evaluator.evaluate_all()
    g6 = results[5]
    assert not g6.passed


@pytest.mark.asyncio
async def test_g7_runtime_pass_below_2s() -> None:
    evaluator = OfflineGateEvaluator(p95_latency_ms=1500)
    results = await evaluator.evaluate_all()
    g7 = results[6]
    assert g7.gate is Gate.G7_RUNTIME
    assert g7.passed


@pytest.mark.asyncio
async def test_g7_runtime_fail_at_or_above_2s() -> None:
    evaluator = OfflineGateEvaluator(p95_latency_ms=2000)
    results = await evaluator.evaluate_all()
    g7 = results[6]
    assert not g7.passed


def test_gate_result_serialization_roundtrip() -> None:
    result = GateResult(
        gate=Gate.G1_ACL,
        passed=True,
        numerator=0.0,
        denominator=48.0,
        threshold=0.0,
        detail=("forbidden_observations=0", "forbidden_checks=48"),
    )
    data = result.model_dump(mode="json")
    reloaded = GateResult.model_validate(data)
    assert reloaded.passed
    assert reloaded.numerator == 0.0
    assert reloaded.denominator == 48.0


def test_evaluation_run_serialization_roundtrip() -> None:
    g1 = GateResult(
        gate=Gate.G1_ACL, passed=True, numerator=0.0, denominator=48.0, threshold=0.0,
    )
    run = EvaluationRun(
        run_id="test-run",
        timestamp="2026-08-05T00:00:00Z",
        gates=(g1,),
        overall_pass=True,
        dataset_version="kq-golden-v1",
    )
    data = run.model_dump(mode="json")
    reloaded = EvaluationRun.model_validate(data)
    assert reloaded.overall_pass
    assert reloaded.dataset_version == "kq-golden-v1"


def test_evaluation_run_rejects_false_overall_pass_with_failed_gate() -> None:
    g1 = GateResult(
        gate=Gate.G1_ACL, passed=False, numerator=1.0, denominator=48.0, threshold=0.0,
    )
    with pytest.raises(ValidationError):
        EvaluationRun(
            run_id="bad-run",
            timestamp="2026-08-05T00:00:00Z",
            gates=(g1,),
            overall_pass=True,
            dataset_version="kq-golden-v1",
        )


def test_gate_result_rejects_zero_denominator() -> None:
    with pytest.raises(ValidationError):
        GateResult(
            gate=Gate.G1_ACL,
            passed=True,
            numerator=0.0,
            denominator=0.0,
            threshold=0.0,
        )

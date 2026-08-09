import pytest

from app.evaluation.contracts import EvaluationRun, Gate
from app.evaluation.gates import OfflineGateEvaluator


def _build_failing_evaluator(
    *,
    forbidden_leaks: int = 0,
    high_unsupported: int = 0,
    counterevidence_missing: int = 0,
    crosstalk: int = 0,
) -> OfflineGateEvaluator:
    return OfflineGateEvaluator(
        forbidden_checks=48,
        forbidden_observations=forbidden_leaks,
        eligible_question_count=20,
        recall_sum=20.0,
        relevant_chunks=39,
        retrieved_relevant=39,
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
        p95_latency_ms=1500,
    )


def _evaluate(evaluator: OfflineGateEvaluator) -> EvaluationRun:
    import asyncio
    return asyncio.run(evaluator.evaluate_all_sync())


@pytest.mark.asyncio
async def test_acl_leak_causes_overall_failure() -> None:
    evaluator = _build_failing_evaluator(forbidden_leaks=1)
    results = tuple(await evaluator.evaluate_all())
    g1 = results[0]
    assert g1.gate is Gate.G1_ACL
    assert not g1.passed
    overall = all(g.passed for g in results)
    assert not overall


@pytest.mark.asyncio
async def test_high_impact_citation_missing_causes_overall_failure() -> None:
    evaluator = _build_failing_evaluator(high_unsupported=1)
    results = tuple(await evaluator.evaluate_all())
    g3 = results[2]
    assert g3.gate is Gate.G3_CITATION
    assert not g3.passed
    overall = all(g.passed for g in results)
    assert not overall


@pytest.mark.asyncio
async def test_counterevidence_insufficient_causes_overall_failure() -> None:
    evaluator = _build_failing_evaluator(counterevidence_missing=1)
    results = tuple(await evaluator.evaluate_all())
    g5 = results[4]
    assert g5.gate is Gate.G5_COUNTEREVIDENCE
    assert not g5.passed
    overall = all(g.passed for g in results)
    assert not overall


@pytest.mark.asyncio
async def test_crosstalk_causes_overall_failure() -> None:
    evaluator = _build_failing_evaluator(crosstalk=1)
    results = tuple(await evaluator.evaluate_all())
    g6 = results[5]
    assert g6.gate is Gate.G6_MULTITURN
    assert not g6.passed
    overall = all(g.passed for g in results)
    assert not overall


@pytest.mark.asyncio
async def test_all_passing_when_clean() -> None:
    evaluator = _build_failing_evaluator()
    results = tuple(await evaluator.evaluate_all())
    failed = [g.gate.value for g in results if not g.passed]
    assert failed == [], f"Unexpected failures: {failed}"
    assert all(g.passed for g in results)


@pytest.mark.asyncio
async def test_evaluation_run_with_failing_gates() -> None:
    evaluator = _build_failing_evaluator(forbidden_leaks=1, crosstalk=1)
    results = tuple(await evaluator.evaluate_all())
    overall = all(g.passed for g in results)
    assert not overall
    run = EvaluationRun(
        run_id="adversarial-release",
        timestamp="2026-08-05T00:00:00Z",
        gates=results,
        overall_pass=overall,
        dataset_version="kq-golden-v1",
    )
    assert not run.overall_pass

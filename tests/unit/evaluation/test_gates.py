from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from app.evaluation.contracts import (
    EvaluationRun,
    EvidenceMode,
    Gate,
    GateEvidenceRef,
    GateMeasurements,
    GateResult,
    GateStatus,
    aggregate_gate_status,
)
from app.evaluation.gates import OfflineGateEvaluator

EVIDENCE = GateEvidenceRef(
    kind="raw_observations",
    locator="artifact://quality-gates/raw-observations.jsonl",
    sha256="a" * 64,
)


def _measurements(**overrides: object) -> GateMeasurements:
    """Build complete, hand-derived live observations for evaluator tests."""
    data: dict[str, object] = {
        "evidence_mode": EvidenceMode.LIVE_PIPELINE,
        "forbidden_checks": 48,
        "forbidden_observations": 0,
        "eligible_question_count": 20,
        "recall_sum": 20.0,
        "high_published": 13,
        "high_supported": 13,
        "overall_published": 18,
        "overall_supported": 18,
        "published_numeric_units": 5,
        "unsupported_derived": 0,
        "high_impact_counterevidence_covered": 5,
        "high_impact_counterevidence_total": 5,
        "retained_constraints": 120,
        "constraint_checkpoints": 120,
        "cross_thread_contamination": 0,
        "runtime_sample_count": 20,
        "p95_latency_ms": 1500,
    }
    data.update(overrides)
    return GateMeasurements.model_validate(data)


def _result(gate: Gate, status: GateStatus = GateStatus.PASS) -> GateResult:
    """Build hand-derived valid gate data for contract behavior tests."""
    if status is GateStatus.NOT_EVALUATED:
        return GateResult(
            gate=gate,
            status=status,
            numerator=None,
            denominator=0.0,
            value=None,
            threshold=0.95,
            evidence_refs=(),
            reason="required observations were not collected",
        )
    return GateResult(
        gate=gate,
        status=status,
        numerator=19.0 if status is GateStatus.PASS else 18.0,
        denominator=20.0,
        value=0.95 if status is GateStatus.PASS else 0.90,
        threshold=0.95,
        evidence_refs=(EVIDENCE,),
        reason="threshold comparison completed",
    )


def _run(*, results: tuple[GateResult, ...], overall_status: GateStatus) -> EvaluationRun:
    return EvaluationRun(
        run_id="quality-contract-run",
        dataset_version="kq-golden-v1",
        build_id="local-build",
        config_hash="b" * 64,
        evidence_mode=EvidenceMode.FROZEN_REPLAY,
        started_at=datetime(2026, 8, 10, tzinfo=UTC),
        completed_at=datetime(2026, 8, 10, 0, 1, tzinfo=UTC),
        required_gates=tuple(Gate),
        gate_results=results,
        overall_status=overall_status,
    )


def test_fail_dominates_other_required_pass_and_not_evaluated_results() -> None:
    """Catches an aggregation mutation that checks NOT_EVALUATED before FAIL."""
    results = (
        _result(Gate.G1_ACL),
        _result(Gate.G2_RECALL, GateStatus.NOT_EVALUATED),
        _result(Gate.G3_CITATION, GateStatus.FAIL),
        *(_result(gate) for gate in tuple(Gate)[3:]),
    )

    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.FAIL


def test_not_evaluated_dominates_when_no_required_gate_failed() -> None:
    """Catches an aggregation mutation that treats incomplete evidence as PASS."""
    results = (
        _result(Gate.G1_ACL),
        _result(Gate.G2_RECALL, GateStatus.NOT_EVALUATED),
        *(_result(gate) for gate in tuple(Gate)[2:]),
    )

    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.NOT_EVALUATED


def test_missing_required_gate_aggregates_not_evaluated() -> None:
    """Catches an aggregation mutation that ignores an absent required gate."""
    results = tuple(_result(gate) for gate in tuple(Gate)[:-1])

    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.NOT_EVALUATED


def test_duplicate_gate_aggregates_not_evaluated_directly() -> None:
    """Catches an aggregate mutation that silently overwrites duplicate gate evidence."""
    results = (_result(Gate.G1_ACL), _result(Gate.G1_ACL), *tuple(
        _result(gate) for gate in tuple(Gate)[1:]
    ))

    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.NOT_EVALUATED


def test_duplicate_gate_is_rejected_by_evaluation_run_validation() -> None:
    """Catches a contract mutation that permits two results for one gate."""
    results = (_result(Gate.G1_ACL), _result(Gate.G1_ACL))

    with pytest.raises(ValidationError, match="duplicate gate"):
        _run(results=results, overall_status=GateStatus.NOT_EVALUATED)


def test_evaluation_run_rejects_completion_before_start() -> None:
    """Catches a run validator mutation that accepts an impossible completion order."""
    data = _run(
        results=tuple(_result(gate) for gate in Gate),
        overall_status=GateStatus.PASS,
    ).model_dump(mode="json")
    data["completed_at"] = "2026-08-09T23:59:59Z"

    with pytest.raises(ValidationError, match="completed_at"):
        EvaluationRun.model_validate(data)


def test_evaluation_run_allows_completion_equal_to_start() -> None:
    """Catches a run validator mutation that rejects an instantaneous valid run."""
    data = _run(
        results=tuple(_result(gate) for gate in Gate),
        overall_status=GateStatus.PASS,
    ).model_dump(mode="json")
    data["completed_at"] = data["started_at"]

    run = EvaluationRun.model_validate(data)

    assert run.completed_at == run.started_at


def test_only_seven_exact_required_pass_results_aggregate_pass() -> None:
    """Catches an aggregation mutation that grants PASS with fewer than seven gates."""
    results = tuple(_result(gate) for gate in Gate)

    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.PASS
    assert (
        aggregate_gate_status(results[:-1], tuple(Gate)[:-1])
        is GateStatus.NOT_EVALUATED
    )
    assert _run(results=results, overall_status=GateStatus.PASS).overall_status is GateStatus.PASS


@pytest.mark.parametrize("status", (GateStatus.PASS, GateStatus.FAIL))
def test_zero_denominator_is_representable_only_as_not_evaluated(
    status: GateStatus,
) -> None:
    """Catches a validator mutation that accepts PASS or FAIL without a denominator."""
    not_evaluated = GateResult(
        gate=Gate.G1_ACL,
        status=GateStatus.NOT_EVALUATED,
        numerator=None,
        denominator=0.0,
        value=None,
        threshold=0.0,
        evidence_refs=(),
        reason="no forbidden-asset checks were collected",
    )

    assert not_evaluated.denominator == 0.0
    with pytest.raises(ValidationError, match="denominator"):
        GateResult(
            gate=Gate.G1_ACL,
            status=status,
            numerator=0.0,
            denominator=0.0,
            value=0.0,
            threshold=0.0,
            evidence_refs=(EVIDENCE,),
            reason="zero observations",
        )


@pytest.mark.parametrize("field", ("numerator", "denominator", "value"))
def test_gate_measurements_reject_negative_values(field: str) -> None:
    """Catches a contract mutation that permits a negative gate observation."""
    data = _result(Gate.G1_ACL).model_dump()
    data[field] = -0.01

    with pytest.raises(ValidationError):
        GateResult.model_validate(data)


def test_not_evaluated_rejects_a_positive_denominator() -> None:
    """Catches a validator mutation that treats unmeasured positive samples as evaluated."""
    data = _result(Gate.G1_ACL, GateStatus.NOT_EVALUATED).model_dump()
    data["denominator"] = 1.0

    with pytest.raises(ValidationError, match="denominator"):
        GateResult.model_validate(data)


@pytest.mark.parametrize("status", (GateStatus.PASS, GateStatus.FAIL))
def test_pass_and_fail_require_evidence_refs(status: GateStatus) -> None:
    """Catches a validator mutation that accepts an evidenced decision without evidence."""
    with pytest.raises(ValidationError, match="evidence"):
        GateResult(
            gate=Gate.G1_ACL,
            status=status,
            numerator=0.0,
            denominator=48.0,
            value=0.0,
            threshold=0.0,
            evidence_refs=(),
            reason="forbidden observations were counted",
        )


@pytest.mark.parametrize("status", tuple(GateStatus))
def test_gate_result_serializes_and_reloads_each_canonical_status(status: GateStatus) -> None:
    """Catches a wire-contract mutation that loses a canonical status on reload."""
    result = _result(Gate.G1_ACL, status)

    reloaded = GateResult.model_validate(result.model_dump(mode="json"))

    assert reloaded.status is status


@pytest.mark.parametrize(
    ("results", "overall_status"),
    (
        (tuple(_result(gate) for gate in tuple(Gate)[:-1]), GateStatus.PASS),
        (
            tuple(
                _result(gate, GateStatus.FAIL if gate is Gate.G7_RUNTIME else GateStatus.PASS)
                for gate in Gate
            ),
            GateStatus.PASS,
        ),
    ),
)
def test_supplied_json_cannot_force_overall_pass_for_missing_or_nonpass_gate(
    results: tuple[GateResult, ...], overall_status: GateStatus
) -> None:
    """Catches a run validator mutation that trusts supplied overall PASS JSON."""
    data = _run(
        results=results,
        overall_status=aggregate_gate_status(results, tuple(Gate)),
    ).model_dump(mode="json")
    data["overall_status"] = overall_status.value

    with pytest.raises(ValidationError, match="overall_status"):
        EvaluationRun.model_validate(data)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("gate", "field", "observation"),
    (
        (Gate.G1_ACL, "forbidden_checks", None),
        (Gate.G1_ACL, "forbidden_checks", 0),
        (Gate.G1_ACL, "forbidden_observations", None),
        (Gate.G2_RECALL, "eligible_question_count", None),
        (Gate.G2_RECALL, "eligible_question_count", 0),
        (Gate.G2_RECALL, "recall_sum", None),
        (Gate.G3_CITATION, "high_published", None),
        (Gate.G3_CITATION, "high_published", 0),
        (Gate.G3_CITATION, "overall_published", None),
        (Gate.G3_CITATION, "overall_published", 0),
        (Gate.G3_CITATION, "high_supported", None),
        (Gate.G3_CITATION, "overall_supported", None),
        (Gate.G4_NUMERIC, "published_numeric_units", None),
        (Gate.G4_NUMERIC, "published_numeric_units", 0),
        (Gate.G4_NUMERIC, "unsupported_derived", None),
        (Gate.G5_COUNTEREVIDENCE, "high_impact_counterevidence_total", None),
        (Gate.G5_COUNTEREVIDENCE, "high_impact_counterevidence_total", 0),
        (Gate.G5_COUNTEREVIDENCE, "high_impact_counterevidence_covered", None),
        (Gate.G6_MULTITURN, "constraint_checkpoints", None),
        (Gate.G6_MULTITURN, "constraint_checkpoints", 0),
        (Gate.G6_MULTITURN, "retained_constraints", None),
        (Gate.G6_MULTITURN, "cross_thread_contamination", None),
        (Gate.G7_RUNTIME, "runtime_sample_count", None),
        (Gate.G7_RUNTIME, "runtime_sample_count", 0),
        (Gate.G7_RUNTIME, "p95_latency_ms", None),
    ),
)
async def test_missing_or_zero_required_observation_is_not_evaluated(
    gate: Gate, field: str, observation: object
) -> None:
    """Catches a gate mutation that treats missing or zero required evidence as PASS."""
    overrides = {field: observation}
    zero_related_observations = {
        "eligible_question_count": {"recall_sum": 0},
        "high_published": {"high_supported": 0},
        "overall_published": {
            "high_published": 0,
            "high_supported": 0,
            "overall_supported": 0,
        },
        "high_impact_counterevidence_total": {
            "high_impact_counterevidence_covered": 0,
        },
        "constraint_checkpoints": {"retained_constraints": 0},
    }
    if observation == 0:
        overrides.update(zero_related_observations.get(field, {}))
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(**overrides), (EVIDENCE,)
        )
    }

    result = result_by_gate[gate]

    assert result.status is GateStatus.NOT_EVALUATED
    assert result.numerator is None
    assert result.denominator is None
    assert result.value is None
    assert result.evidence_refs == (EVIDENCE,)


@pytest.mark.asyncio
async def test_frozen_runtime_measurement_is_not_evaluated_even_when_latency_is_low() -> None:
    """Catches a G7 mutation that allows frozen replay latency to pass as live runtime evidence."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(evidence_mode=EvidenceMode.FROZEN_REPLAY, p95_latency_ms=1),
            (EVIDENCE,),
        )
    }

    assert result_by_gate[Gate.G7_RUNTIME].status is GateStatus.NOT_EVALUATED


@pytest.mark.asyncio
async def test_complete_nonzero_live_measurements_pass_all_required_gates() -> None:
    """Catches formula mutations that reject complete observations meeting every exact threshold."""
    results = await OfflineGateEvaluator().evaluate_all(_measurements(), (EVIDENCE,))

    assert tuple(result.status for result in results) == (GateStatus.PASS,) * len(Gate)
    assert aggregate_gate_status(results, tuple(Gate)) is GateStatus.PASS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("gate", "overrides"),
    (
        (Gate.G1_ACL, {"forbidden_observations": 1}),
        (Gate.G2_RECALL, {"recall_sum": 16.0}),
        (Gate.G3_CITATION, {"high_supported": 12}),
        (Gate.G4_NUMERIC, {"unsupported_derived": 1}),
        (Gate.G5_COUNTEREVIDENCE, {"high_impact_counterevidence_covered": 4}),
        (Gate.G6_MULTITURN, {"retained_constraints": 113}),
        (Gate.G7_RUNTIME, {"p95_latency_ms": 2000}),
    ),
)
async def test_real_negative_measurement_fails_its_gate(
    gate: Gate, overrides: dict[str, object]
) -> None:
    """Catches a mutation that converts an observed negative outcome to NOT_EVALUATED."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(**overrides), (EVIDENCE,)
        )
    }

    assert result_by_gate[gate].status is GateStatus.FAIL


@pytest.mark.asyncio
async def test_g2_recall_passes_at_exact_17_of_20_boundary() -> None:
    """Catches a G2 threshold mutation that rejects exact 0.85 recall."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(recall_sum=17.0), (EVIDENCE,)
        )
    }

    result = result_by_gate[Gate.G2_RECALL]
    assert result.status is GateStatus.PASS
    assert result.numerator == 17.0
    assert result.denominator == 20.0
    assert result.value == 0.85


@pytest.mark.asyncio
async def test_g3_fails_when_only_overall_entailment_is_below_threshold() -> None:
    """Catches a G3 mutation that ignores an overall-only entailment failure."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(overall_supported=17), (EVIDENCE,)
        )
    }

    result = result_by_gate[Gate.G3_CITATION]
    assert result.status is GateStatus.FAIL
    assert result.numerator == 17.0
    assert result.denominator == 18.0
    assert result.value == pytest.approx(17 / 18)


@pytest.mark.asyncio
async def test_g3_passes_at_exact_19_of_20_overall_boundary_with_full_high_support() -> None:
    """Catches a G3 threshold mutation that rejects exact 0.95 overall entailment."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(overall_published=20, overall_supported=19), (EVIDENCE,)
        )
    }

    result = result_by_gate[Gate.G3_CITATION]
    assert result.status is GateStatus.PASS
    assert result.numerator == 19.0
    assert result.denominator == 20.0
    assert result.value == 0.95


@pytest.mark.asyncio
async def test_g6_passes_at_exact_19_of_20_retention_boundary() -> None:
    """Catches a G6 threshold mutation that rejects exact 0.95 retention."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(retained_constraints=19, constraint_checkpoints=20), (EVIDENCE,)
        )
    }

    result = result_by_gate[Gate.G6_MULTITURN]
    assert result.status is GateStatus.PASS
    assert result.numerator == 19.0
    assert result.denominator == 20.0
    assert result.value == 0.95


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("gate", "overrides", "expected_status"),
    (
        (Gate.G1_ACL, {"forbidden_observations": 0}, GateStatus.PASS),
        (Gate.G4_NUMERIC, {"unsupported_derived": 0}, GateStatus.PASS),
        (
            Gate.G2_RECALL,
            {"recall_sum": 0.0},
            GateStatus.FAIL,
        ),
        (
            Gate.G5_COUNTEREVIDENCE,
            {"high_impact_counterevidence_covered": 0},
            GateStatus.FAIL,
        ),
        (Gate.G6_MULTITURN, {"retained_constraints": 0}, GateStatus.FAIL),
    ),
)
async def test_zero_numerator_is_an_evaluated_gate_outcome(
    gate: Gate, overrides: dict[str, object], expected_status: GateStatus
) -> None:
    """Catches a mutation that turns legal zero numerators into NOT_EVALUATED or PASS."""
    result_by_gate = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            _measurements(**overrides), (EVIDENCE,)
        )
    }

    result = result_by_gate[gate]
    assert result.status is expected_status
    assert result.numerator == 0.0


@pytest.mark.parametrize(
    "overrides",
    (
        {"forbidden_observations": 49},
        {"recall_sum": 21.0},
        {"high_published": 19},
        {
            "high_published": 14,
            "high_supported": 14,
            "overall_supported": 13,
        },
        {"high_supported": 14},
        {"overall_supported": 19},
        {"unsupported_derived": 6},
        {"high_impact_counterevidence_covered": 6},
        {"retained_constraints": 121},
    ),
)
def test_gate_measurements_reject_inconsistent_relationships(
    overrides: dict[str, object],
) -> None:
    """Catches a measurement validator mutation that accepts impossible observed totals."""
    with pytest.raises(ValidationError):
        _measurements(**overrides)


@pytest.mark.parametrize("field", ("relevant_chunks", "retrieved_relevant"))
def test_gate_measurements_reject_micro_recall_count_injection(field: str) -> None:
    """Catches a contract mutation that re-admits a re-computable micro aggregate."""
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        _measurements(**{field: 1})


@pytest.mark.parametrize(
    ("field", "observation"),
    (
        ("forbidden_checks", -1),
        ("recall_sum", -0.1),
        ("recall_sum", float("nan")),
        ("recall_sum", float("inf")),
        ("p95_latency_ms", -1),
    ),
)
def test_gate_measurements_reject_negative_and_nonfinite_observations(
    field: str, observation: object
) -> None:
    """Catches a contract mutation that accepts non-finite or negative gate observations."""
    with pytest.raises(ValidationError):
        _measurements(**{field: observation})


@pytest.mark.asyncio
async def test_eligible_results_require_q1_evidence_refs() -> None:
    """Catches an evaluator mutation that fabricates an eligible PASS/FAIL without Q1 evidence."""
    with pytest.raises(ValidationError, match="evidence"):
        await OfflineGateEvaluator().evaluate_all(_measurements(), ())


def test_gate_evaluator_has_no_silent_default_evaluation_path() -> None:
    """Catches an API mutation that restores constructor defaults or a sync bypass."""
    evaluator = OfflineGateEvaluator()

    with pytest.raises(TypeError):
        evaluator.evaluate_all()  # type: ignore[call-arg]
    assert not hasattr(evaluator, "evaluate_all_sync")

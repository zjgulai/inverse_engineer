"""Adversarial T4 checks for replay-safe numeric evaluation."""

from __future__ import annotations

import inspect
import tracemalloc
from decimal import Decimal
from uuid import UUID, uuid4

from app.evidence.ledger import _metric_request_input_hash
from app.validation import metrics
from app.validation.metrics import MetricBlockReason, MetricResultStatus
from app.workers.contracts import (
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
)

TASK_ID = UUID("00000000-0000-4000-8000-000000001001")
SUBQUESTION_ID = UUID("00000000-0000-4000-8000-000000001004")
DEFINITION_ID = UUID("00000000-0000-4000-8000-000000001005")


def _operand(value: str, ordinal: int) -> MetricOperand:
    return MetricOperand(
        operand_id=uuid4(),
        value=Decimal(value),
        distinct_key=f"key-{ordinal}",
        role=MetricOperandRole.VALUE,
        entity_id=None,
        source_id=UUID(int=ordinal + 1),
        chunk_id=UUID(int=ordinal + 101),
        unit="count",
        grain="event",
        window="P30D",
        timezone="UTC",
    )


def _sum_request(values: tuple[str, ...]) -> MetricRequest:
    return MetricRequest(
        metric_request_id=uuid4(),
        metric_definition_id=DEFINITION_ID,
        task_id=TASK_ID,
        subquestion_id=SUBQUESTION_ID,
        operation=MetricOperation.SUM,
        operands=tuple(
            _operand(value, ordinal) for ordinal, value in enumerate(values)
        ),
        result_unit="count",
        result_grain="event",
        result_window="P30D",
        timezone="UTC",
        top_k=None,
        claim_id=None,
    )


def test_equivalent_decimal_spellings_have_identical_hashes() -> None:
    request = _sum_request(("1", "2"))
    equivalent = MetricRequest(
        **{
            **request.model_dump(),
            "operands": tuple(
                MetricOperand(
                    **{**operand.model_dump(), "value": Decimal(f"{operand.value}.0")}
                )
                for operand in request.operands
            ),
        }
    )

    first = metrics.evaluate_metric_request(request)
    second = metrics.evaluate_metric_request(equivalent)

    assert first.input_hash == second.input_hash
    assert first.output_hash == second.output_hash


def test_operand_order_does_not_change_replay_hash_or_result() -> None:
    request = _sum_request(("1", "2", "3"))
    reordered = MetricRequest(
        **{**request.model_dump(), "operands": tuple(reversed(request.operands))}
    )

    first = metrics.evaluate_metric_request(request)
    second = metrics.evaluate_metric_request(reordered)

    assert first.input_hash == second.input_hash
    assert first.output_hash == second.output_hash
    assert first.value == second.value == Decimal("6.000000000000")


def test_top_k_share_rejects_negative_material() -> None:
    request = MetricRequest(
        **{
            **_sum_request(("5", "-1")).model_dump(),
            "operation": MetricOperation.TOP_K_SHARE,
            "top_k": 1,
        }
    )

    result = metrics.evaluate_metric_request(request)

    assert result.status is MetricResultStatus.BLOCKED
    assert result.block_reason == MetricBlockReason.NEGATIVE_SHARE_INPUT


def test_zero_with_huge_negative_exponent_hashes_in_bounded_memory() -> None:
    baseline = _sum_request(("0",))
    huge_zero = MetricRequest(
        **{
            **baseline.model_dump(),
            "operands": (
                MetricOperand(
                    **{
                        **baseline.operands[0].model_dump(),
                        "value": Decimal("0E-2000000"),
                    }
                ),
            ),
        }
    )

    tracemalloc.start()
    try:
        huge_hash = _metric_request_input_hash(huge_zero, huge_zero.claim_id)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert huge_hash == _metric_request_input_hash(baseline, baseline.claim_id)
    assert peak < 500_000


def test_production_source_contains_no_stub_or_dynamic_evaluation() -> None:
    source = inspect.getsource(metrics)

    assert "value=0.0" not in source
    assert "float(" not in source
    assert "eval(" not in source
    assert "exec(" not in source
    assert "_BLOCKED_WINDOW_PAIRS" not in source
    assert "_has_concurrent_window" not in source
    for fixture_constant in ("381", "245", "261"):
        assert fixture_constant not in source

"""M1-A T4 deterministic Decimal metric engine contract."""

from __future__ import annotations

from decimal import Decimal, Overflow, localcontext
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from app.validation.metrics import (
    FORMULA_VERSION,
    ROUNDING_POLICY,
    MetricBindingError,
    MetricBlockReason,
    MetricDispatchError,
    MetricPersistenceError,
    MetricReplayConflict,
    MetricResult,
    MetricResultStatus,
    evaluate_metric_request,
)
from app.workers.contracts import (
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
)

TASK_ID = UUID("00000000-0000-4000-8000-000000001001")
SUBQUESTION_ID = UUID("00000000-0000-4000-8000-000000001004")
DEFINITION_ID = UUID("00000000-0000-4000-8000-000000001005")


def _operand(
    value: str,
    *,
    role: MetricOperandRole = MetricOperandRole.VALUE,
    distinct_key: str | None = None,
    ordinal: int = 0,
    source_id: UUID | None = None,
    chunk_id: UUID | None = None,
    unit: str = "count",
    grain: str = "event",
    window: str = "P30D",
    timezone: str = "UTC",
) -> MetricOperand:
    return MetricOperand(
        operand_id=uuid4(),
        value=Decimal(value),
        distinct_key=distinct_key,
        role=role,
        entity_id=None,
        source_id=source_id or UUID(int=ordinal + 1),
        chunk_id=chunk_id or UUID(int=ordinal + 101),
        unit=unit,
        grain=grain,
        window=window,
        timezone=timezone,
    )


def _request(
    operation: MetricOperation,
    operands: tuple[MetricOperand, ...],
    *,
    top_k: int | None = None,
    unit: str = "count",
    grain: str = "event",
    window: str = "P30D",
    timezone: str = "UTC",
) -> MetricRequest:
    return MetricRequest(
        metric_request_id=uuid4(),
        metric_definition_id=DEFINITION_ID,
        task_id=TASK_ID,
        subquestion_id=SUBQUESTION_ID,
        operation=operation,
        operands=operands,
        result_unit=unit,
        result_grain=grain,
        result_window=window,
        timezone=timezone,
        top_k=top_k,
        claim_id=None,
    )


@pytest.mark.parametrize(
    ("metric_request", "expected"),
    (
        (
            _request(
                MetricOperation.COUNT,
                tuple(_operand(str(value), ordinal=value) for value in range(1, 4)),
            ),
            Decimal("3.000000000000"),
        ),
        (
            _request(
                MetricOperation.COUNT_DISTINCT,
                (
                    _operand("1", ordinal=1, distinct_key="a"),
                    _operand("1", ordinal=2, distinct_key="b"),
                    _operand("1", ordinal=3, distinct_key="a"),
                ),
            ),
            Decimal("2.000000000000"),
        ),
        (
            _request(
                MetricOperation.SUM,
                tuple(_operand(str(value), ordinal=value) for value in range(1, 4)),
            ),
            Decimal("6.000000000000"),
        ),
        (
            _request(
                MetricOperation.MEAN,
                tuple(_operand(str(value), ordinal=value) for value in range(1, 4)),
            ),
            Decimal("2.000000000000"),
        ),
        (
            _request(
                MetricOperation.MEDIAN,
                tuple(_operand(str(value), ordinal=value) for value in range(1, 5)),
            ),
            Decimal("2.500000000000"),
        ),
        (
            _request(
                MetricOperation.RATIO,
                (
                    _operand("1", role=MetricOperandRole.NUMERATOR, ordinal=1),
                    _operand("3", role=MetricOperandRole.DENOMINATOR, ordinal=2),
                ),
            ),
            Decimal("0.333333333333"),
        ),
        (
            _request(
                MetricOperation.PERCENT_CHANGE,
                (
                    _operand("3", role=MetricOperandRole.BASELINE, ordinal=1),
                    _operand("4", role=MetricOperandRole.CURRENT, ordinal=2),
                ),
            ),
            Decimal("0.333333333333"),
        ),
        (
            _request(
                MetricOperation.SHARE,
                (
                    _operand("1", role=MetricOperandRole.NUMERATOR, ordinal=1),
                    _operand("4", role=MetricOperandRole.DENOMINATOR, ordinal=2),
                ),
            ),
            Decimal("0.250000000000"),
        ),
        (
            _request(
                MetricOperation.TOP_K_SHARE,
                (
                    _operand("5", ordinal=1),
                    _operand("3", ordinal=2),
                    _operand("2", ordinal=3),
                ),
                top_k=2,
            ),
            Decimal("0.800000000000"),
        ),
    ),
)
def test_every_operation_is_exact_and_versioned(
    metric_request: MetricRequest,
    expected: Decimal,
) -> None:
    result = evaluate_metric_request(metric_request)

    assert result.status is MetricResultStatus.SUCCESS
    assert result.value == expected
    assert result.unit == metric_request.result_unit
    assert result.formula_version == FORMULA_VERSION
    assert result.rounding_policy == ROUNDING_POLICY
    assert len(result.input_hash) == 64
    assert result.output_hash is not None and len(result.output_hash) == 64
    assert result.block_reason is None


@pytest.mark.parametrize(
    ("operation", "operands"),
    (
        (
            MetricOperation.RATIO,
            (
                _operand("1", role=MetricOperandRole.NUMERATOR, ordinal=1),
                _operand("0", role=MetricOperandRole.DENOMINATOR, ordinal=2),
            ),
        ),
        (
            MetricOperation.SHARE,
            (
                _operand("0", role=MetricOperandRole.NUMERATOR, ordinal=1),
                _operand("0", role=MetricOperandRole.DENOMINATOR, ordinal=2),
            ),
        ),
        (
            MetricOperation.PERCENT_CHANGE,
            (
                _operand("0", role=MetricOperandRole.BASELINE, ordinal=1),
                _operand("1", role=MetricOperandRole.CURRENT, ordinal=2),
            ),
        ),
    ),
)
def test_zero_denominator_is_blocked_without_a_fake_zero(
    operation: MetricOperation,
    operands: tuple[MetricOperand, ...],
) -> None:
    result = evaluate_metric_request(_request(operation, operands))

    assert result.status is MetricResultStatus.BLOCKED
    assert result.value is None
    assert result.output_hash is None
    assert result.block_reason == MetricBlockReason.DENOMINATOR_ZERO


def test_count_distinct_requires_explicit_distinct_keys() -> None:
    result = evaluate_metric_request(
        _request(MetricOperation.COUNT_DISTINCT, (_operand("1", ordinal=1),))
    )

    assert result.status is MetricResultStatus.BLOCKED
    assert result.block_reason == MetricBlockReason.MISSING_DISTINCT_KEY


def test_duplicate_source_chunk_is_blocked() -> None:
    source_id = uuid4()
    chunk_id = uuid4()
    request = _request(
        MetricOperation.SUM,
        (
            _operand("1", ordinal=1, source_id=source_id, chunk_id=chunk_id),
            _operand("2", ordinal=2, source_id=source_id, chunk_id=chunk_id),
        ),
    )

    result = evaluate_metric_request(request)

    assert result.status is MetricResultStatus.BLOCKED
    assert result.block_reason == MetricBlockReason.DUPLICATE_MATERIAL


def test_top_k_larger_than_operand_count_is_blocked() -> None:
    result = evaluate_metric_request(
        _request(
            MetricOperation.TOP_K_SHARE,
            (_operand("1", ordinal=1), _operand("2", ordinal=2)),
            top_k=3,
        )
    )

    assert result.status is MetricResultStatus.BLOCKED
    assert result.block_reason == MetricBlockReason.INVALID_TOP_K


def test_sum_accepts_negative_and_zero_values() -> None:
    result = evaluate_metric_request(
        _request(
            MetricOperation.SUM,
            (
                _operand("-2", ordinal=1),
                _operand("0", ordinal=2),
                _operand("1", ordinal=3),
            ),
        )
    )

    assert result.value == Decimal("-1.000000000000")


def test_numeric_overflow_is_blocked() -> None:
    maximum = "99999999999999999999999999.999999999999"
    result = evaluate_metric_request(
        _request(
            MetricOperation.SUM,
            (_operand(maximum, ordinal=1), _operand(maximum, ordinal=2)),
        )
    )

    assert result.status is MetricResultStatus.BLOCKED
    assert result.block_reason == MetricBlockReason.NUMERIC_OVERFLOW


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("unit", "USD"),
        ("grain", "monthly"),
        ("window", "P7D"),
        ("timezone", "America/Los_Angeles"),
    ),
)
def test_scope_mismatch_fails_at_typed_boundary(field: str, value: str) -> None:
    operand = _operand("1", ordinal=1, **{field: value})

    with pytest.raises(ValidationError, match="result scope"):
        _request(MetricOperation.SUM, (operand,))


def test_input_outside_numeric_38_12_fails_at_typed_boundary() -> None:
    with pytest.raises(ValidationError, match=r"NUMERIC\(38,12\)"):
        _operand("1.0000000000001")


def test_rounding_is_independent_of_ambient_decimal_context() -> None:
    metric_request = _request(
        MetricOperation.RATIO,
        (
            _operand("1", role=MetricOperandRole.NUMERATOR, ordinal=1),
            _operand("3", role=MetricOperandRole.DENOMINATOR, ordinal=2),
        ),
    )

    with localcontext() as context:
        context.prec = 4
        result = evaluate_metric_request(metric_request)

    assert result.value == Decimal("0.333333333333")


def test_evaluation_is_independent_of_ambient_exponent_and_traps() -> None:
    metric_request = _request(
        MetricOperation.SUM,
        (_operand("9000000000", ordinal=1), _operand("9000000000", ordinal=2)),
    )

    with localcontext() as context:
        context.Emax = 9
        context.traps[Overflow] = True
        result = evaluate_metric_request(metric_request)

    assert result.status is MetricResultStatus.SUCCESS
    assert result.value == Decimal("18000000000.000000000000")


def test_same_source_with_distinct_chunks_is_valid_material() -> None:
    source_id = uuid4()
    result = evaluate_metric_request(
        _request(
            MetricOperation.SUM,
            (
                _operand("1", ordinal=1, source_id=source_id),
                _operand("2", ordinal=2, source_id=source_id),
            ),
        )
    )

    assert result.status is MetricResultStatus.SUCCESS
    assert result.value == Decimal("3.000000000000")


def test_metric_result_terminal_shapes_are_mutually_exclusive() -> None:
    successful = evaluate_metric_request(
        _request(MetricOperation.SUM, (_operand("1", ordinal=1),))
    )

    with pytest.raises(ValidationError, match="cannot carry block_reason"):
        MetricResult(**{**successful.model_dump(), "block_reason": "unexpected"})
    with pytest.raises(ValidationError, match="requires block_reason"):
        MetricResult(
            **{
                **successful.model_dump(),
                "status": MetricResultStatus.BLOCKED,
                "value": None,
                "output_hash": None,
            }
        )


@pytest.mark.parametrize(
    ("error_type", "safe_error_code"),
    (
        (MetricDispatchError, "METRIC_DISPATCH_FAILED"),
        (MetricReplayConflict, "METRIC_REPLAY_CONFLICT"),
        (MetricBindingError, "METRIC_BINDING_INVALID"),
        (MetricPersistenceError, "METRIC_PERSISTENCE_FAILED"),
    ),
)
def test_metric_dispatch_errors_render_only_fixed_safe_codes(
    error_type: type[MetricDispatchError],
    safe_error_code: str,
) -> None:
    detail = "database host=db.internal password=not-for-output"
    error = error_type(detail)

    assert error.safe_error_code == safe_error_code
    assert str(error) == safe_error_code
    assert error.detail == detail

"""Replay-safe Decimal metric evaluation and persisted request dispatch."""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Context, Decimal, DecimalException, localcontext
from enum import StrEnum
from typing import Protocol, Self, cast
from uuid import UUID, uuid5

from pydantic import model_validator
from sqlalchemy import insert, select, update
from sqlalchemy.engine import RowMapping
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import (
    Chunk,
    MetricDefinition,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.research import (
    metric_computations,
    metric_request_operands,
    metric_requests,
    worker_output_commits,
)
from app.evidence.ledger import _logical_hash, _metric_request_input_hash
from app.workers.contracts import (
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
)

FORMULA_VERSION = "m1a-metric-v1"
ROUNDING_POLICY = "ROUND_HALF_EVEN:scale=12"
_QUANTUM = Decimal("0.000000000001")
_MAX_INTEGER_DIGITS = 26
_CALCULATION_PRECISION = 80
_CALCULATION_CONTEXT = Context(
    prec=_CALCULATION_PRECISION,
    rounding=ROUND_HALF_EVEN,
    Emin=-999999,
    Emax=999999,
    capitals=1,
    clamp=0,
)


class MetricResultStatus(StrEnum):
    SUCCESS = "success"
    BLOCKED = "blocked"


class MetricBlockReason(StrEnum):
    DENOMINATOR_ZERO = "denominator_zero"
    DUPLICATE_MATERIAL = "duplicate_material"
    INVALID_TOP_K = "invalid_top_k"
    MISSING_DISTINCT_KEY = "missing_distinct_key"
    NEGATIVE_SHARE_INPUT = "negative_share_input"
    NUMERIC_OVERFLOW = "numeric_overflow"


class MetricResult(ContractModel):
    metric_request_id: UUID
    status: MetricResultStatus
    value: Decimal | None
    unit: NonEmptyStr
    input_hash: SHA256Hex
    output_hash: SHA256Hex | None
    formula_version: NonEmptyStr
    rounding_policy: NonEmptyStr
    block_reason: NonEmptyStr | None

    @model_validator(mode="after")
    def _validate_terminal_shape(self) -> Self:
        if self.status is MetricResultStatus.SUCCESS:
            if self.value is None or self.output_hash is None:
                raise ValueError("successful metric result requires value and output_hash")
            if self.block_reason is not None:
                raise ValueError("successful metric result cannot carry block_reason")
        elif self.value is not None or self.output_hash is not None:
            raise ValueError("blocked metric result cannot carry value or output_hash")
        elif self.block_reason is None:
            raise ValueError("blocked metric result requires block_reason")
        return self


class VerifiedMetricClaim(ContractModel):
    metric_request_id: UUID
    metric_computation_id: UUID
    input_hash: SHA256Hex
    output_hash: SHA256Hex
    formula_version: NonEmptyStr
    rounding_policy: NonEmptyStr


class MetricDispatcher(Protocol):
    async def dispatch(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        requests: tuple[MetricRequest, ...],
    ) -> tuple[MetricResult, ...]: ...


class MetricDispatchError(RuntimeError):
    safe_error_code = "METRIC_DISPATCH_FAILED"

    def __init__(self, detail: str) -> None:
        super().__init__(self.safe_error_code)
        self.detail = detail


class MetricReplayConflict(MetricDispatchError):
    safe_error_code = "METRIC_REPLAY_CONFLICT"


class MetricBindingError(MetricDispatchError):
    safe_error_code = "METRIC_BINDING_INVALID"


class MetricPersistenceError(MetricDispatchError):
    safe_error_code = "METRIC_PERSISTENCE_FAILED"


def _blocked(
    request: MetricRequest,
    input_hash: str,
    reason: MetricBlockReason,
) -> MetricResult:
    return MetricResult(
        metric_request_id=request.metric_request_id,
        status=MetricResultStatus.BLOCKED,
        value=None,
        unit=request.result_unit,
        input_hash=input_hash,
        output_hash=None,
        formula_version=FORMULA_VERSION,
        rounding_policy=ROUNDING_POLICY,
        block_reason=reason,
    )


def _value_by_role(
    operands: tuple[MetricOperand, ...],
    role: MetricOperandRole,
) -> Decimal:
    return next(operand.value for operand in operands if operand.role is role)


def _fits_numeric_38_12(value: Decimal) -> bool:
    if not value.is_finite():
        return False
    integer_digits = 0 if value.is_zero() else max(0, value.adjusted() + 1)
    exponent = cast(int, value.as_tuple().exponent)
    return integer_digits <= _MAX_INTEGER_DIGITS and exponent >= -12


def _calculate(request: MetricRequest) -> Decimal | MetricBlockReason:
    operands = request.operands
    material_pairs = {(operand.source_id, operand.chunk_id) for operand in operands}
    if len(material_pairs) != len(operands):
        return MetricBlockReason.DUPLICATE_MATERIAL

    operation = request.operation
    values = tuple(operand.value for operand in operands)
    with localcontext(_CALCULATION_CONTEXT):

        if operation is MetricOperation.COUNT:
            return Decimal(len(operands))
        if operation is MetricOperation.COUNT_DISTINCT:
            if any(operand.distinct_key is None for operand in operands):
                return MetricBlockReason.MISSING_DISTINCT_KEY
            return Decimal(len({operand.distinct_key for operand in operands}))
        if operation is MetricOperation.SUM:
            return sum(values, Decimal(0))
        if operation is MetricOperation.MEAN:
            return sum(values, Decimal(0)) / Decimal(len(values))
        if operation is MetricOperation.MEDIAN:
            ordered = sorted(values)
            midpoint = len(ordered) // 2
            if len(ordered) % 2:
                return ordered[midpoint]
            return (ordered[midpoint - 1] + ordered[midpoint]) / Decimal(2)
        if operation in {MetricOperation.RATIO, MetricOperation.SHARE}:
            numerator = _value_by_role(operands, MetricOperandRole.NUMERATOR)
            denominator = _value_by_role(operands, MetricOperandRole.DENOMINATOR)
            if denominator == 0:
                return MetricBlockReason.DENOMINATOR_ZERO
            if operation is MetricOperation.SHARE and (
                numerator < 0 or denominator < 0
            ):
                return MetricBlockReason.NEGATIVE_SHARE_INPUT
            return numerator / denominator
        if operation is MetricOperation.PERCENT_CHANGE:
            baseline = _value_by_role(operands, MetricOperandRole.BASELINE)
            current = _value_by_role(operands, MetricOperandRole.CURRENT)
            if baseline == 0:
                return MetricBlockReason.DENOMINATOR_ZERO
            return (current - baseline) / baseline
        if operation is MetricOperation.TOP_K_SHARE:
            if request.top_k is None or request.top_k > len(values):
                return MetricBlockReason.INVALID_TOP_K
            if any(value < 0 for value in values):
                return MetricBlockReason.NEGATIVE_SHARE_INPUT
            denominator = sum(values, Decimal(0))
            if denominator == 0:
                return MetricBlockReason.DENOMINATOR_ZERO
            numerator = sum(sorted(values, reverse=True)[: request.top_k], Decimal(0))
            return numerator / denominator
    raise AssertionError(f"unhandled MetricOperation: {operation}")


def evaluate_metric_request(request: MetricRequest) -> MetricResult:
    """Evaluate one canonical request without persistence side effects."""

    input_hash = _metric_request_input_hash(request, request.claim_id)
    calculated = _calculate(request)
    if isinstance(calculated, MetricBlockReason):
        return _blocked(request, input_hash, calculated)

    try:
        with localcontext(_CALCULATION_CONTEXT):
            value = calculated.quantize(_QUANTUM, rounding=ROUND_HALF_EVEN)
    except DecimalException:
        return _blocked(request, input_hash, MetricBlockReason.NUMERIC_OVERFLOW)
    if not _fits_numeric_38_12(value):
        return _blocked(request, input_hash, MetricBlockReason.NUMERIC_OVERFLOW)

    output_hash = _logical_hash(
        {
            "metric_request_id": request.metric_request_id,
            "input_hash": input_hash,
            "value": value,
            "unit": request.result_unit,
            "formula_version": FORMULA_VERSION,
            "rounding_policy": ROUNDING_POLICY,
        }
    )
    return MetricResult(
        metric_request_id=request.metric_request_id,
        status=MetricResultStatus.SUCCESS,
        value=value,
        unit=request.result_unit,
        input_hash=input_hash,
        output_hash=output_hash,
        formula_version=FORMULA_VERSION,
        rounding_policy=ROUNDING_POLICY,
        block_reason=None,
    )


def _canonical_computation_operands(request: MetricRequest) -> list[dict[str, object]]:
    return [
        operand.model_dump(mode="json")
        for operand in sorted(request.operands, key=lambda item: str(item.operand_id))
    ]


def _metric_computation_id(request: MetricRequest, input_hash: str) -> UUID:
    return uuid5(request.metric_request_id, f"{FORMULA_VERSION}:{input_hash}")


def _metric_operation_key(request: MetricRequest, input_hash: str) -> str:
    return f"{request.metric_request_id}:{FORMULA_VERSION}:{input_hash}"


class PostgresMetricDispatcher:
    """Terminalize canonical metric requests in one replay-safe transaction."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def dispatch(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        requests: tuple[MetricRequest, ...],
    ) -> tuple[MetricResult, ...]:
        if not tenant_key.strip():
            raise MetricBindingError("tenant_key is required")
        if not requests:
            return ()
        if any(request.task_id != task_id for request in requests):
            raise MetricBindingError("metric request task_id is outside dispatch scope")
        request_by_id = {request.metric_request_id: request for request in requests}
        if len(request_by_id) != len(requests):
            raise MetricBindingError("metric request identities must be unique")

        try:
            async with self._session_factory.begin() as session:
                results_by_id: dict[UUID, MetricResult] = {}
                for request_id in sorted(request_by_id, key=str):
                    supplied = request_by_id[request_id]
                    persisted = await self._load_exact_request(
                        session,
                        tenant_key=tenant_key,
                        task_id=task_id,
                        supplied=supplied,
                    )
                    results_by_id[request_id] = await self._terminalize_or_replay(
                        session,
                        tenant_key=tenant_key,
                        task_id=task_id,
                        request=persisted,
                    )
            return tuple(results_by_id[request.metric_request_id] for request in requests)
        except MetricDispatchError:
            raise
        except SQLAlchemyError as error:
            raise MetricPersistenceError("database operation failed") from error

    @staticmethod
    async def _load_exact_request(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        supplied: MetricRequest,
    ) -> MetricRequest:
        request_row = (
            await session.execute(
                select(metric_requests)
                .where(
                    metric_requests.c.tenant_key == tenant_key,
                    metric_requests.c.task_id == task_id,
                    metric_requests.c.metric_request_id == supplied.metric_request_id,
                )
                .with_for_update()
            )
        ).mappings().one_or_none()
        if request_row is None:
            raise MetricBindingError("metric request is missing")

        operand_rows = list(
            (
                await session.execute(
                    select(metric_request_operands)
                    .where(
                        metric_request_operands.c.tenant_key == tenant_key,
                        metric_request_operands.c.task_id == task_id,
                        metric_request_operands.c.metric_request_id
                        == supplied.metric_request_id,
                    )
                    .order_by(metric_request_operands.c.ordinal)
                )
            ).mappings()
        )
        if not operand_rows:
            raise MetricBindingError("metric request operands are missing")
        try:
            persisted = PostgresMetricDispatcher._request_from_rows(
                request_row,
                operand_rows,
            )
        except (DecimalException, TypeError, ValueError) as error:
            raise MetricBindingError("persisted metric request is invalid") from error
        if supplied.claim_id not in {None, persisted.claim_id}:
            raise MetricReplayConflict("metric request claim binding is not exact")
        supplied_hash = _metric_request_input_hash(supplied, persisted.claim_id)
        persisted_hash = _metric_request_input_hash(persisted, persisted.claim_id)
        if (
            supplied_hash != request_row["input_hash"]
            or persisted_hash != request_row["input_hash"]
        ):
            raise MetricReplayConflict("metric request payload does not match persisted input")

        await PostgresMetricDispatcher._verify_definition_and_lineage(
            session,
            tenant_key=tenant_key,
            request=persisted,
        )
        return persisted

    @staticmethod
    def _request_from_rows(
        request_row: RowMapping,
        operand_rows: list[RowMapping],
    ) -> MetricRequest:
        return MetricRequest(
            metric_request_id=request_row["metric_request_id"],
            metric_definition_id=request_row["metric_definition_id"],
            task_id=request_row["task_id"],
            subquestion_id=request_row["subquestion_id"],
            operation=MetricOperation(request_row["operation"]),
            operands=tuple(
                MetricOperand(
                    operand_id=row["operand_id"],
                    value=row["value"],
                    distinct_key=row["distinct_key"],
                    role=MetricOperandRole(row["role"]),
                    entity_id=row["entity_id"],
                    source_id=row["source_id"],
                    chunk_id=row["chunk_id"],
                    unit=row["unit"],
                    grain=row["grain"],
                    window=row["window"],
                    timezone=row["timezone"],
                )
                for row in operand_rows
            ),
            result_unit=request_row["result_unit"],
            result_grain=request_row["result_grain"],
            result_window=request_row["result_window"],
            timezone=request_row["timezone"],
            top_k=request_row["top_k"],
            claim_id=request_row["claim_id"],
        )

    @staticmethod
    async def _verify_definition_and_lineage(
        session: AsyncSession,
        *,
        tenant_key: str,
        request: MetricRequest,
    ) -> None:
        definition = (
            await session.execute(
                select(
                    MetricDefinition.metric_definition_id,
                    MetricDefinition.unit,
                    MetricDefinition.grain,
                    MetricDefinition.window,
                )
                .where(
                    MetricDefinition.tenant_key == tenant_key,
                    MetricDefinition.metric_definition_id
                    == request.metric_definition_id,
                )
                .with_for_update(read=True, of=MetricDefinition)
            )
        ).mappings().one_or_none()
        if definition is None or (
            definition["unit"] != request.result_unit
            or definition["grain"] != request.result_grain
            or definition["window"] != request.result_window
        ):
            raise MetricBindingError("metric definition scope is invalid")

        chunk_ids = {operand.chunk_id for operand in request.operands}
        lineage_rows = list(
            (
                await session.execute(
                    select(
                        Chunk.chunk_id,
                        Chunk.source_revision_id,
                        Chunk.status.label("chunk_status"),
                        SourceRevision.source_id,
                        SourceRevision.status.label("revision_status"),
                        Source.status.label("source_status"),
                        SourceSyncState.current_source_revision_id,
                        SourceSyncState.sync_status,
                    )
                    .join(
                        SourceRevision,
                        (SourceRevision.tenant_key == Chunk.tenant_key)
                        & (
                            SourceRevision.source_revision_id
                            == Chunk.source_revision_id
                        ),
                    )
                    .join(
                        Source,
                        (Source.tenant_key == SourceRevision.tenant_key)
                        & (Source.source_id == SourceRevision.source_id),
                    )
                    .join(
                        SourceSyncState,
                        (SourceSyncState.tenant_key == Source.tenant_key)
                        & (SourceSyncState.source_id == Source.source_id),
                    )
                    .where(
                        Chunk.tenant_key == tenant_key,
                        Chunk.chunk_id.in_(chunk_ids),
                    )
                    .order_by(Chunk.chunk_id)
                    .with_for_update(
                        read=True,
                        of=(Chunk, SourceRevision, Source, SourceSyncState),
                    )
                )
            ).mappings()
        )
        lineage_by_chunk = {row["chunk_id"]: row for row in lineage_rows}
        if set(lineage_by_chunk) != chunk_ids:
            raise MetricBindingError("metric operand lineage is missing")
        for operand in request.operands:
            lineage = lineage_by_chunk[operand.chunk_id]
            if lineage["source_id"] != operand.source_id or any(
                lineage[field] != "active"
                for field in ("chunk_status", "revision_status", "source_status")
            ) or (
                lineage["sync_status"] != "succeeded"
                or lineage["current_source_revision_id"]
                != lineage["source_revision_id"]
            ):
                raise MetricBindingError("metric operand lineage is invalid")

    @staticmethod
    async def _terminalize_or_replay(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        request: MetricRequest,
    ) -> MetricResult:
        request_state = (
            await session.execute(
                select(metric_requests.c.status, metric_requests.c.block_reason).where(
                    metric_requests.c.tenant_key == tenant_key,
                    metric_requests.c.task_id == task_id,
                    metric_requests.c.metric_request_id
                    == request.metric_request_id,
                )
            )
        ).mappings().one()
        expected = evaluate_metric_request(request)
        computation_rows = list(
            (
                await session.execute(
                    select(metric_computations).where(
                        metric_computations.c.tenant_key == tenant_key,
                        metric_computations.c.task_id == task_id,
                        metric_computations.c.metric_request_id
                        == request.metric_request_id,
                    )
                )
            ).mappings()
        )
        status = request_state["status"]
        if status == "pending":
            if computation_rows:
                raise MetricBindingError("pending metric request has a computation")
            if expected.status is MetricResultStatus.SUCCESS:
                await session.execute(
                    insert(metric_computations).values(
                        tenant_key=tenant_key,
                        metric_computation_id=_metric_computation_id(
                            request,
                            expected.input_hash,
                        ),
                        task_id=task_id,
                        metric_request_id=request.metric_request_id,
                        metric_definition_id=request.metric_definition_id,
                        operation_key=_metric_operation_key(
                            request,
                            expected.input_hash,
                        ),
                        operation=request.operation.value,
                        operands=_canonical_computation_operands(request),
                        result=expected.value,
                        unit=request.result_unit,
                        input_hash=expected.input_hash,
                        output_hash=expected.output_hash,
                        formula_version=FORMULA_VERSION,
                        rounding_policy=ROUNDING_POLICY,
                    )
                )
                await session.execute(
                    update(metric_requests)
                    .where(
                        metric_requests.c.tenant_key == tenant_key,
                        metric_requests.c.task_id == task_id,
                        metric_requests.c.metric_request_id
                        == request.metric_request_id,
                        metric_requests.c.status == "pending",
                    )
                    .values(status="succeeded", block_reason=None)
                )
            else:
                await session.execute(
                    update(metric_requests)
                    .where(
                        metric_requests.c.tenant_key == tenant_key,
                        metric_requests.c.task_id == task_id,
                        metric_requests.c.metric_request_id
                        == request.metric_request_id,
                        metric_requests.c.status == "pending",
                    )
                    .values(status="blocked", block_reason=expected.block_reason)
                )
            return expected

        if status == "succeeded":
            if len(computation_rows) != 1:
                raise MetricBindingError(
                    "succeeded metric request lacks one exact computation"
                )
            computation = computation_rows[0]
            if expected.status is not MetricResultStatus.SUCCESS or any(
                (
                    computation["metric_definition_id"]
                    != request.metric_definition_id,
                    computation["metric_computation_id"]
                    != _metric_computation_id(request, expected.input_hash),
                    computation["operation_key"]
                    != _metric_operation_key(request, expected.input_hash),
                    computation["operation"] != request.operation.value,
                    computation["operands"]
                    != _canonical_computation_operands(request),
                    computation["result"] != expected.value,
                    computation["unit"] != request.result_unit,
                    computation["input_hash"] != expected.input_hash,
                    computation["output_hash"] != expected.output_hash,
                    computation["formula_version"] != FORMULA_VERSION,
                    computation["rounding_policy"] != ROUNDING_POLICY,
                )
            ):
                raise MetricReplayConflict("persisted metric computation is not exact")
            return expected

        if status == "blocked":
            if computation_rows:
                raise MetricBindingError("blocked metric request has a computation")
            if (
                expected.status is not MetricResultStatus.BLOCKED
                or request_state["block_reason"] != expected.block_reason
            ):
                raise MetricReplayConflict("persisted metric block result is not exact")
            return expected
        raise MetricBindingError("metric request has an invalid status")


async def verify_succeeded_metric_claim(
    session: AsyncSession,
    *,
    tenant_key: str,
    task_id: UUID,
    claim_id: UUID,
    metric_definition_id: UUID,
    model_run_id: UUID,
) -> VerifiedMetricClaim | None:
    """Recompute and verify the exact persisted calculation for one Claim."""

    request_rows = list(
        (
            await session.execute(
                select(metric_requests).where(
                    metric_requests.c.tenant_key == tenant_key,
                    metric_requests.c.task_id == task_id,
                    metric_requests.c.claim_id == claim_id,
                    metric_requests.c.metric_definition_id == metric_definition_id,
                    metric_requests.c.status == "succeeded",
                    metric_requests.c.block_reason.is_(None),
                )
            )
        ).mappings()
    )
    if len(request_rows) != 1:
        return None
    request_row = request_rows[0]
    output_commit = await session.scalar(
        select(worker_output_commits.c.worker_run_id).where(
            worker_output_commits.c.tenant_key == tenant_key,
            worker_output_commits.c.task_id == task_id,
            worker_output_commits.c.worker_run_id == request_row["worker_run_id"],
            worker_output_commits.c.model_run_id == model_run_id,
        )
    )
    if output_commit is None:
        return None

    operand_rows = list(
        (
            await session.execute(
                select(metric_request_operands)
                .where(
                    metric_request_operands.c.tenant_key == tenant_key,
                    metric_request_operands.c.task_id == task_id,
                    metric_request_operands.c.metric_request_id
                    == request_row["metric_request_id"],
                )
                .order_by(metric_request_operands.c.ordinal)
            )
        ).mappings()
    )
    if not operand_rows:
        return None
    try:
        request = PostgresMetricDispatcher._request_from_rows(
            request_row,
            operand_rows,
        )
        if (
            _metric_request_input_hash(request, claim_id) != request_row["input_hash"]
            or request.claim_id != claim_id
        ):
            return None
        await PostgresMetricDispatcher._verify_definition_and_lineage(
            session,
            tenant_key=tenant_key,
            request=request,
        )
        result = await PostgresMetricDispatcher._terminalize_or_replay(
            session,
            tenant_key=tenant_key,
            task_id=task_id,
            request=request,
        )
    except (DecimalException, MetricDispatchError, TypeError, ValueError):
        return None
    if (
        result.status is not MetricResultStatus.SUCCESS
        or result.output_hash is None
    ):
        return None
    return VerifiedMetricClaim(
        metric_request_id=request.metric_request_id,
        metric_computation_id=_metric_computation_id(request, result.input_hash),
        input_hash=result.input_hash,
        output_hash=result.output_hash,
        formula_version=result.formula_version,
        rounding_policy=result.rounding_policy,
    )

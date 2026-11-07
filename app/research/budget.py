from decimal import Decimal
from typing import Annotated, Protocol
from uuid import UUID, uuid4

from pydantic import AfterValidator, Field, ValidationError
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr
from app.db.models.research import (
    budget_reservations,
    research_budgets,
    research_bundle_budget_reservations,
    research_evidence_bundle_members,
    research_evidence_bundle_versions,
    research_work_items,
    research_worker_execution_specs,
    research_worker_runs,
)
from app.models.contracts import ModelRequest
from app.models.gateway import ModelGatewayFailure
from app.research.contracts import PositiveDecimal, require_numeric_24_12
from app.workers.contracts import WorkerExecutionSpec

NonNegativeDecimal = Annotated[
    Decimal,
    Field(ge=0, max_digits=24, decimal_places=12),
    AfterValidator(require_numeric_24_12),
]


class BudgetConflict(ValueError):
    """Raised when an idempotency key is reused with a different payload."""


class BudgetNotFound(LookupError):
    """Raised when a task has no durable PostgreSQL budget row."""


class WorkerModelBudgetDenied(ModelGatewayFailure):
    """Fail closed before provider use when aggregate authority is unavailable."""


class BudgetSnapshot(ContractModel):
    task_id: UUID
    max_cost_usd: PositiveDecimal
    reserved_cost_usd: NonNegativeDecimal
    spent_cost_usd: NonNegativeDecimal
    remaining_cost_usd: NonNegativeDecimal
    source_limit: int = Field(gt=0)
    reserved_source_slots: int = Field(ge=0)
    consumed_source_slots: int = Field(ge=0)
    remaining_source_slots: int = Field(ge=0)


class BudgetReservation(ContractModel):
    reservation_id: UUID
    task_id: UUID
    operation_key: NonEmptyStr
    estimated_cost_usd: PositiveDecimal
    source_slots: int = Field(ge=0)
    status: str
    actual_cost_usd: NonNegativeDecimal | None = None


class BudgetDenied(ContractModel):
    task_id: UUID
    operation_key: NonEmptyStr
    reason: str
    snapshot: BudgetSnapshot


class BudgetStore(Protocol):
    async def reserve(
        self,
        task_id: UUID,
        operation_key: str,
        estimated_cost_usd: Decimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied: ...

    async def settle(self, reservation_id: UUID, actual_cost_usd: Decimal) -> BudgetSnapshot: ...

    async def snapshot(self, task_id: UUID) -> BudgetSnapshot: ...


def _snapshot(row: object) -> BudgetSnapshot:
    mapping = row._mapping  # type: ignore[attr-defined]
    max_cost = Decimal(mapping["max_cost_usd"])
    reserved_cost = Decimal(mapping["reserved_cost_usd"])
    spent_cost = Decimal(mapping["spent_cost_usd"])
    source_limit = int(mapping["source_limit"])
    reserved_sources = int(mapping["reserved_source_slots"])
    consumed_sources = int(mapping["consumed_source_slots"])
    return BudgetSnapshot(
        task_id=mapping["task_id"],
        max_cost_usd=max_cost,
        reserved_cost_usd=reserved_cost,
        spent_cost_usd=spent_cost,
        remaining_cost_usd=max_cost - reserved_cost - spent_cost,
        source_limit=source_limit,
        reserved_source_slots=reserved_sources,
        consumed_source_slots=consumed_sources,
        remaining_source_slots=source_limit - reserved_sources - consumed_sources,
    )


def _reservation(row: object) -> BudgetReservation:
    mapping = row._mapping  # type: ignore[attr-defined]
    actual = mapping["actual_cost_usd"]
    return BudgetReservation(
        reservation_id=mapping["reservation_id"],
        task_id=mapping["task_id"],
        operation_key=mapping["operation_key"],
        estimated_cost_usd=Decimal(mapping["estimated_cost_usd"]),
        source_slots=int(mapping["source_slots"]),
        status=mapping["status"],
        actual_cost_usd=None if actual is None else Decimal(actual),
    )


class PostgresBudgetStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        tenant_key: str,
    ) -> None:
        if not tenant_key.strip():
            raise ValueError("tenant_key must not be blank")
        self._session_factory = session_factory
        self._tenant_key = tenant_key

    async def reserve(
        self,
        task_id: UUID,
        operation_key: str,
        estimated_cost_usd: Decimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied:
        estimated_cost_usd = require_numeric_24_12(estimated_cost_usd)
        if not operation_key.strip():
            raise ValueError("operation_key must not be blank")
        if estimated_cost_usd <= 0:
            raise ValueError("estimated_cost_usd must be positive")
        if source_slots < 0:
            raise ValueError("source_slots cannot be negative")

        async with self._session_factory() as session, session.begin():
            return await self._reserve_in_session(
                session,
                task_id=task_id,
                operation_key=operation_key,
                estimated_cost_usd=estimated_cost_usd,
                source_slots=source_slots,
            )

    async def _reserve_in_session(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        operation_key: str,
        estimated_cost_usd: Decimal,
        source_slots: int,
        worker_binding: dict[str, object] | None = None,
    ) -> BudgetReservation | BudgetDenied:
        budget_row = await self._locked_budget(session, task_id)
        existing = (
            await session.execute(
                select(budget_reservations).where(
                    budget_reservations.c.tenant_key == self._tenant_key,
                    budget_reservations.c.task_id == task_id,
                    budget_reservations.c.operation_key == operation_key,
                )
            )
        ).one_or_none()
        if existing is not None:
            existing_reservation = _reservation(existing)
            if (
                existing_reservation.estimated_cost_usd != estimated_cost_usd
                or existing_reservation.source_slots != source_slots
            ):
                raise BudgetConflict(
                    "operation_key was already used with a different budget payload"
                )
            return existing_reservation

        current = _snapshot(budget_row)
        cost_denied = estimated_cost_usd > current.remaining_cost_usd
        sources_denied = source_slots > current.remaining_source_slots
        if cost_denied or sources_denied:
            if cost_denied and sources_denied:
                reason = "cost_and_source_cap_exceeded"
            elif cost_denied:
                reason = "cost_cap_exceeded"
            else:
                reason = "source_cap_exceeded"
            return BudgetDenied(
                task_id=task_id,
                operation_key=operation_key,
                reason=reason,
                snapshot=current,
            )

        reservation_id = uuid4()
        inserted = (
            await session.execute(
                insert(budget_reservations)
                .values(
                    tenant_key=self._tenant_key,
                    reservation_id=reservation_id,
                    task_id=task_id,
                    operation_key=operation_key,
                    estimated_cost_usd=estimated_cost_usd,
                    source_slots=source_slots,
                    **(worker_binding or {}),
                )
                .returning(*budget_reservations.c)
            )
        ).one()
        await session.execute(
            update(research_budgets)
            .where(
                research_budgets.c.tenant_key == self._tenant_key,
                research_budgets.c.task_id == task_id,
            )
            .values(
                reserved_cost_usd=(research_budgets.c.reserved_cost_usd + estimated_cost_usd),
                reserved_source_slots=(research_budgets.c.reserved_source_slots + source_slots),
            )
        )
        return _reservation(inserted)

    async def settle(self, reservation_id: UUID, actual_cost_usd: Decimal) -> BudgetSnapshot:
        actual_cost_usd = require_numeric_24_12(actual_cost_usd)
        if actual_cost_usd < 0:
            raise ValueError("actual_cost_usd cannot be negative")
        async with self._session_factory() as session, session.begin():
            task_id = await session.scalar(
                select(budget_reservations.c.task_id).where(
                    budget_reservations.c.tenant_key == self._tenant_key,
                    budget_reservations.c.reservation_id == reservation_id,
                )
            )
            if task_id is None:
                raise BudgetNotFound("budget reservation was not found")
            return await self._settle_in_session(
                session,
                task_id=task_id,
                reservation_id=reservation_id,
                actual_cost_usd=actual_cost_usd,
            )

    async def _settle_in_session(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        reservation_id: UUID,
        actual_cost_usd: Decimal,
    ) -> BudgetSnapshot:
        await self._locked_budget(session, task_id)
        reservation_row = (
            await session.execute(
                select(budget_reservations)
                .where(
                    budget_reservations.c.tenant_key == self._tenant_key,
                    budget_reservations.c.task_id == task_id,
                    budget_reservations.c.reservation_id == reservation_id,
                )
                .with_for_update()
            )
        ).one()
        reservation = _reservation(reservation_row)
        if reservation.status == "settled":
            if reservation.actual_cost_usd != actual_cost_usd:
                raise BudgetConflict(
                    "settled reservation cannot be replayed with a different actual cost"
                )
            return await self._read_snapshot(session, task_id)
        if actual_cost_usd > reservation.estimated_cost_usd:
            raise BudgetConflict("actual cost exceeds the worst-case reservation")

        await session.execute(
            update(budget_reservations)
            .where(
                budget_reservations.c.tenant_key == self._tenant_key,
                budget_reservations.c.task_id == task_id,
                budget_reservations.c.reservation_id == reservation_id,
            )
            .values(
                status="settled",
                actual_cost_usd=actual_cost_usd,
                settled_at=func.now(),
            )
        )
        await session.execute(
            update(research_budgets)
            .where(
                research_budgets.c.tenant_key == self._tenant_key,
                research_budgets.c.task_id == task_id,
            )
            .values(
                reserved_cost_usd=(
                    research_budgets.c.reserved_cost_usd - reservation.estimated_cost_usd
                ),
                spent_cost_usd=(research_budgets.c.spent_cost_usd + actual_cost_usd),
                reserved_source_slots=(
                    research_budgets.c.reserved_source_slots - reservation.source_slots
                ),
                consumed_source_slots=(
                    research_budgets.c.consumed_source_slots + reservation.source_slots
                ),
            )
        )
        return await self._read_snapshot(session, task_id)

    async def snapshot(self, task_id: UUID) -> BudgetSnapshot:
        async with self._session_factory() as session:
            return await self._read_snapshot(session, task_id)

    async def _locked_budget(self, session: AsyncSession, task_id: UUID) -> object:
        row = (
            await session.execute(
                select(research_budgets)
                .where(
                    research_budgets.c.tenant_key == self._tenant_key,
                    research_budgets.c.task_id == task_id,
                )
                .with_for_update()
            )
        ).one_or_none()
        if row is None:
            raise BudgetNotFound("research budget was not found")
        return row

    async def _read_snapshot(self, session: AsyncSession, task_id: UUID) -> BudgetSnapshot:
        row = (
            await session.execute(
                select(research_budgets).where(
                    research_budgets.c.tenant_key == self._tenant_key,
                    research_budgets.c.task_id == task_id,
                )
            )
        ).one_or_none()
        if row is None:
            raise BudgetNotFound("research budget was not found")
        return _snapshot(row)


class PostgresWorkerModelBudgetAuthority:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        tenant_key: str,
    ) -> None:
        self._store = PostgresBudgetStore(session_factory, tenant_key=tenant_key)
        self._session_factory = session_factory
        self._tenant_key = tenant_key

    async def reserve_worker_model(
        self,
        request: ModelRequest,
        *,
        execution_spec_hash: str,
    ) -> UUID:
        if request.tenant_key != self._tenant_key:
            raise WorkerModelBudgetDenied("MODEL_BUDGET_BINDING_INVALID")
        async with self._session_factory() as session, session.begin():
            row = (
                (
                    await session.execute(
                        select(
                            research_worker_runs.c.work_item_id,
                            research_worker_runs.c.attempt,
                            research_worker_runs.c.status,
                            research_worker_runs.c.input_hash,
                            research_work_items.c.state,
                            research_work_items.c.attempt.label("work_attempt"),
                            research_work_items.c.payload_hash,
                            research_work_items.c.lease_owner,
                            research_work_items.c.lease_generation,
                            (
                                research_work_items.c.lease_expires_at > func.statement_timestamp()
                            ).label("lease_live"),
                            research_worker_execution_specs.c.spec_payload_json,
                            research_worker_execution_specs.c.spec_hash,
                            research_worker_execution_specs.c.worker_model_policy_hash,
                            research_worker_execution_specs.c.evidence_bundle_version,
                        )
                        .select_from(
                            research_worker_runs.join(
                                research_work_items,
                                (
                                    research_work_items.c.tenant_key
                                    == research_worker_runs.c.tenant_key
                                )
                                & (research_work_items.c.task_id == research_worker_runs.c.task_id)
                                & (
                                    research_work_items.c.work_item_id
                                    == research_worker_runs.c.work_item_id
                                ),
                            ).join(
                                research_worker_execution_specs,
                                (
                                    research_worker_execution_specs.c.tenant_key
                                    == research_worker_runs.c.tenant_key
                                )
                                & (
                                    research_worker_execution_specs.c.task_id
                                    == research_worker_runs.c.task_id
                                )
                                & (
                                    research_worker_execution_specs.c.work_item_id
                                    == research_worker_runs.c.work_item_id
                                ),
                            )
                        )
                        .where(
                            research_worker_runs.c.tenant_key == self._tenant_key,
                            research_worker_runs.c.task_id == request.task_id,
                            research_worker_runs.c.worker_run_id == request.request_id,
                        )
                        .with_for_update(of=research_work_items)
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise WorkerModelBudgetDenied("MODEL_BUDGET_BINDING_INVALID")
            try:
                spec = WorkerExecutionSpec.model_validate_json(row["spec_payload_json"])
            except (TypeError, ValueError, ValidationError):
                raise WorkerModelBudgetDenied("MODEL_BUDGET_BINDING_INVALID") from None
            if not (
                row["status"] == "running"
                and row["state"] == "running"
                and row["attempt"] == row["work_attempt"]
                and row["lease_owner"] is not None
                and row["lease_generation"] is not None
                and row["lease_live"] is True
                and row["input_hash"] == execution_spec_hash
                and row["payload_hash"] == execution_spec_hash
                and row["spec_hash"] == execution_spec_hash
                and spec.worker_input.model_budget == request.budget
                and tuple(sorted(spec.worker_input.allowed_source_ids, key=str))
                == request.input_source_ids
            ):
                raise WorkerModelBudgetDenied("MODEL_BUDGET_BINDING_INVALID")
            await self._store._locked_budget(session, request.task_id)
            frozen_bundle = await session.scalar(
                select(research_evidence_bundle_versions.c.evidence_bundle_version)
                .where(
                    research_evidence_bundle_versions.c.tenant_key == self._tenant_key,
                    research_evidence_bundle_versions.c.task_id == request.task_id,
                    research_evidence_bundle_versions.c.evidence_bundle_version
                    == row["evidence_bundle_version"],
                )
                .with_for_update()
            )
            if frozen_bundle is None:
                raise WorkerModelBudgetDenied("MODEL_BUDGET_BINDING_INVALID")
            bundle_sources = tuple(
                (
                    await session.scalars(
                        select(research_evidence_bundle_members.c.source_id)
                        .distinct()
                        .where(
                            research_evidence_bundle_members.c.tenant_key == self._tenant_key,
                            research_evidence_bundle_members.c.task_id == request.task_id,
                            research_evidence_bundle_members.c.evidence_bundle_version
                            == row["evidence_bundle_version"],
                        )
                        .order_by(research_evidence_bundle_members.c.source_id)
                    )
                ).all()
            )
            if not bundle_sources or tuple(sorted(bundle_sources, key=str)) != tuple(
                sorted(spec.worker_input.allowed_source_ids, key=str)
            ):
                raise WorkerModelBudgetDenied("MODEL_BUDGET_BINDING_INVALID")
            prior = await session.scalar(
                select(budget_reservations.c.reservation_id).where(
                    budget_reservations.c.tenant_key == self._tenant_key,
                    budget_reservations.c.task_id == request.task_id,
                    budget_reservations.c.work_item_id == row["work_item_id"],
                    budget_reservations.c.worker_run_id == request.request_id,
                    budget_reservations.c.execution_spec_hash == execution_spec_hash,
                )
            )
            if prior is not None:
                raise WorkerModelBudgetDenied("MODEL_BUDGET_ALREADY_RESERVED")
            bundle_binding = await session.scalar(
                select(research_bundle_budget_reservations.c.reservation_id).where(
                    research_bundle_budget_reservations.c.tenant_key == self._tenant_key,
                    research_bundle_budget_reservations.c.task_id == request.task_id,
                    research_bundle_budget_reservations.c.evidence_bundle_version
                    == row["evidence_bundle_version"],
                )
            )
            distinct_sources = len(bundle_sources)
            source_slots = 0 if bundle_binding is not None else distinct_sources
            reservation = await self._store._reserve_in_session(
                session,
                task_id=request.task_id,
                operation_key=f"worker-model:{request.request_id}",
                estimated_cost_usd=request.budget.max_cost_usd,
                source_slots=source_slots,
                worker_binding={
                    "work_item_id": row["work_item_id"],
                    "worker_run_id": request.request_id,
                    "attempt": row["attempt"],
                    "execution_spec_hash": execution_spec_hash,
                    "worker_model_policy_hash": row["worker_model_policy_hash"],
                    "evidence_bundle_version": row["evidence_bundle_version"],
                },
            )
            if isinstance(reservation, BudgetDenied):
                raise WorkerModelBudgetDenied("MODEL_BUDGET_EXCEEDED")
            if bundle_binding is None:
                await session.execute(
                    insert(research_bundle_budget_reservations).values(
                        tenant_key=self._tenant_key,
                        task_id=request.task_id,
                        evidence_bundle_version=row["evidence_bundle_version"],
                        reservation_id=reservation.reservation_id,
                        distinct_source_count=distinct_sources,
                    )
                )
            return reservation.reservation_id


async def settle_worker_model_reservation_in_session(
    session: AsyncSession,
    *,
    tenant_key: str,
    task_id: UUID,
    reservation_id: UUID,
    actual_cost_usd: Decimal,
) -> BudgetSnapshot:
    actual_cost_usd = require_numeric_24_12(actual_cost_usd)
    if actual_cost_usd < 0:
        raise ValueError("actual_cost_usd cannot be negative")
    budget_row = (
        await session.execute(
            select(research_budgets)
            .where(
                research_budgets.c.tenant_key == tenant_key,
                research_budgets.c.task_id == task_id,
            )
            .with_for_update()
        )
    ).one_or_none()
    if budget_row is None:
        raise BudgetNotFound("research budget was not found")
    reservation_row = (
        await session.execute(
            select(budget_reservations)
            .where(
                budget_reservations.c.tenant_key == tenant_key,
                budget_reservations.c.task_id == task_id,
                budget_reservations.c.reservation_id == reservation_id,
            )
            .with_for_update()
        )
    ).one_or_none()
    if reservation_row is None:
        raise BudgetNotFound("budget reservation was not found")
    reservation = _reservation(reservation_row)
    if reservation.status == "settled":
        if reservation.actual_cost_usd != actual_cost_usd:
            raise BudgetConflict(
                "settled reservation cannot be replayed with a different actual cost"
            )
        return _snapshot(budget_row)
    if actual_cost_usd > reservation.estimated_cost_usd:
        raise BudgetConflict("actual cost exceeds the worst-case reservation")
    await session.execute(
        update(budget_reservations)
        .where(
            budget_reservations.c.tenant_key == tenant_key,
            budget_reservations.c.task_id == task_id,
            budget_reservations.c.reservation_id == reservation_id,
        )
        .values(
            status="settled",
            actual_cost_usd=actual_cost_usd,
            settled_at=func.now(),
        )
    )
    await session.execute(
        update(research_budgets)
        .where(
            research_budgets.c.tenant_key == tenant_key,
            research_budgets.c.task_id == task_id,
        )
        .values(
            reserved_cost_usd=(
                research_budgets.c.reserved_cost_usd - reservation.estimated_cost_usd
            ),
            spent_cost_usd=(research_budgets.c.spent_cost_usd + actual_cost_usd),
            reserved_source_slots=(
                research_budgets.c.reserved_source_slots - reservation.source_slots
            ),
            consumed_source_slots=(
                research_budgets.c.consumed_source_slots + reservation.source_slots
            ),
        )
    )
    refreshed = (
        await session.execute(
            select(research_budgets).where(
                research_budgets.c.tenant_key == tenant_key,
                research_budgets.c.task_id == task_id,
            )
        )
    ).one()
    return _snapshot(refreshed)

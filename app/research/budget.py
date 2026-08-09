from decimal import Decimal
from typing import Annotated, Protocol
from uuid import UUID, uuid4

from pydantic import AfterValidator, Field
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr
from app.db.models.research import budget_reservations, research_budgets
from app.research.contracts import PositiveDecimal, require_numeric_24_12

NonNegativeDecimal = Annotated[
    Decimal,
    Field(ge=0, max_digits=24, decimal_places=12),
    AfterValidator(require_numeric_24_12),
]


class BudgetConflict(ValueError):
    """Raised when an idempotency key is reused with a different payload."""


class BudgetNotFound(LookupError):
    """Raised when a task has no durable PostgreSQL budget row."""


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
                        research_budgets.c.reserved_cost_usd
                        - reservation.estimated_cost_usd
                    ),
                    spent_cost_usd=(
                        research_budgets.c.spent_cost_usd + actual_cost_usd
                    ),
                    reserved_source_slots=(
                        research_budgets.c.reserved_source_slots
                        - reservation.source_slots
                    ),
                    consumed_source_slots=(
                        research_budgets.c.consumed_source_slots
                        + reservation.source_slots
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

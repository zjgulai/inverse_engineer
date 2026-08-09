from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID, uuid4

from pydantic import Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.contracts import ConnectorKind
from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.research import research_source_leases, research_work_items
from app.db.models.runtime import ResearchTask
from app.research.budget import (
    BudgetDenied,
    BudgetReservation,
    BudgetSnapshot,
    BudgetStore,
    PostgresBudgetStore,
)
from app.research.contracts import PositiveDecimal
from app.tasks.contracts import TaskState

_WORKER_DAG: list[list[str]] = [
    ["channel_radar", "voc_jtbd", "competitor_research", "content_analysis"],
    ["opportunity_scoring"],
    ["red_team"],
    ["adjudication"],
]

_EXECUTABLE_TASK_STATES: frozenset[str] = frozenset(
    {TaskState.QUEUED.value, TaskState.RUNNING.value}
)

_TERMINAL_WORK_ITEM_STATES: frozenset[str] = frozenset(
    {"succeeded", "failed_final", "skipped_cancelled"}
)


class OrchestratorError(RuntimeError):
    """Raised when the orchestrator cannot proceed with a dispatch."""


class DispatchResult(ContractModel):
    dispatched_work_items: int = Field(ge=0)
    budget_exhausted: bool = False
    task_not_runnable: bool = False
    wave_completed: bool = False


class ReconcileResult(ContractModel):
    action: str  # "advanced", "unchanged", "completed"
    dispatched_work_items: int = Field(ge=0)
    message: str = ""


class SourceLeaseRecord(ContractModel):
    source_lease_id: UUID
    task_id: UUID
    request_fingerprint: SHA256Hex
    lease_owner: NonEmptyStr


class SourceRequestFingerprint(ContractModel):
    connector_kind: ConnectorKind
    canonical_target: NonEmptyStr
    market: NonEmptyStr
    time_window: NonEmptyStr
    access_scope: NonEmptyStr

    @property
    def fingerprint(self) -> SHA256Hex:
        return _compute_fingerprint_hash(self)


class ResearchOrchestrator(Protocol):
    """Deterministic PostgreSQL-backed DAG orchestrator for Deep Research."""

    async def dispatch(self, task_id: UUID) -> DispatchResult: ...

    async def reconcile(self, task_id: UUID) -> ReconcileResult: ...

    async def ensure_source_lease(
        self,
        task_id: UUID,
        fingerprint: SourceRequestFingerprint,
        *,
        worker_id: str,
        worker_run_id: UUID | None = None,
    ) -> SourceLeaseRecord: ...

    async def reserve_budget(
        self,
        task_id: UUID,
        *,
        operation_key: str,
        estimated_cost_usd: PositiveDecimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied: ...

    async def settle_budget(
        self,
        reservation_id: UUID,
        actual_cost_usd: PositiveDecimal,
    ) -> BudgetSnapshot: ...


def _compute_fingerprint_hash(fp: SourceRequestFingerprint) -> str:
    canonical = json.dumps(
        {
            "connector_kind": fp.connector_kind.value,
            "canonical_target": fp.canonical_target,
            "market": fp.market,
            "time_window": fp.time_window,
            "access_scope": fp.access_scope,
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class PostgresResearchOrchestrator:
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
        self._budget_store: BudgetStore = PostgresBudgetStore(
            session_factory, tenant_key=tenant_key
        )

    async def dispatch(self, task_id: UUID) -> DispatchResult:
        async with self._session_factory() as session, session.begin():
            task = await self._lock_task(session, task_id)
            if task.state not in _EXECUTABLE_TASK_STATES:
                return DispatchResult(dispatched_work_items=0, task_not_runnable=True)

            existing = await self._work_item_summary(session, task_id)

            for wave in _WORKER_DAG:
                all_terminal = all(
                    self._is_terminal(existing.get(kind))
                    for kind in wave
                )
                if all_terminal:
                    continue

                existing_in_wave = {k for k in wave if k in existing}
                if existing_in_wave == set(wave):
                    return DispatchResult(dispatched_work_items=len(wave))

                budget_ok = await self._check_budget(session, task_id)
                if not budget_ok:
                    return DispatchResult(dispatched_work_items=0, budget_exhausted=True)

                dispatched = 0
                for kind in wave:
                    if kind in existing:
                        dispatched += 1
                        continue
                    created = await self._create_work_item(
                        session, task_id=task_id, work_kind=kind
                    )
                    if created:
                        dispatched += 1
                    else:
                        return DispatchResult(
                            dispatched_work_items=dispatched, budget_exhausted=True
                        )

                return DispatchResult(dispatched_work_items=dispatched)

            return DispatchResult(dispatched_work_items=0, wave_completed=True)

    async def reconcile(self, task_id: UUID) -> ReconcileResult:
        result = await self.dispatch(task_id)
        if result.task_not_runnable:
            return ReconcileResult(
                action="unchanged",
                dispatched_work_items=0,
                message="task is not in an executable state",
            )
        if result.budget_exhausted:
            return ReconcileResult(
                action="unchanged",
                dispatched_work_items=0,
                message="budget exhausted",
            )
        if result.dispatched_work_items > 0:
            return ReconcileResult(
                action="advanced",
                dispatched_work_items=result.dispatched_work_items,
                message=f"dispatched {result.dispatched_work_items} work items",
            )
        if result.wave_completed:
            return ReconcileResult(
                action="completed",
                dispatched_work_items=0,
                message="all waves complete",
            )
        return ReconcileResult(
            action="unchanged",
            dispatched_work_items=0,
            message="no changes",
        )

    async def ensure_source_lease(
        self,
        task_id: UUID,
        fingerprint: SourceRequestFingerprint,
        *,
        worker_id: str,
        worker_run_id: UUID | None = None,
    ) -> SourceLeaseRecord:
        fp_hash = fingerprint.fingerprint
        lease_id = uuid4()
        effective_wrid = worker_run_id or uuid4()
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            await session.execute(
                pg_insert(research_source_leases)
                .values(
                    tenant_key=self._tenant_key,
                    source_lease_id=lease_id,
                    task_id=task_id,
                    request_fingerprint=fp_hash,
                    worker_run_id=effective_wrid,
                    lease_owner=worker_id,
                    lease_expires_at=now.replace(hour=23, minute=59, second=59),
                    last_heartbeat_at=now,
                    created_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        research_source_leases.c.tenant_key,
                        research_source_leases.c.task_id,
                        research_source_leases.c.request_fingerprint,
                    ]
                )
            )
            row = await session.execute(
                select(research_source_leases)
                .where(
                    research_source_leases.c.tenant_key == self._tenant_key,
                    research_source_leases.c.task_id == task_id,
                    research_source_leases.c.request_fingerprint == fp_hash,
                )
            )
            existing = row.mappings().one()
            return SourceLeaseRecord(
                source_lease_id=UUID(str(existing["source_lease_id"])),
                task_id=task_id,
                request_fingerprint=fp_hash,
                lease_owner=str(existing["lease_owner"]),
            )

    async def reserve_budget(
        self,
        task_id: UUID,
        *,
        operation_key: str,
        estimated_cost_usd: PositiveDecimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied:
        return await self._budget_store.reserve(
            task_id,
            operation_key=operation_key,
            estimated_cost_usd=estimated_cost_usd,
            source_slots=source_slots,
        )

    async def settle_budget(
        self,
        reservation_id: UUID,
        actual_cost_usd: PositiveDecimal,
    ) -> BudgetSnapshot:
        return await self._budget_store.settle(
            reservation_id,
            actual_cost_usd=actual_cost_usd,
        )

    async def _lock_task(
        self, session: AsyncSession, task_id: UUID
    ) -> ResearchTask:
        task = (
            await session.execute(
                select(ResearchTask)
                .where(
                    ResearchTask.tenant_key == self._tenant_key,
                    ResearchTask.task_id == task_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if task is None:
            raise OrchestratorError("TASK_NOT_FOUND")
        return task

    async def _work_item_summary(
        self, session: AsyncSession, task_id: UUID
    ) -> dict[str, str | None]:
        rows = await session.execute(
            select(
                research_work_items.c.work_kind,
                research_work_items.c.state,
            ).where(
                research_work_items.c.tenant_key == self._tenant_key,
                research_work_items.c.task_id == task_id,
            )
        )
        result: dict[str, str | None] = {}
        for row in rows.mappings():
            existing_state = result.get(row["work_kind"])
            if existing_state is None or existing_state not in _TERMINAL_WORK_ITEM_STATES:
                result[row["work_kind"]] = row["state"]
        return result

    @staticmethod
    def _is_terminal(state: str | None) -> bool:
        return state is not None and state in _TERMINAL_WORK_ITEM_STATES

    async def _check_budget(
        self, session: AsyncSession, task_id: UUID
    ) -> bool:
        from decimal import Decimal as _Decimal

        from app.db.models.research import research_budgets

        row = (
            await session.execute(
                select(
                    research_budgets.c.max_cost_usd,
                    research_budgets.c.spent_cost_usd,
                    research_budgets.c.reserved_cost_usd,
                ).where(
                    research_budgets.c.tenant_key == self._tenant_key,
                    research_budgets.c.task_id == task_id,
                )
            )
        ).mappings().one_or_none()
        if row is None:
            return False
        max_cost = _Decimal(str(row["max_cost_usd"]))
        spent = _Decimal(str(row["spent_cost_usd"]))
        reserved = _Decimal(str(row["reserved_cost_usd"]))
        return (max_cost - spent - reserved) > 0

    async def _create_work_item(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        work_kind: str,
    ) -> bool:
        import hashlib as _hashlib

        work_item_id = uuid4()
        work_item_key = f"dr-{task_id}-{work_kind}"
        payload = json.dumps(
            {"task_id": str(task_id), "work_kind": work_kind, "wave": "deep_research"},
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        payload_hash = _hashlib.sha256(payload.encode()).hexdigest()

        await session.execute(
            pg_insert(research_work_items)
            .values(
                tenant_key=self._tenant_key,
                work_item_id=work_item_id,
                task_id=task_id,
                work_item_key=work_item_key,
                work_kind=work_kind,
                state="pending",
                payload_hash=payload_hash,
                attempt=1,
                max_attempts=3,
                created_at=func.now(),
                updated_at=func.now(),
            )
            .on_conflict_do_nothing(
                index_elements=[
                    research_work_items.c.tenant_key,
                    research_work_items.c.task_id,
                    research_work_items.c.work_item_key,
                ]
            )
        )
        return True

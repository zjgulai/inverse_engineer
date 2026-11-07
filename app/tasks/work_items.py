from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol, cast
from uuid import UUID, uuid4

from pydantic import Field
from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import Claim, ClaimEvidence
from app.db.models.research import (
    research_work_items,
    research_worker_execution_specs,
    research_worker_runs,
)
from app.db.models.runtime import OutboxEvent, ResearchTask, TaskStageRun
from app.tasks.contracts import TaskState
from app.tasks.repository import TaskRepository
from app.workers.contracts import (
    WorkerExecutionSpec,
    canonical_worker_execution_spec_hash,
)

_SHA256 = re.compile(r"[0-9a-f]{64}")
_EXECUTABLE_STATES = frozenset({"pending", "running", "failed_retryable"})
_RUNNABLE_TASK_STATES = frozenset({TaskState.QUEUED.value, TaskState.RUNNING.value})


class WorkItemState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED_RETRYABLE = "failed_retryable"
    FAILED_FINAL = "failed_final"
    SKIPPED_CANCELLED = "skipped_cancelled"


class WorkItemClaimStatus(StrEnum):
    ACQUIRED = "acquired"
    BUSY = "busy"
    SUCCEEDED = "succeeded"
    FAILED_FINAL = "failed_final"
    SKIPPED_CANCELLED = "skipped_cancelled"


class WorkItemRunOutcome(StrEnum):
    EXECUTED = "executed"
    DUPLICATE = "duplicate"
    BUSY = "busy"
    RETRYABLE_FAILURE = "retryable_failure"
    FINAL_FAILURE = "final_failure"
    SKIPPED_CANCELLED = "skipped_cancelled"


class WorkItemView(ContractModel):
    tenant_key: NonEmptyStr
    task_id: UUID
    work_item_id: UUID
    work_item_key: NonEmptyStr
    work_kind: NonEmptyStr
    state: WorkItemState
    payload_hash: SHA256Hex
    attempt: int = Field(ge=1)
    max_attempts: int = Field(ge=1)
    result_hash: SHA256Hex | None
    next_retry_at: AwareUTCDateTime | None


class WorkItemClaim(ContractModel):
    status: WorkItemClaimStatus
    tenant_key: NonEmptyStr
    task_id: UUID
    correlation_id: UUID
    work_item_id: UUID
    work_kind: NonEmptyStr
    payload_hash: SHA256Hex
    attempt: int = Field(ge=1)
    max_attempts: int = Field(ge=1)
    worker_run_id: UUID | None = None
    lease_owner: NonEmptyStr | None = None
    lease_generation: UUID | None
    lease_expires_at: AwareUTCDateTime | None
    deadline_at: AwareUTCDateTime | None
    cancel_requested: bool = False
    result_hash: SHA256Hex | None

    @property
    def acquired(self) -> bool:
        return self.status is WorkItemClaimStatus.ACQUIRED


class WorkItemHeartbeat(ContractModel):
    work_item_id: UUID
    attempt: int = Field(ge=1)
    lease_generation: UUID
    lease_expires_at: AwareUTCDateTime
    cancel_requested: bool


class WorkItemRunResult(ContractModel):
    outcome: WorkItemRunOutcome
    work_item_id: UUID
    task_id: UUID
    correlation_id: UUID
    attempt: int = Field(ge=1)
    result_hash: SHA256Hex | None
    safe_error_code: NonEmptyStr | None
    next_retry_at: AwareUTCDateTime | None


class WorkItemIdentityConflict(RuntimeError):
    pass


class WorkItemLeaseLost(RuntimeError):
    pass


class WorkItemNotFound(RuntimeError):
    pass


class RetryableWorkItemError(Exception):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class FinalWorkItemError(Exception):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class DurableOutputWriter(Protocol):
    async def __call__(self, session: AsyncSession) -> None: ...


@dataclass(frozen=True)
class PreparedWorkItemResult:
    """Business result plus writes that must commit with the fenced completion."""

    value: object
    persist_output: DurableOutputWriter
    expected_result_hash: str | None = None
    next_work_item_id: UUID | None = None

    def __post_init__(self) -> None:
        if (
            self.expected_result_hash is not None
            and _SHA256.fullmatch(self.expected_result_hash) is None
        ):
            raise ValueError("expected_result_hash must be lowercase SHA-256 hex")


def _hash_result(value: object) -> str:
    try:
        canonical = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as exc:
        raise FinalWorkItemError("WORK_ITEM_RESULT_NOT_SERIALIZABLE") from exc
    return hashlib.sha256(canonical.encode()).hexdigest()


def _view(row: RowMapping) -> WorkItemView:
    return WorkItemView(
        tenant_key=str(row["tenant_key"]),
        task_id=UUID(str(row["task_id"])),
        work_item_id=UUID(str(row["work_item_id"])),
        work_item_key=str(row["work_item_key"]),
        work_kind=str(row["work_kind"]),
        state=WorkItemState(str(row["state"])),
        payload_hash=str(row["payload_hash"]),
        attempt=int(str(row["attempt"])),
        max_attempts=int(str(row["max_attempts"])),
        result_hash=(str(row["result_hash"]) if row["result_hash"] is not None else None),
        next_retry_at=cast(datetime | None, row["next_retry_at"]),
    )


class WorkItemRepository:
    """PostgreSQL authority for fenced work-item execution and recovery."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
    ) -> None:
        self._session_factory = session_factory
        self._audit_service = audit_service
        self._task_repository = TaskRepository(session_factory, audit_service)

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        return self._session_factory

    async def create_once(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        work_item_key: str,
        work_kind: str,
        payload_hash: str,
        max_attempts: int,
        now: datetime,
        dispatch: bool = True,
        work_item_id: UUID | None = None,
    ) -> WorkItemView:
        if not tenant_key.strip() or not work_item_key.strip() or not work_kind.strip():
            raise ValueError("work-item identity fields are required")
        if _SHA256.fullmatch(payload_hash) is None:
            raise ValueError("payload_hash must be lowercase SHA-256 hex")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        async with self._session_factory() as session, session.begin():
            task = await self._lock_task(session, tenant_key, task_id)
            return await self.create_once_in_session(
                session,
                task=task,
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_key=work_item_key,
                work_kind=work_kind,
                payload_hash=payload_hash,
                max_attempts=max_attempts,
                now=now,
                dispatch=dispatch,
                work_item_id=work_item_id,
            )

    async def create_once_in_session(
        self,
        session: AsyncSession,
        *,
        task: ResearchTask,
        tenant_key: str,
        task_id: UUID,
        work_item_key: str,
        work_kind: str,
        payload_hash: str,
        max_attempts: int,
        now: datetime,
        dispatch: bool = True,
        work_item_id: UUID | None = None,
    ) -> WorkItemView:
        """Create one WorkItem inside a caller-owned locked task transaction."""

        if not tenant_key.strip() or not work_item_key.strip() or not work_kind.strip():
            raise ValueError("work-item identity fields are required")
        if _SHA256.fullmatch(payload_hash) is None:
            raise ValueError("payload_hash must be lowercase SHA-256 hex")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if task.tenant_key != tenant_key or task.task_id != task_id:
            raise WorkItemIdentityConflict("WORK_ITEM_TASK_LOCK_MISMATCH")
        if task.cancel_requested_at is not None or task.state not in _RUNNABLE_TASK_STATES:
            raise WorkItemIdentityConflict("TASK_NOT_EXECUTABLE")
        candidate_id = work_item_id or uuid4()
        await session.execute(
            pg_insert(research_work_items)
            .values(
                tenant_key=tenant_key,
                work_item_id=candidate_id,
                task_id=task_id,
                work_item_key=work_item_key,
                work_kind=work_kind,
                state=WorkItemState.PENDING.value,
                payload_hash=payload_hash,
                attempt=1,
                max_attempts=max_attempts,
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    research_work_items.c.tenant_key,
                    research_work_items.c.task_id,
                    research_work_items.c.work_item_key,
                ]
            )
        )
        row = await self._work_item_by_key(
            session,
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key=work_item_key,
            lock=True,
        )
        expected = (work_kind, payload_hash, max_attempts)
        actual = (
            str(row["work_kind"]),
            str(row["payload_hash"]),
            int(str(row["max_attempts"])),
        )
        if actual != expected or (
            work_item_id is not None and row["work_item_id"] != work_item_id
        ):
            raise WorkItemIdentityConflict("WORK_ITEM_IDEMPOTENCY_CONFLICT")
        if dispatch:
            await self._put_dispatch_once(session, task=task, row=row, available_at=now)
        return _view(row)

    async def dispatch_once_in_session(
        self,
        session: AsyncSession,
        *,
        task: ResearchTask,
        work_item_key: str,
        available_at: datetime,
    ) -> bool:
        """Create the logical dispatch after caller-owned same-session facts."""

        row = await self._work_item_by_key(
            session,
            tenant_key=task.tenant_key,
            task_id=task.task_id,
            work_item_key=work_item_key,
            lock=True,
        )
        return await self._put_dispatch_once(
            session,
            task=task,
            row=row,
            available_at=available_at,
        )

    async def get(self, work_item_id: UUID) -> WorkItemView:
        async with self._session_factory() as session:
            row = await self._resolve_item(session, work_item_id)
            return _view(row)

    async def load_worker_execution_spec(
        self,
        *,
        tenant_key: str,
        work_item_id: UUID,
    ) -> WorkerExecutionSpec:
        """Load the exact immutable spec bound to one WorkItem payload hash."""

        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(
                        research_work_items.c.task_id,
                        research_work_items.c.work_kind,
                        research_work_items.c.payload_hash,
                        research_worker_execution_specs.c.spec_payload_json,
                        research_worker_execution_specs.c.spec_hash,
                    )
                    .select_from(
                        research_work_items.join(
                            research_worker_execution_specs,
                            and_(
                                research_worker_execution_specs.c.tenant_key
                                == research_work_items.c.tenant_key,
                                research_worker_execution_specs.c.task_id
                                == research_work_items.c.task_id,
                                research_worker_execution_specs.c.work_item_id
                                == research_work_items.c.work_item_id,
                            ),
                        )
                    )
                    .where(
                        research_work_items.c.tenant_key == tenant_key,
                        research_work_items.c.work_item_id == work_item_id,
                    )
                )
            ).mappings().one_or_none()
        if row is None:
            raise WorkItemIdentityConflict("WORKER_EXECUTION_SPEC_NOT_FOUND")
        try:
            spec = WorkerExecutionSpec.model_validate_json(row["spec_payload_json"])
        except (TypeError, ValueError):
            raise WorkItemIdentityConflict("WORKER_EXECUTION_SPEC_INVALID") from None
        if (
            spec.task_id != row["task_id"]
            or spec.work_item_id != work_item_id
            or spec.work_kind != row["work_kind"]
            or canonical_worker_execution_spec_hash(spec) != row["spec_hash"]
            or row["payload_hash"] != row["spec_hash"]
        ):
            raise WorkItemIdentityConflict("WORKER_EXECUTION_SPEC_INVALID")
        return spec

    async def claim(
        self,
        *,
        work_item_id: UUID,
        worker_id: str,
        now: datetime,
        lease_duration: timedelta,
    ) -> WorkItemClaim:
        if not worker_id.strip():
            raise ValueError("worker_id is required")
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        async with self._session_factory() as session, session.begin():
            task, row = await self._lock_task_and_item(session, work_item_id)
            database_now = await self._database_now(session)
            state = WorkItemState(str(row["state"]))
            if state is WorkItemState.SUCCEEDED:
                return self._claim_result(task, row, WorkItemClaimStatus.SUCCEEDED)
            if state is WorkItemState.FAILED_FINAL:
                return self._claim_result(task, row, WorkItemClaimStatus.FAILED_FINAL)
            if state is WorkItemState.SKIPPED_CANCELLED:
                return self._claim_result(task, row, WorkItemClaimStatus.SKIPPED_CANCELLED)

            if task.cancel_requested_at is not None or task.state == TaskState.CANCELLED.value:
                if state is WorkItemState.RUNNING and self._lease_is_live(
                    row,
                    database_now,
                ):
                    return self._claim_result(
                        task,
                        row,
                        WorkItemClaimStatus.BUSY,
                        cancel_requested=True,
                    )
                row = await self._skip_cancelled_in_session(session, task, row, now)
                await self._finalize_cancelled_task_if_settled(session, task, now)
                return self._claim_result(
                    task,
                    row,
                    WorkItemClaimStatus.SKIPPED_CANCELLED,
                    cancel_requested=True,
                )
            if task.state not in _RUNNABLE_TASK_STATES:
                raise WorkItemIdentityConflict("TASK_NOT_EXECUTABLE")

            if task.deadline_at is not None and task.deadline_at <= now:
                row = await self._fail_final_in_session(
                    session,
                    task,
                    row,
                    now=now,
                    safe_error_code="TASK_DEADLINE_EXCEEDED",
                )
                return self._claim_result(task, row, WorkItemClaimStatus.FAILED_FINAL)

            if state is WorkItemState.RUNNING:
                if self._lease_is_live(row, database_now):
                    return self._claim_result(task, row, WorkItemClaimStatus.BUSY)
                if int(str(row["attempt"])) >= int(str(row["max_attempts"])):
                    row = await self._fail_final_in_session(
                        session,
                        task,
                        row,
                        now=now,
                        safe_error_code="WORK_ITEM_RETRIES_EXHAUSTED",
                    )
                    return self._claim_result(task, row, WorkItemClaimStatus.FAILED_FINAL)
                await self._close_worker_run(
                    session,
                    row,
                    status="failed",
                    output_hash=None,
                    now=now,
                )
                await session.execute(
                    update(research_work_items)
                    .where(
                        research_work_items.c.tenant_key == row["tenant_key"],
                        research_work_items.c.work_item_id == row["work_item_id"],
                        research_work_items.c.state == WorkItemState.RUNNING.value,
                        research_work_items.c.attempt == row["attempt"],
                        research_work_items.c.lease_generation == row["lease_generation"],
                    )
                    .values(
                        state=WorkItemState.FAILED_RETRYABLE.value,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                        finished_at=now,
                        next_retry_at=now,
                        dispatch_ready_at=now,
                        result_hash=None,
                        safe_error_code="WORK_ITEM_LEASE_EXPIRED",
                        updated_at=now,
                    )
                )
                row = await self._locked_item(session, row)
                state = WorkItemState.FAILED_RETRYABLE

            if state is WorkItemState.FAILED_RETRYABLE:
                next_retry_at = cast(datetime | None, row["next_retry_at"])
                if next_retry_at is None or next_retry_at > database_now:
                    return self._claim_result(task, row, WorkItemClaimStatus.BUSY)
                next_attempt = int(str(row["attempt"])) + 1
            else:
                dispatch_ready_at = cast(datetime | None, row["dispatch_ready_at"])
                if dispatch_ready_at is None or dispatch_ready_at > database_now:
                    return self._claim_result(task, row, WorkItemClaimStatus.BUSY)
                next_attempt = int(str(row["attempt"]))

            lease_generation = uuid4()
            lease_expires_at = now + lease_duration
            if task.deadline_at is not None:
                lease_expires_at = min(lease_expires_at, task.deadline_at)
            if lease_expires_at <= now:
                row = await self._fail_final_in_session(
                    session,
                    task,
                    row,
                    now=now,
                    safe_error_code="TASK_DEADLINE_EXCEEDED",
                )
                return self._claim_result(task, row, WorkItemClaimStatus.FAILED_FINAL)

            if task.state == TaskState.QUEUED.value:
                task_view = await self._task_repository.transition_in_session(
                    session,
                    tenant_key=task.tenant_key,
                    task_id=task.task_id,
                    expected_row_version=task.row_version,
                    target_state=TaskState.RUNNING,
                    now=now,
                    retry_delay=timedelta(0),
                )
                task.state = task_view.state.value
                task.row_version = task_view.row_version

            changed = (
                await session.execute(
                    update(research_work_items)
                    .where(
                        research_work_items.c.tenant_key == row["tenant_key"],
                        research_work_items.c.work_item_id == row["work_item_id"],
                        research_work_items.c.state == row["state"],
                        research_work_items.c.attempt == row["attempt"],
                    )
                    .values(
                        state=WorkItemState.RUNNING.value,
                        attempt=next_attempt,
                        lease_owner=worker_id,
                        lease_generation=lease_generation,
                        lease_expires_at=lease_expires_at,
                        last_heartbeat_at=now,
                        started_at=now,
                        finished_at=None,
                        next_retry_at=None,
                        dispatch_ready_at=None,
                        result_hash=None,
                        safe_error_code=None,
                        updated_at=now,
                    )
                    .returning(*research_work_items.c)
                )
            ).mappings().one_or_none()
            if changed is None:
                raise WorkItemLeaseLost("WORK_ITEM_CLAIM_CONFLICT")
            worker_run_id = uuid4()
            await session.execute(
                pg_insert(research_worker_runs).values(
                    tenant_key=changed["tenant_key"],
                    worker_run_id=worker_run_id,
                    task_id=changed["task_id"],
                    work_item_id=changed["work_item_id"],
                    worker_name=worker_id,
                    attempt=changed["attempt"],
                    status="running",
                    input_hash=changed["payload_hash"],
                    started_at=now,
                )
            )
            return self._claim_result(
                task,
                changed,
                WorkItemClaimStatus.ACQUIRED,
                worker_run_id=worker_run_id,
            )

    async def heartbeat(
        self,
        claim: WorkItemClaim,
        *,
        worker_id: str,
        now: datetime,
        lease_duration: timedelta,
    ) -> WorkItemHeartbeat:
        if not claim.acquired or claim.lease_generation is None:
            raise WorkItemLeaseLost("WORK_ITEM_NOT_ACQUIRED")
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        async with self._session_factory() as session, session.begin():
            task, row = await self._lock_task_and_item(session, claim.work_item_id)
            database_now = await self._database_now(session)
            self._assert_live_claim(
                row,
                claim,
                worker_id=worker_id,
                database_now=database_now,
            )
            lease_expires_at = now + lease_duration
            if task.deadline_at is not None:
                lease_expires_at = min(lease_expires_at, task.deadline_at)
            if lease_expires_at <= now:
                raise WorkItemLeaseLost("WORK_ITEM_DEADLINE_ELAPSED")
            changed = (
                await session.execute(
                    update(research_work_items)
                    .where(*self._claim_predicates(row, claim, worker_id))
                    .values(
                        last_heartbeat_at=now,
                        lease_expires_at=lease_expires_at,
                        updated_at=now,
                    )
                    .returning(research_work_items.c.work_item_id)
                )
            ).scalar_one_or_none()
            if changed is None:
                raise WorkItemLeaseLost("WORK_ITEM_LEASE_LOST")
            return WorkItemHeartbeat(
                work_item_id=claim.work_item_id,
                attempt=claim.attempt,
                lease_generation=claim.lease_generation,
                lease_expires_at=lease_expires_at,
                cancel_requested=task.cancel_requested_at is not None,
            )

    async def succeed(
        self,
        claim: WorkItemClaim,
        *,
        worker_id: str,
        result_hash: str,
        now: datetime,
        next_work_item_id: UUID | None = None,
        persist_output: DurableOutputWriter | None = None,
        expected_result_hash: str | None = None,
    ) -> WorkItemView:
        if _SHA256.fullmatch(result_hash) is None:
            raise ValueError("result_hash must be lowercase SHA-256 hex")
        if (
            expected_result_hash is not None
            and _SHA256.fullmatch(expected_result_hash) is None
        ):
            raise ValueError("expected_result_hash must be lowercase SHA-256 hex")
        async with self._session_factory() as session, session.begin():
            task, row = await self._lock_task_and_item(session, claim.work_item_id)
            if row["state"] == WorkItemState.SUCCEEDED.value:
                if row["result_hash"] != result_hash:
                    raise WorkItemIdentityConflict("WORK_ITEM_RESULT_CONFLICT")
                return _view(row)
            database_now = await self._database_now(session)
            self._assert_live_claim(
                row,
                claim,
                worker_id=worker_id,
                database_now=database_now,
            )
            if (
                expected_result_hash is not None
                and expected_result_hash != result_hash
            ):
                raise WorkItemIdentityConflict("WORK_ITEM_RESULT_HASH_CONFLICT")
            if persist_output is not None:
                await persist_output(session)
            changed = (
                await session.execute(
                    update(research_work_items)
                    .where(*self._claim_predicates(row, claim, worker_id))
                    .values(
                        state=WorkItemState.SUCCEEDED.value,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                        last_heartbeat_at=now,
                        finished_at=now,
                        next_retry_at=None,
                        dispatch_ready_at=None,
                        result_hash=result_hash,
                        safe_error_code=None,
                        updated_at=now,
                    )
                    .returning(*research_work_items.c)
                )
            ).mappings().one_or_none()
            if changed is None:
                raise WorkItemLeaseLost("WORK_ITEM_LEASE_LOST")
            await self._close_worker_run(
                session,
                changed,
                status="succeeded",
                output_hash=result_hash,
                now=now,
            )
            if task.cancel_requested_at is not None:
                await self._skip_eligible_for_task(session, task, now)
                await self._cancel_dispatches_for_task(session, task, now)
                await self._finalize_cancelled_task_if_settled(session, task, now)
            elif (
                next_work_item_id is not None
                and task.state in _RUNNABLE_TASK_STATES
            ):
                next_row = await self._lock_known_item(
                    session,
                    tenant_key=task.tenant_key,
                    task_id=task.task_id,
                    work_item_id=next_work_item_id,
                )
                if next_row["state"] == WorkItemState.PENDING.value:
                    await self._put_dispatch_once(
                        session,
                        task=task,
                        row=next_row,
                        available_at=now,
                    )
            has_final_failure = await session.scalar(
                select(
                    exists().where(
                        research_work_items.c.tenant_key == task.tenant_key,
                        research_work_items.c.task_id == task.task_id,
                        research_work_items.c.state
                        == WorkItemState.FAILED_FINAL.value,
                    )
                )
            )
            if has_final_failure:
                await self._route_exhausted_task(session, task, now)
            return _view(changed)

    async def fail(
        self,
        claim: WorkItemClaim,
        *,
        worker_id: str,
        now: datetime,
        retryable: bool,
        retry_delay: timedelta,
        safe_error_code: str,
    ) -> WorkItemView:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        if retry_delay < timedelta(0):
            raise ValueError("retry_delay cannot be negative")
        async with self._session_factory() as session, session.begin():
            task, row = await self._lock_task_and_item(session, claim.work_item_id)
            database_now = await self._database_now(session)
            self._assert_live_claim(
                row,
                claim,
                worker_id=worker_id,
                database_now=database_now,
            )
            if task.cancel_requested_at is not None:
                cancelled_row = await self._skip_cancelled_in_session(
                    session, task, row, now
                )
                await self._skip_eligible_for_task(session, task, now)
                await self._cancel_dispatches_for_task(session, task, now)
                await self._finalize_cancelled_task_if_settled(session, task, now)
                return _view(cancelled_row)

            task_is_runnable = task.state in _RUNNABLE_TASK_STATES
            can_retry = (
                retryable
                and task_is_runnable
                and claim.attempt < claim.max_attempts
            )
            next_retry_at = now + retry_delay if can_retry else None
            effective_error_code = (
                safe_error_code if task_is_runnable else "TASK_NOT_EXECUTABLE"
            )
            target_state = (
                WorkItemState.FAILED_RETRYABLE
                if can_retry
                else WorkItemState.FAILED_FINAL
            )
            failed_row = (
                await session.execute(
                    update(research_work_items)
                    .where(*self._claim_predicates(row, claim, worker_id))
                    .values(
                        state=target_state.value,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                        last_heartbeat_at=now,
                        finished_at=now,
                        next_retry_at=next_retry_at,
                        dispatch_ready_at=next_retry_at,
                        result_hash=None,
                        safe_error_code=effective_error_code,
                        updated_at=now,
                    )
                    .returning(*research_work_items.c)
                )
            ).mappings().one_or_none()
            if failed_row is None:
                raise WorkItemLeaseLost("WORK_ITEM_LEASE_LOST")
            await self._close_worker_run(
                session,
                failed_row,
                status="failed",
                output_hash=None,
                now=now,
            )
            if can_retry:
                await self._put_dispatch_once(
                    session,
                    task=task,
                    row=failed_row,
                    available_at=next_retry_at or now,
                    replay=True,
                    replay_cutoff=now,
                    replay_now=now,
                )
            else:
                await self._cancel_dispatch_for_item(session, failed_row, now)
                await self._route_exhausted_task(session, task, now)
            return _view(failed_row)

    async def recovery_candidates(
        self,
        *,
        now: datetime,
        minimum_dispatch_age: timedelta,
        limit: int,
        tenant_key: str | None = None,
    ) -> list[UUID]:
        dispatch = OutboxEvent.__table__.alias("dispatch")
        database_clock = func.statement_timestamp()
        cutoff = database_clock - minimum_dispatch_age
        async with self._session_factory() as session:
            statement = (
                select(research_work_items.c.work_item_id)
                .join(
                    ResearchTask,
                    (ResearchTask.tenant_key == research_work_items.c.tenant_key)
                    & (ResearchTask.task_id == research_work_items.c.task_id),
                )
                .outerjoin(
                    dispatch,
                    (dispatch.c.aggregate_type == "research_work_item")
                    & (
                        dispatch.c.aggregate_id
                        == func.cast(
                            research_work_items.c.work_item_id,
                            dispatch.c.aggregate_id.type,
                        )
                    )
                    & (dispatch.c.event_type == "research.work_item.dispatch"),
                )
                .where(
                    research_work_items.c.state.in_(_EXECUTABLE_STATES),
                    or_(
                        dispatch.c.outbox_event_id.is_(None),
                        dispatch.c.lease_expires_at.is_(None),
                        dispatch.c.lease_expires_at <= database_clock,
                    ),
                    or_(
                        and_(
                            ResearchTask.cancel_requested_at.is_not(None),
                            or_(
                                research_work_items.c.state
                                != WorkItemState.RUNNING.value,
                                research_work_items.c.lease_expires_at
                                <= database_clock,
                            ),
                        ),
                        (
                            (research_work_items.c.state == WorkItemState.RUNNING.value)
                            & (
                                research_work_items.c.lease_expires_at
                                <= database_clock
                            )
                        ),
                        (
                            research_work_items.c.state
                            == WorkItemState.FAILED_RETRYABLE.value
                        )
                        & (research_work_items.c.next_retry_at <= database_clock),
                        (
                            (research_work_items.c.state == WorkItemState.PENDING.value)
                            & research_work_items.c.dispatch_ready_at.is_not(None)
                            & (research_work_items.c.dispatch_ready_at <= database_clock)
                        ),
                        (
                            research_work_items.c.dispatch_ready_at.is_not(None)
                            & dispatch.c.outbox_event_id.is_(None)
                        ),
                        (
                            research_work_items.c.dispatch_ready_at.is_not(None)
                            & (dispatch.c.published_at <= cutoff)
                        ),
                    ),
                )
            )
            if tenant_key is not None:
                statement = statement.where(
                    research_work_items.c.tenant_key == tenant_key
                )
            rows = (
                await session.scalars(
                    statement
                    .order_by(
                        research_work_items.c.updated_at,
                        research_work_items.c.work_item_id,
                    )
                    .limit(limit)
                )
            ).all()
            return list(rows)

    async def recover_one(
        self,
        *,
        work_item_id: UUID,
        now: datetime,
        minimum_dispatch_age: timedelta,
    ) -> str:
        async with self._session_factory() as session, session.begin():
            task, row = await self._lock_task_and_item(session, work_item_id)
            database_now = await self._database_now(session)
            cutoff = database_now - minimum_dispatch_age
            state = WorkItemState(str(row["state"]))
            if state not in {
                WorkItemState.PENDING,
                WorkItemState.RUNNING,
                WorkItemState.FAILED_RETRYABLE,
            }:
                return "unchanged"
            if task.cancel_requested_at is not None or task.state == TaskState.CANCELLED.value:
                if state is WorkItemState.RUNNING and self._lease_is_live(
                    row,
                    database_now,
                ):
                    return "unchanged"
                await self._skip_cancelled_in_session(session, task, row, now)
                await self._cancel_dispatch_for_item(session, row, now)
                await self._finalize_cancelled_task_if_settled(session, task, now)
                return "skipped_cancelled"
            if task.state not in _RUNNABLE_TASK_STATES:
                await self._fail_final_in_session(
                    session,
                    task,
                    row,
                    now=now,
                    safe_error_code="TASK_NOT_EXECUTABLE",
                )
                return "failed_final"

            if state is WorkItemState.RUNNING:
                if self._lease_is_live(row, database_now):
                    return "unchanged"
                if int(str(row["attempt"])) >= int(str(row["max_attempts"])):
                    await self._fail_final_in_session(
                        session,
                        task,
                        row,
                        now=now,
                        safe_error_code="WORK_ITEM_RETRIES_EXHAUSTED",
                    )
                    return "failed_final"
                await self._close_worker_run(
                    session,
                    row,
                    status="failed",
                    output_hash=None,
                    now=now,
                )
                changed = (
                    await session.execute(
                        update(research_work_items)
                        .where(
                            research_work_items.c.tenant_key == row["tenant_key"],
                            research_work_items.c.work_item_id == row["work_item_id"],
                            research_work_items.c.state == WorkItemState.RUNNING.value,
                            research_work_items.c.lease_generation == row["lease_generation"],
                        )
                        .values(
                            state=WorkItemState.FAILED_RETRYABLE.value,
                            lease_owner=None,
                            lease_generation=None,
                            lease_expires_at=None,
                            finished_at=now,
                            next_retry_at=now,
                            dispatch_ready_at=now,
                            result_hash=None,
                            safe_error_code="WORK_ITEM_LEASE_EXPIRED",
                            updated_at=now,
                        )
                        .returning(*research_work_items.c)
                    )
                ).mappings().one()
                row = changed
            elif state is WorkItemState.FAILED_RETRYABLE:
                next_retry_at = cast(datetime | None, row["next_retry_at"])
                if next_retry_at is not None and next_retry_at > database_now:
                    return "unchanged"

            was_replayed = await self._put_dispatch_once(
                session,
                task=task,
                row=row,
                available_at=now,
                replay=True,
                replay_cutoff=cutoff,
                replay_now=database_now,
            )
            terminal_dispatch_error = await self._dispatch_terminal_error(
                session,
                task=task,
                row=row,
            )
            if terminal_dispatch_error is not None:
                await self._fail_final_in_session(
                    session,
                    task,
                    row,
                    now=now,
                    safe_error_code=terminal_dispatch_error,
                )
                return "failed_final"
            return "requeued" if was_replayed else "unchanged"

    @staticmethod
    def _lease_is_live(row: RowMapping, now: datetime) -> bool:
        expiry = cast(datetime | None, row["lease_expires_at"])
        return expiry is not None and expiry > now

    @staticmethod
    async def _database_now(session: AsyncSession) -> datetime:
        value = await session.scalar(select(func.statement_timestamp()))
        if not isinstance(value, datetime):
            raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")
        return value

    @staticmethod
    def _claim_result(
        task: ResearchTask,
        row: RowMapping,
        status: WorkItemClaimStatus,
        *,
        cancel_requested: bool | None = None,
        worker_run_id: UUID | None = None,
    ) -> WorkItemClaim:
        return WorkItemClaim(
            status=status,
            tenant_key=str(row["tenant_key"]),
            task_id=UUID(str(row["task_id"])),
            correlation_id=task.correlation_id,
            work_item_id=UUID(str(row["work_item_id"])),
            work_kind=str(row["work_kind"]),
            payload_hash=str(row["payload_hash"]),
            attempt=int(str(row["attempt"])),
            max_attempts=int(str(row["max_attempts"])),
            worker_run_id=worker_run_id,
            lease_owner=(
                str(row["lease_owner"])
                if row["lease_owner"] is not None
                else None
            ),
            lease_generation=cast(UUID | None, row["lease_generation"]),
            lease_expires_at=cast(datetime | None, row["lease_expires_at"]),
            deadline_at=task.deadline_at,
            cancel_requested=(
                task.cancel_requested_at is not None
                if cancel_requested is None
                else cancel_requested
            ),
            result_hash=(
                str(row["result_hash"]) if row["result_hash"] is not None else None
            ),
        )

    @staticmethod
    def _claim_predicates(
        row: RowMapping,
        claim: WorkItemClaim,
        worker_id: str,
    ) -> tuple[ColumnElement[bool], ...]:
        return (
            research_work_items.c.tenant_key == row["tenant_key"],
            research_work_items.c.task_id == row["task_id"],
            research_work_items.c.work_item_id == row["work_item_id"],
            research_work_items.c.state == WorkItemState.RUNNING.value,
            research_work_items.c.attempt == claim.attempt,
            research_work_items.c.lease_owner == worker_id,
            research_work_items.c.lease_generation == claim.lease_generation,
            research_work_items.c.lease_expires_at > func.statement_timestamp(),
        )

    @staticmethod
    def _assert_live_claim(
        row: RowMapping,
        claim: WorkItemClaim,
        *,
        worker_id: str,
        database_now: datetime,
    ) -> None:
        lease_expires_at = cast(datetime | None, row["lease_expires_at"])
        if (
            not claim.acquired
            or claim.lease_generation is None
            or row["state"] != WorkItemState.RUNNING.value
            or row["attempt"] != claim.attempt
            or row["lease_owner"] != worker_id
            or row["lease_generation"] != claim.lease_generation
            or lease_expires_at is None
            or lease_expires_at <= database_now
        ):
            raise WorkItemLeaseLost("WORK_ITEM_LEASE_LOST")

    async def _lock_task_and_item(
        self,
        session: AsyncSession,
        work_item_id: UUID,
    ) -> tuple[ResearchTask, RowMapping]:
        coordinates = await self._resolve_item(session, work_item_id)
        tenant_key = str(coordinates["tenant_key"])
        task_id = UUID(str(coordinates["task_id"]))
        task = await self._lock_task(session, tenant_key, task_id)
        row = await self._lock_known_item(
            session,
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_id=work_item_id,
        )
        return task, row

    @staticmethod
    async def _resolve_item(
        session: AsyncSession,
        work_item_id: UUID,
    ) -> RowMapping:
        row = (
            await session.execute(
                select(research_work_items).where(
                    research_work_items.c.work_item_id == work_item_id
                )
            )
        ).mappings().one_or_none()
        if row is None:
            raise WorkItemNotFound("WORK_ITEM_NOT_FOUND")
        return row

    @staticmethod
    async def _lock_task(
        session: AsyncSession,
        tenant_key: str,
        task_id: UUID,
    ) -> ResearchTask:
        task = (
            await session.execute(
                select(ResearchTask)
                .where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id == task_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if task is None:
            raise WorkItemNotFound("TASK_NOT_FOUND")
        return task

    @staticmethod
    async def _lock_known_item(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        work_item_id: UUID,
    ) -> RowMapping:
        row = (
            await session.execute(
                select(research_work_items)
                .where(
                    research_work_items.c.tenant_key == tenant_key,
                    research_work_items.c.task_id == task_id,
                    research_work_items.c.work_item_id == work_item_id,
                )
                .with_for_update()
            )
        ).mappings().one_or_none()
        if row is None:
            raise WorkItemNotFound("WORK_ITEM_NOT_FOUND")
        return row

    @staticmethod
    async def _work_item_by_key(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        work_item_key: str,
        lock: bool,
    ) -> RowMapping:
        statement = select(research_work_items).where(
            research_work_items.c.tenant_key == tenant_key,
            research_work_items.c.task_id == task_id,
            research_work_items.c.work_item_key == work_item_key,
        )
        if lock:
            statement = statement.with_for_update()
        row = (await session.execute(statement)).mappings().one_or_none()
        if row is None:
            raise WorkItemNotFound("WORK_ITEM_NOT_FOUND")
        return row

    @staticmethod
    async def _locked_item(
        session: AsyncSession,
        coordinates: RowMapping,
    ) -> RowMapping:
        return await WorkItemRepository._lock_known_item(
            session,
            tenant_key=str(coordinates["tenant_key"]),
            task_id=UUID(str(coordinates["task_id"])),
            work_item_id=UUID(str(coordinates["work_item_id"])),
        )

    async def _put_dispatch_once(
        self,
        session: AsyncSession,
        *,
        task: ResearchTask,
        row: RowMapping,
        available_at: datetime,
        replay: bool = False,
        replay_cutoff: datetime | None = None,
        replay_now: datetime | None = None,
    ) -> bool:
        work_item_id = UUID(str(row["work_item_id"]))
        idempotency_key = f"research.work_item.dispatch:{work_item_id}"
        await session.execute(
            pg_insert(OutboxEvent)
            .values(
                tenant_key=task.tenant_key,
                outbox_event_id=uuid4(),
                correlation_id=task.correlation_id,
                aggregate_type="research_work_item",
                aggregate_id=str(work_item_id),
                event_type="research.work_item.dispatch",
                idempotency_key=idempotency_key,
                payload={},
                available_at=available_at,
            )
            .on_conflict_do_nothing(
                index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
            )
        )
        event = (
            await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_key == task.tenant_key,
                    OutboxEvent.idempotency_key == idempotency_key,
                )
                .with_for_update()
            )
        ).scalar_one()
        if (
            event.aggregate_type != "research_work_item"
            or event.aggregate_id != str(work_item_id)
            or event.event_type != "research.work_item.dispatch"
            or event.payload != {}
            or event.correlation_id != task.correlation_id
        ):
            raise WorkItemIdentityConflict("WORK_ITEM_OUTBOX_CONFLICT")
        if event.cancelled_at is not None or event.dead_lettered_at is not None:
            return False
        if replay and replay_now is None:
            raise ValueError("replay_now is required for a replay")
        if (
            replay
            and event.lease_expires_at is not None
            and replay_now is not None
            and event.lease_expires_at > replay_now
        ):
            return False
        await session.execute(
            update(research_work_items)
            .where(
                research_work_items.c.tenant_key == row["tenant_key"],
                research_work_items.c.work_item_id == row["work_item_id"],
                research_work_items.c.state.in_(
                    (
                        WorkItemState.PENDING.value,
                        WorkItemState.FAILED_RETRYABLE.value,
                    )
                ),
            )
            .values(
                dispatch_ready_at=(
                    available_at
                    if row["state"] == WorkItemState.PENDING.value
                    else row["next_retry_at"]
                ),
                updated_at=available_at,
            )
        )
        if not replay:
            if event.published_at is None and event.available_at > available_at:
                event.available_at = available_at
            return True
        should_replay = event.published_at is None
        if replay_cutoff is not None and event.published_at is not None:
            should_replay = event.published_at <= replay_cutoff
        if not should_replay:
            return False
        if event.publish_attempts >= event.max_publish_attempts:
            event.dead_lettered_at = available_at
            event.last_error_code = "OUTBOX_REPLAY_EXHAUSTED"
            event.lease_owner = None
            event.lease_generation = None
            event.lease_expires_at = None
            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=task.tenant_key,
                    correlation_id=task.correlation_id,
                    actor_principal_id=None,
                    action="outbox.dead_lettered",
                    object_type="outbox_event",
                    object_id=str(event.outbox_event_id),
                    task_id=task.task_id,
                    session_id=task.session_id,
                    model_run_id=None,
                    prompt_template_version=None,
                    input_source_ids=(),
                    parameters_summary_hash=None,
                    result_hash=None,
                    occurred_at=available_at,
                    outcome=AuditOutcome.FAILURE,
                    safe_error_code="OUTBOX_REPLAY_EXHAUSTED",
                ),
            )
            return False
        event.published_at = None
        event.available_at = available_at
        event.lease_owner = None
        event.lease_generation = None
        event.lease_expires_at = None
        return True

    @staticmethod
    async def _dispatch_terminal_error(
        session: AsyncSession,
        *,
        task: ResearchTask,
        row: RowMapping,
    ) -> str | None:
        event = (
            await session.execute(
                select(OutboxEvent).where(
                    OutboxEvent.tenant_key == task.tenant_key,
                    OutboxEvent.idempotency_key
                    == f"research.work_item.dispatch:{row['work_item_id']}",
                )
            )
        ).scalar_one_or_none()
        if event is None:
            return None
        if event.dead_lettered_at is not None:
            return "OUTBOX_REPLAY_EXHAUSTED"
        if event.cancelled_at is not None:
            return "OUTBOX_DISPATCH_CANCELLED"
        return None

    @staticmethod
    async def _cancel_dispatch_for_item(
        session: AsyncSession,
        row: RowMapping,
        now: datetime,
    ) -> None:
        await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.tenant_key == row["tenant_key"],
                OutboxEvent.aggregate_type == "research_work_item",
                OutboxEvent.aggregate_id == str(row["work_item_id"]),
                OutboxEvent.event_type == "research.work_item.dispatch",
                OutboxEvent.cancelled_at.is_(None),
            )
            .values(
                cancelled_at=now,
                lease_owner=None,
                lease_generation=None,
                lease_expires_at=None,
            )
        )

    async def _cancel_dispatches_for_task(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> None:
        ids = select(
            func.cast(research_work_items.c.work_item_id, OutboxEvent.aggregate_id.type)
        ).where(
            research_work_items.c.tenant_key == task.tenant_key,
            research_work_items.c.task_id == task.task_id,
            research_work_items.c.state.in_(
                (WorkItemState.PENDING.value, WorkItemState.SKIPPED_CANCELLED.value)
            ),
        )
        await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.tenant_key == task.tenant_key,
                OutboxEvent.aggregate_type == "research_work_item",
                OutboxEvent.event_type == "research.work_item.dispatch",
                OutboxEvent.aggregate_id.in_(ids),
                OutboxEvent.cancelled_at.is_(None),
            )
            .values(
                cancelled_at=now,
                lease_owner=None,
                lease_generation=None,
                lease_expires_at=None,
            )
        )

    async def _skip_cancelled_in_session(
        self,
        session: AsyncSession,
        task: ResearchTask,
        row: RowMapping,
        now: datetime,
    ) -> RowMapping:
        if row["state"] == WorkItemState.RUNNING.value:
            await self._close_worker_run(
                session,
                row,
                status="cancelled",
                output_hash=None,
                now=now,
            )
        changed = (
            await session.execute(
                update(research_work_items)
                .where(
                    research_work_items.c.tenant_key == row["tenant_key"],
                    research_work_items.c.work_item_id == row["work_item_id"],
                    research_work_items.c.state.in_(_EXECUTABLE_STATES),
                )
                .values(
                    state=WorkItemState.SKIPPED_CANCELLED.value,
                    lease_owner=None,
                    lease_generation=None,
                    lease_expires_at=None,
                    finished_at=now,
                    next_retry_at=None,
                    dispatch_ready_at=None,
                    result_hash=None,
                    safe_error_code="TASK_CANCELLED",
                    updated_at=now,
                )
                .returning(*research_work_items.c)
            )
        ).mappings().one_or_none()
        if changed is None:
            return await self._locked_item(session, row)
        await self._cancel_dispatch_for_item(session, changed, now)
        return changed

    async def _skip_eligible_for_task(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> None:
        rows = (
            await session.execute(
                select(research_work_items)
                .where(
                    research_work_items.c.tenant_key == task.tenant_key,
                    research_work_items.c.task_id == task.task_id,
                    research_work_items.c.state.in_(
                        (
                            WorkItemState.PENDING.value,
                            WorkItemState.FAILED_RETRYABLE.value,
                        )
                    ),
                )
                .order_by(research_work_items.c.work_item_id)
                .with_for_update()
            )
        ).mappings().all()
        for row in rows:
            await self._skip_cancelled_in_session(session, task, row, now)

    async def _fail_final_in_session(
        self,
        session: AsyncSession,
        task: ResearchTask,
        row: RowMapping,
        *,
        now: datetime,
        safe_error_code: str,
    ) -> RowMapping:
        if row["state"] == WorkItemState.RUNNING.value:
            await self._close_worker_run(
                session,
                row,
                status="failed",
                output_hash=None,
                now=now,
            )
        changed = (
            await session.execute(
                update(research_work_items)
                .where(
                    research_work_items.c.tenant_key == row["tenant_key"],
                    research_work_items.c.work_item_id == row["work_item_id"],
                    research_work_items.c.state.in_(_EXECUTABLE_STATES),
                )
                .values(
                    state=WorkItemState.FAILED_FINAL.value,
                    lease_owner=None,
                    lease_generation=None,
                    lease_expires_at=None,
                    finished_at=now,
                    next_retry_at=None,
                    dispatch_ready_at=None,
                    result_hash=None,
                    safe_error_code=safe_error_code,
                    updated_at=now,
                )
                .returning(*research_work_items.c)
            )
        ).mappings().one_or_none()
        if changed is None:
            return await self._locked_item(session, row)
        await self._cancel_dispatch_for_item(session, changed, now)
        await self._route_exhausted_task(session, task, now)
        return changed

    async def _route_exhausted_task(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> None:
        if task.state in {
            TaskState.COMPLETED.value,
            TaskState.PARTIAL.value,
            TaskState.FAILED_FINAL.value,
            TaskState.CANCELLED.value,
            TaskState.STALE.value,
        }:
            return
        remaining = await session.scalar(
            select(func.count())
            .select_from(research_work_items)
            .where(
                research_work_items.c.tenant_key == task.tenant_key,
                research_work_items.c.task_id == task.task_id,
                research_work_items.c.state.in_(_EXECUTABLE_STATES),
            )
        )
        active_stages = await session.scalar(
            select(func.count())
            .select_from(TaskStageRun)
            .where(
                TaskStageRun.tenant_key == task.tenant_key,
                TaskStageRun.task_id == task.task_id,
                (
                    TaskStageRun.state.in_(("pending", "running"))
                    | (
                        (TaskStageRun.state == "failed")
                        & TaskStageRun.retryable.is_(True)
                    )
                ),
            )
        )
        if remaining or active_stages:
            return
        publishable = await session.scalar(
            select(
                exists().where(
                    Claim.tenant_key == task.tenant_key,
                    Claim.task_id == task.task_id,
                    Claim.validation_state == "supported",
                    ClaimEvidence.tenant_key == Claim.tenant_key,
                    ClaimEvidence.claim_id == Claim.claim_id,
                    ClaimEvidence.relation == "supports",
                    ClaimEvidence.entailment_verified.is_(True),
                    ClaimEvidence.evidence_valid.is_(True),
                )
            )
        )
        partial_eligible_states = {
            TaskState.RUNNING.value,
            TaskState.VERIFYING.value,
            TaskState.FAILED_RETRYABLE.value,
        }
        target = (
            TaskState.PARTIAL
            if publishable and task.state in partial_eligible_states
            else TaskState.FAILED_FINAL
        )
        changed = await self._task_repository.transition_in_session(
            session,
            tenant_key=task.tenant_key,
            task_id=task.task_id,
            expected_row_version=task.row_version,
            target_state=target,
            now=now,
            retry_delay=timedelta(0),
        )
        task.state = changed.state.value
        task.row_version = changed.row_version

    async def _finalize_cancelled_task_if_settled(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> None:
        if task.state == TaskState.CANCELLED.value:
            return
        remaining = await session.scalar(
            select(func.count())
            .select_from(research_work_items)
            .where(
                research_work_items.c.tenant_key == task.tenant_key,
                research_work_items.c.task_id == task.task_id,
                research_work_items.c.state.in_(_EXECUTABLE_STATES),
            )
        )
        active_stages = await session.scalar(
            select(func.count())
            .select_from(TaskStageRun)
            .where(
                TaskStageRun.tenant_key == task.tenant_key,
                TaskStageRun.task_id == task.task_id,
                (
                    TaskStageRun.state.in_(("pending", "running"))
                    | (
                        (TaskStageRun.state == "failed")
                        & TaskStageRun.retryable.is_(True)
                    )
                ),
            )
        )
        if remaining or active_stages:
            return
        changed = await self._task_repository.transition_in_session(
            session,
            tenant_key=task.tenant_key,
            task_id=task.task_id,
            expected_row_version=task.row_version,
            target_state=TaskState.CANCELLED,
            now=now,
            retry_delay=timedelta(0),
        )
        task.state = changed.state.value
        task.row_version = changed.row_version

    @staticmethod
    async def _close_worker_run(
        session: AsyncSession,
        row: RowMapping,
        *,
        status: str,
        output_hash: str | None,
        now: datetime,
    ) -> None:
        await session.execute(
            update(research_worker_runs)
            .where(
                research_worker_runs.c.tenant_key == row["tenant_key"],
                research_worker_runs.c.task_id == row["task_id"],
                research_worker_runs.c.work_item_id == row["work_item_id"],
                research_worker_runs.c.attempt == row["attempt"],
                research_worker_runs.c.status == "running",
            )
            .values(status=status, output_hash=output_hash, finished_at=now)
        )


class WorkItemRunner:
    def __init__(
        self,
        repository: WorkItemRepository,
        *,
        lease_duration: timedelta,
        retry_delay: Callable[[int], timedelta] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        self._repository = repository
        self._lease_duration = lease_duration
        self._retry_delay = retry_delay or (
            lambda attempt: timedelta(seconds=min(60, 5 * 2 ** (attempt - 1)))
        )
        self._clock = clock or (lambda: datetime.now(UTC))

    async def run(
        self,
        *,
        work_item_id: UUID,
        worker_id: str,
        now: datetime,
        execute: Callable[[WorkItemClaim], Awaitable[object]],
        next_work_item_id: UUID | None = None,
        persist_output: DurableOutputWriter | None = None,
    ) -> WorkItemRunResult:
        claim = await self._repository.claim(
            work_item_id=work_item_id,
            worker_id=worker_id,
            now=now,
            lease_duration=self._lease_duration,
        )
        terminal = self._terminal_result(claim)
        if terminal is not None:
            return terminal
        effective_persist_output = persist_output
        effective_next_work_item_id = next_work_item_id
        effective_expected_result_hash: str | None = None
        try:
            executed = await execute(claim)
            if isinstance(executed, PreparedWorkItemResult):
                if persist_output is not None or next_work_item_id is not None:
                    raise FinalWorkItemError("WORK_ITEM_RESULT_CONTRACT_CONFLICT")
                result_value = executed.value
                effective_persist_output = executed.persist_output
                effective_next_work_item_id = executed.next_work_item_id
                effective_expected_result_hash = executed.expected_result_hash
            else:
                result_value = executed
            result_hash = _hash_result(result_value)
        except RetryableWorkItemError as exc:
            completed_at = max(now, self._clock())
            failed = await self._repository.fail(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=True,
                retry_delay=self._retry_delay(claim.attempt),
                safe_error_code=exc.safe_error_code,
            )
            return self._failure_result(claim, failed, exc.safe_error_code)
        except FinalWorkItemError as exc:
            completed_at = max(now, self._clock())
            failed = await self._repository.fail(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=False,
                retry_delay=timedelta(0),
                safe_error_code=exc.safe_error_code,
            )
            return self._failure_result(claim, failed, exc.safe_error_code)
        except Exception:
            completed_at = max(now, self._clock())
            failed = await self._repository.fail(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=True,
                retry_delay=self._retry_delay(claim.attempt),
                safe_error_code="WORK_ITEM_EXECUTION_FAILED",
            )
            return self._failure_result(claim, failed, "WORK_ITEM_EXECUTION_FAILED")
        completed_at = max(now, self._clock())
        finished = await self._repository.succeed(
            claim,
            worker_id=worker_id,
            result_hash=result_hash,
            now=completed_at,
            next_work_item_id=effective_next_work_item_id,
            persist_output=effective_persist_output,
            expected_result_hash=effective_expected_result_hash,
        )
        return WorkItemRunResult(
            outcome=WorkItemRunOutcome.EXECUTED,
            work_item_id=claim.work_item_id,
            task_id=claim.task_id,
            correlation_id=claim.correlation_id,
            attempt=claim.attempt,
            result_hash=finished.result_hash,
            safe_error_code=None,
            next_retry_at=None,
        )

    @staticmethod
    def _terminal_result(claim: WorkItemClaim) -> WorkItemRunResult | None:
        outcomes = {
            WorkItemClaimStatus.BUSY: WorkItemRunOutcome.BUSY,
            WorkItemClaimStatus.SUCCEEDED: WorkItemRunOutcome.DUPLICATE,
            WorkItemClaimStatus.FAILED_FINAL: WorkItemRunOutcome.FINAL_FAILURE,
            WorkItemClaimStatus.SKIPPED_CANCELLED: WorkItemRunOutcome.SKIPPED_CANCELLED,
        }
        outcome = outcomes.get(claim.status)
        if outcome is None:
            return None
        return WorkItemRunResult(
            outcome=outcome,
            work_item_id=claim.work_item_id,
            task_id=claim.task_id,
            correlation_id=claim.correlation_id,
            attempt=claim.attempt,
            result_hash=claim.result_hash,
            safe_error_code=None,
            next_retry_at=None,
        )

    @staticmethod
    def _failure_result(
        claim: WorkItemClaim,
        failed: WorkItemView,
        safe_error_code: str,
    ) -> WorkItemRunResult:
        outcome = (
            WorkItemRunOutcome.RETRYABLE_FAILURE
            if failed.state is WorkItemState.FAILED_RETRYABLE
            else WorkItemRunOutcome.FINAL_FAILURE
        )
        return WorkItemRunResult(
            outcome=outcome,
            work_item_id=claim.work_item_id,
            task_id=claim.task_id,
            correlation_id=claim.correlation_id,
            attempt=claim.attempt,
            result_hash=None,
            safe_error_code=safe_error_code,
            next_retry_at=failed.next_retry_at,
        )

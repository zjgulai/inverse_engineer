import json
import re
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import exists, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import InvalidTransition, ResourceNotFound
from app.db.models.evidence import Claim, ClaimEvidence
from app.db.models.reports import Report
from app.db.models.research import research_work_items
from app.db.models.runtime import OutboxEvent, ResearchTask, Session, TaskStageRun
from app.tasks.contracts import (
    ResearchTaskView,
    TaskKind,
    TaskStage,
    TaskStageDispatch,
    TaskStageView,
    TaskState,
)
from app.tasks.stages import StageClaim, StageClaimStatus, StageOutputWriter
from app.tasks.state_machine import (
    request_cancellation,
    stage_is_executable,
    transition_task_state,
)

StageFinalState = Literal["succeeded", "failed", "cancelled"]
_ACTIVE_STAGE_STATES = frozenset({"pending", "running"})
_ACTIVE_WORK_ITEM_STATES = frozenset(
    {"pending", "running", "failed_retryable"}
)
_TERMINAL_TASK_STATES = frozenset(
    {
        TaskState.COMPLETED.value,
        TaskState.CANCELLED.value,
        TaskState.PARTIAL.value,
        TaskState.FAILED_FINAL.value,
        TaskState.STALE.value,
    }
)
def _not_found() -> ResourceNotFound:
    return ResourceNotFound(audit_context_id=uuid4())


def _conflict() -> InvalidTransition:
    return InvalidTransition(audit_context_id=uuid4())


def _task_view(row: ResearchTask) -> ResearchTaskView:
    return ResearchTaskView(
        task_id=row.task_id,
        tenant_key=row.tenant_key,
        session_id=row.session_id,
        ingress_event_key=row.ingress_event_key,
        task_kind=TaskKind(row.task_kind),
        state=TaskState(row.state),
        row_version=row.row_version,
        retry_count=row.retry_count,
        max_retries=row.max_retries,
        next_retry_at=row.next_retry_at,
        deadline_at=row.deadline_at,
        cancel_requested_at=row.cancel_requested_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _stage_view(row: TaskStageRun) -> TaskStageView:
    return TaskStageView(
        task_id=row.task_id,
        stage_name=TaskStage(row.stage_name),
        stage_revision=row.stage_revision,
        attempt=row.attempt,
        state=row.state,
        retryable=row.retryable,
        cancel_requested_at=row.cancel_requested_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
    )


class TaskRepository:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
        *,
        stage_retry_delay: Callable[[int], timedelta] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._audit_service = audit_service
        self._stage_retry_delay = stage_retry_delay or (
            lambda _attempt: timedelta(seconds=30)
        )

    async def resolve_stage_run(self, stage_run_id: UUID) -> TaskStageDispatch:
        """Resolve an opaque globally unique delivery ID from PostgreSQL."""

        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(TaskStageRun, ResearchTask.correlation_id)
                    .join(
                        ResearchTask,
                        (ResearchTask.tenant_key == TaskStageRun.tenant_key)
                        & (ResearchTask.task_id == TaskStageRun.task_id),
                    )
                    .where(TaskStageRun.stage_run_id == stage_run_id)
                )
            ).one_or_none()
            if row is None:
                raise _not_found()
            stage = row[0]
            return TaskStageDispatch(
                stage_run_id=stage.stage_run_id,
                tenant_key=stage.tenant_key,
                task_id=stage.task_id,
                correlation_id=row[1],
                stage_name=TaskStage(stage.stage_name),
                stage_revision=stage.stage_revision,
            )

    async def finalize_dead_lettered_stage_dispatch(
        self,
        *,
        stage_run_id: UUID,
        now: datetime,
        safe_error_code: str = "STAGE_DISPATCH_EXHAUSTED",
    ) -> bool:
        """Converge a dead-lettered stage dispatch and its parent task."""

        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        async with self._session_factory() as session, session.begin():
            coordinates = (
                await session.execute(
                    select(
                        TaskStageRun.tenant_key,
                        TaskStageRun.task_id,
                    ).where(TaskStageRun.stage_run_id == stage_run_id)
                )
            ).one_or_none()
            if coordinates is None:
                return False
            task = (
                await session.execute(
                    select(ResearchTask)
                    .where(
                        ResearchTask.tenant_key == coordinates.tenant_key,
                        ResearchTask.task_id == coordinates.task_id,
                    )
                    .with_for_update()
                )
            ).scalar_one()
            stage = (
                await session.execute(
                    select(TaskStageRun)
                    .where(TaskStageRun.stage_run_id == stage_run_id)
                    .with_for_update()
                )
            ).scalar_one()
            event = (
                await session.execute(
                    select(OutboxEvent)
                    .where(
                        OutboxEvent.tenant_key == stage.tenant_key,
                        OutboxEvent.aggregate_type == "task_stage_run",
                        OutboxEvent.aggregate_id == str(stage_run_id),
                        OutboxEvent.event_type == "task.stage.dispatch",
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if (
                event is None
                or event.dead_lettered_at is None
                or event.cancelled_at is not None
                or stage.state in {"succeeded", "cancelled"}
            ):
                return False
            stage_changed = not (
                stage.state == "failed" and not stage.retryable
            )
            if stage_changed:
                stage.state = "failed"
                stage.retryable = False
                stage.finished_at = now
                stage.result_hash = None
                stage.safe_error_code = safe_error_code
                stage.lease_owner = None
                stage.lease_generation = None
                stage.lease_expires_at = None
                stage.next_retry_at = None
            task_changed = await self._route_final_stage_failure(
                session,
                task,
                now,
            )
            return stage_changed or task_changed

    async def enqueue_stage(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        now: datetime,
    ) -> UUID:
        async with self._session_factory() as session, session.begin():
            return await self.enqueue_stage_in_session(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                stage_name=stage_name,
                stage_revision=stage_revision,
                now=now,
            )

    async def create_once(
        self,
        *,
        tenant_key: str,
        session_id: UUID,
        ingress_event_key: str,
        task_kind: TaskKind,
        max_retries: int,
        deadline_at: datetime | None,
        correlation_id: UUID | None = None,
    ) -> ResearchTaskView:
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        async with self._session_factory() as session, session.begin():
            session_exists = await session.scalar(
                select(Session.session_id).where(
                    Session.tenant_key == tenant_key,
                    Session.session_id == session_id,
                )
            )
            if session_exists is None:
                raise _not_found()
            await session.execute(
                pg_insert(ResearchTask)
                .values(
                    tenant_key=tenant_key,
                    task_id=uuid4(),
                    correlation_id=correlation_id or uuid4(),
                    session_id=session_id,
                    ingress_event_key=ingress_event_key,
                    task_kind=task_kind.value,
                    state=TaskState.RECEIVED.value,
                    max_retries=max_retries,
                    deadline_at=deadline_at,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        ResearchTask.tenant_key,
                        ResearchTask.ingress_event_key,
                        ResearchTask.task_kind,
                    ]
                )
            )
            row = (
                await session.execute(
                    select(ResearchTask).where(
                        ResearchTask.tenant_key == tenant_key,
                        ResearchTask.ingress_event_key == ingress_event_key,
                        ResearchTask.task_kind == task_kind.value,
                    )
                )
            ).scalar_one()
            return _task_view(row)

    async def transition(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_row_version: int,
        target_state: TaskState,
        now: datetime,
        retry_delay: timedelta,
    ) -> ResearchTaskView:
        async with self._session_factory() as session, session.begin():
            return await self.transition_in_session(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                expected_row_version=expected_row_version,
                target_state=target_state,
                now=now,
                retry_delay=retry_delay,
            )

    async def transition_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_row_version: int,
        target_state: TaskState,
        now: datetime,
        retry_delay: timedelta,
        deadline_at: datetime | None = None,
    ) -> ResearchTaskView:
        """Apply a task CAS inside the caller's transaction."""

        current = await self._get_task(session, tenant_key, task_id)
        effective_deadline = (
            deadline_at if deadline_at is not None else current.deadline_at
        )
        decision = transition_task_state(
            current_state=TaskState(current.state),
            target_state=target_state,
            now=now,
            retry_count=current.retry_count,
            max_retries=current.max_retries,
            next_retry_at=current.next_retry_at,
            deadline_at=effective_deadline,
            cancel_requested_at=current.cancel_requested_at,
            retry_delay=retry_delay,
        )
        values: dict[str, object] = {
            "state": decision.state.value,
            "retry_count": decision.retry_count,
            "next_retry_at": decision.next_retry_at,
            "cancel_requested_at": decision.cancel_requested_at,
            "row_version": ResearchTask.row_version + 1,
            "updated_at": func.now(),
        }
        if deadline_at is not None:
            values["deadline_at"] = deadline_at
        changed = (
            await session.execute(
                update(ResearchTask)
                .where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id == task_id,
                    ResearchTask.row_version == expected_row_version,
                )
                .values(**values)
                .returning(ResearchTask)
            )
        ).scalar_one_or_none()
        if changed is None:
            raise _conflict()
        await self._append_task_audit(
            session,
            row=changed,
            action="task.transition",
            occurred_at=now,
        )
        return _task_view(changed)

    async def touch_awaiting_approval_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_row_version: int,
        now: datetime,
    ) -> ResearchTaskView:
        """Advance the row version after an immutable plan revision is created."""

        changed = (
            await session.execute(
                update(ResearchTask)
                .where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id == task_id,
                    ResearchTask.row_version == expected_row_version,
                    ResearchTask.state == TaskState.AWAITING_APPROVAL.value,
                )
                .values(
                    row_version=ResearchTask.row_version + 1,
                    updated_at=func.now(),
                )
                .returning(ResearchTask)
            )
        ).scalar_one_or_none()
        if changed is None:
            raise _conflict()
        await self._append_task_audit(
            session,
            row=changed,
            action="task.plan_modified",
            occurred_at=now,
        )
        return _task_view(changed)

    async def request_cancel(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_row_version: int,
        now: datetime,
    ) -> ResearchTaskView:
        async with self._session_factory() as session, session.begin():
            current = await self._get_task(session, tenant_key, task_id)
            requested_at = request_cancellation(
                TaskState(current.state),
                now,
                current.cancel_requested_at,
            )
            changed = (
                await session.execute(
                    update(ResearchTask)
                    .where(
                        ResearchTask.tenant_key == tenant_key,
                        ResearchTask.task_id == task_id,
                        ResearchTask.row_version == expected_row_version,
                    )
                    .values(
                        cancel_requested_at=requested_at,
                        row_version=ResearchTask.row_version + 1,
                        updated_at=func.now(),
                    )
                    .returning(ResearchTask)
                )
            ).scalar_one_or_none()
            if changed is None:
                raise _conflict()
            await self._append_task_audit(
                session,
                row=changed,
                action="task.cancel_requested",
                occurred_at=now,
            )
            await self._cancel_waiting_stages(session, changed, now)
            await self._cancel_stage_dispatches(session, changed, now)
            finalized = await self._finalize_cancelled_task_if_settled(
                session,
                changed,
                now,
            )
            return finalized or _task_view(changed)

    async def reconcile_cancelled_stages(
        self,
        *,
        now: datetime,
        limit: int,
        tenant_key: str | None = None,
    ) -> tuple[int, int]:
        """Settle expired stage leases after cooperative cancellation."""

        if limit < 1:
            raise ValueError("limit must be positive")
        cancelled_stages = 0
        cancelled_tasks = 0
        cancellable_states = (
            TaskState.AWAITING_APPROVAL.value,
            TaskState.QUEUED.value,
            TaskState.RUNNING.value,
            TaskState.VERIFYING.value,
            TaskState.FAILED_RETRYABLE.value,
        )
        async with self._session_factory() as session, session.begin():
            statement = select(ResearchTask).where(
                ResearchTask.cancel_requested_at.is_not(None),
                ResearchTask.state.in_(cancellable_states),
            )
            if tenant_key is not None:
                statement = statement.where(ResearchTask.tenant_key == tenant_key)
            tasks = (
                await session.scalars(
                    statement
                    .order_by(ResearchTask.updated_at, ResearchTask.task_id)
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            for task in tasks:
                cancelled_stages += await self._cancel_waiting_stages(
                    session,
                    task,
                    now,
                )
                expired_rows = (
                    await session.scalars(
                        select(TaskStageRun)
                        .where(
                            TaskStageRun.tenant_key == task.tenant_key,
                            TaskStageRun.task_id == task.task_id,
                            TaskStageRun.state == "running",
                            TaskStageRun.lease_expires_at
                            <= func.statement_timestamp(),
                        )
                        .order_by(TaskStageRun.stage_run_id)
                        .with_for_update()
                    )
                ).all()
                for row in expired_rows:
                    row.state = "cancelled"
                    row.retryable = False
                    row.cancel_requested_at = task.cancel_requested_at or now
                    row.finished_at = now
                    row.result_hash = None
                    row.safe_error_code = "TASK_CANCELLED"
                    row.lease_owner = None
                    row.lease_generation = None
                    row.lease_expires_at = None
                    row.next_retry_at = None
                cancelled_stages += len(expired_rows)
                await self._cancel_stage_dispatches(session, task, now)
                if await self._finalize_cancelled_task_if_settled(
                    session,
                    task,
                    now,
                ):
                    cancelled_tasks += 1
        return cancelled_stages, cancelled_tasks

    async def _cancel_waiting_stages(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> int:
        rows = (
            await session.scalars(
                select(TaskStageRun)
                .where(
                    TaskStageRun.tenant_key == task.tenant_key,
                    TaskStageRun.task_id == task.task_id,
                    (
                        (TaskStageRun.state == "pending")
                        | (
                            (TaskStageRun.state == "failed")
                            & TaskStageRun.retryable.is_(True)
                        )
                    ),
                )
                .order_by(TaskStageRun.stage_run_id)
                .with_for_update()
            )
        ).all()
        for row in rows:
            row.state = "cancelled"
            row.retryable = False
            row.cancel_requested_at = task.cancel_requested_at or now
            row.finished_at = now
            row.result_hash = None
            row.safe_error_code = "TASK_CANCELLED"
            row.lease_owner = None
            row.lease_generation = None
            row.lease_expires_at = None
            row.next_retry_at = None
        return len(rows)

    @staticmethod
    async def _cancel_stage_dispatches(
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> None:
        stage_ids = select(
            func.cast(TaskStageRun.stage_run_id, OutboxEvent.aggregate_id.type)
        ).where(
            TaskStageRun.tenant_key == task.tenant_key,
            TaskStageRun.task_id == task.task_id,
            TaskStageRun.state.not_in(("succeeded", "running")),
        )
        await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.tenant_key == task.tenant_key,
                OutboxEvent.aggregate_type == "task_stage_run",
                OutboxEvent.event_type == "task.stage.dispatch",
                OutboxEvent.aggregate_id.in_(stage_ids),
                OutboxEvent.cancelled_at.is_(None),
                OutboxEvent.dead_lettered_at.is_(None),
            )
            .values(
                cancelled_at=now,
                lease_owner=None,
                lease_generation=None,
                lease_expires_at=None,
            )
        )

    async def _finalize_cancelled_task_if_settled(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> ResearchTaskView | None:
        if task.state == TaskState.CANCELLED.value:
            return _task_view(task)
        if task.cancel_requested_at is None:
            return None
        active_stages = await session.scalar(
            select(func.count())
            .select_from(TaskStageRun)
            .where(
                TaskStageRun.tenant_key == task.tenant_key,
                TaskStageRun.task_id == task.task_id,
                (
                    TaskStageRun.state.in_(_ACTIVE_STAGE_STATES)
                    | (
                        (TaskStageRun.state == "failed")
                        & TaskStageRun.retryable.is_(True)
                    )
                ),
            )
        )
        active_work = await session.scalar(
            select(func.count())
            .select_from(research_work_items)
            .where(
                research_work_items.c.tenant_key == task.tenant_key,
                research_work_items.c.task_id == task.task_id,
                research_work_items.c.state.in_(_ACTIVE_WORK_ITEM_STATES),
            )
        )
        if active_stages or active_work:
            return None
        changed = await self.transition_in_session(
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
        return changed

    async def _route_final_stage_failure(
        self,
        session: AsyncSession,
        task: ResearchTask,
        now: datetime,
    ) -> bool:
        if task.state == TaskState.AWAITING_APPROVAL.value:
            changed = await self.transition_in_session(
                session,
                tenant_key=task.tenant_key,
                task_id=task.task_id,
                expected_row_version=task.row_version,
                target_state=TaskState.STALE,
                now=now,
                retry_delay=timedelta(0),
            )
            task.state = changed.state.value
            task.row_version = changed.row_version
            return True
        if task.state not in {
            TaskState.QUEUED.value,
            TaskState.RUNNING.value,
            TaskState.VERIFYING.value,
            TaskState.FAILED_RETRYABLE.value,
        }:
            return False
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
        target = (
            TaskState.PARTIAL
            if publishable and task.state != TaskState.QUEUED.value
            else TaskState.FAILED_FINAL
        )
        changed = await self.transition_in_session(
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
        return True

    async def start_stage_once(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        now: datetime,
    ) -> TaskStageView:
        if stage_revision < 1:
            raise ValueError("stage_revision must be positive")
        await self.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=stage_name,
            stage_revision=stage_revision,
            worker_id=self._legacy_stage_worker_id(task_id, stage_name, stage_revision),
            now=now,
            lease_expires_at=now + timedelta(minutes=5),
        )
        async with self._session_factory() as session:
            row = await self._get_stage(
                session,
                tenant_key,
                task_id,
                stage_name,
                stage_revision,
            )
            return _stage_view(row)

    async def claim_stage(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        worker_id: str,
        now: datetime,
        lease_expires_at: datetime,
    ) -> StageClaim:
        if stage_revision < 1:
            raise ValueError("stage_revision must be positive")
        if not worker_id.strip():
            raise ValueError("worker_id is required")
        if lease_expires_at <= now:
            raise ValueError("lease_expires_at must be later than now")
        async with self._session_factory() as session, session.begin():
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
                raise _not_found()
            row = (
                await session.execute(
                    select(TaskStageRun)
                    .where(
                        TaskStageRun.tenant_key == tenant_key,
                        TaskStageRun.task_id == task_id,
                        TaskStageRun.stage_name == stage_name.value,
                        TaskStageRun.stage_revision == stage_revision,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")

            if task.cancel_requested_at is not None or task.state == TaskState.CANCELLED.value:
                await self._cancel_waiting_stages(session, task, now)
                if (
                    row is not None
                    and row.state == "running"
                    and (
                        row.lease_expires_at is None
                        or row.lease_expires_at <= database_now
                    )
                ):
                    row.state = "cancelled"
                    row.retryable = False
                    row.cancel_requested_at = task.cancel_requested_at or now
                    row.finished_at = now
                    row.result_hash = None
                    row.safe_error_code = "TASK_CANCELLED"
                    row.lease_owner = None
                    row.lease_generation = None
                    row.lease_expires_at = None
                    row.next_retry_at = None
                await self._cancel_stage_dispatches(session, task, now)
                await self._finalize_cancelled_task_if_settled(
                    session,
                    task,
                    now,
                )
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.CANCELLED,
                )

            if row is not None and row.state == "succeeded":
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.SUCCEEDED,
                )
            if row is not None and row.state == "cancelled":
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.CANCELLED,
                )
            if row is not None and row.state == "failed" and not row.retryable:
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.FAILED_FINAL,
                )
            if not stage_is_executable(task.state, stage_name):
                if row is not None:
                    row.state = "failed"
                    row.retryable = False
                    row.safe_error_code = "TASK_NOT_EXECUTABLE"
                    row.finished_at = now
                    row.lease_owner = None
                    row.lease_generation = None
                    row.lease_expires_at = None
                    row.next_retry_at = None
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.FAILED_FINAL,
                )

            if row is None:
                row = TaskStageRun(
                    tenant_key=tenant_key,
                    stage_run_id=uuid4(),
                    task_id=task_id,
                    stage_name=stage_name.value,
                    stage_revision=stage_revision,
                    attempt=1,
                    state="pending",
                    retryable=False,
                )
                session.add(row)
                await session.flush()

            if task.deadline_at is not None and task.deadline_at <= now:
                row.state = "failed"
                row.retryable = False
                row.safe_error_code = "TASK_DEADLINE_EXCEEDED"
                row.finished_at = now
                row.result_hash = None
                row.lease_owner = None
                row.lease_generation = None
                row.lease_expires_at = None
                row.next_retry_at = None
                await self._route_final_stage_failure(session, task, now)
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.FAILED_FINAL,
                )

            effective_lease_expires_at = (
                min(lease_expires_at, task.deadline_at)
                if task.deadline_at is not None
                else lease_expires_at
            )

            if row.state == "running" and (
                row.lease_expires_at is None
                or row.lease_expires_at > database_now
            ):
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.BUSY,
                )
            if row.state == "pending":
                row.state = "running"
                row.retryable = False
                row.started_at = now
                row.finished_at = None
                row.result_hash = None
                row.safe_error_code = None
                row.lease_owner = worker_id
                row.lease_generation = uuid4()
                row.lease_expires_at = effective_lease_expires_at
                row.last_heartbeat_at = now
                row.next_retry_at = None
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.ACQUIRED,
                )
            if row.state == "failed" and (
                row.next_retry_at is None or row.next_retry_at > database_now
            ):
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.BUSY,
                )
            if row.attempt >= task.max_retries + 1:
                row.state = "failed"
                row.retryable = False
                row.safe_error_code = row.safe_error_code or "STAGE_RETRIES_EXHAUSTED"
                row.finished_at = now
                row.result_hash = None
                row.lease_owner = None
                row.lease_generation = None
                row.lease_expires_at = None
                row.next_retry_at = None
                await self._route_final_stage_failure(session, task, now)
                return self._stage_claim(
                    task,
                    row,
                    stage_name,
                    stage_revision,
                    StageClaimStatus.FAILED_FINAL,
                )

            row.attempt += 1
            row.state = "running"
            row.retryable = False
            row.started_at = now
            row.finished_at = None
            row.result_hash = None
            row.safe_error_code = None
            row.lease_owner = worker_id
            row.lease_generation = uuid4()
            row.lease_expires_at = effective_lease_expires_at
            row.last_heartbeat_at = now
            row.next_retry_at = None
            return self._stage_claim(
                task,
                row,
                stage_name,
                stage_revision,
                StageClaimStatus.ACQUIRED,
            )

    async def succeed_stage(
        self,
        *,
        claim: StageClaim,
        worker_id: str,
        result_hash: str,
        now: datetime,
        persist_output: StageOutputWriter | None,
        next_stage: TaskStage | None,
        emit_report_intent: bool,
    ) -> None:
        if not re.fullmatch(r"[0-9a-f]{64}", result_hash):
            raise ValueError("result_hash must be lowercase SHA-256 hex")
        async with self._session_factory() as session, session.begin():
            task = (
                await session.execute(
                    select(ResearchTask)
                    .where(
                        ResearchTask.tenant_key == claim.tenant_key,
                        ResearchTask.task_id == claim.task_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if task is None:
                raise _not_found()
            if (
                task.cancel_requested_at is not None
                or not stage_is_executable(task.state, claim.stage_name)
            ):
                changed = (
                    await session.execute(
                        update(TaskStageRun)
                        .where(
                            TaskStageRun.tenant_key == claim.tenant_key,
                            TaskStageRun.task_id == claim.task_id,
                            TaskStageRun.stage_name == claim.stage_name.value,
                            TaskStageRun.stage_revision == claim.stage_revision,
                            TaskStageRun.state == "running",
                            TaskStageRun.lease_owner == worker_id,
                            TaskStageRun.lease_generation == claim.lease_generation,
                            TaskStageRun.attempt == claim.attempt,
                            TaskStageRun.lease_expires_at
                            > func.statement_timestamp(),
                        )
                        .values(
                            state=(
                                "cancelled"
                                if task.cancel_requested_at is not None
                                else "failed"
                            ),
                            retryable=False,
                            cancel_requested_at=task.cancel_requested_at,
                            result_hash=None,
                            safe_error_code=(
                                "TASK_CANCELLED"
                                if task.cancel_requested_at is not None
                                else "TASK_NOT_EXECUTABLE"
                            ),
                            finished_at=now,
                            last_heartbeat_at=now,
                            lease_owner=None,
                            lease_generation=None,
                            lease_expires_at=None,
                            next_retry_at=None,
                        )
                        .returning(TaskStageRun.stage_run_id)
                    )
                ).scalar_one_or_none()
                if changed is None:
                    raise _conflict()
            if task.cancel_requested_at is not None:
                await self._cancel_waiting_stages(session, task, now)
                await self._cancel_stage_dispatches(session, task, now)
                await self._finalize_cancelled_task_if_settled(
                    session,
                        task,
                        now,
                    )
                return
            row = (
                await session.execute(
                    update(TaskStageRun)
                    .where(
                        TaskStageRun.tenant_key == claim.tenant_key,
                        TaskStageRun.task_id == claim.task_id,
                        TaskStageRun.stage_name == claim.stage_name.value,
                        TaskStageRun.stage_revision == claim.stage_revision,
                        TaskStageRun.state == "running",
                        TaskStageRun.lease_owner == worker_id,
                        TaskStageRun.lease_generation == claim.lease_generation,
                        TaskStageRun.attempt == claim.attempt,
                        TaskStageRun.lease_expires_at
                        > func.statement_timestamp(),
                    )
                    .values(
                        state="succeeded",
                        retryable=False,
                        result_hash=result_hash,
                        safe_error_code=None,
                        finished_at=now,
                        last_heartbeat_at=now,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                        next_retry_at=None,
                    )
                    .returning(TaskStageRun)
                )
            ).scalar_one_or_none()
            if row is None:
                existing = await self._get_stage(
                    session,
                    claim.tenant_key,
                    claim.task_id,
                    claim.stage_name,
                    claim.stage_revision,
                )
                if existing.state == "succeeded" and existing.result_hash == result_hash:
                    return
                raise _conflict()
            if persist_output is not None:
                await persist_output(session)
            if next_stage is not None and task.cancel_requested_at is None:
                await self.enqueue_stage_in_session(
                    session,
                    tenant_key=claim.tenant_key,
                    task_id=claim.task_id,
                    stage_name=next_stage,
                    stage_revision=claim.stage_revision,
                    now=now,
                )
            if emit_report_intent and task.cancel_requested_at is None:
                await self._put_outbox_once(
                    session,
                    tenant_key=claim.tenant_key,
                    task_id=claim.task_id,
                    event_type="report.requested",
                    idempotency_key=(
                        f"report.requested:{claim.task_id}:{claim.stage_name.value}:"
                        f"{claim.stage_revision}"
                    ),
                    payload={
                        "source_stage": claim.stage_name.value,
                        "stage_revision": claim.stage_revision,
                    },
                    correlation_id=claim.correlation_id,
                )
            if task.cancel_requested_at is None:
                await self._put_outbox_once(
                    session,
                    tenant_key=claim.tenant_key,
                    task_id=claim.task_id,
                    event_type="progress-card.requested",
                    idempotency_key=(
                        f"progress-card:{claim.task_id}:{task.state}:{claim.stage_revision}"
                    ),
                    payload={
                        "task_state": task.state,
                        "stage_name": claim.stage_name.value,
                        "stage_revision": claim.stage_revision,
                    },
                    correlation_id=claim.correlation_id,
                )

    async def fail_stage(
        self,
        *,
        claim: StageClaim,
        worker_id: str,
        now: datetime,
        retryable: bool,
        safe_error_code: str,
    ) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        async with self._session_factory() as session, session.begin():
            task = (
                await session.execute(
                    select(ResearchTask)
                    .where(
                        ResearchTask.tenant_key == claim.tenant_key,
                        ResearchTask.task_id == claim.task_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if task is None:
                raise _not_found()
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")
            claim_predicates = (
                TaskStageRun.tenant_key == claim.tenant_key,
                TaskStageRun.task_id == claim.task_id,
                TaskStageRun.stage_name == claim.stage_name.value,
                TaskStageRun.stage_revision == claim.stage_revision,
                TaskStageRun.state == "running",
                TaskStageRun.lease_owner == worker_id,
                TaskStageRun.lease_generation == claim.lease_generation,
                TaskStageRun.attempt == claim.attempt,
                TaskStageRun.lease_expires_at > func.statement_timestamp(),
            )
            if task.cancel_requested_at is not None:
                changed = (
                    await session.execute(
                        update(TaskStageRun)
                        .where(*claim_predicates)
                        .values(
                            state="cancelled",
                            retryable=False,
                            cancel_requested_at=task.cancel_requested_at,
                            safe_error_code="TASK_CANCELLED",
                            result_hash=None,
                            finished_at=now,
                            last_heartbeat_at=now,
                            lease_owner=None,
                            lease_generation=None,
                            lease_expires_at=None,
                            next_retry_at=None,
                        )
                        .returning(TaskStageRun.stage_run_id)
                    )
                ).scalar_one_or_none()
                if changed is None:
                    raise _conflict()
                await self._cancel_waiting_stages(session, task, now)
                await self._cancel_stage_dispatches(session, task, now)
                await self._finalize_cancelled_task_if_settled(
                    session,
                    task,
                    now,
                )
                return
            is_stage_executable = stage_is_executable(
                task.state,
                claim.stage_name,
            )
            effective_retryable = (
                retryable
                and is_stage_executable
                and claim.attempt < task.max_retries + 1
            )
            effective_error_code = (
                safe_error_code
                if is_stage_executable
                else "TASK_NOT_EXECUTABLE"
            )
            retry_delay = self._stage_retry_delay(claim.attempt)
            if retry_delay < timedelta(0):
                raise ValueError("stage retry delay cannot be negative")
            changed = (
                await session.execute(
                    update(TaskStageRun)
                    .where(*claim_predicates)
                    .values(
                        state="failed",
                        retryable=effective_retryable,
                        safe_error_code=effective_error_code,
                        finished_at=now,
                        last_heartbeat_at=now,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                        next_retry_at=(
                            now + retry_delay
                            if effective_retryable
                            else None
                        ),
                    )
                    .returning(TaskStageRun.stage_run_id)
                )
            ).scalar_one_or_none()
            if changed is None:
                raise _conflict()
            terminal_failure = not effective_retryable
            if effective_retryable:
                event = (
                    await session.execute(
                        select(OutboxEvent)
                        .where(
                            OutboxEvent.tenant_key == claim.tenant_key,
                            OutboxEvent.aggregate_type == "task_stage_run",
                            OutboxEvent.aggregate_id == str(changed),
                            OutboxEvent.event_type == "task.stage.dispatch",
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if (
                    event is None
                    or event.cancelled_at is not None
                    or event.dead_lettered_at is not None
                    or event.publish_attempts >= event.max_publish_attempts
                ):
                    await session.execute(
                        update(TaskStageRun)
                        .where(
                            TaskStageRun.tenant_key == claim.tenant_key,
                            TaskStageRun.stage_run_id == changed,
                        )
                        .values(
                            retryable=False,
                            next_retry_at=None,
                            safe_error_code="STAGE_DISPATCH_UNAVAILABLE",
                        )
                    )
                    terminal_failure = True
                elif (
                    event.lease_generation is not None
                    and event.lease_expires_at is not None
                    and event.lease_expires_at > database_now
                ):
                    # A broker publisher owns the logical dispatch until it
                    # records publish/failure.  Persist the stage retry clock
                    # without stealing that live fence; replay maintenance will
                    # rearm the published event when the stage becomes due.
                    pass
                else:
                    event.published_at = None
                    event.available_at = now + retry_delay
                    event.lease_owner = None
                    event.lease_generation = None
                    event.lease_expires_at = None
            if terminal_failure and is_stage_executable:
                await self._route_final_stage_failure(session, task, now)

    @staticmethod
    def _stage_claim(
        task: ResearchTask,
        row: TaskStageRun | None,
        stage_name: TaskStage,
        stage_revision: int,
        status: StageClaimStatus,
    ) -> StageClaim:
        return StageClaim(
            status=status,
            tenant_key=task.tenant_key,
            task_id=task.task_id,
            correlation_id=task.correlation_id,
            stage_name=stage_name,
            stage_revision=stage_revision,
            attempt=row.attempt if row is not None else 1,
            lease_generation=row.lease_generation if row is not None else None,
            deadline_at=task.deadline_at,
            result_hash=row.result_hash if row is not None else None,
        )

    async def enqueue_stage_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        now: datetime,
    ) -> UUID:
        """Materialize a stage before publishing its opaque stage_run_id."""

        if stage_revision < 1:
            raise ValueError("stage_revision must be positive")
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
            raise _not_found()
        if (
            task.cancel_requested_at is not None
            or task.state in _TERMINAL_TASK_STATES
            or not stage_is_executable(task.state, stage_name)
        ):
            raise _conflict()
        stage_run_id = uuid4()
        await session.execute(
            pg_insert(TaskStageRun)
            .values(
                tenant_key=tenant_key,
                stage_run_id=stage_run_id,
                task_id=task_id,
                stage_name=stage_name.value,
                stage_revision=stage_revision,
                attempt=1,
                state="pending",
                retryable=False,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    TaskStageRun.tenant_key,
                    TaskStageRun.task_id,
                    TaskStageRun.stage_name,
                    TaskStageRun.stage_revision,
                ]
            )
        )
        stage = (
            await session.execute(
                select(TaskStageRun)
                .where(
                    TaskStageRun.tenant_key == tenant_key,
                    TaskStageRun.task_id == task_id,
                    TaskStageRun.stage_name == stage_name.value,
                    TaskStageRun.stage_revision == stage_revision,
                )
                .with_for_update()
            )
        ).scalar_one()
        idempotency_key = f"task.stage.dispatch:{stage.stage_run_id}"
        await session.execute(
            pg_insert(OutboxEvent)
            .values(
                tenant_key=tenant_key,
                outbox_event_id=uuid4(),
                correlation_id=task.correlation_id,
                aggregate_type="task_stage_run",
                aggregate_id=str(stage.stage_run_id),
                event_type="task.stage.dispatch",
                idempotency_key=idempotency_key,
                payload={},
                available_at=now,
            )
            .on_conflict_do_nothing()
        )
        event = (
            await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_key == tenant_key,
                    OutboxEvent.aggregate_type == "task_stage_run",
                    OutboxEvent.aggregate_id == str(stage.stage_run_id),
                    OutboxEvent.event_type == "task.stage.dispatch",
                )
                .with_for_update()
            )
        ).scalar_one()
        if (
            event.correlation_id != task.correlation_id
            or event.aggregate_type != "task_stage_run"
            or event.aggregate_id != str(stage.stage_run_id)
            or event.event_type != "task.stage.dispatch"
            or event.payload != {}
        ):
            raise _conflict()
        return stage.stage_run_id

    async def finish_stage_once(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        final_state: StageFinalState,
        result_hash: str,
        now: datetime,
        next_stage: TaskStage | None,
        emit_report_intent: bool,
    ) -> TaskStageView:
        if stage_revision < 1:
            raise ValueError("stage_revision must be positive")
        if final_state != "succeeded":
            raise ValueError("legacy finish_stage_once supports succeeded only")
        if not re.fullmatch(r"[0-9a-f]{64}", result_hash):
            raise ValueError("result_hash must be lowercase SHA-256 hex")
        async with self._session_factory() as session, session.begin():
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
                raise _not_found()
            row = (
                await session.execute(
                    update(TaskStageRun)
                    .where(
                        TaskStageRun.tenant_key == tenant_key,
                        TaskStageRun.task_id == task_id,
                        TaskStageRun.stage_name == stage_name.value,
                        TaskStageRun.stage_revision == stage_revision,
                        TaskStageRun.state.in_(("pending", "running")),
                        TaskStageRun.result_hash.is_(None),
                        TaskStageRun.lease_owner
                        == self._legacy_stage_worker_id(
                            task_id,
                            stage_name,
                            stage_revision,
                        ),
                        TaskStageRun.lease_generation.is_not(None),
                        TaskStageRun.lease_expires_at
                        > func.statement_timestamp(),
                    )
                    .values(
                        state=final_state,
                        result_hash=result_hash,
                        finished_at=now,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                    )
                    .returning(TaskStageRun)
                )
            ).scalar_one_or_none()
            if row is None:
                existing = await self._get_stage(
                    session,
                    tenant_key,
                    task_id,
                    stage_name,
                    stage_revision,
                )
                if existing.state != final_state or existing.result_hash != result_hash:
                    raise _conflict()
                return _stage_view(existing)

            if (
                final_state == "succeeded"
                and next_stage is not None
                and task.cancel_requested_at is None
            ):
                await self.enqueue_stage_in_session(
                    session,
                    tenant_key=tenant_key,
                    task_id=task_id,
                    stage_name=next_stage,
                    stage_revision=stage_revision,
                    now=now,
                )
            if (
                final_state == "succeeded"
                and emit_report_intent
                and task.cancel_requested_at is None
            ):
                await self._put_outbox_once(
                    session,
                    tenant_key=tenant_key,
                    task_id=task_id,
                    event_type="report.requested",
                    idempotency_key=(
                        f"report.requested:{task_id}:{stage_name.value}:{stage_revision}"
                    ),
                    payload={
                        "source_stage": stage_name.value,
                        "stage_revision": stage_revision,
                    },
                    correlation_id=task.correlation_id,
                )
            if task.cancel_requested_at is None:
                await self._put_outbox_once(
                    session,
                    tenant_key=tenant_key,
                    task_id=task_id,
                    event_type="progress-card.requested",
                    idempotency_key=(
                        f"progress-card:{task_id}:{task.state}:{stage_revision}"
                    ),
                    payload={
                        "task_state": task.state,
                        "stage_name": stage_name.value,
                        "stage_revision": stage_revision,
                    },
                    correlation_id=task.correlation_id,
                )
            report = (
                await session.execute(
                    select(Report).where(
                        Report.tenant_key == tenant_key,
                        Report.task_id == task_id,
                    )
                )
            ).scalar_one_or_none()
            if report is not None and report.current_version > 0:
                await self._put_outbox_once(
                    session,
                    tenant_key=tenant_key,
                    task_id=task_id,
                    event_type="completion-card.requested",
                    idempotency_key=f"completion-card:{task_id}:{report.report_id}:{report.current_version}",
                    payload={
                        "task_id": str(task_id),
                        "report_id": str(report.report_id),
                        "report_version": report.current_version,
                    },
                    correlation_id=task.correlation_id,
                )
            return _stage_view(row)

    @staticmethod
    def _legacy_stage_worker_id(
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
    ) -> str:
        return f"legacy:{task_id}:{stage_name.value}:{stage_revision}"

    @staticmethod
    async def _get_task(
        session: AsyncSession,
        tenant_key: str,
        task_id: UUID,
    ) -> ResearchTask:
        row = (
            await session.execute(
                select(ResearchTask).where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id == task_id,
                )
            )
        ).scalar_one_or_none()
        if row is None:
            raise _not_found()
        return row

    @staticmethod
    async def _get_stage(
        session: AsyncSession,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
    ) -> TaskStageRun:
        row = (
            await session.execute(
                select(TaskStageRun).where(
                    TaskStageRun.tenant_key == tenant_key,
                    TaskStageRun.task_id == task_id,
                    TaskStageRun.stage_name == stage_name.value,
                    TaskStageRun.stage_revision == stage_revision,
                )
            )
        ).scalar_one_or_none()
        if row is None:
            raise _not_found()
        return row

    async def _append_task_audit(
        self,
        session: AsyncSession,
        *,
        row: ResearchTask,
        action: str,
        occurred_at: datetime,
    ) -> None:
        await self._audit_service.append_in_session(
            session,
            AuditEventDraft(
                tenant_key=row.tenant_key,
                correlation_id=row.correlation_id,
                actor_principal_id=None,
                action=action,
                object_type="research_task",
                object_id=str(row.task_id),
                task_id=row.task_id,
                session_id=row.session_id,
                model_run_id=None,
                prompt_template_version=None,
                input_source_ids=(),
                parameters_summary_hash=None,
                result_hash=None,
                occurred_at=occurred_at,
                outcome=AuditOutcome.SUCCESS,
                safe_error_code=None,
            ),
        )

    @staticmethod
    async def _put_outbox_once(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        event_type: str,
        idempotency_key: str,
        payload: dict[str, object],
        correlation_id: UUID,
    ) -> None:
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        await session.execute(
            pg_insert(OutboxEvent)
            .values(
                tenant_key=tenant_key,
                outbox_event_id=uuid4(),
                correlation_id=correlation_id,
                aggregate_type="research_task",
                aggregate_id=str(task_id),
                event_type=event_type,
                idempotency_key=idempotency_key,
                payload=payload_json,
            )
            .on_conflict_do_nothing(
                index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
            )
        )

from datetime import datetime, timedelta
from uuid import uuid4

from pydantic import Field

from app.core.errors import InvalidTransition
from app.core.types import AwareUTCDateTime, ContractModel
from app.tasks.contracts import TaskStage, TaskState

_RUNNABLE_TASK_STATES = frozenset(
    {
        TaskState.QUEUED.value,
        TaskState.RUNNING.value,
        TaskState.VERIFYING.value,
    }
)

LEGAL_TRANSITIONS: dict[TaskState, frozenset[TaskState]] = {
    TaskState.RECEIVED: frozenset(
        {TaskState.AWAITING_APPROVAL, TaskState.QUEUED, TaskState.FAILED_FINAL}
    ),
    TaskState.AWAITING_APPROVAL: frozenset(
        {TaskState.QUEUED, TaskState.CANCELLED, TaskState.STALE}
    ),
    TaskState.QUEUED: frozenset(
        {
            TaskState.RUNNING,
            TaskState.CANCELLED,
            TaskState.FAILED_RETRYABLE,
            TaskState.FAILED_FINAL,
        }
    ),
    TaskState.RUNNING: frozenset(
        {
            TaskState.VERIFYING,
            TaskState.PARTIAL,
            TaskState.CANCELLED,
            TaskState.FAILED_RETRYABLE,
            TaskState.FAILED_FINAL,
        }
    ),
    TaskState.VERIFYING: frozenset(
        {
            TaskState.COMPLETED,
            TaskState.PARTIAL,
            TaskState.CANCELLED,
            TaskState.FAILED_RETRYABLE,
            TaskState.FAILED_FINAL,
        }
    ),
    TaskState.FAILED_RETRYABLE: frozenset(
        {
            TaskState.QUEUED,
            TaskState.PARTIAL,
            TaskState.CANCELLED,
            TaskState.FAILED_FINAL,
        }
    ),
    TaskState.COMPLETED: frozenset({TaskState.STALE}),
    TaskState.PARTIAL: frozenset({TaskState.STALE}),
    TaskState.CANCELLED: frozenset(),
    TaskState.FAILED_FINAL: frozenset(),
    TaskState.STALE: frozenset(),
}


class TaskTransitionDecision(ContractModel):
    state: TaskState
    retry_count: int = Field(ge=0)
    next_retry_at: AwareUTCDateTime | None
    cancel_requested_at: AwareUTCDateTime | None


def _invalid_transition() -> InvalidTransition:
    return InvalidTransition(audit_context_id=uuid4())


def request_cancellation(
    current_state: TaskState,
    now: datetime,
    current_request_at: datetime | None,
) -> datetime:
    if TaskState.CANCELLED not in LEGAL_TRANSITIONS[current_state]:
        raise _invalid_transition()
    return current_request_at or now


def stage_is_executable(
    task_state: TaskState | str,
    stage_name: TaskStage | str,
) -> bool:
    return task_state in _RUNNABLE_TASK_STATES or (
        task_state == TaskState.AWAITING_APPROVAL.value
        and stage_name == TaskStage.AWAIT_APPROVAL
    )


def transition_task_state(
    *,
    current_state: TaskState,
    target_state: TaskState,
    now: datetime,
    retry_count: int,
    max_retries: int,
    next_retry_at: datetime | None,
    deadline_at: datetime | None,
    cancel_requested_at: datetime | None,
    retry_delay: timedelta,
) -> TaskTransitionDecision:
    if target_state not in LEGAL_TRANSITIONS[current_state]:
        raise _invalid_transition()
    if retry_count < 0 or max_retries < 0 or retry_delay < timedelta(0):
        raise ValueError("retry values cannot be negative")
    if (
        current_state is TaskState.FAILED_RETRYABLE
        and target_state is TaskState.QUEUED
        and next_retry_at is not None
        and now < next_retry_at
    ):
        raise _invalid_transition()

    if deadline_at is not None and now > deadline_at and target_state not in {
        TaskState.CANCELLED,
        TaskState.PARTIAL,
        TaskState.FAILED_FINAL,
        TaskState.STALE,
    }:
        return TaskTransitionDecision(
            state=TaskState.FAILED_FINAL,
            retry_count=retry_count,
            next_retry_at=None,
            cancel_requested_at=cancel_requested_at,
        )

    if target_state is TaskState.FAILED_RETRYABLE:
        if retry_count >= max_retries:
            return TaskTransitionDecision(
                state=TaskState.FAILED_FINAL,
                retry_count=retry_count,
                next_retry_at=None,
                cancel_requested_at=cancel_requested_at,
            )
        return TaskTransitionDecision(
            state=TaskState.FAILED_RETRYABLE,
            retry_count=retry_count + 1,
            next_retry_at=now + retry_delay,
            cancel_requested_at=cancel_requested_at,
        )

    return TaskTransitionDecision(
        state=target_state,
        retry_count=retry_count,
        next_retry_at=None,
        cancel_requested_at=(
            cancel_requested_at or now
            if target_state is TaskState.CANCELLED
            else cancel_requested_at
        ),
    )

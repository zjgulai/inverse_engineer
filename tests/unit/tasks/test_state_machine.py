from datetime import UTC, datetime, timedelta

import pytest

from app.core.errors import InvalidTransition
from app.tasks.contracts import TaskState
from app.tasks.state_machine import (
    LEGAL_TRANSITIONS,
    request_cancellation,
    transition_task_state,
)

NOW = datetime(2026, 7, 29, 12, 0, tzinfo=UTC)
EXPECTED_TRANSITIONS = {
    TaskState.RECEIVED: {
        TaskState.AWAITING_APPROVAL,
        TaskState.QUEUED,
        TaskState.FAILED_FINAL,
    },
    TaskState.AWAITING_APPROVAL: {
        TaskState.QUEUED,
        TaskState.CANCELLED,
        TaskState.STALE,
    },
    TaskState.QUEUED: {
        TaskState.RUNNING,
        TaskState.CANCELLED,
        TaskState.FAILED_RETRYABLE,
        TaskState.FAILED_FINAL,
    },
    TaskState.RUNNING: {
        TaskState.VERIFYING,
        TaskState.PARTIAL,
        TaskState.CANCELLED,
        TaskState.FAILED_RETRYABLE,
        TaskState.FAILED_FINAL,
    },
    TaskState.VERIFYING: {
        TaskState.COMPLETED,
        TaskState.PARTIAL,
        TaskState.CANCELLED,
        TaskState.FAILED_RETRYABLE,
        TaskState.FAILED_FINAL,
    },
    TaskState.FAILED_RETRYABLE: {
        TaskState.QUEUED,
        TaskState.PARTIAL,
        TaskState.CANCELLED,
        TaskState.FAILED_FINAL,
    },
    TaskState.COMPLETED: {TaskState.STALE},
    TaskState.PARTIAL: {TaskState.STALE},
    TaskState.CANCELLED: set(),
    TaskState.FAILED_FINAL: set(),
    TaskState.STALE: set(),
}


def _transition(current: TaskState, target: TaskState):  # type: ignore[no-untyped-def]
    return transition_task_state(
        current_state=current,
        target_state=target,
        now=NOW,
        retry_count=0,
        max_retries=3,
        next_retry_at=None,
        deadline_at=NOW + timedelta(hours=1),
        cancel_requested_at=None,
        retry_delay=timedelta(minutes=5),
    )


def test_transition_table_covers_every_state_and_every_allowed_or_forbidden_edge() -> None:
    assert LEGAL_TRANSITIONS == {
        state: frozenset(targets) for state, targets in EXPECTED_TRANSITIONS.items()
    }
    assert set(LEGAL_TRANSITIONS) == set(TaskState)

    for current_state in TaskState:
        for target_state in TaskState:
            if target_state in EXPECTED_TRANSITIONS[current_state]:
                decision = _transition(current_state, target_state)
                assert decision.state is target_state
            else:
                with pytest.raises(InvalidTransition):
                    _transition(current_state, target_state)


def test_retry_exhaustion_backoff_deadline_cancellation_and_stale_propagation() -> None:
    retry = transition_task_state(
        current_state=TaskState.RUNNING,
        target_state=TaskState.FAILED_RETRYABLE,
        now=NOW,
        retry_count=1,
        max_retries=3,
        next_retry_at=None,
        deadline_at=NOW + timedelta(hours=1),
        cancel_requested_at=None,
        retry_delay=timedelta(minutes=5),
    )
    assert retry.state is TaskState.FAILED_RETRYABLE
    assert retry.retry_count == 2
    assert retry.next_retry_at == NOW + timedelta(minutes=5)

    with pytest.raises(InvalidTransition):
        transition_task_state(
            current_state=TaskState.FAILED_RETRYABLE,
            target_state=TaskState.QUEUED,
            now=NOW,
            retry_count=retry.retry_count,
            max_retries=3,
            next_retry_at=retry.next_retry_at,
            deadline_at=NOW + timedelta(hours=1),
            cancel_requested_at=None,
            retry_delay=timedelta(minutes=5),
        )

    exhausted = transition_task_state(
        current_state=TaskState.RUNNING,
        target_state=TaskState.FAILED_RETRYABLE,
        now=NOW,
        retry_count=3,
        max_retries=3,
        next_retry_at=None,
        deadline_at=NOW + timedelta(hours=1),
        cancel_requested_at=None,
        retry_delay=timedelta(minutes=5),
    )
    assert exhausted.state is TaskState.FAILED_FINAL
    assert exhausted.retry_count == 3
    assert exhausted.next_retry_at is None

    deadline = transition_task_state(
        current_state=TaskState.QUEUED,
        target_state=TaskState.RUNNING,
        now=NOW,
        retry_count=0,
        max_retries=3,
        next_retry_at=None,
        deadline_at=NOW - timedelta(seconds=1),
        cancel_requested_at=None,
        retry_delay=timedelta(minutes=5),
    )
    assert deadline.state is TaskState.FAILED_FINAL

    cancel_requested_at = request_cancellation(TaskState.RUNNING, NOW, None)
    cancelled = transition_task_state(
        current_state=TaskState.RUNNING,
        target_state=TaskState.CANCELLED,
        now=NOW + timedelta(seconds=1),
        retry_count=0,
        max_retries=3,
        next_retry_at=None,
        deadline_at=NOW + timedelta(hours=1),
        cancel_requested_at=cancel_requested_at,
        retry_delay=timedelta(minutes=5),
    )
    assert cancelled.cancel_requested_at == NOW
    assert _transition(TaskState.COMPLETED, TaskState.STALE).state is TaskState.STALE

    for terminal in (TaskState.CANCELLED, TaskState.FAILED_FINAL, TaskState.STALE):
        with pytest.raises(InvalidTransition):
            request_cancellation(terminal, NOW, None)

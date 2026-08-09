"""Replay all Task 3 database guards for databases already stamped at 0012.

Revision ID: 0013_task3_guard_replay
Revises: 0012_unique_runtime_dispatch
Create Date: 2026-08-03
"""

from collections.abc import Sequence
from importlib import import_module
from typing import Protocol, cast

from alembic import op

revision: str = "0013_task3_guard_replay"
down_revision: str | None = "0012_unique_runtime_dispatch"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


class _InitialTask3Revision(Protocol):
    def _assert_test_database_for_downgrade(self) -> None: ...

    def _restrict_application_permissions(self) -> None: ...


class _CanonicalTask3Hardening(Protocol):
    def _harden_work_item_fence(self) -> None: ...

    def _harden_stage_fence(self) -> None: ...

    def _harden_outbox_fence(self) -> None: ...

    def _harden_worker_result_binding(self) -> None: ...


def _initial_task3_revision() -> _InitialTask3Revision:
    return cast(
        _InitialTask3Revision,
        import_module("migrations.versions.0009_recoverable_work_items"),
    )


def _canonical_hardening() -> _CanonicalTask3Hardening:
    return cast(
        _CanonicalTask3Hardening,
        import_module("migrations.versions.0010_task3_runtime_hardening"),
    )


def _harden_task_transition() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION enforce_research_task_transition()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF current_user = 'gtm_agent_app' AND (
                    NEW.state <> 'RECEIVED' OR NEW.row_version <> 1
                    OR NEW.retry_count <> 0 OR NEW.next_retry_at IS NOT NULL
                    OR NEW.cancel_requested_at IS NOT NULL
                ) THEN
                    RAISE EXCEPTION 'application task must start in RECEIVED'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF NEW.tenant_key IS DISTINCT FROM OLD.tenant_key
               OR NEW.task_id IS DISTINCT FROM OLD.task_id
               OR NEW.correlation_id IS DISTINCT FROM OLD.correlation_id
               OR NEW.session_id IS DISTINCT FROM OLD.session_id
               OR NEW.ingress_event_key IS DISTINCT FROM OLD.ingress_event_key
               OR NEW.task_kind IS DISTINCT FROM OLD.task_kind
               OR NEW.max_retries IS DISTINCT FROM OLD.max_retries
               OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
                RAISE EXCEPTION 'research task identity is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.state IN ('CANCELLED', 'FAILED_FINAL', 'STALE')
               AND NEW IS DISTINCT FROM OLD THEN
                RAISE EXCEPTION 'research task terminal row is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.state IS DISTINCT FROM OLD.state AND NOT (
                (OLD.state = 'RECEIVED' AND NEW.state IN (
                    'AWAITING_APPROVAL', 'QUEUED', 'FAILED_FINAL'))
                OR (OLD.state = 'AWAITING_APPROVAL' AND NEW.state IN (
                    'QUEUED', 'CANCELLED', 'STALE'))
                OR (OLD.state = 'QUEUED' AND NEW.state IN (
                    'RUNNING', 'CANCELLED', 'FAILED_RETRYABLE', 'FAILED_FINAL'))
                OR (OLD.state = 'RUNNING' AND NEW.state IN (
                    'VERIFYING', 'PARTIAL', 'CANCELLED',
                    'FAILED_RETRYABLE', 'FAILED_FINAL'))
                OR (OLD.state = 'VERIFYING' AND NEW.state IN (
                    'COMPLETED', 'PARTIAL', 'CANCELLED',
                    'FAILED_RETRYABLE', 'FAILED_FINAL'))
                OR (OLD.state = 'FAILED_RETRYABLE' AND NEW.state IN (
                    'QUEUED', 'PARTIAL', 'CANCELLED', 'FAILED_FINAL'))
                OR (OLD.state IN ('COMPLETED', 'PARTIAL') AND NEW.state = 'STALE')
            ) THEN
                RAISE EXCEPTION 'invalid research task transition'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW IS DISTINCT FROM OLD AND NEW.row_version <> OLD.row_version + 1 THEN
                RAISE EXCEPTION 'research task row version must increment exactly once'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.state = 'FAILED_RETRYABLE'
               AND OLD.state <> 'FAILED_RETRYABLE'
               AND NEW.retry_count <> OLD.retry_count + 1 THEN
                RAISE EXCEPTION 'research task retry must increment exactly once'
                    USING ERRCODE = '55000';
            ELSIF NOT (
                NEW.state = 'FAILED_RETRYABLE'
                AND OLD.state <> 'FAILED_RETRYABLE'
            ) AND NEW.retry_count <> OLD.retry_count THEN
                RAISE EXCEPTION 'research task retry count is not monotonic'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.state = OLD.state THEN
                IF NEW.retry_count IS DISTINCT FROM OLD.retry_count
                   OR NEW.next_retry_at IS DISTINCT FROM OLD.next_retry_at
                   OR NEW.deadline_at IS DISTINCT FROM OLD.deadline_at THEN
                    RAISE EXCEPTION 'same-state task update changed transition fields'
                        USING ERRCODE = '55000';
                END IF;
                IF NEW.cancel_requested_at IS DISTINCT FROM OLD.cancel_requested_at
                   AND NOT (OLD.state IN (
                                'AWAITING_APPROVAL', 'QUEUED', 'RUNNING',
                                'VERIFYING', 'FAILED_RETRYABLE'
                            )
                            AND OLD.cancel_requested_at IS NULL
                            AND NEW.cancel_requested_at IS NOT NULL) THEN
                    RAISE EXCEPTION 'invalid same-state task cancellation update'
                        USING ERRCODE = '55000';
                END IF;
            END IF;
            IF NEW.deadline_at IS DISTINCT FROM OLD.deadline_at
               AND NOT (OLD.state = 'AWAITING_APPROVAL'
                        AND NEW.state = 'QUEUED') THEN
                RAISE EXCEPTION 'research task deadline changed outside approval queueing'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.updated_at < OLD.updated_at THEN
                RAISE EXCEPTION 'research task updated_at cannot move backwards'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.cancel_requested_at IS NOT NULL
               AND NEW.cancel_requested_at IS DISTINCT FROM OLD.cancel_requested_at THEN
                RAISE EXCEPTION 'research task cancellation request is immutable'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )


def _replace_transition_triggers() -> None:
    for trigger_name, table_name, function_name in (
        (
            "research_work_items_transition_guard",
            "research_work_items",
            "enforce_research_work_item_transition",
        ),
        (
            "task_stage_runs_transition_guard",
            "task_stage_runs",
            "enforce_task_stage_run_transition",
        ),
        (
            "outbox_events_transition_guard",
            "outbox_events",
            "enforce_outbox_event_transition",
        ),
        (
            "research_worker_runs_transition_guard",
            "research_worker_runs",
            "enforce_research_worker_run_transition",
        ),
        (
            "research_tasks_transition_guard",
            "research_tasks",
            "enforce_research_task_transition",
        ),
    ):
        op.execute(f"DROP TRIGGER IF EXISTS {trigger_name} ON {table_name}")
        op.execute(
            f"CREATE TRIGGER {trigger_name} "
            f"BEFORE INSERT OR UPDATE ON {table_name} "
            f"FOR EACH ROW EXECUTE FUNCTION {function_name}()"
        )


def _replace_runtime_constraints() -> None:
    constraints = (
        (
            "research_work_items",
            "ck_research_work_items_research_work_item_attempt_bounds",
            "research_work_item_attempt_bounds",
            "max_attempts > 0 AND attempt > 0 AND attempt <= max_attempts",
        ),
        (
            "research_work_items",
            "ck_research_work_items_research_work_item_runtime_consistency",
            "research_work_item_runtime_consistency",
            "(state = 'pending' AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND last_heartbeat_at IS NULL AND started_at IS NULL "
            "AND finished_at IS NULL AND next_retry_at IS NULL "
            "AND result_hash IS NULL AND safe_error_code IS NULL) OR "
            "(state = 'running' AND lease_owner IS NOT NULL "
            "AND lease_generation IS NOT NULL AND lease_expires_at IS NOT NULL "
            "AND last_heartbeat_at IS NOT NULL AND started_at IS NOT NULL "
            "AND finished_at IS NULL AND next_retry_at IS NULL "
            "AND dispatch_ready_at IS NULL AND result_hash IS NULL "
            "AND safe_error_code IS NULL "
            "AND lease_expires_at > last_heartbeat_at) OR "
            "(state = 'succeeded' AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND finished_at IS NOT NULL AND next_retry_at IS NULL "
            "AND dispatch_ready_at IS NULL AND result_hash IS NOT NULL "
            "AND safe_error_code IS NULL) OR "
            "(state = 'failed_retryable' AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND finished_at IS NOT NULL AND next_retry_at IS NOT NULL "
            "AND dispatch_ready_at = next_retry_at AND result_hash IS NULL "
            "AND safe_error_code IS NOT NULL AND attempt < max_attempts) OR "
            "(state = 'failed_final' AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND finished_at IS NOT NULL AND next_retry_at IS NULL "
            "AND dispatch_ready_at IS NULL AND result_hash IS NULL "
            "AND safe_error_code IS NOT NULL) OR "
            "(state = 'skipped_cancelled' AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND finished_at IS NOT NULL AND next_retry_at IS NULL "
            "AND dispatch_ready_at IS NULL AND result_hash IS NULL "
            "AND safe_error_code IS NOT NULL)",
        ),
        (
            "task_stage_runs",
            "ck_task_stage_runs_task_stage_result_hash_sha256",
            "task_stage_result_hash_sha256",
            "result_hash IS NULL OR result_hash ~ '^[0-9a-f]{64}$'",
        ),
        (
            "task_stage_runs",
            "ck_task_stage_runs_task_stage_runtime_consistency",
            "task_stage_runtime_consistency",
            "(state = 'pending' AND retryable = false AND started_at IS NULL "
            "AND finished_at IS NULL AND result_hash IS NULL "
            "AND safe_error_code IS NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND last_heartbeat_at IS NULL AND next_retry_at IS NULL) OR "
            "(state = 'running' AND retryable = false "
            "AND started_at IS NOT NULL AND finished_at IS NULL "
            "AND result_hash IS NULL AND safe_error_code IS NULL "
            "AND lease_owner IS NOT NULL AND lease_generation IS NOT NULL "
            "AND lease_expires_at IS NOT NULL "
            "AND last_heartbeat_at IS NOT NULL AND next_retry_at IS NULL "
            "AND lease_expires_at > last_heartbeat_at) OR "
            "(state = 'succeeded' AND retryable = false "
            "AND started_at IS NOT NULL AND finished_at IS NOT NULL "
            "AND result_hash IS NOT NULL AND safe_error_code IS NULL "
            "AND lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL AND next_retry_at IS NULL) OR "
            "(state = 'failed' AND retryable = true "
            "AND started_at IS NOT NULL AND finished_at IS NOT NULL "
            "AND result_hash IS NULL AND safe_error_code IS NOT NULL "
            "AND lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL AND next_retry_at IS NOT NULL) OR "
            "(state = 'failed' AND retryable = false "
            "AND finished_at IS NOT NULL AND result_hash IS NULL "
            "AND safe_error_code IS NOT NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND next_retry_at IS NULL) OR "
            "(state = 'cancelled' AND retryable = false "
            "AND cancel_requested_at IS NOT NULL AND finished_at IS NOT NULL "
            "AND result_hash IS NULL AND lease_owner IS NULL "
            "AND lease_generation IS NULL AND lease_expires_at IS NULL "
            "AND next_retry_at IS NULL)",
        ),
        (
            "outbox_events",
            "ck_outbox_events_outbox_publish_attempt_bounds",
            "outbox_publish_attempt_bounds",
            "publish_attempts <= max_publish_attempts",
        ),
        (
            "outbox_events",
            "ck_outbox_events_outbox_runtime_consistency",
            "outbox_runtime_consistency",
            "((lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL) OR "
            "(lease_owner IS NOT NULL AND lease_generation IS NOT NULL "
            "AND lease_expires_at IS NOT NULL AND published_at IS NULL "
            "AND dead_lettered_at IS NULL AND cancelled_at IS NULL)) "
            "AND (dead_lettered_at IS NULL OR "
            "(lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL)) "
            "AND (cancelled_at IS NULL OR "
            "(lease_owner IS NULL AND lease_generation IS NULL "
            "AND lease_expires_at IS NULL))",
        ),
        (
            "research_worker_runs",
            "ck_research_worker_runs_research_worker_run_runtime_consistency",
            "research_worker_run_runtime_consistency",
            "(status = 'running' AND output_hash IS NULL "
            "AND finished_at IS NULL) OR "
            "(status = 'succeeded' AND output_hash IS NOT NULL "
            "AND finished_at IS NOT NULL) OR "
            "(status IN ('failed', 'cancelled') AND output_hash IS NULL "
            "AND finished_at IS NOT NULL)",
        ),
        (
            "research_tasks",
            "ck_research_tasks_research_task_retry_bounds",
            "research_task_retry_bounds",
            "retry_count <= max_retries",
        ),
        (
            "research_tasks",
            "ck_research_tasks_research_task_retry_runtime_consistency",
            "research_task_retry_runtime_consistency",
            "(state = 'FAILED_RETRYABLE' AND next_retry_at IS NOT NULL) OR "
            "(state <> 'FAILED_RETRYABLE' AND next_retry_at IS NULL)",
        ),
    )
    for table_name, physical_name, logical_name, condition in constraints:
        op.execute(f"ALTER TABLE {table_name} DROP CONSTRAINT IF EXISTS {physical_name}")
        op.create_check_constraint(logical_name, table_name, condition)


def upgrade() -> None:
    hardening = _canonical_hardening()
    hardening._harden_work_item_fence()
    hardening._harden_stage_fence()
    hardening._harden_outbox_fence()
    hardening._harden_worker_result_binding()
    _harden_task_transition()
    _replace_transition_triggers()
    _replace_runtime_constraints()
    _initial_task3_revision()._restrict_application_permissions()


def downgrade() -> None:
    _initial_task3_revision()._assert_test_database_for_downgrade()
    # Security repairs are monotonic.  Keep the canonical guards installed
    # when a disposable test database steps back to the 0012 stamp.

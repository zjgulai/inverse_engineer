"""Add fenced, recoverable work-item and opaque Celery delivery state.

Revision ID: 0009_recoverable_work_items
Revises: 0008_research_approval_actions
Create Date: 2026-08-02
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0009_recoverable_work_items"
down_revision: str | None = "0008_research_approval_actions"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _add_work_item_runtime() -> None:
    op.drop_constraint(
        "research_work_item_state",
        "research_work_items",
        type_="check",
    )
    op.execute(
        "UPDATE research_work_items SET state = CASE "
        "WHEN state = 'failed' THEN 'failed_final' "
        "WHEN state IN ('cancelled', 'skipped') THEN 'skipped_cancelled' "
        "ELSE state END"
    )
    op.add_column(
        "research_work_items",
        sa.Column("max_attempts", sa.Integer(), server_default="3", nullable=False),
    )
    for column in (
        sa.Column("lease_owner", sa.String(255), nullable=True),
        sa.Column("lease_generation", UUID, nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("dispatch_ready_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("result_hash", sa.String(64), nullable=True),
        sa.Column("safe_error_code", sa.String(128), nullable=True),
    ):
        op.add_column("research_work_items", column)

    # Pre-0009 work had no fence or durable result. Fail closed instead of
    # reviving an unverifiable execution or inventing a result hash.
    op.execute(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM research_work_items) THEN "
        "RAISE EXCEPTION '0009 requires explicit resolution of legacy work items' "
        "USING ERRCODE = '55000'; END IF; END $$"
    )
    op.execute("UPDATE research_work_items SET max_attempts = GREATEST(max_attempts, attempt)")
    op.execute(
        "UPDATE research_work_items SET "
        "state = CASE "
        "WHEN state = 'running' AND attempt < max_attempts THEN 'failed_retryable' "
        "WHEN state IN ('running', 'succeeded') THEN 'failed_final' "
        "ELSE state END, "
        "finished_at = CASE WHEN state <> 'pending' THEN now() ELSE NULL END, "
        "next_retry_at = CASE "
        "WHEN state = 'running' AND attempt < max_attempts THEN now() ELSE NULL END, "
        "dispatch_ready_at = CASE "
        "WHEN state = 'running' AND attempt < max_attempts THEN now() ELSE NULL END, "
        "safe_error_code = CASE "
        "WHEN state = 'running' AND attempt < max_attempts "
        "THEN 'MIGRATED_WITHOUT_LEASE' "
        "WHEN state IN ('running', 'succeeded') THEN 'MIGRATED_RESULT_UNVERIFIABLE' "
        "WHEN state = 'failed_final' THEN 'MIGRATED_FAILURE' "
        "WHEN state = 'skipped_cancelled' THEN 'TASK_CANCELLED' ELSE NULL END"
    )

    op.create_unique_constraint(
        "uq_research_work_items_global_id",
        "research_work_items",
        ["work_item_id"],
    )
    op.create_check_constraint(
        "research_work_item_state",
        "research_work_items",
        "state IN ('pending', 'running', 'succeeded', 'failed_retryable', "
        "'failed_final', 'skipped_cancelled')",
    )
    op.create_check_constraint(
        "research_work_item_attempt_bounds",
        "research_work_items",
        "max_attempts > 0 AND attempt > 0 AND attempt <= max_attempts",
    )
    op.create_check_constraint(
        "research_work_item_payload_hash_sha256",
        "research_work_items",
        "payload_hash ~ '^[0-9a-f]{64}$'",
    )
    op.create_check_constraint(
        "research_work_item_result_hash_sha256",
        "research_work_items",
        "result_hash IS NULL OR result_hash ~ '^[0-9a-f]{64}$'",
    )
    op.create_check_constraint(
        "research_work_item_runtime_consistency",
        "research_work_items",
        "(state = 'pending' AND lease_owner IS NULL AND lease_generation IS NULL "
        "AND lease_expires_at IS NULL AND last_heartbeat_at IS NULL "
        "AND started_at IS NULL AND finished_at IS NULL AND next_retry_at IS NULL "
        "AND result_hash IS NULL AND safe_error_code IS NULL) OR "
        "(state = 'running' AND lease_owner IS NOT NULL "
        "AND lease_generation IS NOT NULL AND lease_expires_at IS NOT NULL "
        "AND last_heartbeat_at IS NOT NULL AND started_at IS NOT NULL "
        "AND finished_at IS NULL AND next_retry_at IS NULL "
        "AND dispatch_ready_at IS NULL "
        "AND result_hash IS NULL AND safe_error_code IS NULL "
        "AND lease_expires_at > last_heartbeat_at) OR "
        "(state = 'succeeded' AND lease_owner IS NULL AND lease_generation IS NULL "
        "AND lease_expires_at IS NULL AND finished_at IS NOT NULL "
        "AND next_retry_at IS NULL AND dispatch_ready_at IS NULL "
        "AND result_hash IS NOT NULL "
        "AND safe_error_code IS NULL) OR "
        "(state = 'failed_retryable' AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND finished_at IS NOT NULL AND next_retry_at IS NOT NULL "
        "AND dispatch_ready_at = next_retry_at "
        "AND result_hash IS NULL AND safe_error_code IS NOT NULL "
        "AND attempt < max_attempts) OR "
        "(state = 'failed_final' AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND finished_at IS NOT NULL AND next_retry_at IS NULL "
        "AND dispatch_ready_at IS NULL "
        "AND result_hash IS NULL AND safe_error_code IS NOT NULL) OR "
        "(state = 'skipped_cancelled' AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND finished_at IS NOT NULL AND next_retry_at IS NULL "
        "AND dispatch_ready_at IS NULL "
        "AND result_hash IS NULL AND safe_error_code IS NOT NULL)",
    )
    op.create_index(
        "ix_research_work_items_stale_running",
        "research_work_items",
        ["tenant_key", "lease_expires_at", "work_item_id"],
        postgresql_where=sa.text("state = 'running'"),
    )
    op.create_index(
        "ix_research_work_items_due_retry",
        "research_work_items",
        ["tenant_key", "next_retry_at", "work_item_id"],
        postgresql_where=sa.text("state = 'failed_retryable'"),
    )
    op.create_index(
        "ix_research_work_items_pending",
        "research_work_items",
        ["tenant_key", "dispatch_ready_at", "work_item_id"],
        postgresql_where=sa.text("state = 'pending' AND dispatch_ready_at IS NOT NULL"),
    )

    op.execute(
        """
        CREATE FUNCTION enforce_research_work_item_transition()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.state <> 'pending' OR NEW.attempt <> 1
                   OR NEW.lease_owner IS NOT NULL
                   OR NEW.lease_generation IS NOT NULL
                   OR NEW.lease_expires_at IS NOT NULL
                   OR NEW.started_at IS NOT NULL
                   OR NEW.finished_at IS NOT NULL
                   OR NEW.result_hash IS NOT NULL
                   OR NEW.safe_error_code IS NOT NULL THEN
                    RAISE EXCEPTION 'research work item must start pending at attempt one'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;

            IF NEW.tenant_key IS DISTINCT FROM OLD.tenant_key
               OR NEW.task_id IS DISTINCT FROM OLD.task_id
               OR NEW.work_item_id IS DISTINCT FROM OLD.work_item_id
               OR NEW.work_item_key IS DISTINCT FROM OLD.work_item_key
               OR NEW.work_kind IS DISTINCT FROM OLD.work_kind
               OR NEW.payload_hash IS DISTINCT FROM OLD.payload_hash
               OR NEW.max_attempts IS DISTINCT FROM OLD.max_attempts
               OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
                RAISE EXCEPTION 'research work item identity is immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF OLD.state IN ('succeeded', 'failed_final', 'skipped_cancelled')
               AND NEW IS DISTINCT FROM OLD THEN
                RAISE EXCEPTION 'research work item terminal row is immutable'
                    USING ERRCODE = '55000';
            END IF;

            IF NEW.state IS DISTINCT FROM OLD.state AND NOT (
                (OLD.state = 'pending' AND NEW.state IN (
                    'running', 'failed_final', 'skipped_cancelled'
                ))
                OR (OLD.state = 'running' AND NEW.state IN (
                    'succeeded', 'failed_retryable', 'failed_final', 'skipped_cancelled'
                ))
                OR (OLD.state = 'failed_retryable' AND NEW.state IN (
                    'running', 'failed_final', 'skipped_cancelled'
                ))
            ) THEN
                RAISE EXCEPTION 'invalid research work item transition'
                    USING ERRCODE = '55000';
            END IF;

            IF OLD.state = 'failed_retryable' AND NEW.state = 'running' THEN
                IF NEW.attempt <> OLD.attempt + 1 THEN
                    RAISE EXCEPTION 'research work item retry must increment attempt once'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF NEW.attempt <> OLD.attempt THEN
                RAISE EXCEPTION 'research work item attempt changed outside retry claim'
                    USING ERRCODE = '55000';
            END IF;

            IF OLD.state = 'running' AND NEW.state = 'running'
               AND NEW.attempt = OLD.attempt THEN
                IF NEW.lease_owner IS DISTINCT FROM OLD.lease_owner
                   OR NEW.lease_generation IS DISTINCT FROM OLD.lease_generation
                   OR NEW.started_at IS DISTINCT FROM OLD.started_at
                   OR NEW.last_heartbeat_at < OLD.last_heartbeat_at
                   OR NEW.lease_expires_at < OLD.lease_expires_at THEN
                    RAISE EXCEPTION
                        'research work item heartbeat cannot replace or shorten its fence'
                        USING ERRCODE = '55000';
                END IF;
            END IF;
            IF NEW.updated_at < OLD.updated_at THEN
                RAISE EXCEPTION 'research work item updated_at cannot move backwards'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER research_work_items_transition_guard "
        "BEFORE INSERT OR UPDATE ON research_work_items "
        "FOR EACH ROW EXECUTE FUNCTION enforce_research_work_item_transition()"
    )
    op.execute("REVOKE ALL ON FUNCTION enforce_research_work_item_transition() FROM PUBLIC")


def _add_fenced_stage_and_outbox() -> None:
    op.add_column(
        "task_stage_runs",
        sa.Column("lease_generation", UUID, nullable=True),
    )
    op.execute(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM task_stage_runs) THEN "
        "RAISE EXCEPTION '0009 requires explicit resolution of legacy stages' "
        "USING ERRCODE = '55000'; END IF; END $$"
    )
    op.execute(
        "UPDATE task_stage_runs SET retryable = false, cancel_requested_at = NULL, "
        "started_at = NULL, finished_at = NULL, result_hash = NULL, "
        "safe_error_code = NULL, lease_owner = NULL, lease_generation = NULL, "
        "lease_expires_at = NULL, last_heartbeat_at = NULL, next_retry_at = NULL "
        "WHERE state = 'pending'"
    )
    op.execute(
        "UPDATE task_stage_runs SET state = 'failed', retryable = false, "
        "finished_at = COALESCE(finished_at, now()), result_hash = NULL, "
        "safe_error_code = 'MIGRATED_WITHOUT_LEASE', lease_owner = NULL, "
        "lease_generation = NULL, lease_expires_at = NULL, next_retry_at = NULL "
        "WHERE state = 'running' AND (lease_owner IS NULL "
        "OR lease_generation IS NULL OR lease_expires_at IS NULL "
        "OR last_heartbeat_at IS NULL OR started_at IS NULL)"
    )
    op.execute(
        "UPDATE task_stage_runs SET state = 'failed', retryable = false, "
        "finished_at = COALESCE(finished_at, now()), result_hash = NULL, "
        "safe_error_code = 'MIGRATED_RESULT_UNVERIFIABLE', next_retry_at = NULL "
        "WHERE state = 'succeeded' AND result_hash IS NULL"
    )
    op.execute(
        "UPDATE task_stage_runs SET started_at = COALESCE(started_at, finished_at, now()), "
        "finished_at = COALESCE(finished_at, now()), retryable = false, "
        "safe_error_code = NULL, lease_owner = NULL, lease_generation = NULL, "
        "lease_expires_at = NULL, next_retry_at = NULL "
        "WHERE state = 'succeeded'"
    )
    op.execute(
        "UPDATE task_stage_runs SET retryable = false, "
        "finished_at = COALESCE(finished_at, now()), result_hash = NULL, "
        "safe_error_code = COALESCE(safe_error_code, 'MIGRATED_FAILURE'), "
        "lease_owner = NULL, lease_generation = NULL, lease_expires_at = NULL, "
        "next_retry_at = NULL WHERE state = 'failed' AND "
        "(retryable = false OR next_retry_at IS NULL)"
    )
    op.execute(
        "UPDATE task_stage_runs SET started_at = COALESCE(started_at, finished_at, now()), "
        "finished_at = COALESCE(finished_at, now()), result_hash = NULL, "
        "safe_error_code = COALESCE(safe_error_code, 'MIGRATED_RETRYABLE_FAILURE'), "
        "lease_owner = NULL, lease_generation = NULL, lease_expires_at = NULL "
        "WHERE state = 'failed' AND retryable = true AND next_retry_at IS NOT NULL"
    )
    op.execute(
        "UPDATE task_stage_runs SET retryable = false, "
        "cancel_requested_at = COALESCE(cancel_requested_at, finished_at, now()), "
        "finished_at = COALESCE(finished_at, now()), result_hash = NULL, "
        "safe_error_code = COALESCE(safe_error_code, 'TASK_CANCELLED'), "
        "lease_owner = NULL, lease_generation = NULL, lease_expires_at = NULL, "
        "next_retry_at = NULL WHERE state = 'cancelled'"
    )
    op.create_unique_constraint(
        "uq_task_stage_runs_global_id",
        "task_stage_runs",
        ["stage_run_id"],
    )
    op.create_check_constraint(
        "task_stage_result_hash_sha256",
        "task_stage_runs",
        "result_hash IS NULL OR result_hash ~ '^[0-9a-f]{64}$'",
    )
    op.create_check_constraint(
        "task_stage_runtime_consistency",
        "task_stage_runs",
        "(state = 'pending' AND retryable = false AND started_at IS NULL "
        "AND finished_at IS NULL AND result_hash IS NULL "
        "AND safe_error_code IS NULL AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND last_heartbeat_at IS NULL AND next_retry_at IS NULL) OR "
        "(state = 'running' AND retryable = false AND started_at IS NOT NULL "
        "AND finished_at IS NULL AND result_hash IS NULL "
        "AND safe_error_code IS NULL AND lease_owner IS NOT NULL "
        "AND lease_generation IS NOT NULL AND lease_expires_at IS NOT NULL "
        "AND last_heartbeat_at IS NOT NULL AND next_retry_at IS NULL "
        "AND lease_expires_at > last_heartbeat_at) OR "
        "(state = 'succeeded' AND retryable = false AND started_at IS NOT NULL "
        "AND finished_at IS NOT NULL AND result_hash IS NOT NULL "
        "AND safe_error_code IS NULL AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND next_retry_at IS NULL) OR "
        "(state = 'failed' AND retryable = true AND started_at IS NOT NULL "
        "AND finished_at IS NOT NULL AND result_hash IS NULL "
        "AND safe_error_code IS NOT NULL AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND next_retry_at IS NOT NULL) OR "
        "(state = 'failed' AND retryable = false AND finished_at IS NOT NULL "
        "AND result_hash IS NULL AND safe_error_code IS NOT NULL "
        "AND lease_owner IS NULL AND lease_generation IS NULL "
        "AND lease_expires_at IS NULL AND next_retry_at IS NULL) OR "
        "(state = 'cancelled' AND retryable = false "
        "AND cancel_requested_at IS NOT NULL AND finished_at IS NOT NULL "
        "AND result_hash IS NULL AND lease_owner IS NULL "
        "AND lease_generation IS NULL AND lease_expires_at IS NULL "
        "AND next_retry_at IS NULL)",
    )
    op.add_column(
        "outbox_events",
        sa.Column("lease_generation", UUID, nullable=True),
    )
    op.add_column(
        "outbox_events",
        sa.Column("cancelled_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.execute(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM outbox_events "
        "WHERE lease_owner IS NOT NULL OR lease_expires_at IS NOT NULL) THEN "
        "RAISE EXCEPTION '0009 requires stopped and drained legacy outbox workers' "
        "USING ERRCODE = '55000'; END IF; END $$"
    )
    op.execute(
        "UPDATE outbox_events SET lease_owner = NULL, lease_generation = NULL, "
        "lease_expires_at = NULL"
    )
    op.execute(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM outbox_events "
        "WHERE publish_attempts > max_publish_attempts) THEN "
        "RAISE EXCEPTION '0009 refuses invalid historical outbox attempt counters' "
        "USING ERRCODE = '55000'; END IF; END $$"
    )
    op.create_check_constraint(
        "outbox_publish_attempt_bounds",
        "outbox_events",
        "publish_attempts <= max_publish_attempts",
    )
    op.create_check_constraint(
        "outbox_runtime_consistency",
        "outbox_events",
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
    )

    op.execute(
        """
        CREATE FUNCTION enforce_task_stage_run_transition()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.state <> 'pending' OR NEW.attempt <> 1 THEN
                    RAISE EXCEPTION 'task stage must start pending at attempt one'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF NEW.tenant_key IS DISTINCT FROM OLD.tenant_key
               OR NEW.stage_run_id IS DISTINCT FROM OLD.stage_run_id
               OR NEW.task_id IS DISTINCT FROM OLD.task_id
               OR NEW.stage_name IS DISTINCT FROM OLD.stage_name
               OR NEW.stage_revision IS DISTINCT FROM OLD.stage_revision THEN
                RAISE EXCEPTION 'task stage identity is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF (OLD.state IN ('succeeded', 'cancelled')
                OR (OLD.state = 'failed' AND OLD.retryable = false))
               AND NEW IS DISTINCT FROM OLD THEN
                RAISE EXCEPTION 'task stage terminal row is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.state IS DISTINCT FROM OLD.state AND NOT (
                (OLD.state = 'pending' AND NEW.state IN ('running', 'failed', 'cancelled'))
                OR (OLD.state = 'running' AND NEW.state IN ('succeeded', 'failed', 'cancelled'))
                OR (OLD.state = 'failed' AND OLD.retryable = true
                    AND NEW.state IN ('running', 'cancelled'))
            ) THEN
                RAISE EXCEPTION 'invalid task stage transition'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.state = 'running' AND OLD.state IN ('running', 'failed')
               AND NEW.attempt = OLD.attempt + 1 THEN
                IF NEW.lease_generation IS NOT DISTINCT FROM OLD.lease_generation
                   OR (OLD.state = 'running'
                       AND OLD.lease_expires_at > NEW.last_heartbeat_at)
                   OR (OLD.last_heartbeat_at IS NOT NULL
                       AND NEW.last_heartbeat_at < OLD.last_heartbeat_at) THEN
                    RAISE EXCEPTION 'task stage recovery must replace its fence'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF NEW.attempt <> OLD.attempt THEN
                RAISE EXCEPTION 'task stage attempt changed outside recovery claim'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.state = 'running' AND NEW.attempt > (
                SELECT t.max_retries + 1 FROM research_tasks t
                WHERE t.tenant_key = NEW.tenant_key AND t.task_id = NEW.task_id
            ) THEN
                RAISE EXCEPTION 'task stage exceeded task retry budget'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.state = 'running' AND NEW.state = 'running'
               AND NEW.attempt = OLD.attempt THEN
                IF NEW.lease_owner IS DISTINCT FROM OLD.lease_owner
                   OR NEW.lease_generation IS DISTINCT FROM OLD.lease_generation
                   OR NEW.started_at IS DISTINCT FROM OLD.started_at
                   OR NEW.last_heartbeat_at < OLD.last_heartbeat_at
                   OR NEW.lease_expires_at < OLD.lease_expires_at THEN
                    RAISE EXCEPTION 'task stage heartbeat cannot replace or shorten its fence'
                        USING ERRCODE = '55000';
                END IF;
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER task_stage_runs_transition_guard "
        "BEFORE INSERT OR UPDATE ON task_stage_runs FOR EACH ROW "
        "EXECUTE FUNCTION enforce_task_stage_run_transition()"
    )

    op.execute(
        """
        CREATE FUNCTION enforce_outbox_event_transition()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.publish_attempts <> 0 OR NEW.published_at IS NOT NULL
                   OR NEW.dead_lettered_at IS NOT NULL OR NEW.cancelled_at IS NOT NULL
                   OR NEW.lease_owner IS NOT NULL OR NEW.lease_generation IS NOT NULL
                   OR NEW.lease_expires_at IS NOT NULL THEN
                    RAISE EXCEPTION 'outbox event must start unpublished and unleased'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF NEW.tenant_key IS DISTINCT FROM OLD.tenant_key
               OR NEW.outbox_event_id IS DISTINCT FROM OLD.outbox_event_id
               OR NEW.correlation_id IS DISTINCT FROM OLD.correlation_id
               OR NEW.aggregate_type IS DISTINCT FROM OLD.aggregate_type
               OR NEW.aggregate_id IS DISTINCT FROM OLD.aggregate_id
               OR NEW.event_type IS DISTINCT FROM OLD.event_type
               OR NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key
               OR NEW.payload IS DISTINCT FROM OLD.payload
               OR NEW.created_at IS DISTINCT FROM OLD.created_at
               OR NEW.max_publish_attempts IS DISTINCT FROM OLD.max_publish_attempts THEN
                RAISE EXCEPTION 'outbox identity is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.dead_lettered_at IS NOT NULL
               AND NEW.dead_lettered_at IS DISTINCT FROM OLD.dead_lettered_at THEN
                RAISE EXCEPTION 'outbox dead-letter marker is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.cancelled_at IS NOT NULL
               AND NEW.cancelled_at IS DISTINCT FROM OLD.cancelled_at THEN
                RAISE EXCEPTION 'outbox cancellation marker is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.publish_attempts < OLD.publish_attempts THEN
                RAISE EXCEPTION 'outbox publish attempts cannot decrease'
                    USING ERRCODE = '55000';
            END IF;
            IF current_user = 'gtm_agent_app' THEN
                IF (OLD.dead_lettered_at IS NOT NULL OR OLD.cancelled_at IS NOT NULL)
                   AND (
                       NEW.available_at IS DISTINCT FROM OLD.available_at
                       OR NEW.published_at IS DISTINCT FROM OLD.published_at
                       OR NEW.publish_attempts IS DISTINCT FROM OLD.publish_attempts
                       OR NEW.lease_owner IS DISTINCT FROM OLD.lease_owner
                       OR NEW.lease_generation IS DISTINCT FROM OLD.lease_generation
                       OR NEW.lease_expires_at IS DISTINCT FROM OLD.lease_expires_at
                       OR NEW.last_error_code IS DISTINCT FROM OLD.last_error_code
                   ) THEN
                    RAISE EXCEPTION 'outbox terminal fields are immutable'
                        USING ERRCODE = '55000';
                END IF;

                IF OLD.published_at IS NOT NULL AND NEW.published_at IS NOT NULL
                   AND NEW.published_at IS DISTINCT FROM OLD.published_at THEN
                    RAISE EXCEPTION 'outbox published marker cannot be rewritten'
                        USING ERRCODE = '55000';
                END IF;
                IF OLD.published_at IS NULL AND NEW.published_at IS NOT NULL
                   AND NOT (
                       OLD.lease_generation IS NOT NULL
                       AND NEW.lease_owner IS NULL
                       AND NEW.lease_generation IS NULL
                       AND NEW.lease_expires_at IS NULL
                       AND NEW.publish_attempts = OLD.publish_attempts + 1
                       AND NEW.last_error_code IS NULL
                       AND NEW.dead_lettered_at IS NOT DISTINCT FROM OLD.dead_lettered_at
                       AND NEW.cancelled_at IS NOT DISTINCT FROM OLD.cancelled_at
                   ) THEN
                    RAISE EXCEPTION 'outbox publish requires a fenced completion'
                        USING ERRCODE = '55000';
                END IF;
                IF OLD.published_at IS NOT NULL AND NEW.published_at IS NULL
                   AND NOT (
                       NEW.publish_attempts = OLD.publish_attempts
                       AND NEW.lease_owner IS NULL
                       AND NEW.lease_generation IS NULL
                       AND NEW.lease_expires_at IS NULL
                       AND NEW.last_error_code IS NOT DISTINCT FROM OLD.last_error_code
                       AND NEW.dead_lettered_at IS NOT DISTINCT FROM OLD.dead_lettered_at
                       AND NEW.cancelled_at IS NOT DISTINCT FROM OLD.cancelled_at
                   ) THEN
                    RAISE EXCEPTION 'outbox replay must preserve attempt evidence'
                        USING ERRCODE = '55000';
                END IF;

                IF NEW.publish_attempts <> OLD.publish_attempts THEN
                    IF NOT (
                        NEW.publish_attempts = OLD.publish_attempts + 1
                        AND OLD.lease_generation IS NOT NULL
                        AND NEW.lease_owner IS NULL
                        AND NEW.lease_generation IS NULL
                        AND NEW.lease_expires_at IS NULL
                    ) THEN
                        RAISE EXCEPTION 'outbox completion must consume one attempt'
                            USING ERRCODE = '55000';
                    END IF;
                    IF NEW.published_at IS NULL AND NOT (
                        OLD.published_at IS NULL
                        AND NEW.last_error_code IS NOT NULL
                        AND (
                            (NEW.publish_attempts < NEW.max_publish_attempts
                             AND NEW.dead_lettered_at IS NULL)
                            OR (NEW.publish_attempts >= NEW.max_publish_attempts
                                AND NEW.dead_lettered_at IS NOT NULL)
                        )
                    ) THEN
                        RAISE EXCEPTION 'outbox failed attempt requires error evidence'
                            USING ERRCODE = '55000';
                    END IF;
                ELSIF NEW.last_error_code IS DISTINCT FROM OLD.last_error_code
                      AND NOT (
                          OLD.dead_lettered_at IS NULL
                          AND NEW.dead_lettered_at IS NOT NULL
                          AND NEW.publish_attempts >= NEW.max_publish_attempts
                          AND NEW.last_error_code IS NOT NULL
                      ) THEN
                    RAISE EXCEPTION 'outbox error changed outside failure/dead-letter'
                        USING ERRCODE = '55000';
                END IF;

                IF OLD.dead_lettered_at IS NULL AND NEW.dead_lettered_at IS NOT NULL
                   AND NOT (
                       NEW.publish_attempts >= NEW.max_publish_attempts
                       AND NEW.last_error_code IS NOT NULL
                       AND NEW.lease_owner IS NULL
                       AND NEW.lease_generation IS NULL
                       AND NEW.lease_expires_at IS NULL
                   ) THEN
                    RAISE EXCEPTION 'outbox dead-letter lacks exhausted error evidence'
                        USING ERRCODE = '55000';
                END IF;

                IF NEW.lease_generation IS NOT NULL
                   AND NEW.lease_generation IS DISTINCT FROM OLD.lease_generation THEN
                    IF NEW.publish_attempts <> OLD.publish_attempts
                       OR NEW.published_at IS NOT NULL
                       OR NEW.dead_lettered_at IS NOT NULL
                       OR NEW.cancelled_at IS NOT NULL
                       OR NEW.available_at IS DISTINCT FROM OLD.available_at
                       OR NEW.last_error_code IS DISTINCT FROM OLD.last_error_code THEN
                        RAISE EXCEPTION 'outbox claim may only establish a fence'
                            USING ERRCODE = '55000';
                    END IF;
                    IF OLD.lease_generation IS NOT NULL
                       AND OLD.lease_expires_at > statement_timestamp() THEN
                        RAISE EXCEPTION 'live outbox fence cannot be replaced'
                            USING ERRCODE = '55000';
                    END IF;
                END IF;
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER outbox_events_transition_guard "
        "BEFORE INSERT OR UPDATE ON outbox_events FOR EACH ROW "
        "EXECUTE FUNCTION enforce_outbox_event_transition()"
    )


def _add_task_and_worker_guards() -> None:
    op.execute(
        "UPDATE research_worker_runs r SET status = 'failed', output_hash = NULL, "
        "finished_at = COALESCE(r.finished_at, now()) FROM research_work_items w "
        "WHERE w.tenant_key = r.tenant_key AND w.task_id = r.task_id "
        "AND w.work_item_id = r.work_item_id AND ("
        "(r.status = 'running' AND (w.state <> 'running' "
        "OR w.attempt <> r.attempt OR w.payload_hash <> r.input_hash)) OR "
        "(r.status = 'succeeded' AND (w.state <> 'succeeded' "
        "OR w.result_hash IS DISTINCT FROM r.output_hash)))"
    )
    op.execute(
        "UPDATE research_worker_runs SET status = 'failed', output_hash = NULL, "
        "finished_at = COALESCE(finished_at, now()) WHERE "
        "(status = 'running' AND (output_hash IS NOT NULL OR finished_at IS NOT NULL)) "
        "OR (status = 'succeeded' AND (output_hash IS NULL OR finished_at IS NULL)) "
        "OR (status IN ('failed', 'cancelled') "
        "AND (output_hash IS NOT NULL OR finished_at IS NULL))"
    )
    op.create_check_constraint(
        "research_worker_run_runtime_consistency",
        "research_worker_runs",
        "(status = 'running' AND output_hash IS NULL AND finished_at IS NULL) OR "
        "(status = 'succeeded' AND output_hash IS NOT NULL "
        "AND finished_at IS NOT NULL) OR "
        "(status IN ('failed', 'cancelled') AND output_hash IS NULL "
        "AND finished_at IS NOT NULL)",
    )
    op.create_check_constraint(
        "research_task_retry_bounds",
        "research_tasks",
        "retry_count <= max_retries",
    )
    op.create_check_constraint(
        "research_task_retry_runtime_consistency",
        "research_tasks",
        "(state = 'FAILED_RETRYABLE' AND next_retry_at IS NOT NULL) OR "
        "(state <> 'FAILED_RETRYABLE' AND next_retry_at IS NULL)",
    )
    op.execute(
        """
        CREATE FUNCTION enforce_research_worker_run_transition()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.status <> 'running' OR NEW.output_hash IS NOT NULL
                   OR NEW.finished_at IS NOT NULL OR NOT EXISTS (
                       SELECT 1 FROM research_work_items w
                       WHERE w.tenant_key = NEW.tenant_key
                         AND w.task_id = NEW.task_id
                         AND w.work_item_id = NEW.work_item_id
                         AND w.state = 'running'
                         AND w.attempt = NEW.attempt
                         AND w.payload_hash = NEW.input_hash
                         AND w.lease_owner = NEW.worker_name
                   ) THEN
                    RAISE EXCEPTION 'worker run must bind the current running work-item attempt'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF NEW.tenant_key IS DISTINCT FROM OLD.tenant_key
               OR NEW.worker_run_id IS DISTINCT FROM OLD.worker_run_id
               OR NEW.task_id IS DISTINCT FROM OLD.task_id
               OR NEW.work_item_id IS DISTINCT FROM OLD.work_item_id
               OR NEW.worker_name IS DISTINCT FROM OLD.worker_name
               OR NEW.attempt IS DISTINCT FROM OLD.attempt
               OR NEW.input_hash IS DISTINCT FROM OLD.input_hash
               OR NEW.started_at IS DISTINCT FROM OLD.started_at THEN
                RAISE EXCEPTION 'worker run identity is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.status <> 'running' AND NEW IS DISTINCT FROM OLD THEN
                RAISE EXCEPTION 'worker run terminal row is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.status = 'running'
               AND NEW.status NOT IN ('succeeded', 'failed', 'cancelled') THEN
                RAISE EXCEPTION 'worker run must finish exactly once'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER research_worker_runs_transition_guard "
        "BEFORE INSERT OR UPDATE ON research_worker_runs FOR EACH ROW "
        "EXECUTE FUNCTION enforce_research_worker_run_transition()"
    )

    op.execute(
        """
        CREATE FUNCTION enforce_research_task_transition()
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
    op.execute(
        "CREATE TRIGGER research_tasks_transition_guard "
        "BEFORE INSERT OR UPDATE ON research_tasks FOR EACH ROW "
        "EXECUTE FUNCTION enforce_research_task_transition()"
    )


def _restrict_application_permissions() -> None:
    for table_name in (
        "research_tasks",
        "task_stage_runs",
        "outbox_events",
        "research_work_items",
    ):
        op.execute(f"REVOKE UPDATE, DELETE ON TABLE {table_name} FROM gtm_agent_app")
    op.execute(
        "GRANT UPDATE (state, row_version, retry_count, next_retry_at, deadline_at, "
        "cancel_requested_at, updated_at) ON research_tasks TO gtm_agent_app"
    )
    op.execute(
        "GRANT UPDATE (attempt, state, retryable, cancel_requested_at, started_at, "
        "finished_at, result_hash, safe_error_code, lease_owner, lease_generation, "
        "lease_expires_at, last_heartbeat_at, next_retry_at) "
        "ON task_stage_runs TO gtm_agent_app"
    )
    op.execute(
        "GRANT UPDATE (available_at, published_at, publish_attempts, lease_owner, "
        "lease_generation, lease_expires_at, last_error_code, dead_lettered_at, "
        "cancelled_at) ON outbox_events TO gtm_agent_app"
    )
    op.execute(
        "GRANT UPDATE (state, attempt, updated_at, lease_owner, lease_generation, "
        "lease_expires_at, last_heartbeat_at, started_at, finished_at, next_retry_at, "
        "dispatch_ready_at, result_hash, safe_error_code) "
        "ON research_work_items TO gtm_agent_app"
    )
    op.execute("REVOKE UPDATE, DELETE ON TABLE research_worker_runs FROM gtm_agent_app")
    op.execute(
        "GRANT UPDATE (status, output_hash, finished_at) ON research_worker_runs TO gtm_agent_app"
    )
    for function_name in (
        "enforce_research_work_item_transition()",
        "enforce_task_stage_run_transition()",
        "enforce_outbox_event_transition()",
        "enforce_research_worker_run_transition()",
        "enforce_research_task_transition()",
    ):
        op.execute(f"REVOKE ALL ON FUNCTION {function_name} FROM PUBLIC")


def upgrade() -> None:
    _add_work_item_runtime()
    _add_fenced_stage_and_outbox()
    _add_task_and_worker_guards()
    _restrict_application_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    # Fencing columns cannot be represented by 0008.  Production downgrade is
    # prohibited; make the test-only rollback explicitly destructive so a
    # subsequent 0008 -> 0009 replay cannot mistake unfenced rows for live work.
    for trigger_name, table_name in (
        (
            "research_work_items_worker_pair_guard",
            "research_work_items",
        ),
        (
            "research_worker_runs_work_item_pair_guard",
            "research_worker_runs",
        ),
    ):
        op.execute(f"DROP TRIGGER IF EXISTS {trigger_name} ON {table_name}")
    op.execute("DROP FUNCTION IF EXISTS enforce_research_work_worker_pair_consistency()")
    op.execute("DROP TRIGGER IF EXISTS outbox_events_database_clock_guard ON outbox_events")
    op.execute("DROP FUNCTION IF EXISTS enforce_outbox_database_clock_fence()")
    op.execute("TRUNCATE TABLE research_work_items, task_stage_runs, outbox_events CASCADE")
    for table_name in (
        "research_tasks",
        "task_stage_runs",
        "outbox_events",
        "research_work_items",
    ):
        op.execute(f"REVOKE ALL ON TABLE {table_name} FROM gtm_agent_app")
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE research_tasks, "
        "task_stage_runs, outbox_events TO gtm_agent_app"
    )
    op.execute("GRANT SELECT, INSERT, UPDATE ON TABLE research_work_items TO gtm_agent_app")
    op.execute("REVOKE ALL ON TABLE research_worker_runs FROM gtm_agent_app")
    op.execute("GRANT SELECT, INSERT, UPDATE ON TABLE research_worker_runs TO gtm_agent_app")

    for trigger_name, table_name in (
        ("research_tasks_transition_guard", "research_tasks"),
        ("research_worker_runs_transition_guard", "research_worker_runs"),
        ("outbox_events_transition_guard", "outbox_events"),
        ("task_stage_runs_transition_guard", "task_stage_runs"),
    ):
        op.execute(f"DROP TRIGGER {trigger_name} ON {table_name}")
    for function_name in (
        "enforce_research_task_transition()",
        "enforce_research_worker_run_transition()",
        "enforce_outbox_event_transition()",
        "enforce_task_stage_run_transition()",
    ):
        op.execute(f"DROP FUNCTION {function_name}")
    op.drop_constraint(
        "research_worker_run_runtime_consistency",
        "research_worker_runs",
        type_="check",
    )
    for constraint_name in (
        "research_task_retry_runtime_consistency",
        "research_task_retry_bounds",
    ):
        op.drop_constraint(constraint_name, "research_tasks", type_="check")
    for constraint_name in (
        "outbox_runtime_consistency",
        "outbox_publish_attempt_bounds",
    ):
        op.drop_constraint(constraint_name, "outbox_events", type_="check")
    for constraint_name in (
        "task_stage_runtime_consistency",
        "task_stage_result_hash_sha256",
    ):
        op.drop_constraint(constraint_name, "task_stage_runs", type_="check")

    op.drop_column("outbox_events", "cancelled_at")
    op.drop_column("outbox_events", "lease_generation")
    op.drop_constraint(
        "uq_task_stage_runs_global_id",
        "task_stage_runs",
        type_="unique",
    )
    op.drop_column("task_stage_runs", "lease_generation")

    op.execute("DROP TRIGGER research_work_items_transition_guard ON research_work_items")
    op.execute("DROP FUNCTION enforce_research_work_item_transition()")
    for index_name in (
        "ix_research_work_items_pending",
        "ix_research_work_items_due_retry",
        "ix_research_work_items_stale_running",
    ):
        op.drop_index(index_name, table_name="research_work_items")
    for constraint_name in (
        "research_work_item_runtime_consistency",
        "research_work_item_result_hash_sha256",
        "research_work_item_payload_hash_sha256",
        "research_work_item_attempt_bounds",
        "research_work_item_state",
        "uq_research_work_items_global_id",
    ):
        op.drop_constraint(
            constraint_name,
            "research_work_items",
            type_="unique" if constraint_name.startswith("uq_") else "check",
        )
    op.execute(
        "UPDATE research_work_items SET state = CASE "
        "WHEN state IN ('failed_retryable', 'failed_final') THEN 'failed' "
        "WHEN state = 'skipped_cancelled' THEN 'skipped' ELSE state END"
    )
    for column_name in (
        "safe_error_code",
        "result_hash",
        "next_retry_at",
        "finished_at",
        "started_at",
        "last_heartbeat_at",
        "lease_expires_at",
        "lease_generation",
        "lease_owner",
        "max_attempts",
    ):
        op.drop_column("research_work_items", column_name)
    # A local test database can have the same in-development revision stamp
    # from before this readiness column was introduced.  Production downgrade
    # is prohibited above; keep the test-only rollback able to recover that
    # draft schema so the canonical 0008 -> 0009 path can be replayed.
    op.execute("ALTER TABLE research_work_items DROP COLUMN IF EXISTS dispatch_ready_at")
    op.create_check_constraint(
        "research_work_item_state",
        "research_work_items",
        "state IN ('pending', 'running', 'succeeded', 'failed', 'cancelled', 'skipped')",
    )

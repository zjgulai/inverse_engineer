"""Harden Task 3 runtime fences on databases already stamped at 0009.

Revision ID: 0010_task3_runtime_hardening
Revises: 0009_recoverable_work_items
Create Date: 2026-08-02
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010_task3_runtime_hardening"
down_revision: str | None = "0009_recoverable_work_items"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _harden_work_item_fence() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION enforce_research_work_item_transition()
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


def _harden_stage_fence() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION enforce_task_stage_run_transition()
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
                       AND OLD.lease_expires_at > statement_timestamp())
                   OR (OLD.last_heartbeat_at IS NOT NULL
                       AND NEW.last_heartbeat_at < OLD.last_heartbeat_at) THEN
                    RAISE EXCEPTION 'task stage recovery must replace its expired fence'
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


def _harden_outbox_fence() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION enforce_outbox_event_transition()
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

                IF OLD.lease_generation IS NOT NULL
                   AND NEW.lease_generation IS NOT NULL
                   AND NEW.lease_generation IS NOT DISTINCT FROM OLD.lease_generation
                   AND (
                       NEW.lease_owner IS DISTINCT FROM OLD.lease_owner
                       OR NEW.lease_expires_at IS DISTINCT FROM OLD.lease_expires_at
                   ) THEN
                    RAISE EXCEPTION 'active outbox fence is immutable'
                        USING ERRCODE = '55000';
                END IF;
                IF OLD.lease_generation IS NOT NULL
                   AND NEW.lease_generation IS NULL
                   AND NOT (
                       NEW.publish_attempts = OLD.publish_attempts + 1
                       OR (
                           OLD.cancelled_at IS NULL
                           AND NEW.cancelled_at IS NOT NULL
                           AND NEW.publish_attempts = OLD.publish_attempts
                           AND NEW.published_at IS NOT DISTINCT FROM OLD.published_at
                           AND NEW.last_error_code IS NOT DISTINCT FROM OLD.last_error_code
                           AND NEW.dead_lettered_at IS NOT DISTINCT FROM OLD.dead_lettered_at
                           AND NEW.available_at IS NOT DISTINCT FROM OLD.available_at
                       )
                       OR (
                           OLD.lease_expires_at <= statement_timestamp()
                           AND NEW.publish_attempts = OLD.publish_attempts
                           AND NEW.published_at IS NOT DISTINCT FROM OLD.published_at
                           AND NEW.last_error_code IS NOT DISTINCT FROM OLD.last_error_code
                           AND NEW.dead_lettered_at IS NOT DISTINCT FROM OLD.dead_lettered_at
                           AND NEW.cancelled_at IS NOT DISTINCT FROM OLD.cancelled_at
                       )
                   ) THEN
                    RAISE EXCEPTION 'outbox fence clear lacks completion or expiry evidence'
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


def _harden_worker_result_binding() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION enforce_research_worker_run_transition()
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
            IF OLD.status = 'running' AND NEW.status = 'succeeded'
               AND NOT EXISTS (
                   SELECT 1 FROM research_work_items w
                   WHERE w.tenant_key = NEW.tenant_key
                     AND w.task_id = NEW.task_id
                     AND w.work_item_id = NEW.work_item_id
                     AND w.state = 'succeeded'
                     AND w.attempt = NEW.attempt
                     AND w.payload_hash = NEW.input_hash
                     AND w.result_hash = NEW.output_hash
               ) THEN
                RAISE EXCEPTION 'worker success must bind the committed work-item result'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )


def upgrade() -> None:
    _harden_work_item_fence()
    _harden_stage_fence()
    _harden_outbox_fence()
    _harden_worker_result_binding()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    # Security fences are monotonic.  The following 0009 downgrade drops the
    # guarded functions when a disposable test database continues to 0008.

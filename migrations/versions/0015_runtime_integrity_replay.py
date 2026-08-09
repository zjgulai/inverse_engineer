"""Replay Task 3 runtime integrity and exact application privileges.

Revision ID: 0015_runtime_integrity_replay
Revises: 0014_stage_hash_replay
Create Date: 2026-08-03
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0015_runtime_integrity_replay"
down_revision: str | None = "0014_stage_hash_replay"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_RUNTIME_UPDATE_COLUMNS = {
    "research_tasks": (
        "state",
        "row_version",
        "retry_count",
        "next_retry_at",
        "deadline_at",
        "cancel_requested_at",
        "updated_at",
    ),
    "task_stage_runs": (
        "attempt",
        "state",
        "retryable",
        "cancel_requested_at",
        "started_at",
        "finished_at",
        "result_hash",
        "safe_error_code",
        "lease_owner",
        "lease_generation",
        "lease_expires_at",
        "last_heartbeat_at",
        "next_retry_at",
    ),
    "outbox_events": (
        "available_at",
        "published_at",
        "publish_attempts",
        "lease_owner",
        "lease_generation",
        "lease_expires_at",
        "last_error_code",
        "dead_lettered_at",
        "cancelled_at",
    ),
    "research_work_items": (
        "state",
        "attempt",
        "updated_at",
        "lease_owner",
        "lease_generation",
        "lease_expires_at",
        "last_heartbeat_at",
        "started_at",
        "finished_at",
        "next_retry_at",
        "dispatch_ready_at",
        "result_hash",
        "safe_error_code",
    ),
    "research_worker_runs": (
        "status",
        "output_hash",
        "finished_at",
    ),
}


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _preflight_runtime_integrity() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM research_work_items
                WHERE payload_hash !~ '^[0-9a-f]{64}$'
                   OR (
                       result_hash IS NOT NULL
                       AND result_hash !~ '^[0-9a-f]{64}$'
                   )
            ) THEN
                RAISE EXCEPTION
                    '0015 requires manual resolution of invalid work-item SHA-256 hashes'
                    USING ERRCODE = '55000';
            END IF;

            IF EXISTS (
                SELECT 1
                FROM research_work_items
                GROUP BY work_item_id
                HAVING count(*) > 1
            ) OR EXISTS (
                SELECT 1
                FROM task_stage_runs
                GROUP BY stage_run_id
                HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION
                    '0015 requires manual resolution of duplicate opaque runtime IDs'
                    USING ERRCODE = '55000';
            END IF;

            IF EXISTS (
                SELECT 1
                FROM outbox_events
                WHERE event_type IN (
                    'task.stage.dispatch',
                    'research.work_item.dispatch'
                )
                GROUP BY tenant_key, aggregate_type, aggregate_id, event_type
                HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION
                    '0015 requires manual resolution of duplicate logical dispatches'
                    USING ERRCODE = '55000';
            END IF;

            IF EXISTS (
                SELECT 1
                FROM research_work_items w
                LEFT JOIN research_worker_runs r
                  ON r.tenant_key = w.tenant_key
                 AND r.task_id = w.task_id
                 AND r.work_item_id = w.work_item_id
                 AND r.attempt = w.attempt
                WHERE
                    (w.state = 'running' AND (
                        r.worker_run_id IS NULL OR r.status <> 'running'
                    ))
                    OR (
                        r.worker_run_id IS NOT NULL
                        AND NOT (
                            (w.state = 'running' AND r.status = 'running')
                            OR (
                                w.state = 'succeeded'
                                AND r.status = 'succeeded'
                                AND r.output_hash = w.result_hash
                            )
                            OR (
                                w.state IN (
                                    'failed_retryable',
                                    'failed_final'
                                )
                                AND r.status = 'failed'
                            )
                            OR (
                                w.state = 'skipped_cancelled'
                                AND r.status = 'cancelled'
                            )
                        )
                    )
            ) OR EXISTS (
                SELECT 1
                FROM research_worker_runs r
                JOIN research_work_items w
                  ON w.tenant_key = r.tenant_key
                 AND w.task_id = r.task_id
                 AND w.work_item_id = r.work_item_id
                WHERE r.attempt > w.attempt
                   OR (
                       r.attempt < w.attempt
                       AND r.status = 'running'
                   )
            ) THEN
                RAISE EXCEPTION
                    '0015 requires manual resolution of inconsistent work-item worker pairs'
                    USING ERRCODE = '55000';
            END IF;
        END;
        $$
        """
    )


def _replace_hash_and_identity_guards() -> None:
    for constraint_name in (
        "ck_research_work_items_research_work_item_payload_hash_sha256",
        "ck_research_work_items_research_work_item_result_hash_sha256",
    ):
        op.execute(f"ALTER TABLE research_work_items DROP CONSTRAINT IF EXISTS {constraint_name}")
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

    for table_name, constraint_name, column_name in (
        (
            "research_work_items",
            "uq_research_work_items_global_id",
            "work_item_id",
        ),
        (
            "task_stage_runs",
            "uq_task_stage_runs_global_id",
            "stage_run_id",
        ),
    ):
        op.execute(f"ALTER TABLE {table_name} DROP CONSTRAINT IF EXISTS {constraint_name}")
        op.execute(f"DROP INDEX IF EXISTS {constraint_name}")
        op.create_unique_constraint(
            constraint_name,
            table_name,
            [column_name],
        )


def _replace_logical_dispatch_index() -> None:
    op.execute("DROP INDEX IF EXISTS uq_outbox_logical_runtime_dispatch")
    op.create_index(
        "uq_outbox_logical_runtime_dispatch",
        "outbox_events",
        ["tenant_key", "aggregate_type", "aggregate_id", "event_type"],
        unique=True,
        postgresql_where=sa.text(
            "event_type IN ('task.stage.dispatch', 'research.work_item.dispatch')"
        ),
    )


def _replace_work_worker_pair_guards() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION
            enforce_research_work_worker_pair_consistency()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        DECLARE
            pair_tenant_key text;
            pair_task_id uuid;
            pair_work_item_id uuid;
            event_attempt integer;
            work_state text;
            work_attempt integer;
            work_result_hash text;
            worker_status text;
            worker_output_hash text;
            worker_exists boolean := false;
            transitioned_from_running boolean := false;
        BEGIN
            pair_tenant_key := COALESCE(NEW.tenant_key, OLD.tenant_key);
            pair_task_id := COALESCE(NEW.task_id, OLD.task_id);
            pair_work_item_id := COALESCE(NEW.work_item_id, OLD.work_item_id);
            event_attempt := COALESCE(NEW.attempt, OLD.attempt);

            SELECT w.state, w.attempt, w.result_hash
              INTO work_state, work_attempt, work_result_hash
              FROM research_work_items w
             WHERE w.tenant_key = pair_tenant_key
               AND w.task_id = pair_task_id
               AND w.work_item_id = pair_work_item_id;

            IF NOT FOUND THEN
                RETURN NULL;
            END IF;

            IF TG_TABLE_NAME = 'research_work_items' THEN
                IF TG_OP = 'UPDATE' THEN
                    transitioned_from_running := OLD.state = 'running';
                END IF;
            END IF;

            IF EXISTS (
                SELECT 1
                  FROM research_worker_runs r
                 WHERE r.tenant_key = pair_tenant_key
                   AND r.task_id = pair_task_id
                   AND r.work_item_id = pair_work_item_id
                   AND r.attempt < work_attempt
                   AND r.status = 'running'
            ) THEN
                RAISE EXCEPTION
                    'work item and worker run attempt are inconsistent'
                    USING ERRCODE = '55000';
            END IF;

            IF event_attempt < work_attempt THEN
                RETURN NULL;
            END IF;

            IF event_attempt > work_attempt THEN
                RAISE EXCEPTION
                    'work item and worker run attempt are inconsistent'
                    USING ERRCODE = '55000';
            END IF;

            SELECT r.status, r.output_hash
              INTO worker_status, worker_output_hash
              FROM research_worker_runs r
             WHERE r.tenant_key = pair_tenant_key
               AND r.task_id = pair_task_id
               AND r.work_item_id = pair_work_item_id
               AND r.attempt = work_attempt;
            worker_exists := FOUND;

            IF work_state = 'pending' THEN
                IF worker_exists THEN
                    RAISE EXCEPTION
                        'work item and worker run attempt are inconsistent'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF work_state = 'running' THEN
                IF NOT worker_exists OR worker_status <> 'running' THEN
                    RAISE EXCEPTION
                        'work item and worker run attempt are inconsistent'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF work_state = 'succeeded' THEN
                IF (
                    worker_exists
                    AND NOT (
                        worker_status = 'succeeded'
                        AND worker_output_hash = work_result_hash
                    )
                ) OR (
                    NOT worker_exists
                    AND transitioned_from_running
                ) THEN
                    RAISE EXCEPTION
                        'work item and worker run attempt are inconsistent'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF work_state IN ('failed_retryable', 'failed_final') THEN
                IF (
                    worker_exists AND worker_status <> 'failed'
                ) OR (
                    NOT worker_exists
                    AND transitioned_from_running
                ) THEN
                    RAISE EXCEPTION
                        'work item and worker run attempt are inconsistent'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF work_state = 'skipped_cancelled' THEN
                IF (
                    worker_exists AND worker_status <> 'cancelled'
                ) OR (
                    NOT worker_exists
                    AND transitioned_from_running
                ) THEN
                    RAISE EXCEPTION
                        'work item and worker run attempt are inconsistent'
                        USING ERRCODE = '55000';
                END IF;
            END IF;

            IF TG_TABLE_NAME = 'research_worker_runs'
               AND TG_OP = 'DELETE'
               AND event_attempt = work_attempt
               AND work_state <> 'pending' THEN
                RAISE EXCEPTION
                    'work item and worker run attempt are inconsistent'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NULL;
        END;
        $$
        """
    )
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
        op.execute(
            f"CREATE CONSTRAINT TRIGGER {trigger_name} "
            f"AFTER INSERT OR UPDATE OR DELETE ON {table_name} "
            "DEFERRABLE INITIALLY DEFERRED "
            "FOR EACH ROW EXECUTE FUNCTION "
            "enforce_research_work_worker_pair_consistency()"
        )
    op.execute("REVOKE ALL ON FUNCTION enforce_research_work_worker_pair_consistency() FROM PUBLIC")


def _replace_outbox_database_clock_guard() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION enforce_outbox_database_clock_fence()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF current_user = 'gtm_agent_app' THEN
                IF NEW.lease_generation IS NOT NULL
                   AND NEW.lease_generation IS DISTINCT FROM OLD.lease_generation
                   AND (
                       NEW.lease_expires_at IS NULL
                       OR NEW.lease_expires_at <= statement_timestamp()
                   ) THEN
                    RAISE EXCEPTION
                        'outbox claim requires a live database-time lease'
                        USING ERRCODE = '55000';
                END IF;

                IF NEW.publish_attempts = OLD.publish_attempts + 1
                   AND OLD.lease_generation IS NOT NULL
                   AND (
                       OLD.lease_expires_at IS NULL
                       OR OLD.lease_expires_at <= statement_timestamp()
                   ) THEN
                    RAISE EXCEPTION
                        'outbox completion requires a live database-time lease'
                        USING ERRCODE = '55000';
                END IF;
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute("DROP TRIGGER IF EXISTS outbox_events_database_clock_guard ON outbox_events")
    op.execute(
        "CREATE TRIGGER outbox_events_database_clock_guard "
        "BEFORE UPDATE ON outbox_events FOR EACH ROW "
        "EXECUTE FUNCTION enforce_outbox_database_clock_fence()"
    )
    op.execute("REVOKE ALL ON FUNCTION enforce_outbox_database_clock_fence() FROM PUBLIC")


def _canonicalize_runtime_permissions() -> None:
    bind = op.get_bind()
    preparer = bind.dialect.identifier_preparer
    for table_name, update_columns in _RUNTIME_UPDATE_COLUMNS.items():
        quoted_table = preparer.quote(table_name)
        column_names = tuple(
            str(column_name)
            for column_name in bind.execute(
                sa.text(
                    "SELECT a.attname FROM pg_attribute a "
                    "WHERE a.attrelid = CAST(:table_name AS regclass) "
                    "AND a.attnum > 0 AND NOT a.attisdropped "
                    "ORDER BY a.attnum"
                ),
                {"table_name": table_name},
            ).scalars()
        )
        quoted_columns = ", ".join(preparer.quote(column_name) for column_name in column_names)
        for role_name in ("gtm_agent_app", "PUBLIC"):
            op.execute(
                "REVOKE ALL PRIVILEGES "
                f"({quoted_columns}) ON TABLE {quoted_table} "
                f"FROM {role_name} CASCADE"
            )
            op.execute(f"REVOKE ALL PRIVILEGES ON TABLE {quoted_table} FROM {role_name} CASCADE")
        op.execute(f"GRANT SELECT, INSERT ON TABLE {quoted_table} TO gtm_agent_app")
        quoted_updates = ", ".join(preparer.quote(column_name) for column_name in update_columns)
        op.execute(f"GRANT UPDATE ({quoted_updates}) ON TABLE {quoted_table} TO gtm_agent_app")


def upgrade() -> None:
    _preflight_runtime_integrity()
    _replace_hash_and_identity_guards()
    _replace_logical_dispatch_index()
    _replace_work_worker_pair_guards()
    _replace_outbox_database_clock_guard()
    _canonicalize_runtime_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    # Runtime integrity and least-privilege repairs are monotonic.  A disposable
    # test database may move the stamp back, but the guards remain installed.

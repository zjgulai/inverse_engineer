"""Add Deep Research contracts, budgets, work graph and dossier lineage.

Revision ID: 0007_deep_research_runtime
Revises: 0006_retrieval_runtime
Create Date: 2026-07-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0007_deep_research_runtime"
down_revision: str | None = "0006_retrieval_runtime"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
JSONB = postgresql.JSONB(astext_type=sa.Text())
UUID_DEFAULT = sa.text("gen_random_uuid()")
NOW = sa.text("now()")
MONEY = sa.Numeric(24, 12)


def _tenant_primary_key(id_column: str) -> sa.PrimaryKeyConstraint:
    return sa.PrimaryKeyConstraint("tenant_key", id_column)


def _task_foreign_key(*, ondelete: str = "CASCADE") -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete=ondelete,
    )


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _create_contract_tables() -> None:
    op.create_table(
        "research_contracts",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("contract_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("current_revision", sa.Integer(), server_default="1", nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "current_revision > 0", name="research_contract_current_revision_positive"
        ),
        _task_foreign_key(),
        _tenant_primary_key("contract_id"),
        sa.UniqueConstraint("tenant_key", "task_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "contract_id"),
    )
    op.create_table(
        "research_contract_revisions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("contract_revision_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("contract_id", UUID, nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("contract_hash", sa.String(64), nullable=False),
        sa.Column("contract_payload", JSONB, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("revision > 0", name="research_contract_revision_positive"),
        sa.CheckConstraint(
            "char_length(contract_hash) = 64",
            name="research_contract_revision_hash_length",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(contract_payload) = 'object'",
            name="research_contract_revision_payload_object",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "contract_id"],
            [
                "research_contracts.tenant_key",
                "research_contracts.task_id",
                "research_contracts.contract_id",
            ],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("contract_revision_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "contract_id", "revision"),
    )
    op.create_table(
        "research_contract_approvals",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("approval_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("contract_id", UUID, nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("approver_user_id", UUID, nullable=False),
        sa.Column("action_token_hash", sa.String(64), nullable=False),
        sa.Column("approved_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "char_length(action_token_hash) = 64",
            name="research_contract_approval_token_hash_length",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "contract_id", "revision"],
            [
                "research_contract_revisions.tenant_key",
                "research_contract_revisions.task_id",
                "research_contract_revisions.contract_id",
                "research_contract_revisions.revision",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "approver_user_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="RESTRICT",
        ),
        _tenant_primary_key("approval_id"),
        sa.UniqueConstraint("tenant_key", "action_token_hash"),
        sa.UniqueConstraint("tenant_key", "task_id", "contract_id", "revision"),
    )
    op.create_foreign_key(
        "fk_research_contracts_current_revision",
        "research_contracts",
        "research_contract_revisions",
        ["tenant_key", "task_id", "contract_id", "current_revision"],
        ["tenant_key", "task_id", "contract_id", "revision"],
        deferrable=True,
        initially="DEFERRED",
    )


def _create_budget_tables() -> None:
    op.create_table(
        "research_budgets",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("contract_id", UUID, nullable=False),
        sa.Column("contract_revision", sa.Integer(), nullable=False),
        sa.Column("max_cost_usd", MONEY, nullable=False),
        sa.Column("reserved_cost_usd", MONEY, server_default="0", nullable=False),
        sa.Column("spent_cost_usd", MONEY, server_default="0", nullable=False),
        sa.Column("source_limit", sa.Integer(), nullable=False),
        sa.Column("reserved_source_slots", sa.Integer(), server_default="0", nullable=False),
        sa.Column("consumed_source_slots", sa.Integer(), server_default="0", nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("max_cost_usd > 0", name="research_budget_max_cost_positive"),
        sa.CheckConstraint(
            "reserved_cost_usd >= 0", name="research_budget_reserved_cost_nonnegative"
        ),
        sa.CheckConstraint("spent_cost_usd >= 0", name="research_budget_spent_cost_nonnegative"),
        sa.CheckConstraint(
            "reserved_cost_usd + spent_cost_usd <= max_cost_usd",
            name="research_budget_cost_within_cap",
        ),
        sa.CheckConstraint("source_limit > 0", name="research_budget_source_limit_positive"),
        sa.CheckConstraint(
            "reserved_source_slots >= 0",
            name="research_budget_reserved_sources_nonnegative",
        ),
        sa.CheckConstraint(
            "consumed_source_slots >= 0",
            name="research_budget_consumed_sources_nonnegative",
        ),
        sa.CheckConstraint(
            "reserved_source_slots + consumed_source_slots <= source_limit",
            name="research_budget_sources_within_limit",
        ),
        _task_foreign_key(),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "contract_id", "contract_revision"],
            [
                "research_contract_approvals.tenant_key",
                "research_contract_approvals.task_id",
                "research_contract_approvals.contract_id",
                "research_contract_approvals.revision",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id"),
    )
    op.create_table(
        "budget_reservations",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("reservation_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("operation_key", sa.String(512), nullable=False),
        sa.Column("estimated_cost_usd", MONEY, nullable=False),
        sa.Column("source_slots", sa.Integer(), server_default="0", nullable=False),
        sa.Column("status", sa.String(32), server_default="reserved", nullable=False),
        sa.Column("actual_cost_usd", MONEY, nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("settled_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "estimated_cost_usd > 0",
            name="budget_reservation_estimated_cost_positive",
        ),
        sa.CheckConstraint("source_slots >= 0", name="budget_reservation_sources_nonnegative"),
        sa.CheckConstraint("status IN ('reserved', 'settled')", name="budget_reservation_status"),
        sa.CheckConstraint(
            "(status = 'reserved' AND actual_cost_usd IS NULL AND settled_at IS NULL) OR "
            "(status = 'settled' AND actual_cost_usd IS NOT NULL "
            "AND actual_cost_usd >= 0 AND actual_cost_usd <= estimated_cost_usd "
            "AND settled_at IS NOT NULL)",
            name="budget_reservation_settlement_consistency",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_budgets.tenant_key", "research_budgets.task_id"],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("reservation_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "operation_key"),
    )


def _create_work_tables() -> None:
    op.create_table(
        "research_work_items",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("work_item_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("work_item_key", sa.String(512), nullable=False),
        sa.Column("work_kind", sa.String(128), nullable=False),
        sa.Column("state", sa.String(32), server_default="pending", nullable=False),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("attempt", sa.Integer(), server_default="1", nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "state IN ('pending', 'running', 'succeeded', 'failed', 'cancelled', 'skipped')",
            name="research_work_item_state",
        ),
        sa.CheckConstraint("attempt > 0", name="research_work_item_attempt_positive"),
        sa.CheckConstraint(
            "char_length(payload_hash) = 64",
            name="research_work_item_payload_hash_length",
        ),
        _task_foreign_key(),
        _tenant_primary_key("work_item_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "work_item_key"),
        sa.UniqueConstraint("tenant_key", "task_id", "work_item_id"),
    )
    op.create_table(
        "research_work_item_dependencies",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("work_item_id", UUID, nullable=False),
        sa.Column("depends_on_work_item_id", UUID, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "work_item_id <> depends_on_work_item_id",
            name="research_work_item_dependency_no_self_reference",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "work_item_id"],
            [
                "research_work_items.tenant_key",
                "research_work_items.task_id",
                "research_work_items.work_item_id",
            ],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "depends_on_work_item_id"],
            [
                "research_work_items.tenant_key",
                "research_work_items.task_id",
                "research_work_items.work_item_id",
            ],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "work_item_id", "depends_on_work_item_id"),
    )
    op.create_table(
        "research_worker_runs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("worker_run_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("work_item_id", UUID, nullable=False),
        sa.Column("worker_name", sa.String(128), nullable=False),
        sa.Column("attempt", sa.Integer(), server_default="1", nullable=False),
        sa.Column("status", sa.String(32), server_default="running", nullable=False),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("output_hash", sa.String(64), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("attempt > 0", name="research_worker_run_attempt_positive"),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', 'cancelled')",
            name="research_worker_run_status",
        ),
        sa.CheckConstraint(
            "char_length(input_hash) = 64",
            name="research_worker_run_input_hash_length",
        ),
        sa.CheckConstraint(
            "output_hash IS NULL OR char_length(output_hash) = 64",
            name="research_worker_run_output_hash_length",
        ),
        sa.CheckConstraint(
            "finished_at IS NULL OR finished_at >= started_at",
            name="research_worker_run_time_order",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "work_item_id"],
            [
                "research_work_items.tenant_key",
                "research_work_items.task_id",
                "research_work_items.work_item_id",
            ],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("worker_run_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "work_item_id", "attempt"),
        sa.UniqueConstraint("tenant_key", "task_id", "worker_run_id"),
    )
    op.create_table(
        "research_source_leases",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("source_lease_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("request_fingerprint", sa.String(64), nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("lease_owner", sa.String(255), nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "last_heartbeat_at",
            sa.DateTime(timezone=True),
            server_default=NOW,
            nullable=False,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "char_length(request_fingerprint) = 64",
            name="research_source_lease_fingerprint_length",
        ),
        sa.CheckConstraint(
            "lease_expires_at > last_heartbeat_at",
            name="research_source_lease_expiry_order",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "worker_run_id"],
            [
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ],
            ondelete="CASCADE",
        ),
        _tenant_primary_key("source_lease_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "request_fingerprint"),
    )


def _create_evidence_runtime_tables() -> None:
    op.create_table(
        "source_lineage",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("lineage_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("parent_source_id", UUID, nullable=False),
        sa.Column("child_source_id", UUID, nullable=False),
        sa.Column("relation", sa.String(32), nullable=False),
        sa.Column("resolver_version", sa.String(128), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "parent_source_id <> child_source_id",
            name="source_lineage_no_self_reference",
        ),
        sa.CheckConstraint(
            "relation IN ('canonical_of', 'redirects_to', 'cites', 'syndicates', "
            "'mirrors', 'derived_from')",
            name="source_lineage_relation",
        ),
        _task_foreign_key(),
        sa.ForeignKeyConstraint(
            ["tenant_key", "parent_source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "child_source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        _tenant_primary_key("lineage_id"),
        sa.UniqueConstraint(
            "tenant_key", "task_id", "parent_source_id", "child_source_id", "relation"
        ),
    )
    op.create_table(
        "counterevidence_reviews",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("counterevidence_review_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("claim_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("status", sa.String(32), server_default="running", nullable=False),
        sa.Column("query_hash", sa.String(64), nullable=False),
        sa.Column("result_payload", JSONB, nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('running', 'completed', 'failed')",
            name="counterevidence_review_status",
        ),
        sa.CheckConstraint(
            "char_length(query_hash) = 64",
            name="counterevidence_review_query_hash_length",
        ),
        sa.CheckConstraint(
            "completed_at IS NULL OR completed_at >= started_at",
            name="counterevidence_review_time_order",
        ),
        _task_foreign_key(),
        sa.ForeignKeyConstraint(
            ["tenant_key", "claim_id"],
            ["claims.tenant_key", "claims.claim_id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "worker_run_id"],
            [
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ],
            ondelete="RESTRICT",
        ),
        _tenant_primary_key("counterevidence_review_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "claim_id"),
    )
    op.create_table(
        "metric_computations",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("metric_computation_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("metric_definition_id", UUID, nullable=False),
        sa.Column("operation_key", sa.String(512), nullable=False),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("operands", JSONB, nullable=False),
        sa.Column("result", sa.Numeric(38, 12), nullable=False),
        sa.Column("unit", sa.String(128), nullable=False),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("output_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "operation IN ('count', 'count_distinct', 'sum', 'mean', 'median', "
            "'ratio', 'percent_change', 'share', 'top_k_share')",
            name="metric_computation_operation",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(operands) = 'array'",
            name="metric_computation_operands_array",
        ),
        sa.CheckConstraint(
            "char_length(input_hash) = 64",
            name="metric_computation_input_hash_length",
        ),
        sa.CheckConstraint(
            "char_length(output_hash) = 64",
            name="metric_computation_output_hash_length",
        ),
        _task_foreign_key(),
        sa.ForeignKeyConstraint(
            ["tenant_key", "metric_definition_id"],
            ["metric_definitions.tenant_key", "metric_definitions.metric_definition_id"],
            ondelete="RESTRICT",
        ),
        _tenant_primary_key("metric_computation_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "operation_key"),
    )
    op.create_table(
        "research_dossier_versions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("dossier_version_id", UUID, server_default=UUID_DEFAULT, nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("contract_id", UUID, nullable=False),
        sa.Column("contract_revision", sa.Integer(), nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("task_status", sa.String(32), nullable=False),
        sa.Column("dossier_payload", JSONB, nullable=False),
        sa.Column("dossier_hash", sa.String(64), nullable=False),
        sa.Column("data_cutoff_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint("version > 0", name="research_dossier_version_positive"),
        sa.CheckConstraint(
            "evidence_bundle_version > 0",
            name="research_dossier_evidence_bundle_version_positive",
        ),
        sa.CheckConstraint(
            "task_status IN ('COMPLETED', 'PARTIAL')",
            name="research_dossier_task_status",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(dossier_payload) = 'object'",
            name="research_dossier_payload_object",
        ),
        sa.CheckConstraint("char_length(dossier_hash) = 64", name="research_dossier_hash_length"),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "contract_id", "contract_revision"],
            [
                "research_contract_revisions.tenant_key",
                "research_contract_revisions.task_id",
                "research_contract_revisions.contract_id",
                "research_contract_revisions.revision",
            ],
            ondelete="RESTRICT",
        ),
        _tenant_primary_key("dossier_version_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "version"),
        sa.UniqueConstraint("tenant_key", "task_id", "dossier_hash"),
    )


def _create_immutability_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION enforce_research_contract_revision_immutability()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RAISE EXCEPTION 'research contract revisions are append-only'
                USING ERRCODE = '55000';
            RETURN OLD;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER research_contract_revisions_append_only
        BEFORE UPDATE OR DELETE ON research_contract_revisions
        FOR EACH ROW EXECUTE FUNCTION enforce_research_contract_revision_immutability()
        """
    )
    op.execute(
        """
        CREATE FUNCTION reject_research_approval_mutation()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RAISE EXCEPTION 'research contract approvals are append-only'
                USING ERRCODE = '55000';
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER research_contract_approvals_append_only
        BEFORE UPDATE OR DELETE ON research_contract_approvals
        FOR EACH ROW EXECUTE FUNCTION reject_research_approval_mutation()
        """
    )


def _create_work_item_dag_trigger() -> None:
    op.execute(
        """
        CREATE FUNCTION enforce_research_work_item_dag()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        DECLARE
            creates_cycle boolean;
        BEGIN
            PERFORM 1
            FROM research_tasks
            WHERE tenant_key = NEW.tenant_key
              AND task_id = NEW.task_id
            FOR UPDATE;

            WITH RECURSIVE reachable(work_item_id) AS (
                SELECT dependency.depends_on_work_item_id
                FROM research_work_item_dependencies AS dependency
                WHERE dependency.tenant_key = NEW.tenant_key
                  AND dependency.task_id = NEW.task_id
                  AND dependency.work_item_id = NEW.depends_on_work_item_id
                UNION
                SELECT dependency.depends_on_work_item_id
                FROM research_work_item_dependencies AS dependency
                JOIN reachable
                  ON reachable.work_item_id = dependency.work_item_id
                WHERE dependency.tenant_key = NEW.tenant_key
                  AND dependency.task_id = NEW.task_id
            )
            SELECT EXISTS (
                SELECT 1
                FROM reachable
                WHERE work_item_id = NEW.work_item_id
            )
            INTO creates_cycle;

            IF creates_cycle THEN
                RAISE EXCEPTION 'research work item dependency would create a cycle'
                    USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER research_work_item_dependencies_dag
        BEFORE INSERT ON research_work_item_dependencies
        FOR EACH ROW EXECUTE FUNCTION enforce_research_work_item_dag()
        """
    )


def _grant_application_permissions() -> None:
    tables = (
        "research_contracts",
        "research_contract_revisions",
        "research_contract_approvals",
        "research_budgets",
        "budget_reservations",
        "research_work_items",
        "research_work_item_dependencies",
        "research_worker_runs",
        "research_source_leases",
        "source_lineage",
        "counterevidence_reviews",
        "metric_computations",
        "research_dossier_versions",
    )
    for table_name in tables:
        op.execute(f"REVOKE ALL ON TABLE {table_name} FROM PUBLIC")
    op.execute(
        "GRANT SELECT, INSERT, UPDATE ON TABLE "
        "research_contracts, research_budgets, budget_reservations, "
        "research_work_items, research_worker_runs, research_source_leases, "
        "counterevidence_reviews, "
        "metric_computations TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE research_contract_revisions, "
        "research_contract_approvals, research_work_item_dependencies, "
        "source_lineage, research_dossier_versions TO gtm_agent_app"
    )
    op.execute(
        "REVOKE ALL ON FUNCTION enforce_research_contract_revision_immutability() FROM PUBLIC"
    )
    op.execute("REVOKE ALL ON FUNCTION reject_research_approval_mutation() FROM PUBLIC")
    op.execute("REVOKE ALL ON FUNCTION enforce_research_work_item_dag() FROM PUBLIC")


def upgrade() -> None:
    _create_contract_tables()
    _create_budget_tables()
    _create_work_tables()
    _create_evidence_runtime_tables()
    _create_immutability_triggers()
    _create_work_item_dag_trigger()
    _grant_application_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    op.execute(
        "REVOKE ALL ON TABLE research_contracts, research_contract_revisions, "
        "research_contract_approvals, research_budgets, budget_reservations, "
        "research_work_items, research_work_item_dependencies, research_worker_runs, "
        "research_source_leases, source_lineage, counterevidence_reviews, "
        "metric_computations, research_dossier_versions FROM gtm_agent_app"
    )
    op.execute(
        "DROP TRIGGER research_contract_approvals_append_only ON research_contract_approvals"
    )
    op.execute("DROP FUNCTION reject_research_approval_mutation()")
    op.execute(
        "DROP TRIGGER research_contract_revisions_append_only ON research_contract_revisions"
    )
    op.execute("DROP FUNCTION enforce_research_contract_revision_immutability()")
    op.execute(
        "DROP TRIGGER research_work_item_dependencies_dag "
        "ON research_work_item_dependencies"
    )
    op.execute("DROP FUNCTION enforce_research_work_item_dag()")
    op.drop_constraint(
        "fk_research_contracts_current_revision",
        "research_contracts",
        type_="foreignkey",
    )
    for table_name in (
        "research_dossier_versions",
        "metric_computations",
        "counterevidence_reviews",
        "source_lineage",
        "research_source_leases",
        "research_worker_runs",
        "research_work_item_dependencies",
        "research_work_items",
        "budget_reservations",
        "research_budgets",
        "research_contract_approvals",
        "research_contract_revisions",
        "research_contracts",
    ):
        op.drop_table(table_name)

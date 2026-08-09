"""Add retrieval cache generation and explicit model invocation audit fields.

Revision ID: 0006_retrieval_runtime
Revises: 0005_knowledge_qa
Create Date: 2026-07-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0006_retrieval_runtime"
down_revision: str | None = "0005_knowledge_qa"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_RETRIEVAL_INDEX_TABLES = (
    "resources",
    "sources",
    "source_revisions",
    "source_sync_state",
    "chunks",
)


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _assert_model_audit_downgrade_safe() -> None:
    lossy_rows = op.get_bind().execute(
        sa.text(
            "SELECT count(*) FROM model_runs "
            "WHERE status <> 'running' OR cost_usd <> round(cost_usd, 6)"
        )
    )
    if int(lossy_rows.scalar_one()) > 0:
        raise RuntimeError(
            "downgrade would discard terminal model audit fields or cost precision"
        )


def upgrade() -> None:
    op.create_table(
        "knowledge_index_state",
        sa.Column("tenant_key", sa.String(length=128), nullable=False),
        sa.Column(
            "generation",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint("generation >= 0", name="knowledge_index_generation_nonnegative"),
        sa.ForeignKeyConstraint(
            ["tenant_key"],
            ["tenants.tenant_key"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("tenant_key"),
    )
    op.execute(
        "INSERT INTO knowledge_index_state (tenant_key, generation) "
        "SELECT tenant_key, CASE WHEN EXISTS ("
        "SELECT 1 FROM chunks WHERE chunks.tenant_key = tenants.tenant_key"
        ") THEN 1 ELSE 0 END FROM tenants"
    )
    op.execute(
        """
        CREATE FUNCTION initialize_knowledge_index_state()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
        BEGIN
            INSERT INTO public.knowledge_index_state (tenant_key, generation)
            VALUES (NEW.tenant_key, 0)
            ON CONFLICT (tenant_key) DO NOTHING;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER tenants_initialize_knowledge_index_state
        AFTER INSERT ON tenants
        FOR EACH ROW EXECUTE FUNCTION initialize_knowledge_index_state()
        """
    )
    op.execute(
        """
        CREATE FUNCTION bump_knowledge_index_generation()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
        DECLARE
            affected_tenant text;
        BEGIN
            IF TG_OP = 'DELETE' THEN
                affected_tenant := OLD.tenant_key;
            ELSE
                affected_tenant := NEW.tenant_key;
            END IF;
            INSERT INTO public.knowledge_index_state (
                tenant_key,
                generation,
                updated_at
            )
            VALUES (affected_tenant, 1, now())
            ON CONFLICT (tenant_key) DO UPDATE
            SET generation = public.knowledge_index_state.generation + 1,
                updated_at = now();
            IF TG_OP = 'DELETE' THEN
                RETURN OLD;
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    for table_name in _RETRIEVAL_INDEX_TABLES:
        op.execute(
            f"""
            CREATE TRIGGER {table_name}_bump_knowledge_index_generation
            AFTER INSERT OR UPDATE OR DELETE ON {table_name}
            FOR EACH ROW EXECUTE FUNCTION bump_knowledge_index_generation()
            """
        )
    op.execute(
        "REVOKE ALL ON TABLE knowledge_index_state FROM PUBLIC"
    )
    op.execute(
        "GRANT SELECT ON TABLE knowledge_index_state TO gtm_agent_app"
    )
    op.execute(
        "REVOKE ALL ON FUNCTION initialize_knowledge_index_state() FROM PUBLIC"
    )
    op.execute(
        "REVOKE ALL ON FUNCTION bump_knowledge_index_generation() FROM PUBLIC"
    )

    op.add_column("model_runs", sa.Column("model_revision", sa.String(255)))
    op.add_column("model_runs", sa.Column("latency_ms", sa.Integer()))
    op.add_column("model_runs", sa.Column("structured_output_valid", sa.Boolean()))
    op.add_column("model_runs", sa.Column("safe_error_code", sa.String(128)))
    op.alter_column(
        "model_runs",
        "cost_usd",
        existing_type=sa.Numeric(18, 6),
        type_=sa.Numeric(24, 12),
        existing_nullable=False,
    )
    for constraint_name in (
        "ck_model_runs_model_run_latency_nonnegative",
        "ck_model_runs_model_run_finished_after_started",
        "ck_model_runs_model_run_terminal_consistency",
    ):
        op.execute(
            f"ALTER TABLE model_runs DROP CONSTRAINT IF EXISTS {constraint_name}"
        )
    op.create_check_constraint(
        "model_run_latency_nonnegative",
        "model_runs",
        "latency_ms IS NULL OR latency_ms >= 0",
    )
    op.create_check_constraint(
        "model_run_finished_after_started",
        "model_runs",
        "finished_at IS NULL OR finished_at >= started_at",
    )
    op.create_check_constraint(
        "model_run_terminal_consistency",
        "model_runs",
        "(status = 'running' "
        "AND finished_at IS NULL "
        "AND model_revision IS NULL "
        "AND latency_ms IS NULL "
        "AND structured_output_valid IS NULL "
        "AND safe_error_code IS NULL "
        "AND output_hash IS NULL) "
        "OR (status = 'succeeded' "
        "AND finished_at IS NOT NULL "
        "AND model_revision IS NOT NULL "
        "AND latency_ms IS NOT NULL "
        "AND structured_output_valid IS TRUE "
        "AND safe_error_code IS NULL "
        "AND output_hash IS NOT NULL) "
        "OR (status IN ('failed', 'cancelled') "
        "AND finished_at IS NOT NULL "
        "AND latency_ms IS NOT NULL "
        "AND structured_output_valid IS FALSE "
        "AND safe_error_code IS NOT NULL "
        "AND output_hash IS NULL)",
    )


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    _assert_model_audit_downgrade_safe()
    for constraint_name in (
        "ck_model_runs_model_run_terminal_consistency",
        "ck_model_runs_model_run_finished_after_started",
        "ck_model_runs_model_run_latency_nonnegative",
    ):
        op.execute(
            f"ALTER TABLE model_runs DROP CONSTRAINT IF EXISTS {constraint_name}"
        )
    op.alter_column(
        "model_runs",
        "cost_usd",
        existing_type=sa.Numeric(24, 12),
        type_=sa.Numeric(18, 6),
        existing_nullable=False,
    )
    op.drop_column("model_runs", "safe_error_code")
    op.drop_column("model_runs", "structured_output_valid")
    op.drop_column("model_runs", "latency_ms")
    op.drop_column("model_runs", "model_revision")

    for table_name in reversed(_RETRIEVAL_INDEX_TABLES):
        op.execute(
            f"DROP TRIGGER IF EXISTS {table_name}_bump_knowledge_index_generation "
            f"ON {table_name}"
        )
    op.execute("DROP FUNCTION bump_knowledge_index_generation()")
    op.execute("DROP TRIGGER tenants_initialize_knowledge_index_state ON tenants")
    op.execute("DROP FUNCTION initialize_knowledge_index_state()")
    op.drop_table("knowledge_index_state")

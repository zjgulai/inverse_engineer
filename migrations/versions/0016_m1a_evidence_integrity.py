"""Add exact M1-A worker, metric, and evidence lineage facts.

Revision ID: 0016_m1a_evidence_integrity
Revises: 0015_runtime_integrity_replay
Create Date: 2026-08-10
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0016_m1a_evidence_integrity"
down_revision: str | None = "0015_runtime_integrity_replay"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
NOW = sa.text("now()")

_NEW_APPEND_ONLY_TABLES = (
    "research_evidence_bundle_versions",
    "worker_output_commits",
    "metric_requests",
    "metric_request_operands",
    "evidence_gaps",
    "claim_contradictions",
)

_APPEND_ONLY_TRIGGERS = (
    ("research_evidence_bundle_versions", "research_evidence_bundle_versions_append_only"),
    ("worker_output_commits", "worker_output_commits_append_only"),
    ("metric_request_operands", "metric_request_operands_append_only"),
    ("metric_computations", "metric_computations_append_only"),
    ("evidence_gaps", "evidence_gaps_append_only"),
    ("claim_contradictions", "claim_contradictions_append_only"),
)

_EXACT_PERMISSION_TABLES = (
    *_NEW_APPEND_ONLY_TABLES,
    "observations",
    "claims",
    "claim_evidence",
    "metric_computations",
    "research_dossier_versions",
    "model_runs",
)


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _preflight_m1a_evidence_integrity() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM claim_evidence AS claim_link
                JOIN chunks AS chunk
                  ON chunk.tenant_key = claim_link.tenant_key
                 AND chunk.chunk_id = claim_link.chunk_id
                JOIN source_revisions AS revision
                  ON revision.tenant_key = chunk.tenant_key
                 AND revision.source_revision_id = chunk.source_revision_id
                JOIN sources AS source
                  ON source.tenant_key = revision.tenant_key
                 AND source.source_id = revision.source_id
                WHERE claim_link.root_source_id IS DISTINCT FROM
                      COALESCE(source.root_source_id, source.source_id)
            ) THEN
                RAISE EXCEPTION
                    '0016 requires manual resolution of ClaimEvidence root mismatch'
                    USING ERRCODE = '55000';
            END IF;

            IF EXISTS (SELECT 1 FROM metric_computations) THEN
                RAISE EXCEPTION
                    '0016 requires manual resolution of unprovable metric provenance'
                    USING ERRCODE = '55000';
            END IF;
        END;
        $$
        """
    )


def _create_reference_uniqueness() -> None:
    op.create_unique_constraint(
        "uq_chunks_tenant_chunk_revision",
        "chunks",
        ["tenant_key", "chunk_id", "source_revision_id"],
    )
    op.create_unique_constraint(
        "uq_model_runs_tenant_task_run",
        "model_runs",
        ["tenant_key", "task_id", "model_run_id"],
    )
    op.create_unique_constraint(
        "uq_claims_tenant_task_claim",
        "claims",
        ["tenant_key", "task_id", "claim_id"],
    )


def _create_evidence_bundle_versions() -> None:
    op.create_table(
        "research_evidence_bundle_versions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("bundle_hash", sa.String(64), nullable=False),
        sa.Column("acl_snapshot_id", UUID, nullable=False),
        sa.Column("index_generation", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "evidence_bundle_version > 0",
            name="research_evidence_bundle_version_positive",
        ),
        sa.CheckConstraint(
            "bundle_hash ~ '^[0-9a-f]{64}$'",
            name="research_evidence_bundle_hash_sha256",
        ),
        sa.CheckConstraint(
            "index_generation >= 0",
            name="research_evidence_bundle_generation_nonnegative",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "acl_snapshot_id"],
            ["acl_check_runs.tenant_key", "acl_check_runs.acl_check_run_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "evidence_bundle_version"),
    )


def _create_worker_output_commits() -> None:
    op.create_table(
        "worker_output_commits",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("output_hash", sa.String(64), nullable=False),
        sa.Column("model_run_id", UUID, nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("committed_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "output_hash ~ '^[0-9a-f]{64}$'",
            name="worker_output_commit_hash_sha256",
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
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "model_run_id"],
            ["model_runs.tenant_key", "model_runs.task_id", "model_runs.model_run_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "evidence_bundle_version"],
            [
                "research_evidence_bundle_versions.tenant_key",
                "research_evidence_bundle_versions.task_id",
                "research_evidence_bundle_versions.evidence_bundle_version",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "worker_run_id"),
    )


def _create_metric_request_tables() -> None:
    op.create_table(
        "metric_requests",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("metric_request_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("metric_definition_id", UUID, nullable=False),
        sa.Column("subquestion_id", UUID, nullable=False),
        sa.Column("claim_id", UUID, nullable=True),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("result_unit", sa.String(128), nullable=False),
        sa.Column("result_grain", sa.String(128), nullable=False),
        sa.Column("result_window", sa.String(255), nullable=False),
        sa.Column("timezone", sa.String(128), nullable=False),
        sa.Column("top_k", sa.Integer(), nullable=True),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("block_reason", sa.String(255), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "operation IN ('count', 'count_distinct', 'sum', 'mean', 'median', "
            "'ratio', 'percent_change', 'share', 'top_k_share')",
            name="metric_request_operation",
        ),
        sa.CheckConstraint(
            "input_hash ~ '^[0-9a-f]{64}$'",
            name="metric_request_input_hash_sha256",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'succeeded', 'blocked')",
            name="metric_request_status",
        ),
        sa.CheckConstraint(
            "(status = 'pending' AND block_reason IS NULL) OR "
            "(status = 'succeeded' AND block_reason IS NULL) OR "
            "(status = 'blocked' AND block_reason IS NOT NULL "
            "AND btrim(block_reason) <> '')",
            name="metric_request_status_consistency",
        ),
        sa.CheckConstraint(
            "(operation = 'top_k_share' AND top_k IS NOT NULL AND top_k > 0) OR "
            "(operation <> 'top_k_share' AND top_k IS NULL)",
            name="metric_request_top_k_consistency",
        ),
        sa.CheckConstraint(
            "btrim(result_unit) <> '' AND btrim(result_grain) <> '' "
            "AND btrim(result_window) <> '' AND btrim(timezone) <> ''",
            name="metric_request_scope_nonempty",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="RESTRICT",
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
        sa.ForeignKeyConstraint(
            ["tenant_key", "metric_definition_id"],
            ["metric_definitions.tenant_key", "metric_definitions.metric_definition_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "claim_id"],
            ["claims.tenant_key", "claims.task_id", "claims.claim_id"],
            name="fk_metric_requests_exact_claim",
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "metric_request_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "task_id",
            "claim_id",
            name="uq_metric_requests_claim",
        ),
    )
    op.create_table(
        "metric_request_operands",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("metric_request_id", UUID, nullable=False),
        sa.Column("operand_id", UUID, nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("role", sa.String(32), nullable=False),
        sa.Column("value", sa.Numeric(38, 12), nullable=False),
        sa.Column("distinct_key", sa.String(512), nullable=True),
        sa.Column("entity_id", UUID, nullable=True),
        sa.Column("source_id", UUID, nullable=False),
        sa.Column("chunk_id", UUID, nullable=False),
        sa.Column("unit", sa.String(128), nullable=False),
        sa.Column("grain", sa.String(128), nullable=False),
        sa.Column("window", sa.String(255), nullable=False),
        sa.Column("timezone", sa.String(128), nullable=False),
        sa.CheckConstraint(
            "ordinal >= 0",
            name="metric_request_operand_ordinal_nonnegative",
        ),
        sa.CheckConstraint(
            "role IN ('value', 'numerator', 'denominator', 'baseline', 'current')",
            name="metric_request_operand_role",
        ),
        sa.CheckConstraint(
            "btrim(unit) <> '' AND btrim(grain) <> '' "
            "AND btrim(\"window\") <> '' AND btrim(timezone) <> ''",
            name="metric_request_operand_scope_nonempty",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "metric_request_id"],
            [
                "metric_requests.tenant_key",
                "metric_requests.task_id",
                "metric_requests.metric_request_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "chunk_id"],
            ["chunks.tenant_key", "chunks.chunk_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint(
            "tenant_key", "task_id", "metric_request_id", "operand_id"
        ),
        sa.UniqueConstraint(
            "tenant_key",
            "task_id",
            "metric_request_id",
            "ordinal",
            name="uq_metric_request_operand_ordinal",
        ),
    )


def _create_gap_and_contradiction_tables() -> None:
    op.create_table(
        "evidence_gaps",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("gap_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("subquestion_id", UUID, nullable=False),
        sa.Column("description", sa.String(4096), nullable=False),
        sa.Column("caused_by", sa.String(255), nullable=False),
        sa.Column("impact", sa.String(4096), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "btrim(description) <> '' AND btrim(caused_by) <> ''",
            name="evidence_gap_text_nonempty",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="RESTRICT",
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
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "gap_id"),
    )
    op.create_table(
        "claim_contradictions",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("contradiction_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("subquestion_id", UUID, nullable=False),
        sa.Column("claim_id_a", UUID, nullable=False),
        sa.Column("claim_id_b", UUID, nullable=False),
        sa.Column("dimension", sa.String(255), nullable=False),
        sa.Column("detail", sa.String(4096), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "claim_id_a <> claim_id_b",
            name="claim_contradiction_distinct_claims",
        ),
        sa.CheckConstraint(
            "btrim(dimension) <> ''",
            name="claim_contradiction_dimension_nonempty",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id"],
            ["research_tasks.tenant_key", "research_tasks.task_id"],
            ondelete="RESTRICT",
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
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "claim_id_a"],
            ["claims.tenant_key", "claims.task_id", "claims.claim_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "claim_id_b"],
            ["claims.tenant_key", "claims.task_id", "claims.claim_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "contradiction_id"),
    )


def _extend_existing_tables() -> None:
    op.add_column("observations", sa.Column("source_id", UUID, nullable=True))
    op.add_column("observations", sa.Column("chunk_id", UUID, nullable=True))
    op.add_column(
        "observations",
        sa.Column(
            "lineage_status",
            sa.String(32),
            server_default="legacy_unbound",
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "observation_lineage_status_consistency",
        "observations",
        "(lineage_status = 'legacy_unbound' AND source_id IS NULL AND chunk_id IS NULL) "
        "OR (lineage_status = 'bound' AND source_id IS NOT NULL AND chunk_id IS NOT NULL)",
    )
    op.create_foreign_key(
        "fk_observations_exact_source_revision",
        "observations",
        "source_revisions",
        ["tenant_key", "source_id", "source_revision_id"],
        ["tenant_key", "source_id", "source_revision_id"],
        ondelete="CASCADE",
    )
    op.create_foreign_key(
        "fk_observations_exact_chunk_revision",
        "observations",
        "chunks",
        ["tenant_key", "chunk_id", "source_revision_id"],
        ["tenant_key", "chunk_id", "source_revision_id"],
        ondelete="CASCADE",
    )

    op.add_column(
        "metric_computations",
        sa.Column("metric_request_id", UUID, nullable=False),
    )
    op.add_column(
        "metric_computations",
        sa.Column("formula_version", sa.String(128), nullable=False),
    )
    op.add_column(
        "metric_computations",
        sa.Column("rounding_policy", sa.String(128), nullable=False),
    )
    op.create_check_constraint(
        "metric_computation_replay_metadata_nonempty",
        "metric_computations",
        "btrim(formula_version) <> '' AND btrim(rounding_policy) <> ''",
    )
    op.create_foreign_key(
        "fk_metric_computations_exact_request",
        "metric_computations",
        "metric_requests",
        ["tenant_key", "task_id", "metric_request_id"],
        ["tenant_key", "task_id", "metric_request_id"],
        ondelete="RESTRICT",
    )
    op.create_unique_constraint(
        "uq_metric_computation_request",
        "metric_computations",
        ["tenant_key", "task_id", "metric_request_id"],
    )

    op.add_column(
        "research_dossier_versions",
        sa.Column("dossier_id", UUID, nullable=True),
    )
    op.create_unique_constraint(
        "uq_research_dossier_identity_version",
        "research_dossier_versions",
        ["tenant_key", "task_id", "dossier_id", "version"],
    )


def _create_function(sql: str, function_name: str) -> None:
    op.execute(sql)
    op.execute(f"REVOKE ALL PRIVILEGES ON FUNCTION {function_name}() FROM PUBLIC")


def _create_metric_request_state_triggers() -> None:
    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_metric_request_transition()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF current_user = 'gtm_agent_app'
                   AND (NEW.status <> 'pending' OR NEW.block_reason IS NOT NULL) THEN
                    RAISE EXCEPTION
                        'application metric requests must start pending without a block reason'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;

            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'metric requests cannot be deleted'
                    USING ERRCODE = '55000';
            END IF;

            IF OLD.status <> 'pending'
               OR NEW.status NOT IN ('succeeded', 'blocked') THEN
                RAISE EXCEPTION 'metric request terminalization must be one-way and exact'
                    USING ERRCODE = '55000';
            END IF;

            IF NEW.tenant_key IS DISTINCT FROM OLD.tenant_key
               OR NEW.task_id IS DISTINCT FROM OLD.task_id
               OR NEW.metric_request_id IS DISTINCT FROM OLD.metric_request_id
               OR NEW.worker_run_id IS DISTINCT FROM OLD.worker_run_id
               OR NEW.metric_definition_id IS DISTINCT FROM OLD.metric_definition_id
               OR NEW.subquestion_id IS DISTINCT FROM OLD.subquestion_id
               OR NEW.claim_id IS DISTINCT FROM OLD.claim_id
               OR NEW.operation IS DISTINCT FROM OLD.operation
               OR NEW.result_unit IS DISTINCT FROM OLD.result_unit
               OR NEW.result_grain IS DISTINCT FROM OLD.result_grain
               OR NEW.result_window IS DISTINCT FROM OLD.result_window
               OR NEW.timezone IS DISTINCT FROM OLD.timezone
               OR NEW.top_k IS DISTINCT FROM OLD.top_k
               OR NEW.input_hash IS DISTINCT FROM OLD.input_hash
               OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
                RAISE EXCEPTION 'metric request payload is append-once'
                    USING ERRCODE = '55000';
            END IF;

            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_metric_request_transition",
    )
    op.execute(
        "CREATE TRIGGER metric_requests_state_guard "
        "BEFORE INSERT OR UPDATE OR DELETE ON public.metric_requests FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_metric_request_transition()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_metric_request_terminal_fact()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            request_status text;
            request_block_reason text;
            computation_count bigint;
        BEGIN
            SELECT request.status, request.block_reason
              INTO request_status, request_block_reason
              FROM public.metric_requests AS request
             WHERE request.tenant_key = NEW.tenant_key
               AND request.task_id = NEW.task_id
               AND request.metric_request_id = NEW.metric_request_id;

            IF NOT FOUND THEN
                RAISE EXCEPTION 'metric request terminal fact is missing'
                    USING ERRCODE = '55000';
            END IF;

            SELECT COUNT(*)
              INTO computation_count
              FROM public.metric_computations AS computation
             WHERE computation.tenant_key = NEW.tenant_key
               AND computation.task_id = NEW.task_id
               AND computation.metric_request_id = NEW.metric_request_id;

            IF request_status = 'succeeded' AND computation_count <> 1 THEN
                RAISE EXCEPTION
                    'succeeded metric request requires exactly one computation'
                    USING ERRCODE = '55000';
            ELSIF request_status = 'blocked'
                  AND (
                      request_block_reason IS NULL
                      OR btrim(request_block_reason) = ''
                      OR computation_count <> 0
                  ) THEN
                RAISE EXCEPTION
                    'blocked metric request requires a reason and no computation'
                    USING ERRCODE = '55000';
            ELSIF request_status = 'pending' AND computation_count <> 0 THEN
                RAISE EXCEPTION 'pending metric request cannot have a computation'
                    USING ERRCODE = '55000';
            END IF;

            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_metric_request_terminal_fact",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER metric_requests_terminal_fact "
        "AFTER INSERT OR UPDATE ON public.metric_requests "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_metric_request_terminal_fact()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_metric_request_claim_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            exact_binding_count bigint;
        BEGIN
            IF NEW.claim_id IS NULL THEN
                RETURN NEW;
            END IF;

            SELECT COUNT(*)
              INTO exact_binding_count
              FROM public.metric_requests AS request
              JOIN public.claims AS claim
                ON claim.tenant_key = request.tenant_key
               AND claim.task_id = request.task_id
               AND claim.claim_id = request.claim_id
              JOIN public.worker_output_commits AS output
                ON output.tenant_key = request.tenant_key
               AND output.task_id = request.task_id
               AND output.worker_run_id = request.worker_run_id
               AND output.model_run_id = claim.model_run_id
             WHERE request.tenant_key = NEW.tenant_key
               AND request.task_id = NEW.task_id
               AND request.metric_request_id = NEW.metric_request_id
               AND claim.claim_type = 'calculation'
               AND claim.metric_definition_id = request.metric_definition_id
               AND output.worker_run_id = request.worker_run_id
               AND output.model_run_id = claim.model_run_id;

            IF exact_binding_count <> 1 THEN
                RAISE EXCEPTION
                    'linked metric request requires one exact calculation Claim and output commit'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_metric_request_claim_binding",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER metric_requests_exact_claim_binding "
        "AFTER INSERT OR UPDATE ON public.metric_requests "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_metric_request_claim_binding()"
    )


def _create_lineage_functions_and_triggers() -> None:
    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_worker_output_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            worker_status text;
            worker_hash text;
            model_status text;
            model_request_id uuid;
            model_hash text;
        BEGIN
            SELECT worker.status, worker.output_hash
              INTO worker_status, worker_hash
              FROM public.research_worker_runs AS worker
             WHERE worker.tenant_key = NEW.tenant_key
               AND worker.task_id = NEW.task_id
               AND worker.worker_run_id = NEW.worker_run_id;

            SELECT model.status, model.request_id, model.output_hash
              INTO model_status, model_request_id, model_hash
              FROM public.model_runs AS model
             WHERE model.tenant_key = NEW.tenant_key
               AND model.task_id = NEW.task_id
               AND model.model_run_id = NEW.model_run_id;

            IF worker_status <> 'succeeded'
               OR worker_hash IS DISTINCT FROM NEW.output_hash
               OR model_status <> 'succeeded'
               OR model_request_id IS DISTINCT FROM NEW.worker_run_id
               OR model_hash IS NULL THEN
                RAISE EXCEPTION 'worker output commit is not bound to exact terminal facts'
                    USING ERRCODE = '55000';
            END IF;

            IF EXISTS (
                SELECT 1
                  FROM public.claims AS claim
                 WHERE claim.tenant_key = NEW.tenant_key
                   AND claim.task_id = NEW.task_id
                   AND claim.model_run_id = NEW.model_run_id
                   AND claim.claim_type = 'calculation'
                   AND 1 <> (
                        SELECT COUNT(*)
                          FROM public.metric_requests AS request
                         WHERE request.tenant_key = claim.tenant_key
                           AND request.task_id = claim.task_id
                           AND request.claim_id = claim.claim_id
                           AND request.worker_run_id = NEW.worker_run_id
                           AND request.metric_definition_id = claim.metric_definition_id
                   )
            ) THEN
                RAISE EXCEPTION
                    'calculation Claim requires exactly one linked metric request'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_worker_output_binding",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER worker_output_commits_exact_binding "
        "AFTER INSERT ON public.worker_output_commits "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_worker_output_binding()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_observation_lineage()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF current_user = 'gtm_agent_app'
               AND (
                   NEW.lineage_status <> 'bound'
                   OR NEW.source_id IS NULL
                   OR NEW.chunk_id IS NULL
               ) THEN
                RAISE EXCEPTION 'new application observations require exact bound lineage'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW.lineage_status = 'bound' AND NOT EXISTS (
                SELECT 1
                  FROM public.chunks AS chunk
                  JOIN public.source_revisions AS revision
                    ON revision.tenant_key = chunk.tenant_key
                   AND revision.source_revision_id = chunk.source_revision_id
                 WHERE chunk.tenant_key = NEW.tenant_key
                   AND chunk.chunk_id = NEW.chunk_id
                   AND revision.source_revision_id = NEW.source_revision_id
                   AND revision.source_id = NEW.source_id
            ) THEN
                RAISE EXCEPTION 'observation chunk/source lineage mismatch'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_observation_lineage",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER observations_exact_lineage "
        "AFTER INSERT OR UPDATE ON public.observations "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_observation_lineage()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_metric_operand_lineage()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.chunks AS chunk
                  JOIN public.source_revisions AS revision
                    ON revision.tenant_key = chunk.tenant_key
                   AND revision.source_revision_id = chunk.source_revision_id
                 WHERE chunk.tenant_key = NEW.tenant_key
                   AND chunk.chunk_id = NEW.chunk_id
                   AND revision.source_id = NEW.source_id
            ) THEN
                RAISE EXCEPTION 'metric operand chunk/source lineage mismatch'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_metric_operand_lineage",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER metric_request_operands_exact_lineage "
        "AFTER INSERT ON public.metric_request_operands "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_metric_operand_lineage()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_claim_evidence_root()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            expected_root_source_id uuid;
        BEGIN
            SELECT COALESCE(source.root_source_id, source.source_id)
              INTO expected_root_source_id
              FROM public.chunks AS chunk
              JOIN public.source_revisions AS revision
                ON revision.tenant_key = chunk.tenant_key
               AND revision.source_revision_id = chunk.source_revision_id
              JOIN public.sources AS source
                ON source.tenant_key = revision.tenant_key
               AND source.source_id = revision.source_id
             WHERE chunk.tenant_key = NEW.tenant_key
               AND chunk.chunk_id = NEW.chunk_id;

            IF expected_root_source_id IS NULL
               OR NEW.root_source_id IS DISTINCT FROM expected_root_source_id THEN
                RAISE EXCEPTION 'ClaimEvidence root does not match exact chunk source root'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_claim_evidence_root",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER claim_evidence_exact_root "
        "AFTER INSERT OR UPDATE ON public.claim_evidence "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_claim_evidence_root()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_metric_computation_request()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            request_status text;
            request_definition_id uuid;
            request_operation text;
            request_input_hash text;
            request_unit text;
        BEGIN
            SELECT request.status, request.metric_definition_id, request.operation,
                   request.input_hash, request.result_unit
              INTO request_status, request_definition_id, request_operation,
                   request_input_hash, request_unit
              FROM public.metric_requests AS request
             WHERE request.tenant_key = NEW.tenant_key
               AND request.task_id = NEW.task_id
               AND request.metric_request_id = NEW.metric_request_id;

            IF request_status <> 'succeeded'
               OR request_definition_id IS DISTINCT FROM NEW.metric_definition_id
               OR request_operation IS DISTINCT FROM NEW.operation
               OR request_input_hash IS DISTINCT FROM NEW.input_hash
               OR request_unit IS DISTINCT FROM NEW.unit THEN
                RAISE EXCEPTION 'metric computation is not bound to one succeeded exact request'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_metric_computation_request",
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER metric_computations_exact_request "
        "AFTER INSERT OR UPDATE ON public.metric_computations "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_metric_computation_request()"
    )

    _create_function(
        """
        CREATE FUNCTION public.enforce_m1a_dossier_identity()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF current_user = 'gtm_agent_app' AND NEW.dossier_id IS NULL THEN
                RAISE EXCEPTION 'new application dossier versions require dossier_id'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """,
        "public.enforce_m1a_dossier_identity",
    )
    op.execute(
        "CREATE TRIGGER research_dossier_versions_identity "
        "BEFORE INSERT ON public.research_dossier_versions FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_dossier_identity()"
    )


def _create_append_only_triggers() -> None:
    _create_function(
        """
        CREATE FUNCTION public.reject_m1a_append_only_mutation()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            RAISE EXCEPTION '% is append-only', TG_TABLE_NAME
                USING ERRCODE = '55000';
        END;
        $$
        """,
        "public.reject_m1a_append_only_mutation",
    )
    for table_name, trigger_name in _APPEND_ONLY_TRIGGERS:
        op.execute(
            f"CREATE TRIGGER {trigger_name} "
            f"BEFORE UPDATE OR DELETE ON public.{table_name} FOR EACH ROW "
            "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
        )


def _revoke_table_and_column_privileges(table_name: str) -> None:
    bind = op.get_bind()
    preparer = bind.dialect.identifier_preparer
    quoted_table = preparer.quote(table_name)
    columns = tuple(
        str(column_name)
        for column_name in bind.execute(
            sa.text(
                "SELECT attribute.attname FROM pg_attribute AS attribute "
                "WHERE attribute.attrelid = CAST(:table_name AS regclass) "
                "AND attribute.attnum > 0 AND NOT attribute.attisdropped "
                "ORDER BY attribute.attnum"
            ),
            {"table_name": table_name},
        ).scalars()
    )
    quoted_columns = ", ".join(preparer.quote(column_name) for column_name in columns)
    for role_name in ("gtm_agent_app", "PUBLIC"):
        op.execute(
            "REVOKE ALL PRIVILEGES "
            f"({quoted_columns}) ON TABLE {quoted_table} FROM {role_name} CASCADE"
        )
        op.execute(
            f"REVOKE ALL PRIVILEGES ON TABLE {quoted_table} FROM {role_name} CASCADE"
        )


def _canonicalize_evidence_permissions() -> None:
    for table_name in _EXACT_PERMISSION_TABLES:
        _revoke_table_and_column_privileges(table_name)
    select_insert_tables = ", ".join(_EXACT_PERMISSION_TABLES)
    op.execute(
        f"GRANT SELECT, INSERT ON TABLE {select_insert_tables} TO gtm_agent_app"
    )
    op.execute(
        "GRANT UPDATE (confidence_level, validation_state) "
        "ON TABLE claims TO gtm_agent_app"
    )
    op.execute(
        "GRANT UPDATE (entailment_verified, evidence_valid, numeric_reproduced) "
        "ON TABLE claim_evidence TO gtm_agent_app"
    )
    op.execute(
        "GRANT UPDATE (status, block_reason) ON TABLE metric_requests TO gtm_agent_app"
    )


def _restore_0015_application_permissions() -> None:
    for table_name in (
        "observations",
        "claims",
        "claim_evidence",
        "metric_computations",
        "research_dossier_versions",
        "model_runs",
    ):
        _revoke_table_and_column_privileges(table_name)
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE observations, claims, "
        "claim_evidence TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT, UPDATE ON TABLE metric_computations TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT ON TABLE research_dossier_versions TO gtm_agent_app"
    )
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE model_runs TO gtm_agent_app"
    )


def _assert_m1a_downgrade_safe() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM research_evidence_bundle_versions)
               OR EXISTS (SELECT 1 FROM worker_output_commits)
               OR EXISTS (SELECT 1 FROM metric_requests)
               OR EXISTS (SELECT 1 FROM metric_request_operands)
               OR EXISTS (SELECT 1 FROM evidence_gaps)
               OR EXISTS (SELECT 1 FROM claim_contradictions)
               OR EXISTS (SELECT 1 FROM metric_computations)
               OR EXISTS (
                    SELECT 1 FROM observations
                    WHERE lineage_status <> 'legacy_unbound'
                       OR source_id IS NOT NULL
                       OR chunk_id IS NOT NULL
               )
               OR EXISTS (
                    SELECT 1 FROM research_dossier_versions
                    WHERE dossier_id IS NOT NULL
               ) THEN
                RAISE EXCEPTION
                    '0016 downgrade refused: non-legacy facts require forward fix'
                    USING ERRCODE = '55000';
            END IF;
        END;
        $$
        """
    )


def upgrade() -> None:
    _preflight_m1a_evidence_integrity()
    _create_reference_uniqueness()
    _create_evidence_bundle_versions()
    _create_worker_output_commits()
    _create_metric_request_tables()
    _create_gap_and_contradiction_tables()
    _extend_existing_tables()
    _create_metric_request_state_triggers()
    _create_lineage_functions_and_triggers()
    _create_append_only_triggers()
    _canonicalize_evidence_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    _assert_m1a_downgrade_safe()

    for table_name, trigger_name in reversed(_APPEND_ONLY_TRIGGERS):
        op.execute(f"DROP TRIGGER {trigger_name} ON public.{table_name}")
    op.execute("DROP FUNCTION public.reject_m1a_append_only_mutation()")

    for trigger_name, table_name in (
        ("metric_requests_exact_claim_binding", "metric_requests"),
        ("metric_requests_terminal_fact", "metric_requests"),
        ("metric_requests_state_guard", "metric_requests"),
        ("research_dossier_versions_identity", "research_dossier_versions"),
        ("metric_computations_exact_request", "metric_computations"),
        ("claim_evidence_exact_root", "claim_evidence"),
        ("observations_exact_lineage", "observations"),
        ("metric_request_operands_exact_lineage", "metric_request_operands"),
        ("worker_output_commits_exact_binding", "worker_output_commits"),
    ):
        op.execute(f"DROP TRIGGER {trigger_name} ON public.{table_name}")
    for function_name in (
        "enforce_m1a_metric_request_claim_binding",
        "enforce_m1a_metric_request_terminal_fact",
        "enforce_m1a_metric_request_transition",
        "enforce_m1a_dossier_identity",
        "enforce_m1a_metric_computation_request",
        "enforce_m1a_claim_evidence_root",
        "enforce_m1a_metric_operand_lineage",
        "enforce_m1a_observation_lineage",
        "enforce_m1a_worker_output_binding",
    ):
        op.execute(f"DROP FUNCTION public.{function_name}()")

    op.drop_constraint(
        "uq_research_dossier_identity_version",
        "research_dossier_versions",
        type_="unique",
    )
    op.drop_column("research_dossier_versions", "dossier_id")

    op.drop_constraint(
        "uq_metric_computation_request",
        "metric_computations",
        type_="unique",
    )
    op.drop_constraint(
        "fk_metric_computations_exact_request",
        "metric_computations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "metric_computation_replay_metadata_nonempty",
        "metric_computations",
        type_="check",
    )
    op.drop_column("metric_computations", "rounding_policy")
    op.drop_column("metric_computations", "formula_version")
    op.drop_column("metric_computations", "metric_request_id")

    op.drop_constraint(
        "fk_observations_exact_chunk_revision",
        "observations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_observations_exact_source_revision",
        "observations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "observation_lineage_status_consistency",
        "observations",
        type_="check",
    )
    op.drop_column("observations", "lineage_status")
    op.drop_column("observations", "chunk_id")
    op.drop_column("observations", "source_id")

    for table_name in (
        "claim_contradictions",
        "evidence_gaps",
        "metric_request_operands",
        "worker_output_commits",
        "metric_requests",
        "research_evidence_bundle_versions",
    ):
        op.drop_table(table_name)

    op.drop_constraint(
        "uq_claims_tenant_task_claim",
        "claims",
        type_="unique",
    )
    op.drop_constraint(
        "uq_model_runs_tenant_task_run",
        "model_runs",
        type_="unique",
    )
    op.drop_constraint(
        "uq_chunks_tenant_chunk_revision",
        "chunks",
        type_="unique",
    )
    _restore_0015_application_permissions()

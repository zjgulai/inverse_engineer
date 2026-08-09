from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Table,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID

from app.db.base import Base
from app.db.models.identity import UUID_DEFAULT

UUID = PGUUID(as_uuid=True)
MONEY = Numeric(24, 12)


research_contracts = Table(
    "research_contracts",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("contract_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("current_revision", Integer, nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("current_revision > 0", name="research_contract_current_revision_positive"),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "contract_id", "current_revision"],
        [
            "research_contract_revisions.tenant_key",
            "research_contract_revisions.task_id",
            "research_contract_revisions.contract_id",
            "research_contract_revisions.revision",
        ],
        name="fk_research_contracts_current_revision",
        deferrable=True,
        initially="DEFERRED",
        use_alter=True,
    ),
    UniqueConstraint("tenant_key", "task_id"),
    UniqueConstraint("tenant_key", "task_id", "contract_id"),
)

research_contract_revisions = Table(
    "research_contract_revisions",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("contract_revision_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("contract_id", UUID, nullable=False),
    Column("revision", Integer, nullable=False),
    Column("contract_hash", String(64), nullable=False),
    Column("contract_payload", JSONB, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("revision > 0", name="research_contract_revision_positive"),
    CheckConstraint(
        "char_length(contract_hash) = 64",
        name="research_contract_revision_hash_length",
    ),
    CheckConstraint(
        "jsonb_typeof(contract_payload) = 'object'",
        name="research_contract_revision_payload_object",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "contract_id"],
        [
            "research_contracts.tenant_key",
            "research_contracts.task_id",
            "research_contracts.contract_id",
        ],
        ondelete="CASCADE",
    ),
    UniqueConstraint("tenant_key", "task_id", "contract_id", "revision"),
)

research_contract_approvals = Table(
    "research_contract_approvals",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("approval_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("contract_id", UUID, nullable=False),
    Column("revision", Integer, nullable=False),
    Column("approver_user_id", UUID, nullable=False),
    Column("action_token_hash", String(64), nullable=False),
    Column("approved_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "char_length(action_token_hash) = 64",
        name="research_contract_approval_token_hash_length",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "contract_id", "revision"],
        [
            "research_contract_revisions.tenant_key",
            "research_contract_revisions.task_id",
            "research_contract_revisions.contract_id",
            "research_contract_revisions.revision",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "approver_user_id"],
        ["principals.tenant_key", "principals.principal_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "action_token_hash"),
    UniqueConstraint("tenant_key", "task_id", "contract_id", "revision"),
)

research_plan_action_tokens = Table(
    "research_plan_action_tokens",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("action_token_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("contract_id", UUID, nullable=False),
    Column("contract_revision", Integer, nullable=False),
    Column("contract_hash", String(64), nullable=False),
    Column("task_row_version", Integer, nullable=False),
    Column("action", String(16), nullable=False),
    Column("actor_principal_id", UUID, nullable=False),
    Column("token_digest", String(64), nullable=False),
    Column("pepper_key_id", String(64), nullable=False),
    Column("issued_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    CheckConstraint(
        "contract_revision > 0",
        name="research_plan_action_token_revision_positive",
    ),
    CheckConstraint(
        "contract_hash ~ '^[0-9a-f]{64}$'",
        name="research_plan_action_token_contract_hash",
    ),
    CheckConstraint(
        "task_row_version > 0",
        name="research_plan_action_token_row_version_positive",
    ),
    CheckConstraint(
        "action IN ('approve', 'modify', 'cancel')",
        name="research_plan_action_token_action",
    ),
    CheckConstraint(
        "token_digest ~ '^[0-9a-f]{64}$'",
        name="research_plan_action_token_digest",
    ),
    CheckConstraint(
        "expires_at > issued_at AND expires_at <= issued_at + interval '14 days'",
        name="research_plan_action_token_expiry",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "contract_id", "contract_revision"],
        [
            "research_contract_revisions.tenant_key",
            "research_contract_revisions.task_id",
            "research_contract_revisions.contract_id",
            "research_contract_revisions.revision",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "actor_principal_id"],
        ["principals.tenant_key", "principals.principal_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "token_digest"),
    UniqueConstraint(
        "tenant_key",
        "action_token_id",
        "task_id",
        "contract_id",
        "contract_revision",
        "contract_hash",
        "task_row_version",
        "action",
        "actor_principal_id",
        name="uq_research_plan_action_token_scope",
    ),
)

research_plan_action_receipts = Table(
    "research_plan_action_receipts",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("action_receipt_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("action_token_id", UUID, nullable=False),
    Column("task_id", UUID, nullable=False),
    Column("contract_id", UUID, nullable=False),
    Column("contract_revision", Integer, nullable=False),
    Column("contract_hash", String(64), nullable=False),
    Column("task_row_version", Integer, nullable=False),
    Column("action", String(16), nullable=False),
    Column("actor_principal_id", UUID, nullable=False),
    Column("result_state", String(32), nullable=False),
    Column("result_revision", Integer, nullable=False),
    Column("correlation_id", UUID, nullable=False),
    Column("processed_at", DateTime(timezone=True), nullable=False),
    CheckConstraint(
        "result_revision > 0",
        name="research_plan_action_receipt_revision_positive",
    ),
    CheckConstraint(
        "(action = 'approve' AND result_state = 'QUEUED' "
        "AND result_revision = contract_revision) OR "
        "(action = 'modify' AND result_state = 'AWAITING_APPROVAL' "
        "AND result_revision = contract_revision + 1) OR "
        "(action = 'cancel' AND result_state = 'CANCELLED' "
        "AND result_revision = contract_revision)",
        name="research_plan_action_receipt_result",
    ),
    ForeignKeyConstraint(
        [
            "tenant_key",
            "action_token_id",
            "task_id",
            "contract_id",
            "contract_revision",
            "contract_hash",
            "task_row_version",
            "action",
            "actor_principal_id",
        ],
        [
            "research_plan_action_tokens.tenant_key",
            "research_plan_action_tokens.action_token_id",
            "research_plan_action_tokens.task_id",
            "research_plan_action_tokens.contract_id",
            "research_plan_action_tokens.contract_revision",
            "research_plan_action_tokens.contract_hash",
            "research_plan_action_tokens.task_row_version",
            "research_plan_action_tokens.action",
            "research_plan_action_tokens.actor_principal_id",
        ],
        name="fk_research_plan_action_receipt_scope",
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "action_token_id"),
)

research_budgets = Table(
    "research_budgets",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("contract_id", UUID, nullable=False),
    Column("contract_revision", Integer, nullable=False),
    Column("max_cost_usd", MONEY, nullable=False),
    Column("reserved_cost_usd", MONEY, nullable=False, server_default=text("0")),
    Column("spent_cost_usd", MONEY, nullable=False, server_default=text("0")),
    Column("source_limit", Integer, nullable=False),
    Column("reserved_source_slots", Integer, nullable=False, server_default=text("0")),
    Column("consumed_source_slots", Integer, nullable=False, server_default=text("0")),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("max_cost_usd > 0", name="research_budget_max_cost_positive"),
    CheckConstraint("reserved_cost_usd >= 0", name="research_budget_reserved_cost_nonnegative"),
    CheckConstraint("spent_cost_usd >= 0", name="research_budget_spent_cost_nonnegative"),
    CheckConstraint(
        "reserved_cost_usd + spent_cost_usd <= max_cost_usd",
        name="research_budget_cost_within_cap",
    ),
    CheckConstraint("source_limit > 0", name="research_budget_source_limit_positive"),
    CheckConstraint(
        "reserved_source_slots >= 0",
        name="research_budget_reserved_sources_nonnegative",
    ),
    CheckConstraint(
        "consumed_source_slots >= 0",
        name="research_budget_consumed_sources_nonnegative",
    ),
    CheckConstraint(
        "reserved_source_slots + consumed_source_slots <= source_limit",
        name="research_budget_sources_within_limit",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "contract_id", "contract_revision"],
        [
            "research_contract_approvals.tenant_key",
            "research_contract_approvals.task_id",
            "research_contract_approvals.contract_id",
            "research_contract_approvals.revision",
        ],
        ondelete="RESTRICT",
    ),
)

budget_reservations = Table(
    "budget_reservations",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("reservation_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("operation_key", String(512), nullable=False),
    Column("estimated_cost_usd", MONEY, nullable=False),
    Column("source_slots", Integer, nullable=False, server_default=text("0")),
    Column("status", String(32), nullable=False, server_default="reserved"),
    Column("actual_cost_usd", MONEY),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("settled_at", DateTime(timezone=True)),
    CheckConstraint(
        "estimated_cost_usd > 0",
        name="budget_reservation_estimated_cost_positive",
    ),
    CheckConstraint("source_slots >= 0", name="budget_reservation_sources_nonnegative"),
    CheckConstraint(
        "status IN ('reserved', 'settled')",
        name="budget_reservation_status",
    ),
    CheckConstraint(
        "(status = 'reserved' AND actual_cost_usd IS NULL AND settled_at IS NULL) OR "
        "(status = 'settled' AND actual_cost_usd IS NOT NULL "
        "AND actual_cost_usd >= 0 AND actual_cost_usd <= estimated_cost_usd "
        "AND settled_at IS NOT NULL)",
        name="budget_reservation_settlement_consistency",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_budgets.tenant_key", "research_budgets.task_id"],
        ondelete="CASCADE",
    ),
    UniqueConstraint("tenant_key", "task_id", "operation_key"),
)

research_work_items = Table(
    "research_work_items",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("work_item_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("work_item_key", String(512), nullable=False),
    Column("work_kind", String(128), nullable=False),
    Column("state", String(32), nullable=False, server_default="pending"),
    Column("payload_hash", String(64), nullable=False),
    Column("attempt", Integer, nullable=False, server_default=text("1")),
    Column("max_attempts", Integer, nullable=False, server_default=text("3")),
    Column("lease_owner", String(255)),
    Column("lease_generation", UUID),
    Column("lease_expires_at", DateTime(timezone=True)),
    Column("last_heartbeat_at", DateTime(timezone=True)),
    Column("started_at", DateTime(timezone=True)),
    Column("finished_at", DateTime(timezone=True)),
    Column("next_retry_at", DateTime(timezone=True)),
    Column("dispatch_ready_at", DateTime(timezone=True)),
    Column("result_hash", String(64)),
    Column("safe_error_code", String(128)),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "state IN ('pending', 'running', 'succeeded', 'failed_retryable', "
        "'failed_final', 'skipped_cancelled')",
        name="research_work_item_state",
    ),
    CheckConstraint(
        "max_attempts > 0 AND attempt > 0 AND attempt <= max_attempts",
        name="research_work_item_attempt_bounds",
    ),
    CheckConstraint(
        "payload_hash ~ '^[0-9a-f]{64}$'",
        name="research_work_item_payload_hash_sha256",
    ),
    CheckConstraint(
        "result_hash IS NULL OR result_hash ~ '^[0-9a-f]{64}$'",
        name="research_work_item_result_hash_sha256",
    ),
    CheckConstraint(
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
        name="research_work_item_runtime_consistency",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="CASCADE",
    ),
    UniqueConstraint("tenant_key", "task_id", "work_item_key"),
    UniqueConstraint("tenant_key", "task_id", "work_item_id"),
    UniqueConstraint("work_item_id", name="uq_research_work_items_global_id"),
    Index(
        "ix_research_work_items_stale_running",
        "tenant_key",
        "lease_expires_at",
        "work_item_id",
        postgresql_where=text("state = 'running'"),
    ),
    Index(
        "ix_research_work_items_due_retry",
        "tenant_key",
        "next_retry_at",
        "work_item_id",
        postgresql_where=text("state = 'failed_retryable'"),
    ),
    Index(
        "ix_research_work_items_pending",
        "tenant_key",
        "dispatch_ready_at",
        "work_item_id",
        postgresql_where=text(
            "state = 'pending' AND dispatch_ready_at IS NOT NULL"
        ),
    ),
)

research_work_item_dependencies = Table(
    "research_work_item_dependencies",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("work_item_id", UUID, primary_key=True),
    Column("depends_on_work_item_id", UUID, primary_key=True),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "work_item_id <> depends_on_work_item_id",
        name="research_work_item_dependency_no_self_reference",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "work_item_id"],
        [
            "research_work_items.tenant_key",
            "research_work_items.task_id",
            "research_work_items.work_item_id",
        ],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "depends_on_work_item_id"],
        [
            "research_work_items.tenant_key",
            "research_work_items.task_id",
            "research_work_items.work_item_id",
        ],
        ondelete="CASCADE",
    ),
)

research_worker_runs = Table(
    "research_worker_runs",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("worker_run_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("work_item_id", UUID, nullable=False),
    Column("worker_name", String(128), nullable=False),
    Column("attempt", Integer, nullable=False, server_default=text("1")),
    Column("status", String(32), nullable=False, server_default="running"),
    Column("input_hash", String(64), nullable=False),
    Column("output_hash", String(64)),
    Column("started_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("finished_at", DateTime(timezone=True)),
    CheckConstraint("attempt > 0", name="research_worker_run_attempt_positive"),
    CheckConstraint(
        "status IN ('running', 'succeeded', 'failed', 'cancelled')",
        name="research_worker_run_status",
    ),
    CheckConstraint("char_length(input_hash) = 64", name="research_worker_run_input_hash_length"),
    CheckConstraint(
        "output_hash IS NULL OR char_length(output_hash) = 64",
        name="research_worker_run_output_hash_length",
    ),
    CheckConstraint(
        "finished_at IS NULL OR finished_at >= started_at",
        name="research_worker_run_time_order",
    ),
    CheckConstraint(
        "(status = 'running' AND output_hash IS NULL AND finished_at IS NULL) OR "
        "(status = 'succeeded' AND output_hash IS NOT NULL "
        "AND finished_at IS NOT NULL) OR "
        "(status IN ('failed', 'cancelled') AND output_hash IS NULL "
        "AND finished_at IS NOT NULL)",
        name="research_worker_run_runtime_consistency",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "work_item_id"],
        [
            "research_work_items.tenant_key",
            "research_work_items.task_id",
            "research_work_items.work_item_id",
        ],
        ondelete="CASCADE",
    ),
    UniqueConstraint("tenant_key", "task_id", "work_item_id", "attempt"),
    UniqueConstraint("tenant_key", "task_id", "worker_run_id"),
)

research_source_leases = Table(
    "research_source_leases",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("source_lease_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("request_fingerprint", String(64), nullable=False),
    Column("worker_run_id", UUID, nullable=False),
    Column("lease_owner", String(255), nullable=False),
    Column("lease_expires_at", DateTime(timezone=True), nullable=False),
    Column("last_heartbeat_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "char_length(request_fingerprint) = 64",
        name="research_source_lease_fingerprint_length",
    ),
    CheckConstraint(
        "lease_expires_at > last_heartbeat_at",
        name="research_source_lease_expiry_order",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "worker_run_id"],
        [
            "research_worker_runs.tenant_key",
            "research_worker_runs.task_id",
            "research_worker_runs.worker_run_id",
        ],
        ondelete="CASCADE",
    ),
    UniqueConstraint("tenant_key", "task_id", "request_fingerprint"),
)

source_lineage = Table(
    "source_lineage",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("lineage_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("parent_source_id", UUID, nullable=False),
    Column("child_source_id", UUID, nullable=False),
    Column("relation", String(32), nullable=False),
    Column("resolver_version", String(128), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("parent_source_id <> child_source_id", name="source_lineage_no_self_reference"),
    CheckConstraint(
        "relation IN ('canonical_of', 'redirects_to', 'cites', 'syndicates', "
        "'mirrors', 'derived_from')",
        name="source_lineage_relation",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "parent_source_id"],
        ["sources.tenant_key", "sources.source_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "child_source_id"],
        ["sources.tenant_key", "sources.source_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "task_id", "parent_source_id", "child_source_id", "relation"),
)

counterevidence_reviews = Table(
    "counterevidence_reviews",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("counterevidence_review_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("claim_id", UUID, nullable=False),
    Column("worker_run_id", UUID, nullable=False),
    Column("status", String(32), nullable=False, server_default="running"),
    Column("query_hash", String(64), nullable=False),
    Column("result_payload", JSONB),
    Column("started_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("completed_at", DateTime(timezone=True)),
    CheckConstraint(
        "status IN ('running', 'completed', 'failed')",
        name="counterevidence_review_status",
    ),
    CheckConstraint(
        "char_length(query_hash) = 64",
        name="counterevidence_review_query_hash_length",
    ),
    CheckConstraint(
        "completed_at IS NULL OR completed_at >= started_at",
        name="counterevidence_review_time_order",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "claim_id"],
        ["claims.tenant_key", "claims.claim_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "worker_run_id"],
        [
            "research_worker_runs.tenant_key",
            "research_worker_runs.task_id",
            "research_worker_runs.worker_run_id",
        ],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "task_id", "claim_id"),
)

metric_computations = Table(
    "metric_computations",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("metric_computation_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("metric_definition_id", UUID, nullable=False),
    Column("operation_key", String(512), nullable=False),
    Column("operation", String(32), nullable=False),
    Column("operands", JSONB, nullable=False),
    Column("result", Numeric(38, 12), nullable=False),
    Column("unit", String(128), nullable=False),
    Column("input_hash", String(64), nullable=False),
    Column("output_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "operation IN ('count', 'count_distinct', 'sum', 'mean', 'median', 'ratio', "
        "'percent_change', 'share', 'top_k_share')",
        name="metric_computation_operation",
    ),
    CheckConstraint("jsonb_typeof(operands) = 'array'", name="metric_computation_operands_array"),
    CheckConstraint("char_length(input_hash) = 64", name="metric_computation_input_hash_length"),
    CheckConstraint("char_length(output_hash) = 64", name="metric_computation_output_hash_length"),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "metric_definition_id"],
        ["metric_definitions.tenant_key", "metric_definitions.metric_definition_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "task_id", "operation_key"),
)

research_dossier_versions = Table(
    "research_dossier_versions",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("dossier_version_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("task_id", UUID, nullable=False),
    Column("version", Integer, nullable=False),
    Column("contract_id", UUID, nullable=False),
    Column("contract_revision", Integer, nullable=False),
    Column("evidence_bundle_version", Integer, nullable=False),
    Column("task_status", String(32), nullable=False),
    Column("dossier_payload", JSONB, nullable=False),
    Column("dossier_hash", String(64), nullable=False),
    Column("data_cutoff_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("version > 0", name="research_dossier_version_positive"),
    CheckConstraint(
        "evidence_bundle_version > 0",
        name="research_dossier_evidence_bundle_version_positive",
    ),
    CheckConstraint(
        "task_status IN ('COMPLETED', 'PARTIAL')",
        name="research_dossier_task_status",
    ),
    CheckConstraint(
        "jsonb_typeof(dossier_payload) = 'object'",
        name="research_dossier_payload_object",
    ),
    CheckConstraint("char_length(dossier_hash) = 64", name="research_dossier_hash_length"),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "contract_id", "contract_revision"],
        [
            "research_contract_revisions.tenant_key",
            "research_contract_revisions.task_id",
            "research_contract_revisions.contract_id",
            "research_contract_revisions.revision",
        ],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "task_id", "version"),
    UniqueConstraint("tenant_key", "task_id", "dossier_hash"),
)

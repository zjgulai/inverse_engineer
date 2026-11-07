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
    Text,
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
M1A_NUMERIC = Numeric(38, 12)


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
    Column("work_item_id", UUID),
    Column("worker_run_id", UUID),
    Column("attempt", Integer),
    Column("execution_spec_hash", String(64)),
    Column("worker_model_policy_hash", String(64)),
    Column("evidence_bundle_version", Integer),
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
    CheckConstraint(
        "(work_item_id IS NULL AND worker_run_id IS NULL AND attempt IS NULL "
        "AND execution_spec_hash IS NULL AND worker_model_policy_hash IS NULL "
        "AND evidence_bundle_version IS NULL) OR "
        "(work_item_id IS NOT NULL AND worker_run_id IS NOT NULL AND attempt > 0 "
        "AND execution_spec_hash ~ '^[0-9a-f]{64}$' "
        "AND worker_model_policy_hash ~ '^[0-9a-f]{64}$' "
        "AND evidence_bundle_version > 0)",
        name="budget_reservation_worker_binding_all_or_none",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_budgets.tenant_key", "research_budgets.task_id"],
        ondelete="CASCADE",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "work_item_id"],
        [
            "research_work_items.tenant_key",
            "research_work_items.task_id",
            "research_work_items.work_item_id",
        ],
        ondelete="RESTRICT",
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "work_item_id"],
        [
            "research_worker_execution_specs.tenant_key",
            "research_worker_execution_specs.task_id",
            "research_worker_execution_specs.work_item_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "worker_model_policy_hash"],
        [
            "research_worker_model_policies.tenant_key",
            "research_worker_model_policies.policy_hash",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        ondelete="RESTRICT",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "reservation_id",
        name="uq_budget_reservation_tenant_task_reservation",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "worker_run_id",
        name="uq_budget_reservation_worker_run",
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
        postgresql_where=text("state = 'pending' AND dispatch_ready_at IS NOT NULL"),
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
    Column("evidence_bundle_version", Integer),
    Column("schema_version", String(64)),
    Column("result_hash", String(64)),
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
    CheckConstraint(
        "(schema_version IS NULL AND evidence_bundle_version IS NULL "
        "AND result_hash IS NULL) OR "
        "(schema_version = 'counterevidence-v1' "
        "AND evidence_bundle_version IS NOT NULL "
        "AND evidence_bundle_version > 0 "
        "AND result_hash ~ '^[0-9a-f]{64}$' "
        "AND status = 'completed' "
        "AND jsonb_typeof(result_payload) = 'object')",
        name="counterevidence_review_v2_integrity",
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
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
    Column("metric_request_id", UUID, nullable=False),
    Column("metric_definition_id", UUID, nullable=False),
    Column("operation_key", String(512), nullable=False),
    Column("operation", String(32), nullable=False),
    Column("operands", JSONB, nullable=False),
    Column("result", Numeric(38, 12), nullable=False),
    Column("unit", String(128), nullable=False),
    Column("input_hash", String(64), nullable=False),
    Column("output_hash", String(64), nullable=False),
    Column("formula_version", String(128), nullable=False),
    Column("rounding_policy", String(128), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "operation IN ('count', 'count_distinct', 'sum', 'mean', 'median', 'ratio', "
        "'percent_change', 'share', 'top_k_share')",
        name="metric_computation_operation",
    ),
    CheckConstraint("jsonb_typeof(operands) = 'array'", name="metric_computation_operands_array"),
    CheckConstraint("char_length(input_hash) = 64", name="metric_computation_input_hash_length"),
    CheckConstraint("char_length(output_hash) = 64", name="metric_computation_output_hash_length"),
    CheckConstraint(
        "btrim(formula_version) <> '' AND btrim(rounding_policy) <> ''",
        name="metric_computation_replay_metadata_nonempty",
    ),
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "metric_request_id"],
        [
            "metric_requests.tenant_key",
            "metric_requests.task_id",
            "metric_requests.metric_request_id",
        ],
        ondelete="RESTRICT",
        name="fk_metric_computations_exact_request",
    ),
    UniqueConstraint("tenant_key", "task_id", "operation_key"),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "metric_request_id",
        name="uq_metric_computation_request",
    ),
)

research_dossier_versions = Table(
    "research_dossier_versions",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("dossier_version_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("dossier_id", UUID),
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        name="fk_research_dossier_exact_evidence_bundle",
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "task_id", "version"),
    UniqueConstraint("tenant_key", "task_id", "dossier_hash"),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "dossier_id",
        "version",
        name="uq_research_dossier_identity_version",
    ),
)

research_evidence_bundle_versions = Table(
    "research_evidence_bundle_versions",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("evidence_bundle_version", Integer, primary_key=True),
    Column("bundle_hash", String(64), nullable=False),
    Column("acl_snapshot_id", UUID, nullable=False),
    Column("index_generation", Integer, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "evidence_bundle_version > 0",
        name="research_evidence_bundle_version_positive",
    ),
    CheckConstraint(
        "bundle_hash ~ '^[0-9a-f]{64}$'",
        name="research_evidence_bundle_hash_sha256",
    ),
    CheckConstraint(
        "index_generation >= 0",
        name="research_evidence_bundle_generation_nonnegative",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "acl_snapshot_id"],
        ["acl_check_runs.tenant_key", "acl_check_runs.acl_check_run_id"],
        ondelete="RESTRICT",
    ),
)

research_worker_model_policies = Table(
    "research_worker_model_policies",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("policy_id", UUID, primary_key=True),
    Column("schema_version", String(64), nullable=False),
    Column("work_kind", String(128), nullable=False),
    Column("max_input_tokens", Integer, nullable=False),
    Column("max_output_tokens", Integer, nullable=False),
    Column("single_call_cost_cap_usd", MONEY, nullable=False),
    Column("wall_time_cap_seconds", Integer, nullable=False),
    Column("policy_payload_json", Text, nullable=False),
    Column("policy_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "schema_version = 'm1a-worker-model-policy-v1'",
        name="research_worker_model_policy_schema_version",
    ),
    CheckConstraint(
        "work_kind IN ('channel_radar', 'voc_jtbd', 'competitor_research', "
        "'content_analysis', 'opportunity_scoring', 'red_team')",
        name="research_worker_model_policy_work_kind",
    ),
    CheckConstraint(
        "max_input_tokens > 0",
        name="research_worker_model_policy_input_tokens_positive",
    ),
    CheckConstraint(
        "max_output_tokens > 0",
        name="research_worker_model_policy_output_tokens_positive",
    ),
    CheckConstraint(
        "single_call_cost_cap_usd > 0",
        name="research_worker_model_policy_cost_positive",
    ),
    CheckConstraint(
        "wall_time_cap_seconds > 0",
        name="research_worker_model_policy_wall_positive",
    ),
    CheckConstraint(
        "policy_hash ~ '^[0-9a-f]{64}$'",
        name="research_worker_model_policy_hash_sha256",
    ),
    CheckConstraint(
        "jsonb_typeof(policy_payload_json::jsonb) = 'object'",
        name="research_worker_model_policy_payload_object",
    ),
    ForeignKeyConstraint(
        ["tenant_key"],
        ["tenants.tenant_key"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint(
        "tenant_key",
        "work_kind",
        name="uq_research_worker_model_policy_work_kind",
    ),
    UniqueConstraint("tenant_key", "policy_hash"),
)

research_worker_execution_specs = Table(
    "research_worker_execution_specs",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("work_item_id", UUID, primary_key=True),
    Column("schema_version", String(64), nullable=False),
    Column("work_kind", String(128), nullable=False),
    Column("approved_subquestion_id", UUID, nullable=False),
    Column("worker_model_policy_id", UUID, nullable=False),
    Column("worker_model_policy_hash", String(64), nullable=False),
    Column("evidence_bundle_version", Integer, nullable=False),
    Column("spec_payload_json", Text, nullable=False),
    Column("spec_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "schema_version = 'm1a-worker-execution-spec-v1'",
        name="research_worker_execution_spec_schema_version",
    ),
    CheckConstraint(
        "work_kind IN ('channel_radar', 'voc_jtbd', 'competitor_research', "
        "'content_analysis', 'opportunity_scoring', 'red_team')",
        name="research_worker_execution_spec_work_kind",
    ),
    CheckConstraint(
        "evidence_bundle_version > 0",
        name="research_worker_execution_spec_bundle_positive",
    ),
    CheckConstraint(
        "spec_hash ~ '^[0-9a-f]{64}$'",
        name="research_worker_execution_spec_hash_sha256",
    ),
    CheckConstraint(
        "worker_model_policy_hash ~ '^[0-9a-f]{64}$'",
        name="research_worker_execution_spec_policy_hash_sha256",
    ),
    CheckConstraint(
        "jsonb_typeof(spec_payload_json::jsonb) = 'object'",
        name="research_worker_execution_spec_payload_object",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "worker_model_policy_id"],
        [
            "research_worker_model_policies.tenant_key",
            "research_worker_model_policies.policy_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "work_item_id"],
        [
            "research_work_items.tenant_key",
            "research_work_items.task_id",
            "research_work_items.work_item_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        ondelete="RESTRICT",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "work_kind",
        "approved_subquestion_id",
        name="uq_research_worker_execution_spec_subquestion_kind",
    ),
    UniqueConstraint("tenant_key", "task_id", "spec_hash"),
)

research_evidence_bundle_members = Table(
    "research_evidence_bundle_members",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("evidence_bundle_version", Integer, primary_key=True),
    Column("chunk_id", UUID, primary_key=True),
    Column("source_id", UUID, nullable=False),
    Column("root_source_id", UUID, nullable=False),
    Column("source_revision_id", UUID, nullable=False),
    Column("resource_id", UUID),
    Column("source_locator", String(2048), nullable=False),
    Column("content_hash", String(64), nullable=False),
    Column("locator_hash", String(64), nullable=False),
    Column("event_time", DateTime(timezone=True)),
    Column("captured_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "content_hash ~ '^[0-9a-f]{64}$' AND locator_hash ~ '^[0-9a-f]{64}$'",
        name="research_evidence_bundle_member_hashes_sha256",
    ),
    CheckConstraint(
        "btrim(source_locator) <> ''",
        name="research_evidence_bundle_member_locator_nonempty",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "source_id", "source_revision_id"],
        [
            "source_revisions.tenant_key",
            "source_revisions.source_id",
            "source_revisions.source_revision_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "chunk_id", "source_revision_id"],
        ["chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "root_source_id"],
        ["sources.tenant_key", "sources.source_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "resource_id"],
        ["resources.tenant_key", "resources.resource_id"],
        ondelete="RESTRICT",
    ),
)

worker_model_outputs = Table(
    "worker_model_outputs",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("typed_output_id", UUID, primary_key=True, server_default=UUID_DEFAULT),
    Column("work_item_id", UUID, nullable=False),
    Column("origin_worker_run_id", UUID, nullable=False),
    Column("model_run_id", UUID, nullable=False),
    Column("request_id", UUID, nullable=False),
    Column("input_hash", String(64), nullable=False),
    Column("prompt_hash", String(64), nullable=False),
    Column("execution_spec_hash", String(64), nullable=False),
    Column("prompt_template_version", String(128), nullable=False),
    Column("output_schema_name", String(255), nullable=False),
    Column("output_schema_version", String(128), nullable=False),
    Column("output_payload", JSONB, nullable=False),
    Column("output_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "input_hash ~ '^[0-9a-f]{64}$'",
        name="worker_model_output_input_hash_sha256",
    ),
    CheckConstraint(
        "prompt_hash ~ '^[0-9a-f]{64}$'",
        name="worker_model_output_prompt_hash_sha256",
    ),
    CheckConstraint(
        "execution_spec_hash ~ '^[0-9a-f]{64}$'",
        name="worker_model_output_execution_spec_hash_sha256",
    ),
    CheckConstraint(
        "output_hash ~ '^[0-9a-f]{64}$'",
        name="worker_model_output_hash_sha256",
    ),
    CheckConstraint(
        "jsonb_typeof(output_payload) = 'object'",
        name="worker_model_output_payload_object",
    ),
    CheckConstraint(
        "request_id = origin_worker_run_id",
        name="worker_model_output_request_is_origin_worker_run",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "work_item_id"],
        [
            "research_work_items.tenant_key",
            "research_work_items.task_id",
            "research_work_items.work_item_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "origin_worker_run_id"],
        [
            "research_worker_runs.tenant_key",
            "research_worker_runs.task_id",
            "research_worker_runs.worker_run_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "model_run_id"],
        ["model_runs.tenant_key", "model_runs.task_id", "model_runs.model_run_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "work_item_id",
        "execution_spec_hash",
        name="worker_model_outputs_retry_stable_identity",
    ),
    UniqueConstraint("tenant_key", "task_id", "origin_worker_run_id"),
    UniqueConstraint("tenant_key", "task_id", "model_run_id"),
    UniqueConstraint("tenant_key", "request_id"),
)

worker_model_output_uses = Table(
    "worker_model_output_uses",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, primary_key=True),
    Column("typed_output_id", UUID, nullable=False),
    Column("work_item_id", UUID, nullable=False),
    Column("execution_spec_hash", String(64), nullable=False),
    Column("used_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "execution_spec_hash ~ '^[0-9a-f]{64}$'",
        name="worker_model_output_use_spec_hash_sha256",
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "typed_output_id"],
        [
            "worker_model_outputs.tenant_key",
            "worker_model_outputs.task_id",
            "worker_model_outputs.typed_output_id",
        ],
        ondelete="RESTRICT",
    ),
)

research_bundle_budget_reservations = Table(
    "research_bundle_budget_reservations",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("evidence_bundle_version", Integer, primary_key=True),
    Column("reservation_id", UUID, nullable=False),
    Column("distinct_source_count", Integer, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "evidence_bundle_version > 0 AND distinct_source_count > 0",
        name="research_bundle_budget_reservation_positive",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "reservation_id"],
        [
            "budget_reservations.tenant_key",
            "budget_reservations.task_id",
            "budget_reservations.reservation_id",
        ],
        ondelete="RESTRICT",
    ),
    UniqueConstraint("tenant_key", "task_id", "reservation_id"),
)

worker_output_commit_manifests_v2 = Table(
    "worker_output_commit_manifests_v2",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, primary_key=True),
    Column("schema_version", String(64), nullable=False),
    Column("membership_payload", JSONB, nullable=False),
    Column("manifest_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "schema_version = 'worker-output-membership-v2'",
        name="worker_output_manifest_v2_schema_version",
    ),
    CheckConstraint(
        "jsonb_typeof(membership_payload) = 'object' "
        "AND membership_payload ?& ARRAY['observation_ids', 'claim_ids', "
        "'claim_evidence_ids', 'metric_request_ids', 'metric_operand_keys', "
        "'gap_ids', 'contradiction_ids', 'counterevidence_review_ids', "
        "'counterreview_attestation_ids'] "
        "AND membership_payload - ARRAY['observation_ids', 'claim_ids', "
        "'claim_evidence_ids', 'metric_request_ids', 'metric_operand_keys', "
        "'gap_ids', 'contradiction_ids', 'counterevidence_review_ids', "
        "'counterreview_attestation_ids'] = '{}'::jsonb "
        "AND jsonb_typeof(membership_payload->'observation_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'claim_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'claim_evidence_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'metric_request_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'metric_operand_keys') = 'array' "
        "AND jsonb_typeof(membership_payload->'gap_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'contradiction_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'counterevidence_review_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'counterreview_attestation_ids') "
        "= 'array'",
        name="worker_output_manifest_v2_payload_shape",
    ),
    CheckConstraint(
        "manifest_hash ~ '^[0-9a-f]{64}$'",
        name="worker_output_manifest_v2_hash_sha256",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "worker_run_id"],
        [
            "worker_output_commits.tenant_key",
            "worker_output_commits.task_id",
            "worker_output_commits.worker_run_id",
        ],
        ondelete="RESTRICT",
        deferrable=True,
        initially="DEFERRED",
    ),
)

worker_counterreview_attestations = Table(
    "worker_counterreview_attestations",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("attestation_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, nullable=False),
    Column("execution_spec_hash", String(64), nullable=False),
    Column("schema_version", String(64), nullable=False),
    Column("result_payload", JSONB, nullable=False),
    Column("result_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "schema_version = 'counterreview-attestation-v1'",
        name="worker_counterreview_attestation_schema_version",
    ),
    CheckConstraint(
        "execution_spec_hash ~ '^[0-9a-f]{64}$' AND result_hash ~ '^[0-9a-f]{64}$'",
        name="worker_counterreview_attestation_hashes_sha256",
    ),
    CheckConstraint(
        "jsonb_typeof(result_payload) = 'object'",
        name="worker_counterreview_attestation_payload_object",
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
    UniqueConstraint("tenant_key", "task_id", "worker_run_id"),
)

research_source_failures = Table(
    "research_source_failures",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("source_failure_id", UUID, primary_key=True),
    Column("task_id", UUID, nullable=False),
    Column("evidence_bundle_version", Integer, nullable=False),
    Column("source_id", UUID, nullable=False),
    Column("source_locator", String(2048), nullable=False),
    Column("connector_name", String(128), nullable=False),
    Column("code", String(32), nullable=False),
    Column("detail", String(4096), nullable=False),
    Column("failed_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "evidence_bundle_version > 0",
        name="research_source_failure_bundle_version_positive",
    ),
    CheckConstraint(
        "code IN ('SOURCE_UNAVAILABLE', 'FORBIDDEN', 'EMPTY', 'NETWORK')",
        name="research_source_failure_code",
    ),
    CheckConstraint(
        "btrim(source_locator) <> '' "
        "AND btrim(connector_name) <> '' "
        "AND btrim(code) <> '' "
        "AND btrim(detail) <> ''",
        name="research_source_failure_text_nonempty",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "source_id"],
        ["sources.tenant_key", "sources.source_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "evidence_bundle_version",
        "source_id",
        name="uq_research_source_failure_task_bundle_source",
    ),
)

worker_output_commits = Table(
    "worker_output_commits",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, primary_key=True),
    Column("output_hash", String(64), nullable=False),
    Column("model_run_id", UUID),
    Column("evidence_bundle_version", Integer, nullable=False),
    Column("committed_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "output_hash ~ '^[0-9a-f]{64}$'",
        name="worker_output_commit_hash_sha256",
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "model_run_id"],
        ["model_runs.tenant_key", "model_runs.task_id", "model_runs.model_run_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "evidence_bundle_version"],
        [
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ],
        ondelete="RESTRICT",
    ),
)

worker_output_commit_manifests = Table(
    "worker_output_commit_manifests",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, primary_key=True),
    Column("schema_version", String(64), nullable=False),
    Column("membership_payload", JSONB, nullable=False),
    Column("manifest_hash", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "schema_version = 'worker-output-membership-v1'",
        name="worker_output_manifest_schema_version",
    ),
    CheckConstraint(
        "jsonb_typeof(membership_payload) = 'object' "
        "AND membership_payload ?& ARRAY['observation_ids', 'claim_ids', "
        "'claim_evidence_ids', 'metric_request_ids', 'metric_operand_keys', "
        "'gap_ids', 'contradiction_ids'] "
        "AND membership_payload - ARRAY['observation_ids', 'claim_ids', "
        "'claim_evidence_ids', 'metric_request_ids', 'metric_operand_keys', "
        "'gap_ids', 'contradiction_ids'] = '{}'::jsonb "
        "AND jsonb_typeof(membership_payload->'observation_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'claim_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'claim_evidence_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'metric_request_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'metric_operand_keys') = 'array' "
        "AND jsonb_typeof(membership_payload->'gap_ids') = 'array' "
        "AND jsonb_typeof(membership_payload->'contradiction_ids') = 'array'",
        name="worker_output_manifest_payload_shape",
    ),
    CheckConstraint(
        "manifest_hash ~ '^[0-9a-f]{64}$'",
        name="worker_output_manifest_hash_sha256",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "worker_run_id"],
        [
            "worker_output_commits.tenant_key",
            "worker_output_commits.task_id",
            "worker_output_commits.worker_run_id",
        ],
        ondelete="RESTRICT",
        deferrable=True,
        initially="DEFERRED",
    ),
)

metric_requests = Table(
    "metric_requests",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("metric_request_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, nullable=False),
    Column("metric_definition_id", UUID, nullable=False),
    Column("subquestion_id", UUID, nullable=False),
    Column("claim_id", UUID),
    Column("operation", String(32), nullable=False),
    Column("result_unit", String(128), nullable=False),
    Column("result_grain", String(128), nullable=False),
    Column("result_window", String(255), nullable=False),
    Column("timezone", String(128), nullable=False),
    Column("top_k", Integer),
    Column("input_hash", String(64), nullable=False),
    Column("status", String(32), nullable=False),
    Column("block_reason", String(255)),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "operation IN ('count', 'count_distinct', 'sum', 'mean', 'median', "
        "'ratio', 'percent_change', 'share', 'top_k_share')",
        name="metric_request_operation",
    ),
    CheckConstraint(
        "input_hash ~ '^[0-9a-f]{64}$'",
        name="metric_request_input_hash_sha256",
    ),
    CheckConstraint(
        "status IN ('pending', 'succeeded', 'blocked')",
        name="metric_request_status",
    ),
    CheckConstraint(
        "(status = 'pending' AND block_reason IS NULL) OR "
        "(status = 'succeeded' AND block_reason IS NULL) OR "
        "(status = 'blocked' AND block_reason IS NOT NULL "
        "AND btrim(block_reason) <> '')",
        name="metric_request_status_consistency",
    ),
    CheckConstraint(
        "(operation = 'top_k_share' AND top_k IS NOT NULL AND top_k > 0) OR "
        "(operation <> 'top_k_share' AND top_k IS NULL)",
        name="metric_request_top_k_consistency",
    ),
    CheckConstraint(
        "btrim(result_unit) <> '' AND btrim(result_grain) <> '' "
        "AND btrim(result_window) <> '' AND btrim(timezone) <> ''",
        name="metric_request_scope_nonempty",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="RESTRICT",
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
    ForeignKeyConstraint(
        ["tenant_key", "metric_definition_id"],
        ["metric_definitions.tenant_key", "metric_definitions.metric_definition_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "claim_id"],
        ["claims.tenant_key", "claims.task_id", "claims.claim_id"],
        name="fk_metric_requests_exact_claim",
        ondelete="RESTRICT",
        deferrable=True,
        initially="DEFERRED",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "claim_id",
        name="uq_metric_requests_claim",
    ),
)

metric_request_operands = Table(
    "metric_request_operands",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("metric_request_id", UUID, primary_key=True),
    Column("operand_id", UUID, primary_key=True),
    Column("ordinal", Integer, nullable=False),
    Column("role", String(32), nullable=False),
    Column("value", M1A_NUMERIC, nullable=False),
    Column("distinct_key", String(512)),
    Column("entity_id", UUID),
    Column("source_id", UUID, nullable=False),
    Column("chunk_id", UUID, nullable=False),
    Column("unit", String(128), nullable=False),
    Column("grain", String(128), nullable=False),
    Column("window", String(255), nullable=False),
    Column("timezone", String(128), nullable=False),
    CheckConstraint("ordinal >= 0", name="metric_request_operand_ordinal_nonnegative"),
    CheckConstraint(
        "role IN ('value', 'numerator', 'denominator', 'baseline', 'current')",
        name="metric_request_operand_role",
    ),
    CheckConstraint(
        "btrim(unit) <> '' AND btrim(grain) <> '' "
        "AND btrim(\"window\") <> '' AND btrim(timezone) <> ''",
        name="metric_request_operand_scope_nonempty",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "metric_request_id"],
        [
            "metric_requests.tenant_key",
            "metric_requests.task_id",
            "metric_requests.metric_request_id",
        ],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "source_id"],
        ["sources.tenant_key", "sources.source_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "chunk_id"],
        ["chunks.tenant_key", "chunks.chunk_id"],
        ondelete="RESTRICT",
    ),
    UniqueConstraint(
        "tenant_key",
        "task_id",
        "metric_request_id",
        "ordinal",
        name="uq_metric_request_operand_ordinal",
    ),
)

evidence_gaps = Table(
    "evidence_gaps",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("gap_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, nullable=False),
    Column("subquestion_id", UUID, nullable=False),
    Column("description", String(4096), nullable=False),
    Column("caused_by", String(255), nullable=False),
    Column("impact", String(4096)),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "btrim(description) <> '' AND btrim(caused_by) <> ''",
        name="evidence_gap_text_nonempty",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="RESTRICT",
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
)

claim_contradictions = Table(
    "claim_contradictions",
    Base.metadata,
    Column("tenant_key", String(128), primary_key=True),
    Column("task_id", UUID, primary_key=True),
    Column("contradiction_id", UUID, primary_key=True),
    Column("worker_run_id", UUID, nullable=False),
    Column("subquestion_id", UUID, nullable=False),
    Column("claim_id_a", UUID, nullable=False),
    Column("claim_id_b", UUID, nullable=False),
    Column("dimension", String(255), nullable=False),
    Column("detail", String(4096), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "claim_id_a <> claim_id_b",
        name="claim_contradiction_distinct_claims",
    ),
    CheckConstraint(
        "btrim(dimension) <> ''",
        name="claim_contradiction_dimension_nonempty",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id"],
        ["research_tasks.tenant_key", "research_tasks.task_id"],
        ondelete="RESTRICT",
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
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "claim_id_a"],
        ["claims.tenant_key", "claims.task_id", "claims.claim_id"],
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["tenant_key", "task_id", "claim_id_b"],
        ["claims.tenant_key", "claims.task_id", "claims.claim_id"],
        ondelete="RESTRICT",
    ),
)

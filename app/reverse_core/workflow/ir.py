"""PBK workflow IR construction (plan B5).

The step DAG is fixed platform fact: sealed snapshot → parse → unitize →
graph → persist → validator-driven trap replay → differential evaluation →
record → expert approval → skill release compile. Side-effect steps carry
idempotency keys; network stays deny-by-default; the budget follows the
DR-D1 approved defaults (USD 5.00 / 30 minutes / 30 sources).
"""

from __future__ import annotations

from decimal import Decimal
from uuid import UUID, uuid4

from app.reverse_core.workflow.contracts import (
    RetryPolicy,
    SideEffectClass,
    WorkflowBudget,
    WorkflowRevision,
    WorkflowStep,
)


def _step(
    step_id: str,
    kind: str,
    *,
    depends_on: tuple[str, ...],
    side_effect_class: SideEffectClass,
    human_approval: bool = False,
    cancellation_point: bool = False,
    max_attempts: int = 3,
    lease_seconds: int = 300,
    deadline_seconds: int = 600,
) -> WorkflowStep:
    return WorkflowStep(
        step_id=step_id,
        kind=kind,
        depends_on=depends_on,
        input_schema_ref=f"schemas/{step_id}-input.json",
        output_schema_ref=f"schemas/{step_id}-output.json",
        idempotency_key=(
            f"{step_id}:v1" if side_effect_class is not SideEffectClass.PURE else None
        ),
        side_effect_class=side_effect_class,
        retry=RetryPolicy(max_attempts=max_attempts),
        lease_seconds=lease_seconds,
        deadline_seconds=deadline_seconds,
        human_approval=human_approval,
        cancellation_point=cancellation_point,
    )


def build_pbk_workflow_ir(
    *,
    tenant_key: str,
    case_id: UUID,
    contract_revision: int,
) -> WorkflowRevision:
    """The canonical PBK vertical-slice execution contract."""
    del contract_revision  # exact revision binding happens at ExecutionRun persistence
    steps = (
        _step(
            "seal_artifact_snapshot",
            "seal_artifact_snapshot",
            depends_on=(),
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
        ),
        _step(
            "parse_report_ast",
            "parse_report_ast",
            depends_on=("seal_artifact_snapshot",),
            side_effect_class=SideEffectClass.PURE,
        ),
        _step(
            "unitize_evidence",
            "unitize_evidence",
            depends_on=("parse_report_ast",),
            side_effect_class=SideEffectClass.PURE,
        ),
        _step(
            "build_capability_graph",
            "build_capability_graph",
            depends_on=("unitize_evidence",),
            side_effect_class=SideEffectClass.PURE,
        ),
        _step(
            "persist_as_is_bundle",
            "persist_as_is_bundle",
            depends_on=("build_capability_graph",),
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
        ),
        _step(
            "validate_numeric_traps",
            "validate_numeric_traps",
            depends_on=("persist_as_is_bundle",),
            side_effect_class=SideEffectClass.PURE,
        ),
        _step(
            "evaluate_differential",
            "evaluate_differential",
            depends_on=("validate_numeric_traps",),
            side_effect_class=SideEffectClass.PURE,
        ),
        _step(
            "record_evaluation_run",
            "record_evaluation_run",
            depends_on=("evaluate_differential",),
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
        ),
        _step(
            "request_expert_approval",
            "request_expert_approval",
            depends_on=("record_evaluation_run",),
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            human_approval=True,
            cancellation_point=True,
        ),
        _step(
            "compile_skill_release",
            "compile_skill_release",
            depends_on=("request_expert_approval",),
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            max_attempts=1,
        ),
    )
    return WorkflowRevision(
        tenant_key=tenant_key,
        case_id=case_id,
        workflow_id=uuid4(),
        revision=1,
        steps=steps,
        budget=WorkflowBudget(
            max_cost_usd=Decimal("5.00"),
            max_wall_minutes=30,
            source_budget=30,
        ),
    )

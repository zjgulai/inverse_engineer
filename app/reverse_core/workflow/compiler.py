"""Workflow compiler (plan B5).

The compiler accepts only typed `WorkflowCandidate` plans (never free text),
materializes each step from the step-kind catalog, and requires an explicit
budget. The resulting `WorkflowRevision` re-validates the DAG through the
frozen contract, so illegal graphs cannot compile.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID, uuid4

from app.reverse_core.workflow.contracts import (
    RetryPolicy,
    SideEffectClass,
    WorkflowBudget,
    WorkflowRevision,
    WorkflowStep,
)


@dataclass(frozen=True)
class StepTemplate:
    kind: str
    side_effect_class: SideEffectClass
    input_schema_ref: str
    output_schema_ref: str
    retry: RetryPolicy
    lease_seconds: int
    deadline_seconds: int
    human_approval: bool = False
    cancellation_point: bool = False


DEFAULT_STEP_CATALOG: dict[str, StepTemplate] = {
    template.kind: template
    for template in (
        StepTemplate(
            kind="seal_artifact_snapshot",
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            input_schema_ref="schemas/seal_artifact_snapshot-input.json",
            output_schema_ref="schemas/seal_artifact_snapshot-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="parse_report_ast",
            side_effect_class=SideEffectClass.PURE,
            input_schema_ref="schemas/parse_report_ast-input.json",
            output_schema_ref="schemas/parse_report_ast-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="unitize_evidence",
            side_effect_class=SideEffectClass.PURE,
            input_schema_ref="schemas/unitize_evidence-input.json",
            output_schema_ref="schemas/unitize_evidence-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="build_capability_graph",
            side_effect_class=SideEffectClass.PURE,
            input_schema_ref="schemas/build_capability_graph-input.json",
            output_schema_ref="schemas/build_capability_graph-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="persist_as_is_bundle",
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            input_schema_ref="schemas/persist_as_is_bundle-input.json",
            output_schema_ref="schemas/persist_as_is_bundle-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="validate_numeric_traps",
            side_effect_class=SideEffectClass.PURE,
            input_schema_ref="schemas/validate_numeric_traps-input.json",
            output_schema_ref="schemas/validate_numeric_traps-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="evaluate_differential",
            side_effect_class=SideEffectClass.PURE,
            input_schema_ref="schemas/evaluate_differential-input.json",
            output_schema_ref="schemas/evaluate_differential-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="record_evaluation_run",
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            input_schema_ref="schemas/record_evaluation_run-input.json",
            output_schema_ref="schemas/record_evaluation_run-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
        ),
        StepTemplate(
            kind="request_expert_approval",
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            input_schema_ref="schemas/request_expert_approval-input.json",
            output_schema_ref="schemas/request_expert_approval-output.json",
            retry=RetryPolicy(max_attempts=3),
            lease_seconds=300,
            deadline_seconds=600,
            human_approval=True,
            cancellation_point=True,
        ),
        StepTemplate(
            kind="compile_skill_release",
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            input_schema_ref="schemas/compile_skill_release-input.json",
            output_schema_ref="schemas/compile_skill_release-output.json",
            retry=RetryPolicy(max_attempts=1),
            lease_seconds=300,
            deadline_seconds=600,
        ),
    )
}


class WorkflowCandidateStep:
    """Typed candidate step: only the catalog kind may vary, nothing else."""

    def __init__(
        self,
        *,
        step_id: str,
        kind: str,
        depends_on: tuple[str, ...] = (),
    ) -> None:
        self.step_id = step_id
        self.kind = kind
        self.depends_on = depends_on


class WorkflowCandidate:
    """Typed candidate plan; free-text plans cannot enter the compiler."""

    def __init__(
        self,
        *,
        tenant_key: str,
        case_id: UUID,
        steps: tuple[WorkflowCandidateStep, ...],
        budget: Decimal | None,
    ) -> None:
        self.tenant_key = tenant_key
        self.case_id = case_id
        self.steps = tuple(steps)
        self.budget = budget


class WorkflowCompiler:
    def __init__(self, catalog: dict[str, StepTemplate]) -> None:
        self._catalog = catalog

    def compile(
        self,
        candidate: WorkflowCandidate,
        *,
        tenant_key: str,
        case_id: UUID,
        contract_revision: int,
    ) -> WorkflowRevision:
        if not isinstance(candidate, WorkflowCandidate):
            raise TypeError(
                "workflow compiler accepts only typed WorkflowCandidate plans; "
                "free-text plans cannot be compiled"
            )
        if candidate.budget is None or candidate.budget <= 0:
            raise ValueError("executable workflow requires a positive budget")
        del contract_revision  # exact binding is recorded on the ExecutionRun row
        steps: list[WorkflowStep] = []
        for candidate_step in candidate.steps:
            template = self._catalog.get(candidate_step.kind)
            if template is None:
                raise ValueError(
                    f"step {candidate_step.step_id!r} uses kind "
                    f"{candidate_step.kind!r} outside the step catalog"
                )
            idempotency_key = (
                f"{candidate_step.step_id}:v1"
                if template.side_effect_class is not SideEffectClass.PURE
                else None
            )
            steps.append(
                WorkflowStep(
                    step_id=candidate_step.step_id,
                    kind=template.kind,
                    depends_on=candidate_step.depends_on,
                    input_schema_ref=template.input_schema_ref,
                    output_schema_ref=template.output_schema_ref,
                    idempotency_key=idempotency_key,
                    side_effect_class=template.side_effect_class,
                    retry=template.retry,
                    lease_seconds=template.lease_seconds,
                    deadline_seconds=template.deadline_seconds,
                    human_approval=template.human_approval,
                    cancellation_point=template.cancellation_point,
                )
            )
        budget = WorkflowBudget(
            max_cost_usd=candidate.budget,
            max_wall_minutes=30,
            source_budget=30,
        )
        return WorkflowRevision(
            tenant_key=tenant_key,
            case_id=case_id,
            workflow_id=uuid4(),
            revision=1,
            steps=tuple(steps),
            budget=budget,
        )

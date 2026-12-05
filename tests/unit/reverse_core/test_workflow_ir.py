"""B5 RED/GREEN: typed workflow candidate compiles; free-text plans cannot."""

from __future__ import annotations

from decimal import Decimal
from uuid import uuid4

import pytest

from app.reverse_core.workflow.compiler import (
    DEFAULT_STEP_CATALOG,
    WorkflowCandidate,
    WorkflowCandidateStep,
    WorkflowCompiler,
)
from app.reverse_core.workflow.contracts import SideEffectClass, WorkflowRevision
from app.reverse_core.workflow.ir import build_pbk_workflow_ir

TENANT = "case-tenant"


def test_pbk_workflow_ir_compiles_and_carries_boundary() -> None:
    workflow = build_pbk_workflow_ir(
        tenant_key=TENANT,
        case_id=uuid4(),
        contract_revision=1,
    )
    assert isinstance(workflow, WorkflowRevision)
    kinds = [step.kind for step in workflow.steps]
    assert "validate_numeric_traps" in kinds
    assert "seal_artifact_snapshot" in kinds
    assert workflow.network.default == "deny"
    assert workflow.budget is not None
    assert workflow.budget.max_cost_usd == Decimal("5.00")
    for step in workflow.steps:
        if step.side_effect_class is not SideEffectClass.PURE:
            assert step.idempotency_key, f"{step.step_id} needs an idempotency key"
    assert any(step.human_approval for step in workflow.steps)


def test_workflow_ir_builds_deterministically() -> None:
    case_id = uuid4()
    first = build_pbk_workflow_ir(tenant_key=TENANT, case_id=case_id, contract_revision=1)
    second = build_pbk_workflow_ir(tenant_key=TENANT, case_id=case_id, contract_revision=1)
    assert [step.step_id for step in first.steps] == [step.step_id for step in second.steps]
    assert [step.depends_on for step in first.steps] == [step.depends_on for step in second.steps]
    assert {step.idempotency_key for step in first.steps if step.idempotency_key} == {
        step.idempotency_key for step in second.steps if step.idempotency_key
    }


def test_ir_steps_form_an_acyclic_executable_chain() -> None:
    workflow = build_pbk_workflow_ir(tenant_key=TENANT, case_id=uuid4(), contract_revision=1)
    by_id = {step.step_id: step for step in workflow.steps}
    for step in workflow.steps:
        for dep in step.depends_on:
            assert dep in by_id
    resolved: set[str] = set()
    pending = dict(by_id)
    while pending:
        ready = [step_id for step_id, step in pending.items() if set(step.depends_on) <= resolved]
        assert ready, "dependency cycle detected"
        resolved |= set(ready)
        for step_id in ready:
            pending.pop(step_id)


def test_compiler_rejects_unknown_step_kind() -> None:
    compiler = WorkflowCompiler(DEFAULT_STEP_CATALOG)
    candidate = WorkflowCandidate(
        tenant_key=TENANT,
        case_id=uuid4(),
        steps=(WorkflowCandidateStep(step_id="bad", kind="freeform_magic"),),
        budget=Decimal("5.00"),
    )
    with pytest.raises(ValueError, match="catalog"):
        compiler.compile(candidate, tenant_key=TENANT, case_id=uuid4(), contract_revision=1)


def test_compiler_requires_budget_for_executable_workflows() -> None:
    compiler = WorkflowCompiler(DEFAULT_STEP_CATALOG)
    candidate = WorkflowCandidate(
        tenant_key=TENANT,
        case_id=uuid4(),
        steps=(WorkflowCandidateStep(step_id="s", kind="seal_artifact_snapshot"),),
        budget=None,
    )
    with pytest.raises(ValueError, match="budget"):
        compiler.compile(candidate, tenant_key=TENANT, case_id=uuid4(), contract_revision=1)


def test_compiler_rejects_free_text_plans() -> None:
    compiler = WorkflowCompiler(DEFAULT_STEP_CATALOG)
    with pytest.raises(TypeError):
        compiler.compile(
            "reverse engineer the report, then write the skill",
            tenant_key=TENANT,
            case_id=uuid4(),
            contract_revision=1,
        )


def test_compiler_produces_valid_workflow_revision() -> None:
    compiler = WorkflowCompiler(DEFAULT_STEP_CATALOG)
    candidate = WorkflowCandidate(
        tenant_key=TENANT,
        case_id=uuid4(),
        steps=(
            WorkflowCandidateStep(step_id="seal", kind="seal_artifact_snapshot"),
            WorkflowCandidateStep(step_id="parse", kind="parse_report_ast", depends_on=("seal",)),
        ),
        budget=Decimal("5.00"),
    )
    workflow = compiler.compile(candidate, tenant_key=TENANT, case_id=uuid4(), contract_revision=1)
    assert [step.step_id for step in workflow.steps] == ["seal", "parse"]
    assert workflow.steps[1].depends_on == ("seal",)
    assert workflow.steps[0].side_effect_class is SideEffectClass.IDEMPOTENT_EXTERNAL
    assert workflow.steps[0].idempotency_key == "seal:v1"
    assert workflow.steps[1].side_effect_class is SideEffectClass.PURE

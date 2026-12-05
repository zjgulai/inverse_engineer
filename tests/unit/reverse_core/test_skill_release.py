"""B8 RED/GREEN: compile the first Codex Skill Release from the workflow IR."""

from __future__ import annotations

from decimal import Decimal
from uuid import uuid4

import pytest
import yaml

from app.reverse_core.skill_release.compiler import (
    compile_skill_release,
    validate_skill_package,
)
from app.reverse_core.workflow.contracts import WorkflowRevision
from app.reverse_core.workflow.ir import build_pbk_workflow_ir

TENANT = "case-tenant"
CASE_ID = uuid4()


@pytest.fixture(scope="module")
def workflow() -> WorkflowRevision:
    return build_pbk_workflow_ir(tenant_key=TENANT, case_id=CASE_ID, contract_revision=1)


@pytest.fixture(scope="module")
def compiled(workflow: WorkflowRevision):
    return compile_skill_release(
        workflow=workflow,
        contract_revision=1,
        artifact_snapshot_ids=(uuid4(),),
        evaluation_run_ids=(uuid4(),),
        skill_name="pbk-report-reverse",
        version="0.1.0",
        compiler_revision="compiler-1.0.0",
    )


def test_compile_produces_required_package_files(compiled) -> None:
    files = compiled.files
    for required in (
        "SKILL.md",
        "workflow-ir.yaml",
        "manifest.json",
        "CHANGELOG.md",
        "references/methodology.md",
        "references/boundaries.md",
    ):
        assert required in files, f"missing {required}"
    scripts = [path for path in files if path.startswith("scripts/")]
    assert scripts, "package must carry deterministic scripts"
    schemas = [path for path in files if path.startswith("schemas/")]
    assert schemas, "package must carry step schemas referenced by the IR"


def test_skill_md_mentions_every_ir_step(compiled, workflow: WorkflowRevision) -> None:
    skill_md = compiled.files["SKILL.md"]
    for step in workflow.steps:
        assert step.step_id in skill_md, f"SKILL.md drifts from IR: {step.step_id}"
    ir = yaml.safe_load(compiled.files["workflow-ir.yaml"])
    ir_step_ids = [step["step_id"] for step in ir["steps"]]
    assert ir_step_ids == [step.step_id for step in workflow.steps]


def test_manifest_binds_exact_revisions(compiled) -> None:
    import json

    manifest = json.loads(compiled.files["manifest.json"])
    assert manifest["contract_revision"] == 1
    assert manifest["workflow"]["revision"] == 1
    assert manifest["workflow"]["payload_sha256"]
    assert manifest["methodology"]["revision"] == 0  # fixture compiles without one
    assert manifest["compiler_revision"] == "compiler-1.0.0"
    assert manifest["artifact_snapshot_ids"]
    assert manifest["evaluation_run_ids"]
    assert compiled.release.package_sha256 == compiled.package_sha256


def test_compile_is_deterministic(workflow: WorkflowRevision) -> None:
    first = compile_skill_release(
        workflow=workflow,
        contract_revision=1,
        artifact_snapshot_ids=(uuid4(),),
        evaluation_run_ids=(uuid4(),),
        skill_name="pbk-report-reverse",
        version="0.1.0",
        compiler_revision="compiler-1.0.0",
    )
    second = compile_skill_release(
        workflow=workflow,
        contract_revision=1,
        artifact_snapshot_ids=first.release.artifact_snapshot_ids,
        evaluation_run_ids=first.release.evaluation_run_ids,
        skill_name="pbk-report-reverse",
        version="0.1.0",
        compiler_revision="compiler-1.0.0",
    )
    assert first.files == second.files
    assert first.package_sha256 == second.package_sha256


def test_package_validation_rejects_missing_resources(compiled) -> None:
    files = dict(compiled.files)
    dropped = next(path for path in files if path.startswith("schemas/"))
    del files[dropped]
    errors = validate_skill_package(files, compiled.release)
    assert any(dropped in error for error in errors)


def test_package_validation_rejects_skill_ir_drift(compiled) -> None:
    files = dict(compiled.files)
    files["SKILL.md"] = compiled.files["SKILL.md"].replace(
        "validate_numeric_traps", "validate_numbers"
    )
    errors = validate_skill_package(files, compiled.release)
    assert any("drift" in error for error in errors)


def test_package_validation_passes_on_full_package(compiled) -> None:
    assert validate_skill_package(dict(compiled.files), compiled.release) == ()


def test_release_requires_budget_context() -> None:

    workflow = build_pbk_workflow_ir(tenant_key=TENANT, case_id=uuid4(), contract_revision=1)
    assert workflow.budget is not None
    assert workflow.budget.max_cost_usd == Decimal("5.00")

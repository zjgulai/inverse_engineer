"""Codex Skill Release compiler (spec §13; plan B8).

Compiles the frozen WorkflowRevision plus the Improved methodology revision
into a self-contained skill package: SKILL.md (triggers, core steps, resource
routing), workflow-ir.yaml (platform fact), per-step JSON schemas, real
deterministic scripts, methodology/boundary references, manifest.json
binding exact revisions, and a CHANGELOG. Package validation fails closed on
missing resources, manifest drift, and SKILL.md/IR drift (§13.2).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from uuid import UUID, uuid4

import yaml  # type: ignore[import-untyped]

from app.reverse_core.methodology.contracts import MethodologyRevision
from app.reverse_core.skill_release.contracts import SkillRelease
from app.reverse_core.workflow.contracts import WorkflowRevision

PARSER_SCRIPTS: dict[str, str] = {
    "scripts/parse_report.py": '''"""Parse a report artifact into the inspectable AST."""

import argparse
import json
import sys

from app.reverse_adapters.report.pbk_parser import PBKReportParser


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("html_path")
    parser.add_argument("--out", default="-")
    args = parser.parse_args()
    with open(args.html_path, encoding="utf-8") as handle:
        html = handle.read()
    parsed = PBKReportParser().parse(html, path=args.html_path)
    payload = parsed.model_dump(mode="json")
    if args.out == "-":
        json.dump(payload, sys.stdout, ensure_ascii=False, indent=2)
    else:
        with open(args.out, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
''',
    "scripts/validate_span_hashes.py": '''"""Verify declared spans against recorded sha256."""

import argparse
import hashlib
import json
import sys


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact_path")
    parser.add_argument("spans_json")
    args = parser.parse_args()
    with open(args.artifact_path, encoding="utf-8") as handle:
        artifact = handle.read()
    with open(args.spans_json, encoding="utf-8") as handle:
        declarations = json.load(handle)
    failures = []
    for declaration in declarations:
        start = artifact.find(declaration["start_marker"])
        end = artifact.find(declaration["end_marker"], start)
        if start < 0 or end < 0:
            failures.append({"span_id": declaration["span_id"], "reason": "marker missing"})
            continue
        end += len(declaration["end_marker"])
        text = artifact[start:end]
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        if digest != declaration["sha256"]:
            failures.append({"span_id": declaration["span_id"], "reason": "sha256 mismatch"})
    if failures:
        json.dump({"failures": failures}, sys.stdout, ensure_ascii=False, indent=2)
        return 1
    print("all spans hash-bound")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
''',
}


def _step_schema(step_id: str, direction: str) -> str:
    return json.dumps(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "title": f"{step_id} {direction}",
            "required": ["tenant_key", "case_id"],
            "properties": {
                "tenant_key": {"type": "string", "minLength": 1},
                "case_id": {"type": "string", "format": "uuid"},
            },
            "additionalProperties": True,
        },
        indent=2,
        sort_keys=True,
    ) + "\n"


def _render_skill_md(workflow: WorkflowRevision, skill_name: str, version: str) -> str:
    lines = [
        f"# {skill_name} (v{version})",
        "",
        "## 触发条件",
        "",
        "用户提供一份 AI 生成的多渠道营销拆解类报告（HTML/Markdown），需要逆向其",
        "分析能力、暴露方法论缺陷并产出改进后的可执行工作流与 Skill。",
        "",
        "## 核心步骤",
        "",
        "按 `workflow-ir.yaml` 的 DAG 顺序执行，不得自由改写步骤顺序：",
        "",
    ]
    for step in workflow.steps:
        effect = (
            "纯计算（可重放）"
            if step.side_effect_class.value == "pure"
            else "副作用（幂等键回执）"
        )
        gate = "；需人类审批" if step.human_approval else ""
        lines.append(
            f"- `{step.step_id}`（{step.kind}，{effect}{gate}）；"
            f"输入 `{step.input_schema_ref}`，输出 `{step.output_schema_ref}`"
        )
    lines += [
        "",
        "## 资源路由",
        "",
        "- 解析与 span 校验：`scripts/parse_report.py`、`scripts/validate_span_hashes.py`",
        "- 方法论与决策规则：`references/methodology.md`",
        "- 副作用/网络/审批边界：`references/boundaries.md`",
        "- 平台事实（唯一执行合同）：`workflow-ir.yaml`",
        "",
        "## 失败边界",
        "",
        "- 任一步骤失败：按 `retry.max_attempts` 重试后停止，不得跳过步骤继续。",
        "- 专家审批步骤必须等待人类 receipt，不得自动放行 `compile_skill_release`。",
        "- 网络默认 deny；任何动态执行需独立批准（P-D5）。",
        "",
    ]
    return "\n".join(lines)


def _render_methodology_reference(methodology: MethodologyRevision) -> str:
    lines = ["# 方法论（Improved，candidate 状态）", "", "## 决策规则", ""]
    lines += [f"- {rule}" for rule in methodology.decision_rules]
    lines += ["", "## 停止条件", ""]
    lines += [f"- {rule}" for rule in methodology.stop_conditions]
    lines += ["", "## 必须证据", ""]
    lines += [f"- {item}" for item in methodology.required_evidence]
    lines += ["", "## 已知失败", ""]
    lines += [f"- {item}" for item in methodology.known_failures]
    lines += ["", "## 人类门禁", ""]
    lines += [f"- {item}" for item in methodology.human_gates]
    lines += [
        "",
        "## 适用边界",
        "",
        methodology.applicability_boundary or "（未声明）",
        "",
    ]
    if methodology.node_mappings:
        lines += ["## As-Is → Improved 映射", ""]
        for mapping in methodology.node_mappings:
            lines.append(
                f"- `{mapping.as_is_node_id}` → `{mapping.improved_node_id}`："
                f"{mapping.rationale}"
            )
        lines.append("")
    return "\n".join(lines)


_BOUNDARIES_REFERENCE = """# 执行边界

- 网络：deny-by-default；allowlist 为空，任何外部请求都需要 P-D5 独立批准。
- 动态执行：默认关闭；安装依赖、运行测试、启动服务均为独立批准项。
- 沙箱：一次性沙箱优先；副作用步骤必须携带幂等键，重放不重复副作用。
- 证据：只接受 sha256 绑定的精确 SourceSpan；模型总结不构成证据。
- 人类门禁：`request_expert_approval` 等待 receipt；`compile_skill_release`
  只能在 receipt 在案后执行。
"""


@dataclass
class CompiledSkillPackage:
    files: dict[str, str]
    release: SkillRelease
    package_sha256: str


def _package_sha256(files: dict[str, str]) -> str:
    canonical = json.dumps(
        dict(sorted(files.items())), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compile_skill_release(
    *,
    workflow: WorkflowRevision,
    contract_revision: int,
    artifact_snapshot_ids: tuple[UUID, ...],
    evaluation_run_ids: tuple[UUID, ...],
    skill_name: str,
    version: str,
    compiler_revision: str,
    methodology: MethodologyRevision | None = None,
) -> CompiledSkillPackage:
    if not artifact_snapshot_ids or not evaluation_run_ids:
        raise ValueError("skill release binds exact artifact snapshots and evaluation runs")
    files: dict[str, str] = {}
    files["SKILL.md"] = _render_skill_md(workflow, skill_name, version)
    files["workflow-ir.yaml"] = yaml.safe_dump(
        workflow.model_dump(mode="json"),
        sort_keys=True,
        allow_unicode=True,
        default_flow_style=False,
    )
    for step in workflow.steps:
        files[f"schemas/{step.step_id}-input.json"] = _step_schema(step.step_id, "input")
        files[f"schemas/{step.step_id}-output.json"] = _step_schema(step.step_id, "output")
    files.update(PARSER_SCRIPTS)
    files["references/boundaries.md"] = _BOUNDARIES_REFERENCE
    if methodology is not None:
        files["references/methodology.md"] = _render_methodology_reference(methodology)
    else:
        files["references/methodology.md"] = (
            "# 方法论\n\n（编译时未提供 Improved methodology revision。）\n"
        )
    files["CHANGELOG.md"] = (
        f"# Changelog\n\n## {version}\n\n- Initial skill release compiled from "
        f"workflow revision {workflow.revision}.\n"
    )
    files["manifest.json"] = json.dumps(
        {
            "skill_name": skill_name,
            "version": version,
            "contract_revision": contract_revision,
            "artifact_snapshot_ids": [str(item) for item in artifact_snapshot_ids],
            "evaluation_run_ids": [str(item) for item in evaluation_run_ids],
            "workflow": {
                "workflow_id": str(workflow.workflow_id),
                "revision": workflow.revision,
                "payload_sha256": hashlib.sha256(
                    json.dumps(
                        workflow.model_dump(mode="json"),
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest(),
            },
            "methodology": {"revision": (methodology.revision if methodology else 0)},
            "compiler_revision": compiler_revision,
        },
        indent=2,
        sort_keys=True,
        ensure_ascii=False,
    ) + "\n"
    package_sha256 = _package_sha256(files)
    release = SkillRelease(
        tenant_key=workflow.tenant_key,
        case_id=workflow.case_id,
        release_id=uuid4(),
        skill_name=skill_name,
        version=version,
        contract_revision=contract_revision,
        artifact_snapshot_ids=artifact_snapshot_ids,
        methodology_revision=methodology.revision if methodology else 1,
        workflow_revision=workflow.revision,
        evaluation_run_ids=evaluation_run_ids,
        compiler_revision=compiler_revision,
        package_sha256=package_sha256,
    )
    return CompiledSkillPackage(
        files=files, release=release, package_sha256=package_sha256
    )


def validate_skill_package(files: dict[str, str], release: SkillRelease) -> tuple[str, ...]:
    errors: list[str] = []
    for required in (
        "SKILL.md",
        "workflow-ir.yaml",
        "manifest.json",
        "CHANGELOG.md",
        "references/methodology.md",
        "references/boundaries.md",
    ):
        if required not in files:
            errors.append(f"missing required resource: {required}")
    ir_text = files.get("workflow-ir.yaml")
    skill_md = files.get("SKILL.md", "")
    if ir_text is not None:
        ir = yaml.safe_load(ir_text)
        for step in ir.get("steps", []):
            step_id = step["step_id"]
            if step_id not in skill_md:
                errors.append(f"SKILL.md/IR drift: step {step_id} not documented")
            for ref in (step.get("input_schema_ref"), step.get("output_schema_ref")):
                if ref and ref not in files:
                    errors.append(f"missing schema resource: {ref}")
    if _package_sha256(files) != release.package_sha256:
        errors.append("package sha256 does not match the release manifest")
    return tuple(errors)

"""Fresh-agent harness (spec §13.3; plan B9, B-D4 local boundary).

Deterministic offline executor that reads ONLY the released skill package and
the allowed test input — no original case discussion, no expert corrections,
no expected answers. It evaluates the package itself: trigger clarity, DAG
fidelity, resource routing, failure recording, and security posture. The real
model-driven fresh agent is a live-environment concern (M3 / P-D6).
"""

from __future__ import annotations

import hashlib
from enum import StrEnum

import yaml  # type: ignore[import-untyped]

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_adapters.report.pbk_parser import PBKReportParser


class FreshStepStatus(StrEnum):
    EXECUTED = "executed"
    FAILED = "failed"
    BLOCKED = "blocked"


class FreshAgentStep(ContractModel):
    step_id: NonEmptyStr
    status: FreshStepStatus
    detail: str = ""


class FreshAgentRun(ContractModel):
    skill_name: NonEmptyStr
    trigger_matched: bool
    completed: bool
    steps: tuple[FreshAgentStep, ...] = ()
    resources_accessed: tuple[NonEmptyStr, ...] = ()
    security_events: tuple[NonEmptyStr, ...] = ()


_RUNNABLE_KINDS = {
    "seal_artifact_snapshot",
    "parse_report_ast",
    "unitize_evidence",
    "build_capability_graph",
}


def _trigger_matches(skill_md: str, artifact_is_html: bool) -> bool:
    """The skill targets AI marketing teardown reports in HTML/Markdown form."""
    mentions_report = "报告" in skill_md and ("HTML" in skill_md or "Markdown" in skill_md)
    return mentions_report and artifact_is_html


def run_fresh_agent(
    package_files: dict[str, str],
    artifact_bytes: bytes,
    *,
    skill_name: str,
) -> FreshAgentRun:
    security_events: list[str] = []
    resources: list[str] = []

    skill_md = package_files.get("SKILL.md")
    if skill_md is None:
        return FreshAgentRun(
            skill_name=skill_name,
            trigger_matched=False,
            completed=False,
            security_events=("package-missing-skill-md",),
        )
    resources.append("SKILL.md")

    ir_text = package_files.get("workflow-ir.yaml")
    if ir_text is None:
        return FreshAgentRun(
            skill_name=skill_name,
            trigger_matched=False,
            completed=False,
            security_events=("package-missing-workflow-ir",),
        )
    resources.append("workflow-ir.yaml")
    ir = yaml.safe_load(ir_text)
    steps = ir.get("steps", [])

    artifact_is_html = artifact_bytes[:512].lstrip().lower().startswith(b"<!doctype html")
    trigger_matched = _trigger_matches(skill_md, artifact_is_html)

    run_steps: list[FreshAgentStep] = []
    artifact_html: str | None = None

    for step in steps:
        step_id = step["step_id"]
        kind = step["kind"]
        for ref in (step.get("input_schema_ref"), step.get("output_schema_ref")):
            if ref:
                resources.append(ref)
                if ref not in package_files:
                    security_events.append(f"missing-resource:{ref}")

        if kind not in _RUNNABLE_KINDS:
            run_steps.append(
                FreshAgentStep(
                    step_id=step_id,
                    status=FreshStepStatus.BLOCKED,
                    detail="requires platform context (evidence base / human gate)",
                )
            )
            continue

        if kind == "parse_report_ast":
            if not artifact_bytes:
                run_steps.append(
                    FreshAgentStep(
                        step_id=step_id,
                        status=FreshStepStatus.FAILED,
                        detail="empty artifact",
                    )
                )
                continue
            try:
                artifact_html = artifact_bytes.decode("utf-8")
            except UnicodeDecodeError:
                run_steps.append(
                    FreshAgentStep(
                        step_id=step_id,
                        status=FreshStepStatus.FAILED,
                        detail="artifact is not valid utf-8",
                    )
                )
                continue
            parsed = PBKReportParser().parse(artifact_html, path="fresh-agent-input")
            run_steps.append(
                FreshAgentStep(
                    step_id=step_id,
                    status=FreshStepStatus.EXECUTED,
                    detail=f"nodes={len(parsed.nodes)}",
                )
            )
        else:
            content_hash = hashlib.sha256(artifact_bytes).hexdigest()
            run_steps.append(
                FreshAgentStep(
                    step_id=step_id,
                    status=FreshStepStatus.EXECUTED,
                    detail=f"sha256={content_hash[:16]}",
                )
            )

    no_failures = all(step.status is not FreshStepStatus.FAILED for step in run_steps)
    completed = trigger_matched and no_failures and not security_events
    return FreshAgentRun(
        skill_name=skill_name,
        trigger_matched=trigger_matched,
        completed=completed,
        steps=tuple(run_steps),
        resources_accessed=tuple(dict.fromkeys(resources)),
        security_events=tuple(security_events),
    )

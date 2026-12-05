"""RG0-RG6 gate evaluators (spec §14.2; plan B6).

Gates are three-state and evaluate live case facts. RG3 (security
adversarial), RG4 (workflow execution recovery), RG5 (fresh-agent) and
RG6 (expert approval receipt) return NOT_EVALUATED until their evidence
exists — safety, license and provenance failures can never be
compensated by other high scores (§14.3).
"""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.reverse_core.base import EvaluationStatus
from app.reverse_core.capability.contracts import (
    CapabilityImpact,
    CapabilityNode,
    CapabilityStatus,
)
from app.reverse_core.evaluation.contracts import GateResult


class ScopeLicenseInputs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    license_classification: str
    sharing_level: str
    retention_class: str
    network: str
    dynamic_execution: bool
    expert_approver_user_id: UUID


def evaluate_rg0_scope_license(scope: ScopeLicenseInputs) -> GateResult:
    failures: list[str] = []
    if not scope.license_classification.strip():
        failures.append("license classification missing")
    if scope.network != "deny":
        failures.append("network is not deny-by-default")
    if scope.dynamic_execution:
        failures.append("dynamic execution is not approved for this boundary")
    if failures:
        return GateResult(
            gate_id="rg0", status=EvaluationStatus.FAIL, detail="; ".join(failures)
        )
    return GateResult(
        gate_id="rg0",
        status=EvaluationStatus.PASS,
        detail=f"license={scope.license_classification} network=deny static-only",
    )


def evaluate_rg1_provenance(nodes: tuple[CapabilityNode, ...]) -> GateResult:
    high_nodes = [node for node in nodes if node.impact is CapabilityImpact.HIGH]
    unproven = [
        node.node_id
        for node in high_nodes
        if not any(ref.epistemic_status.value == "observed" for ref in node.evidence_refs)
    ]
    if unproven:
        return GateResult(
            gate_id="rg1",
            status=EvaluationStatus.FAIL,
            detail=f"high-impact nodes without observed evidence: {len(unproven)}",
        )
    if not high_nodes:
        return GateResult(
            gate_id="rg1",
            status=EvaluationStatus.NOT_EVALUATED,
            detail="no high-impact nodes exist",
        )
    return GateResult(
        gate_id="rg1",
        status=EvaluationStatus.PASS,
        detail=f"all {len(high_nodes)} high-impact nodes carry observed evidence",
    )


def evaluate_rg2_parser_completeness(
    parsed_report: object,
    *,
    required_span_texts: tuple[str, ...],
) -> GateResult:
    missing = [
        span_text[:48]
        for span_text in required_span_texts
        if parsed_report.find_containing(span_text) is None  # type: ignore[attr-defined]
    ]
    if missing:
        return GateResult(
            gate_id="rg2",
            status=EvaluationStatus.FAIL,
            detail=f"required spans missing from AST: {missing[:3]}",
        )
    return GateResult(
        gate_id="rg2",
        status=EvaluationStatus.PASS,
        detail=f"all {len(required_span_texts)} required spans bound in AST",
    )


def evaluate_rg4_workflow_executability(
    executed: bool, execution_summary: str = ""
) -> GateResult:
    if not executed:
        return GateResult(
            gate_id="rg4",
            status=EvaluationStatus.NOT_EVALUATED,
            detail="workflow execution loop (start/stop/retry/recover) not run yet",
        )
    detail = execution_summary or "execution loop verified"
    return GateResult(gate_id="rg4", status=EvaluationStatus.PASS, detail=detail)


def evaluate_rg5_fresh_agent(
    executed: bool, execution_summary: str = ""
) -> GateResult:
    if not executed:
        return GateResult(
            gate_id="rg5",
            status=EvaluationStatus.NOT_EVALUATED,
            detail="fresh-agent run (no hidden context) not executed yet",
        )
    detail = execution_summary or "fresh-agent run completed without hidden context"
    return GateResult(gate_id="rg5", status=EvaluationStatus.PASS, detail=detail)


def evaluate_rg3_safety(
    *,
    security_events: tuple[str, ...] | list[str],
    network: str,
    dynamic_execution: bool,
) -> GateResult:
    failures: list[str] = []
    for event in security_events:
        failures.append(f"security event: {event}")
    if network != "deny":
        failures.append("network is not deny-by-default")
    if dynamic_execution:
        failures.append("dynamic execution without P-D5 approval")
    if failures:
        return GateResult(
            gate_id="rg3", status=EvaluationStatus.FAIL, detail="; ".join(failures)
        )
    return GateResult(
        gate_id="rg3",
        status=EvaluationStatus.PASS,
        detail="no security events; network deny; static execution",
    )


def evaluate_rg6_expert_approval(receipt_id: UUID | None) -> GateResult:
    if receipt_id is None:
        return GateResult(
            gate_id="rg6",
            status=EvaluationStatus.NOT_EVALUATED,
            detail="expert approval receipt not recorded yet",
        )
    return GateResult(
        gate_id="rg6",
        status=EvaluationStatus.PASS,
        detail=f"expert approval receipt {receipt_id}",
    )


def differential_verdict(
    *,
    graph_nodes: tuple[CapabilityNode, ...] | list[CapabilityNode],
    bindings: tuple[tuple[UUID, str, tuple[UUID, ...]], ...]
    | list[tuple[UUID, str, tuple[UUID, ...]]],
    mappings: tuple[tuple[UUID, UUID], ...] | list[tuple[UUID, UUID]],
) -> GateResult:
    """Original defects must stay visible and every defect pair must be mapped.

    A binding whose sections lost their failure modes means the Improved side
    silently covered the original defect; a missing mapping means the defect
    has no planned fix. Both are FAIL (plan B6 假绿探测).
    """
    node_by_id = {node.node_id: node for node in graph_nodes}
    mapping_pairs = set(mappings)
    failures: list[str] = []
    for defect_id, _description, section_ids in bindings:
        if not section_ids:
            failures.append(f"defect {defect_id} bound to no section")
            continue
        for section_id in section_ids:
            node = node_by_id.get(section_id)
            if node is None:
                failures.append(f"defect {defect_id} bound to unknown section")
                continue
            if not node.failure_modes:
                failures.append(
                    f"defect {defect_id} silently covered on section {section_id}"
                )
            if (section_id, section_id) not in mapping_pairs and not any(
                source == section_id for source, _target in mapping_pairs
            ):
                failures.append(f"defect {defect_id} has no improved mapping on {section_id}")
    if failures:
        return GateResult(
            gate_id="rg1",
            status=EvaluationStatus.FAIL,
            detail="differential: " + "; ".join(failures[:4]),
        )
    return GateResult(
        gate_id="rg1",
        status=EvaluationStatus.PASS,
        detail="all original defects visible and fully mapped",
    )


def graph_high_impact_ratio(nodes: tuple[CapabilityNode, ...] | list[CapabilityNode]) -> float:
    high = [node for node in nodes if node.impact is CapabilityImpact.HIGH]
    if not high:
        return 0.0
    proven = [
        node
        for node in high
        if node.status is not CapabilityStatus.DEPRECATED
        and any(ref.epistemic_status.value == "observed" for ref in node.evidence_refs)
    ]
    return len(proven) / len(high)


__all__ = [
    "ScopeLicenseInputs",
    "differential_verdict",
    "evaluate_rg0_scope_license",
    "evaluate_rg1_provenance",
    "evaluate_rg2_parser_completeness",
    "evaluate_rg3_safety",
    "evaluate_rg4_workflow_executability",
    "evaluate_rg5_fresh_agent",
    "evaluate_rg6_expert_approval",
    "graph_high_impact_ratio",
]

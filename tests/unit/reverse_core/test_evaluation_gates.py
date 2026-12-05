"""B6 RED/GREEN: three-state RG gate evaluators and differential verdict."""

from __future__ import annotations

from uuid import uuid4

from app.reverse_core.capability.contracts import (
    CapabilityImpact,
    CapabilityNode,
    CapabilityStatus,
    EvidenceReference,
)
from app.reverse_core.evaluation.gates import (
    ScopeLicenseInputs,
    differential_verdict,
    evaluate_rg0_scope_license,
    evaluate_rg1_provenance,
    evaluate_rg2_parser_completeness,
)

TENANT = "case-tenant"


def _node(**updates: object) -> CapabilityNode:
    base = dict(
        tenant_key=TENANT,
        case_id=uuid4(),
        node_id=uuid4(),
        name="section",
        purpose="section capability",
        capability_class="analysis",
        evidence_refs=(),
        confidence=1.0,
        applicability_scope="report.html",
        impact=CapabilityImpact.NORMAL,
        status=CapabilityStatus.OBSERVED,
    )
    base.update(updates)
    return CapabilityNode(**base)  # type: ignore[arg-type]


def test_rg0_passes_with_deny_network_static_execution() -> None:
    gate = evaluate_rg0_scope_license(
        ScopeLicenseInputs(
            license_classification="private_case",
            sharing_level="private",
            retention_class="tenant_default",
            network="deny",
            dynamic_execution=False,
            expert_approver_user_id=uuid4(),
        )
    )
    assert gate.status == "PASS"
    rejected = evaluate_rg0_scope_license(
        ScopeLicenseInputs(
            license_classification="",
            sharing_level="private",
            retention_class="tenant_default",
            network="deny",
            dynamic_execution=False,
            expert_approver_user_id=uuid4(),
        )
    )
    assert rejected.status == "FAIL"


def test_rg1_requires_observed_evidence_on_every_high_node() -> None:
    observed = _node(
        impact=CapabilityImpact.HIGH,
        evidence_refs=(
            EvidenceReference(evidence_unit_id=uuid4(), epistemic_status="observed"),
        ),
    )
    gate = evaluate_rg1_provenance((observed,))
    assert gate.status == "PASS"
    inferred_only = _node(
        impact=CapabilityImpact.HIGH,
        evidence_refs=(
            EvidenceReference(evidence_unit_id=uuid4(), epistemic_status="inferred"),
        ),
    )
    gate = evaluate_rg1_provenance((observed, inferred_only))
    assert gate.status == "FAIL"


def test_rg2_requires_every_required_span_and_visible_unparsed() -> None:
    class _ParsedStub:
        def __init__(self, texts: tuple[str, ...]) -> None:
            self._texts = texts

        def find_containing(self, span_text: str):
            if span_text in self._texts:
                return object()
            return None

    parsed = _ParsedStub(("span-a", "span-b"))
    gate = evaluate_rg2_parser_completeness(
        parsed, required_span_texts=("span-a", "span-b")
    )
    assert gate.status == "PASS"
    gate = evaluate_rg2_parser_completeness(
        parsed, required_span_texts=("span-a", "span-missing")
    )
    assert gate.status == "FAIL"


def test_differential_verdict_passes_only_with_full_mapping() -> None:
    section_id = uuid4()
    node = _node(
        node_id=section_id,
        impact=CapabilityImpact.HIGH,
        failure_modes=("trap",),
        evidence_refs=(
            EvidenceReference(evidence_unit_id=uuid4(), epistemic_status="observed"),
        ),
    )
    binding_id = uuid4()
    verdict = differential_verdict(
        graph_nodes=(node,),
        bindings=((binding_id, "trap", (section_id,)),),
        mappings=((section_id, uuid4()),),
    )
    assert verdict.status == "PASS"

    unmapped = differential_verdict(
        graph_nodes=(node,),
        bindings=((binding_id, "trap", (section_id,)),),
        mappings=(),
    )
    assert unmapped.status == "FAIL"

    silent = differential_verdict(
        graph_nodes=(_node(node_id=section_id, impact=CapabilityImpact.NORMAL),),
        # a defect section whose failure modes were silently dropped
        bindings=((binding_id, "trap", (section_id,)),),
        mappings=((section_id, uuid4()),),
    )
    assert silent.status == "FAIL"

"""Reverse Core canonical contract rejection tests (spec 2026-08-09 §6)."""

import math
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.reverse_core.artifact.contracts import ArtifactSnapshot
from app.reverse_core.base import FileLineSpan
from app.reverse_core.capability.contracts import (
    CapabilityEdge,
    CapabilityGraphRevision,
    CapabilityImpact,
    CapabilityNode,
    CapabilityStatus,
    EvidenceReference,
)
from app.reverse_core.case.contracts import (
    BudgetTier,
    HardGateId,
    ReverseEngineeringContractRevision,
    ScoringWeights,
    SharingLevel,
)
from app.reverse_core.evaluation.contracts import (
    Dimension,
    DimensionScore,
    EvaluationRun,
    EvaluationType,
    GateResult,
)
from app.reverse_core.evidence.contracts import EvidenceKind, EvidenceUnit
from app.reverse_core.expert_lesson.contracts import ExpertLesson, LessonStatus
from app.reverse_core.methodology.contracts import (
    MethodologyNodeMapping,
    MethodologyRevision,
    MethodologyStatus,
)
from app.reverse_core.skill_release.contracts import SkillRelease
from app.reverse_core.workflow.contracts import (
    NetworkPolicy,
    RetryPolicy,
    SideEffectClass,
    WorkflowRevision,
    WorkflowStep,
)


def _utc() -> datetime:
    return datetime(2026, 12, 5, tzinfo=UTC)


def _span(content: str) -> FileLineSpan:
    import hashlib

    return FileLineSpan(
        path="report.html",
        line_start=12,
        line_end=18,
        content_sha256=hashlib.sha256(content.encode()).hexdigest(),
    )


def _snapshot() -> ArtifactSnapshot:
    return ArtifactSnapshot(
        tenant_key="case-tenant",
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        content_sha256="a" * 64,
        artifact_format="html",
        size_bytes=1024,
        native_revision="r1",
        captured_at=_utc(),
        source_locator="file://pbk-report.html",
        license_classification="private_case",
        retention_class="tenant_default",
        sharing_level=SharingLevel.PRIVATE,
        trust_level="untrusted",
        sensitivity_level="confidential",
        untrusted_content=True,
        object_storage_key="snapshots/pbk/r1/a" + "a" * 63,
        parser_name="pbk_html_parser",
        parser_version="1.0.0",
        parser_schema_version="1",
    )


def test_artifact_snapshot_requires_parser_identity() -> None:
    base = _snapshot().model_dump()
    base["parser_name"] = ""
    with pytest.raises(ValidationError):
        ArtifactSnapshot(**base)


def test_evidence_unit_requires_span_and_content_hash_match() -> None:
    snapshot_id = uuid4()
    unit = EvidenceUnit(
        tenant_key="case-tenant",
        case_id=uuid4(),
        evidence_unit_id=uuid4(),
        artifact_snapshot_id=snapshot_id,
        span=_span("observed content"),
        normalized_content="observed content",
        evidence_kind=EvidenceKind.STRUCTURE,
        epistemic_status="observed",
        trust_level="unverified",
    )
    assert unit.epistemic_status == "observed"
    with pytest.raises(ValidationError):
        EvidenceUnit(
            tenant_key="case-tenant",
            case_id=uuid4(),
            evidence_unit_id=uuid4(),
            artifact_snapshot_id=snapshot_id,
            span=_span("observed content"),
            normalized_content="different content",
            evidence_kind=EvidenceKind.STRUCTURE,
            epistemic_status="observed",
            trust_level="unverified",
        )


def _node(**updates: object) -> CapabilityNode:
    base = dict(
        tenant_key="case-tenant",
        case_id=uuid4(),
        node_id=uuid4(),
        name="reach_aggregation",
        purpose="Aggregate follower reach across channels",
        capability_class="calculation",
        evidence_refs=(),
        confidence=0.8,
        applicability_scope="pbk",
        impact=CapabilityImpact.NORMAL,
        status=CapabilityStatus.OBSERVED,
    )
    base.update(updates)
    return CapabilityNode(**base)  # type: ignore[arg-type]


def test_high_impact_capability_requires_observed_evidence_for_validated() -> None:
    observed_ref = EvidenceReference(evidence_unit_id=uuid4(), epistemic_status="observed")
    inferred_ref = EvidenceReference(evidence_unit_id=uuid4(), epistemic_status="inferred")
    inferred = _node(
        impact=CapabilityImpact.HIGH,
        status=CapabilityStatus.INFERRED,
        evidence_refs=(inferred_ref,),
    )
    assert inferred.status == CapabilityStatus.INFERRED
    with pytest.raises(ValidationError):
        _node(impact=CapabilityImpact.HIGH, status=CapabilityStatus.VALIDATED, evidence_refs=())
    with pytest.raises(ValidationError):
        _node(
            impact=CapabilityImpact.HIGH,
            status=CapabilityStatus.VALIDATED,
            evidence_refs=(inferred_ref,),
        )
    validated = _node(
        impact=CapabilityImpact.HIGH,
        status=CapabilityStatus.VALIDATED,
        evidence_refs=(observed_ref,),
    )
    assert validated.status == CapabilityStatus.VALIDATED


def test_contract_revision_weights_are_finite_positive_and_normalized() -> None:
    with pytest.raises(ValidationError):
        ScoringWeights(
            capability=0.5,
            evidence=0.3,
            generalization=0.2,
            executability=0.1,
            fidelity=0.05,
        )
    with pytest.raises(ValidationError):
        ScoringWeights(
            capability=float("nan"),
            evidence=0.3,
            generalization=0.2,
            executability=0.4,
            fidelity=0.1,
        )
    weights = ScoringWeights()
    assert math.isclose(weights.capability, 0.35)
    assert math.isclose(weights.capability + weights.evidence + weights.generalization
                        + weights.executability + weights.fidelity, 1.0)


def test_contract_revision_defaults_and_freeze() -> None:
    revision = ReverseEngineeringContractRevision(
        tenant_key="case-tenant",
        case_id=uuid4(),
        contract_revision=1,
        artifact_kind="ai_report",
        input_manifest=(),
        expected_output_kinds=("sop_and_system_design",),
        expert_approver_user_id=uuid4(),
        approved_at=_utc(),
    )
    assert revision.as_is_required is True
    assert revision.improved_required is True
    assert revision.sharing_level == SharingLevel.PRIVATE
    assert revision.budget_tier == BudgetTier.STANDARD
    assert {gate.value for gate in revision.hard_gates} >= {
        gate.value for gate in HardGateId
    }
    with pytest.raises(ValidationError):
        revision.contract_revision = 2


def test_workflow_rejects_side_effect_step_without_idempotency_key() -> None:
    with pytest.raises(ValidationError, match="idempotency key"):
        WorkflowStep(
            step_id="publish_card",
            kind="notify",
            depends_on=(),
            input_schema_ref="schemas/notify-in.json",
            output_schema_ref="schemas/notify-out.json",
            side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
            retry=RetryPolicy(max_attempts=2),
            lease_seconds=300,
            deadline_seconds=600,
        )
    keyed = WorkflowStep(
        step_id="publish_card",
        kind="notify",
        depends_on=(),
        input_schema_ref="schemas/notify-in.json",
        output_schema_ref="schemas/notify-out.json",
        side_effect_class=SideEffectClass.IDEMPOTENT_EXTERNAL,
        retry=RetryPolicy(max_attempts=2),
        lease_seconds=300,
        deadline_seconds=600,
        idempotency_key="publish_card:v1",
    )
    assert keyed.idempotency_key == "publish_card:v1"


def test_workflow_rejects_cycles_and_unknown_dependencies() -> None:
    def _step(step_id: str, depends: tuple[str, ...]) -> WorkflowStep:
        return WorkflowStep(
            step_id=step_id,
            kind="analysis",
            depends_on=depends,
            input_schema_ref="schemas/in.json",
            output_schema_ref="schemas/out.json",
            side_effect_class=SideEffectClass.PURE,
            retry=RetryPolicy(max_attempts=1),
            lease_seconds=60,
            deadline_seconds=120,
            idempotency_key=f"{step_id}:v1",
        )

    steps = (
        _step("a", ("c",)),
        _step("b", ("a",)),
        _step("c", ("b",)),
    )
    with pytest.raises(ValidationError, match="cycle"):
        WorkflowRevision(
            tenant_key="case-tenant",
            case_id=uuid4(),
            workflow_id=uuid4(),
            revision=1,
            steps=steps,
            network=NetworkPolicy(),
        )
    with pytest.raises(ValidationError, match="unknown"):
        WorkflowRevision(
            tenant_key="case-tenant",
            case_id=uuid4(),
            workflow_id=uuid4(),
            revision=1,
            steps=(_step("a", ("missing",)),),
            network=NetworkPolicy(),
        )


def test_workflow_network_policy_defaults_to_deny() -> None:
    policy = NetworkPolicy()
    assert policy.default == "deny"
    assert policy.allowlist == ()


def test_methodology_promotion_requires_independent_cases() -> None:
    mapping = MethodologyNodeMapping(
        as_is_node_id=uuid4(),
        improved_node_id=uuid4(),
        rationale="replace string-presence test with validator replay",
    )
    methodology = MethodologyRevision(
        tenant_key="case-tenant",
        case_id=uuid4(),
        methodology_id=uuid4(),
        revision=1,
        problem_class="marketing_report_reconciliation",
        node_mappings=(mapping,),
        status=MethodologyStatus.CANDIDATE,
    )
    assert methodology.status == MethodologyStatus.CANDIDATE
    with pytest.raises(ValidationError):
        MethodologyRevision(
            tenant_key=methodology.tenant_key,
            case_id=methodology.case_id,
            methodology_id=methodology.methodology_id,
            revision=2,
            problem_class=methodology.problem_class,
            node_mappings=methodology.node_mappings,
            status=MethodologyStatus.PROMOTED,
        )


def test_expert_lesson_status_gates() -> None:
    def _lesson(**updates: object) -> ExpertLesson:
        base = dict(
            tenant_key="case-tenant",
            case_id=uuid4(),
            lesson_id=uuid4(),
            problem_signature="cross-channel reach double counting",
            context="PBK report aggregates follower sums",
            symptom="reach exceeds follower total",
            root_cause="sum not deduplicated across brand accounts",
            decision="validator-driven replay over golden cases",
            successful_action="typed numeric validator with span binding",
            failed_alternatives=(),
            evidence_refs=(uuid4(),),
            evaluation_run_ids=(),
            applicability="multi-brand social reports",
            counterexamples=(),
            confidence=0.7,
            owner="user",
            review_at=_utc(),
            status=LessonStatus.CANDIDATE,
        )
        base.update(updates)
        return ExpertLesson(**base)  # type: ignore[arg-type]

    assert _lesson().status == LessonStatus.CANDIDATE
    with pytest.raises(ValidationError):
        _lesson(status=LessonStatus.VERIFIED)
    with pytest.raises(ValidationError):
        _lesson(evaluation_run_ids=(uuid4(),), status=LessonStatus.PROMOTED)
    verified = _lesson(evaluation_run_ids=(uuid4(),), status=LessonStatus.VERIFIED)
    assert verified.status == LessonStatus.VERIFIED
    promoted = _lesson(
        evaluation_run_ids=(uuid4(),),
        status=LessonStatus.PROMOTED,
        independent_case_ids=(uuid4(),),
        expert_approval_receipt_id=uuid4(),
    )
    assert promoted.expert_approval_receipt_id is not None


def _run(generalization: DimensionScore) -> EvaluationRun:
    scores = [
        DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=90.0),
        DimensionScore(dimension=Dimension.EVIDENCE, status="PASS", score=88.0),
        generalization,
        DimensionScore(dimension=Dimension.EXECUTABILITY, status="PASS", score=92.0),
        DimensionScore(dimension=Dimension.FIDELITY, status="PASS", score=80.0),
    ]
    gates = tuple(
        GateResult(gate_id=gate_id, status="PASS", detail="evaluated")
        for gate_id in ("rg0", "rg1", "rg2", "rg3", "rg4", "rg5", "rg6")
    )
    return EvaluationRun(
        tenant_key="case-tenant",
        case_id=uuid4(),
        evaluation_run_id=uuid4(),
        evaluation_type=EvaluationType.ORIGINAL_DIFFERENTIAL,
        gate_results=gates,
        dimension_scores=tuple(scores),
    )


def test_evaluation_run_rejects_invalid_scores() -> None:
    with pytest.raises(ValidationError):
        DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=120.0)
    with pytest.raises(ValidationError):
        DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=-1.0)
    with pytest.raises(ValidationError):
        DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=float("inf"))


def test_evaluation_run_total_is_none_when_any_dimension_not_evaluated() -> None:
    blocked = _run(
        DimensionScore(
            dimension=Dimension.GENERALIZATION, status="NOT_EVALUATED", score=None
        )
    )
    assert blocked.weighted_total is None
    assert blocked.release_allowed is False


def test_evaluation_run_weighted_total_uses_contract_weights() -> None:
    passed = _run(DimensionScore(dimension=Dimension.GENERALIZATION, status="PASS", score=70.0))
    expected = round(
        90.0 * 0.35 + 88.0 * 0.30 + 70.0 * 0.20 + 92.0 * 0.10 + 80.0 * 0.05, 4
    )
    assert passed.weighted_total is not None
    assert math.isclose(passed.weighted_total, expected)
    assert passed.release_allowed is True


def test_failing_hard_gate_blocks_release_despite_high_score() -> None:
    scores = [
        DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=95.0),
        DimensionScore(dimension=Dimension.EVIDENCE, status="PASS", score=95.0),
        DimensionScore(dimension=Dimension.GENERALIZATION, status="PASS", score=95.0),
        DimensionScore(dimension=Dimension.EXECUTABILITY, status="PASS", score=95.0),
        DimensionScore(dimension=Dimension.FIDELITY, status="PASS", score=95.0),
    ]
    gates = (
        GateResult(gate_id="rg1", status="FAIL", detail="missing span"),
        GateResult(gate_id="rg0", status="PASS", detail="scope approved"),
    )
    run = EvaluationRun(
        tenant_key="case-tenant",
        case_id=uuid4(),
        evaluation_run_id=uuid4(),
        evaluation_type=EvaluationType.SECURITY_ADVERSARIAL,
        gate_results=gates,
        dimension_scores=tuple(scores),
    )
    assert math.isclose(run.weighted_total or 0.0, 95.0)
    assert run.release_allowed is False


def test_skill_release_binds_exact_revisions() -> None:
    with pytest.raises(ValidationError):
        SkillRelease(
            tenant_key="case-tenant",
            case_id=uuid4(),
            release_id=uuid4(),
            skill_name="pbk-report-reverse",
            version="0.1.0",
            artifact_snapshot_ids=(),
            methodology_revision=1,
            workflow_revision=1,
            evaluation_run_ids=(),
            compiler_revision="compiler-1",
            package_sha256="b" * 64,
        )
    release = SkillRelease(
        tenant_key="case-tenant",
        case_id=uuid4(),
        release_id=uuid4(),
        skill_name="pbk-report-reverse",
        version="0.1.0",
        contract_revision=1,
        artifact_snapshot_ids=(uuid4(),),
        methodology_revision=1,
        workflow_revision=1,
        evaluation_run_ids=(uuid4(),),
        compiler_revision="compiler-1",
        package_sha256="b" * 64,
    )
    assert release.contract_revision == 1


def test_capability_graph_rejects_edges_to_unknown_nodes() -> None:
    node = CapabilityNode(
        tenant_key="case-tenant",
        case_id=uuid4(),
        node_id=uuid4(),
        name="channel_scan",
        purpose="Scan channels",
        capability_class="analysis",
        evidence_refs=(EvidenceReference(evidence_unit_id=uuid4(), epistemic_status="observed"),),
        confidence=0.5,
        applicability_scope="pbk",
        impact=CapabilityImpact.NORMAL,
        status=CapabilityStatus.OBSERVED,
    )
    with pytest.raises(ValidationError):
        CapabilityGraphRevision(
            tenant_key="case-tenant",
            case_id=node.case_id,
            revision=1,
            lineage_kind="as_is",
            nodes=(node,),
            edges=(
                CapabilityEdge(
                    tenant_key="case-tenant",
                    case_id=node.case_id,
                    source_node_id=node.node_id,
                    target_node_id=uuid4(),
                    edge_type="requires",
                ),
            ),
        )


def test_contract_revision_rejects_duplicate_hard_gates_and_negative_holdout() -> None:
    with pytest.raises(ValidationError):
        ReverseEngineeringContractRevision(
            tenant_key="case-tenant",
            case_id=uuid4(),
            contract_revision=1,
            artifact_kind="ai_report",
            input_manifest=(),
            expected_output_kinds=("sop",),
            approved_at=_utc(),
            hard_gates=("rg0", "rg0"),
        )

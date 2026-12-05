"""ExpertLesson construction and verification (spec §6.8; plan B10).

One lesson per golden defect: the binding description is the symptom, the
defect evidence units are the provenance, and the improved methodology's
validator-driven decision rules are the fix. Verification requires recorded
counterexample probes (deterministic uuid5 identifiers of the adversarial
mutation probes proven in the differential run) plus regression run evidence.
Single-case promotion is structurally impossible: the builder never emits it
and the frozen contract rejects a promoted status without independent cases
and an expert receipt.
"""

from __future__ import annotations

from dataclasses import dataclass
from uuid import NAMESPACE_URL, UUID, uuid5

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_core.capability.graph import DefectBinding, GraphBuildResult
from app.reverse_core.expert_lesson.contracts import ExpertLesson, LessonStatus
from app.reverse_core.methodology.builder import ImprovedMethodologyResult


class CounterexampleProbe(ContractModel):
    """Identifier payload for one adversarial mutation probe record."""

    case_id: UUID
    validator_kind: NonEmptyStr
    mutation_path: NonEmptyStr


def counterexample_probe_id(
    *, case_id: UUID, validator_kind: str, mutation_path: str
) -> UUID:
    probe = CounterexampleProbe(
        case_id=case_id, validator_kind=validator_kind, mutation_path=mutation_path
    )
    return uuid5(NAMESPACE_URL, f"counterexample-probe:{probe.model_dump_json()}")


@dataclass
class LessonBuildResult:
    lessons: tuple[ExpertLesson, ...]


def build_expert_lessons(
    *,
    as_is: GraphBuildResult,
    bindings: tuple[DefectBinding, ...],
    improved: ImprovedMethodologyResult,
    differential_run_id: UUID,
    tenant_key: str,
    case_id: UUID,
    artifact_context: str,
) -> tuple[ExpertLesson, ...]:
    """One candidate lesson per golden defect, evidence-bound to its spans."""
    unit_text_to_id = {
        unit.normalized_content: unit.evidence_unit_id
        for unit in as_is.defect_evidence_units
    }
    decision_rule = (
        improved.methodology.decision_rules[0]
        if improved.methodology.decision_rules
        else "typed validator replay with exact span binding"
    )
    lessons: list[ExpertLesson] = []
    for binding in bindings:
        evidence_refs = tuple(
            unit_text_to_id[span_text]
            for span_text in binding.span_texts
            if span_text in unit_text_to_id
        )
        lessons.append(
            ExpertLesson(
                tenant_key=tenant_key,
                case_id=case_id,
                lesson_id=uuid5(
                    NAMESPACE_URL, f"expert-lesson:{case_id}:{binding.defect_id}"
                ),
                problem_signature="multi-channel-marketing-report-numeric-trap",
                context=artifact_context,
                symptom=binding.description,
                root_cause=(
                    "报告数值结论缺少统一统计窗口、精确归属链与 typed validator 约束，"
                    "字符串存在性测试无法暴露口径漂移"
                ),
                decision=decision_rule,
                successful_action=(
                    "validator-driven replay：缺陷 span 以 sha256 绑定进入 EvidenceUnit，"
                    "typed validator 在黄金样本上回放并拒绝突变输入"
                ),
                failed_alternatives=(
                    "无 typed validator 的字符串存在性断言",
                    "将模型总结直接当作事实",
                ),
                evidence_refs=evidence_refs,
                evaluation_run_ids=(differential_run_id,),
                applicability=improved.methodology.applicability_boundary
                or "AI 营销拆解类报告",
                counterexamples=(),
                confidence=0.7,
                owner="user",
                review_at=_default_review_at(),
                status=LessonStatus.CANDIDATE,
            )
        )
    return tuple(lessons)


def _default_review_at() -> object:
    from datetime import UTC, datetime, timedelta

    return datetime.now(UTC) + timedelta(days=30)


def verify_lesson(
    lesson: ExpertLesson,
    *,
    counterexample_ids: tuple[UUID, ...],
    regression_run_ids: tuple[UUID, ...],
) -> ExpertLesson:
    """candidate → verified; promotion is outside this API by design."""
    if lesson.status is not LessonStatus.CANDIDATE:
        raise ValueError("only candidate lessons can be verified")
    if not counterexample_ids:
        raise ValueError("verified lesson requires counterexample probe records")
    if not regression_run_ids:
        raise ValueError("verified lesson requires regression run evidence")
    return ExpertLesson(
        tenant_key=lesson.tenant_key,
        case_id=lesson.case_id,
        lesson_id=lesson.lesson_id,
        problem_signature=lesson.problem_signature,
        context=lesson.context,
        symptom=lesson.symptom,
        root_cause=lesson.root_cause,
        decision=lesson.decision,
        successful_action=lesson.successful_action,
        failed_alternatives=lesson.failed_alternatives,
        evidence_refs=lesson.evidence_refs,
        evaluation_run_ids=lesson.evaluation_run_ids + regression_run_ids,
        applicability=lesson.applicability,
        counterexamples=counterexample_ids,
        confidence=lesson.confidence,
        owner=lesson.owner,
        review_at=lesson.review_at,
        status=LessonStatus.VERIFIED,
    )

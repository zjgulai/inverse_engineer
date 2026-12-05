"""Improved methodology construction (spec §6.6; plan B5).

For every (defect, bound As-Is section) pair the builder emits one explicit
As-Is→Improved node mapping whose rationale names the validator-driven fix.
Improved nodes have no single-Case promotion path: the revision stays
`candidate` until independent Case evidence exists.
"""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID, uuid4

from app.reverse_core.capability.contracts import CapabilityGraphRevision
from app.reverse_core.capability.graph import DefectBinding
from app.reverse_core.methodology.contracts import (
    MethodologyNodeMapping,
    MethodologyRevision,
    MethodologyStatus,
)

_DECISION_RULES = (
    "每个数值结论必须有统一统计窗口的 typed validator 回放，字符串存在性测试不构成验证。",
    "证据只来自精确 SourceSpan；模型总结不得替代 SourceSpan。",
    "跨渠道求和指标在去重键缺失时必须 blocked，不得升级为触达/转化结论。",
    "母口径与子口径之间必须有归属链，缺链即 contested。",
    "历史窗口证据与当前窗口结论的时间不一致必须标记 temporality mismatch。",
)

_STOP_CONDITIONS = (
    "任一 RG0–RG6 硬门 FAIL 或 NOT_EVALUATED 时停止发布。",
    "证据窗口与结论窗口不一致且无新证据时停止推断。",
    "加权总分 <85 时停止 Release。",
)

_REQUIRED_EVIDENCE = (
    "claim 的原文 SourceSpan（sha256 绑定）",
    "validator 回放的输入与输出观测",
    "counterexample/mutation 记录",
    "专家审批 receipt",
)

_HUMAN_GATES = (
    "Methodology 验收（RG6）",
    "Skill Release 审批（RG6）",
)

_KNOWN_FAILURES = (
    "把简单加总当作去重触达",
    "把母公司口径归因子品牌",
    "把历史搜索热度当作当前品牌健康",
    "把页面/关键词存在当作转化完成",
    "不同统计窗口的数字互相混用",
)


@dataclass
class ImprovedMethodologyResult:
    methodology: MethodologyRevision
    improved_node_ids: tuple[UUID, ...]


def build_improved_methodology(
    *,
    as_is_graph: CapabilityGraphRevision,
    defect_sections: dict[UUID, tuple[UUID, ...]],
    defect_bindings: tuple[DefectBinding, ...],
    tenant_key: str,
    case_id: UUID,
) -> ImprovedMethodologyResult:
    """Emit one explicit mapping per (defect, bound As-Is section) pair."""
    description_by_defect = {binding.defect_id: binding.description for binding in defect_bindings}
    ordered_pairs: list[tuple[UUID, UUID]] = []
    for defect_id, section_ids in defect_sections.items():
        for section_id in section_ids:
            ordered_pairs.append((section_id, defect_id))

    mappings: list[MethodologyNodeMapping] = []
    improved_ids: list[UUID] = []
    seen_pairs: set[tuple[object, object]] = set()
    for section_id, defect_id in ordered_pairs:
        description = description_by_defect.get(defect_id, "")
        improved_id = uuid4()
        improved_ids.append(improved_id)
        pair_key = (section_id, improved_id)
        if pair_key in seen_pairs:
            continue
        seen_pairs.add(pair_key)
        mappings.append(
            MethodologyNodeMapping(
                as_is_node_id=section_id,
                improved_node_id=improved_id,
                rationale=(
                    f"validator-driven fix for defect {defect_id}: {description}"
                ),
            )
        )

    methodology = MethodologyRevision(
        tenant_key=tenant_key,
        case_id=case_id,
        methodology_id=uuid4(),
        revision=1,
        problem_class="ai_marketing_report_reconciliation",
        conceptual_framework=(
            "As-Is 报告能力图谱 → 逐缺陷 validator 驱动修正 → Improved 工作流闭环"
        ),
        primitives=("SourceSpan", "EvidenceUnit", "typed validator", "CapabilityNode"),
        decision_rules=_DECISION_RULES,
        stage_order=(
            "seal_artifact_snapshot",
            "parse_report_ast",
            "unitize_evidence",
            "build_capability_graph",
            "persist_as_is_bundle",
            "validate_numeric_traps",
            "evaluate_differential",
            "record_evaluation_run",
            "request_expert_approval",
            "compile_skill_release",
        ),
        required_evidence=_REQUIRED_EVIDENCE,
        quality_criteria=("RG0–RG6 全 PASS", "加权总分 ≥85"),
        stop_conditions=_STOP_CONDITIONS,
        human_gates=_HUMAN_GATES,
        known_failures=_KNOWN_FAILURES,
        applicability_boundary="PBK 风格多渠道 AI 营销拆解报告（单一 Case，不外推）",
        unresolved_uncertainty=(
            "holdout 集来源未定（B-D5），泛化维度保持 NOT_EVALUATED",
        ),
        node_mappings=tuple(mappings),
        status=MethodologyStatus.CANDIDATE,
    )
    return ImprovedMethodologyResult(
        methodology=methodology,
        improved_node_ids=tuple(improved_ids),
    )



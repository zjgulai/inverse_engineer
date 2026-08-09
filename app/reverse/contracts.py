"""逆向工程输入协议 — 三类逆向（报告/Skill/Repo）共用的入口抽象。

设计原则：
- InputKind 决定 Planner 选择哪套 Worker 集合和报告模板。
- ReverseEngineeringInput 是纯数据合约，不含任何执行逻辑。
- extraction_hints 允许用户在触发时给 AI 额外的关注维度，不影响通用 SOP 执行。
"""

from __future__ import annotations

from enum import StrEnum

from app.core.types import ContractModel, NonEmptyStr


class InputKind(StrEnum):
    """逆向工程的三类输入模式。

    每个 Kind 对应一套专属的 SOP、Worker 集合和报告骨架模板：
    - HTML_REPORT  → SOP-A，GTM/竞品/营销报告逆向
    - SKILL_FILE   → SOP-B，opencode Skill / prompt 工作流逆向
    - GITHUB_REPO  → SOP-C，GitHub 仓库 / 代码库架构逆向
    - PDF_DOCUMENT → SOP-A 变体，论文/方案书/研究报告逆向
    - CODEBASE_SNAP→ SOP-C 变体，本地代码快照（不带 git history）
    """

    HTML_REPORT = "html_report"
    SKILL_FILE = "skill_file"
    GITHUB_REPO = "github_repo"
    PDF_DOCUMENT = "pdf_document"
    CODEBASE_SNAP = "codebase_snap"


# SOP 路由表：InputKind → (sop_id, worker_set_id, report_template_id)
INPUT_KIND_ROUTING: dict[InputKind, tuple[str, str, str]] = {
    InputKind.HTML_REPORT:   ("sop_a", "gtm_report",    "report_reverse"),
    InputKind.PDF_DOCUMENT:  ("sop_a", "gtm_report",    "report_reverse"),
    InputKind.SKILL_FILE:    ("sop_b", "skill_reverse",  "skill_reverse"),
    InputKind.GITHUB_REPO:   ("sop_c", "repo_reverse",  "repo_reverse"),
    InputKind.CODEBASE_SNAP: ("sop_c", "repo_reverse",  "repo_reverse"),
}


class TargetOutputKind(StrEnum):
    """逆向工程期望产出的类型。

    - SOP_AND_SYSTEM_DESIGN: 完整 SOP 文档 + 系统架构设计（默认）
    - SKILL_MD:              可执行的 SKILL.md 文件
    - FRAMEWORK_DOC:         方法论框架文档（不含代码）
    - ARCHITECTURE_SUMMARY:  架构摘要 + 关键抽象清单
    - EXPERIENCE_LOG:        经验复盘日志（session 结束时使用）
    """

    SOP_AND_SYSTEM_DESIGN = "sop_and_system_design"
    SKILL_MD = "skill_md"
    FRAMEWORK_DOC = "framework_doc"
    ARCHITECTURE_SUMMARY = "architecture_summary"
    EXPERIENCE_LOG = "experience_log"


class ReverseEngineeringInput(ContractModel):
    """逆向工程的统一入口合约。

    三类逆向（SOP-A/B/C）共用此合约，Planner 根据 kind 路由到对应策略。

    字段说明：
    - kind:             决定使用哪套 SOP 和 Worker
    - raw_content:      原始文本内容（HTML/Markdown/代码等）
    - title:            输入标题，用于报告标题和经验日志命名
    - source_url:       原始来源 URL（可选，用于引用溯源）
    - author:           原始作者（可选）
    - created_at:       内容创作时间（ISO 8601，可选，用于时效性判断）
    - extraction_hints: 用户指定的关注维度（如"重点看渠道策略"）
    - target_output:    期望的产出类型
    """

    kind: InputKind
    raw_content: NonEmptyStr
    title: NonEmptyStr
    source_url: str = ""
    author: str = ""
    created_at: str = ""
    extraction_hints: tuple[str, ...] = ()
    target_output: TargetOutputKind = TargetOutputKind.SOP_AND_SYSTEM_DESIGN

    def sop_id(self) -> str:
        return INPUT_KIND_ROUTING[self.kind][0]

    def worker_set_id(self) -> str:
        return INPUT_KIND_ROUTING[self.kind][1]

    def report_template_id(self) -> str:
        return INPUT_KIND_ROUTING[self.kind][2]


# ── Worker 集合注册表 ──────────────────────────────────────────────────────

# 每个 worker_set_id 对应一组 Worker 名称（与 _WORKER_DAG 同构）
# Wave 内并行，Wave 间串行
WORKER_SETS: dict[str, list[list[str]]] = {
    # GTM / 营销报告逆向（当前已实现）
    "gtm_report": [
        ["channel_radar", "voc_jtbd", "competitor_research", "content_analysis"],
        ["opportunity_scoring"],
        ["red_team"],
        ["adjudication"],
    ],
    # Skill / Prompt 工作流逆向（待实现）
    "skill_reverse": [
        ["intent_extractor", "decision_tree_mapper"],
        ["dependency_analyzer", "transferability_assessor"],
        ["skill_red_team"],
        ["skill_adjudication"],
    ],
    # GitHub Repo / 代码库逆向（待实现）
    "repo_reverse": [
        ["arch_scanner", "dataflow_tracer"],
        ["abstraction_identifier", "extension_point_locator"],
        ["antipattern_detector"],
        ["repo_adjudication"],
    ],
}


# ── 报告模板注册表 ────────────────────────────────────────────────────────

class SectionDef(ContractModel):
    """报告中一节的定义。"""
    section_id: NonEmptyStr
    title: NonEmptyStr
    required: bool = True
    claim_types_allowed: tuple[str, ...] = ()


# 按 template_id 注册各场景的报告骨架
REPORT_TEMPLATES: dict[str, list[SectionDef]] = {
    # GTM / 报告逆向（原有十节）
    "report_reverse": [
        SectionDef(section_id="research_contract",    title="研究合约与范围"),
        SectionDef(section_id="executive_summary",    title="执行摘要"),
        SectionDef(section_id="evidence_map",         title="证据地图"),
        SectionDef(section_id="channel_analysis",     title="渠道分析"),
        SectionDef(section_id="voc_jtbd",             title="用户声音与 JTBD"),
        SectionDef(section_id="reasoning_chain",      title="推断链"),
        SectionDef(section_id="adversarial_audit",    title="对抗审计"),
        SectionDef(section_id="transferability",      title="可迁移性评估"),
        SectionDef(section_id="action_validation_plan", title="行动与验证计划"),
        SectionDef(section_id="methods_appendix",     title="方法附录"),
    ],
    # Skill 逆向报告骨架
    "skill_reverse": [
        SectionDef(section_id="intent_and_trigger",   title="意图与触发条件"),
        SectionDef(section_id="decision_tree",        title="内部决策树"),
        SectionDef(section_id="dependency_map",       title="依赖图谱"),
        SectionDef(section_id="core_framework",       title="核心框架与方法论"),
        SectionDef(section_id="transferability",      title="可迁移性评估"),
        SectionDef(section_id="new_skill_draft",      title="新 SKILL.md 草稿"),
        SectionDef(section_id="gaps_and_risks",       title="缺口与风险"),
    ],
    # Repo 逆向报告骨架
    "repo_reverse": [
        SectionDef(section_id="architecture_overview", title="架构概览"),
        SectionDef(section_id="data_flow",            title="核心数据流"),
        SectionDef(section_id="key_abstractions",     title="关键抽象与 Protocol"),
        SectionDef(section_id="extension_points",     title="扩展点"),
        SectionDef(section_id="antipatterns",         title="反模式与被迫决策"),
        SectionDef(section_id="reusable_components",  title="可复用组件清单"),
        SectionDef(section_id="gaps_and_risks",       title="缺口与风险"),
    ],
}

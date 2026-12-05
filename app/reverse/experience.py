"""经验萃取器 — session 结束后自动触发，把本轮逆向的学习沉淀为结构化文档。

触发方式：
  1. 手动：rtk .venv/bin/python -m app.reverse.experience --sop sop_a
     --input-title "PBK报告" --session-summary "..."
  2. 自动（推荐）：在 opencode session 结束时，AI 执行此脚本的等价 prompt 链

设计原则：
  - 只提 6 个问题，不超过 15 分钟填写
  - 输出格式与 experience_log/ 下的 Markdown 模板一致
  - 每次产出一个独立的 .md 文件，文件名包含日期和输入标题
  - 文件可被下次逆向的 Retrieval 层直接检索复用
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
from pathlib import Path

# ── 经验萃取的 6 个核心问题 ────────────────────────────────────────────────
# 这 6 个问题是「session 结束时 AI 自我反问」的 prompt 链
# 每个问题对应经验复盘文档的一个节

EXTRACTION_QUESTIONS: list[dict[str, str]] = [
    {
        "id": "Q1",
        "section": "输入类型与核心方法论",
        "question": "这次逆向的输入类型是什么？识别出的核心分析框架是什么？",
        "format": "InputKind + 框架名称列表",
        "example": "html_report; 框架：渠道矩阵、JTBD、竞品对标",
    },
    {
        "id": "Q2",
        "section": "最重要的口径/缺陷发现",
        "question": "发现了哪些数字陷阱、口径冲突或假设缺陷？（最多5条）",
        "format": "calibration_issues 格式（ID、类型、描述、系统影响）",
        "example": "C001: 口径冲突，381 vs 245 → 催生 MetricRequest allowlist",
    },
    {
        "id": "Q3",
        "section": "最耗时的决策点",
        "question": "哪3个决策点消耗了最多时间？为什么？",
        "format": "决策点描述 + 耗时原因 + 如果重来的做法",
        "example": "Runtime 层设计（~40%时间）→ 应该更早锁定 lease/outbox 设计",
    },
    {
        "id": "Q4",
        "section": "如果重来会不同的地方",
        "question": "如果重来，你会在哪一步做不同的选择？",
        "format": "更早做/更晚做/根本不做，各1–2条",
        "example": "更早：Day 1 就写对抗测试；更晚：runtime 恢复性可以 defer",
    },
    {
        "id": "Q5",
        "section": "产出的可迁移设计模式",
        "question": "产出的 SOP/系统设计中，哪些部分是通用的（可迁移到其他场景）？",
        "format": "模式名 + 适用场景 + 核心步骤",
        "example": "Calibration-First Pattern；适用：任何处理可疑数据的系统",
    },
    {
        "id": "Q6",
        "section": "给下次同类逆向的3条建议",
        "question": "给下次做相同类型逆向的人，最重要的3条经验是什么？",
        "format": "3条具体建议，每条包含「为什么重要」",
        "example": "1. 口径扫描优先；2. Wire Contract 先行；3. 对抗测试驱动实现",
    },
]


# ── 经验日志模板 ────────────────────────────────────────────────────────────

def _render_experience_log(
    *,
    sop_id: str,
    input_title: str,
    input_kind: str,
    date: str,
    answers: dict[str, str],
) -> str:
    """把 6 个问题的答案渲染为标准经验日志 Markdown。"""

    slug = input_title.lower().replace(" ", "-").replace("/", "-")[:40]
    description = (
        f"逆向工程经验复盘。输入：{input_title}（{input_kind}）。"
        "记录了本轮逆向的关键发现、决策点、踩坑记录和可迁移的方法论。"
        "触发场景：下次做相同类型逆向时检索本文件。"
    )
    frontmatter = f"""---
name: {date}-{sop_id}-{slug}
description: {description}
---"""

    sections = []
    for q in EXTRACTION_QUESTIONS:
        ans = answers.get(q["id"], "（未填写）")
        sections.append(f"## {q['section']}\n\n{ans}")

    return "\n\n".join([
        frontmatter,
        f"# 经验复盘：{input_title}",
        f"**日期**：{date}  \n**SOP**：{sop_id}  \n**InputKind**：{input_kind}",
        *sections,
    ])


def _get_output_path(date: str, sop_id: str, input_title: str) -> Path:
    """确定输出文件路径。"""
    slug = input_title.lower().replace(" ", "-").replace("/", "-")[:40]
    repo_root = Path(__file__).parent.parent.parent
    log_dir = repo_root / "docs" / "reverse_engineering" / "experience_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    return log_dir / f"{date}-{sop_id}-{slug}.md"


def extract_experience_interactive(
    *,
    sop_id: str,
    input_title: str,
    input_kind: str,
) -> Path:
    """交互式经验萃取：依次提问 6 个问题，收集答案，写入文件。

    在 AI session 中使用时，AI 不需要调用此函数——直接按 6 个问题生成答案
    并写入对应的 Markdown 文件。此函数是命令行使用的辅助工具。
    """
    print("\n=== 逆向工程经验萃取 ===")
    print(f"SOP: {sop_id} | 输入: {input_title} | 类型: {input_kind}")
    print("请回答以下 6 个问题（每个问题约 2 分钟）：\n")

    answers: dict[str, str] = {}
    for q in EXTRACTION_QUESTIONS:
        print(f"【{q['id']}】{q['question']}")
        print(f"  格式：{q['format']}")
        print(f"  示例：{q['example']}")
        lines: list[str] = []
        print("  输入（空行结束）：")
        while True:
            line = input("  > ")
            if line == "":
                break
            lines.append(line)
        answers[q["id"]] = "\n".join(lines)
        print()

    date = datetime.now(tz=UTC).strftime("%Y-%m-%d")
    content = _render_experience_log(
        sop_id=sop_id,
        input_title=input_title,
        input_kind=input_kind,
        date=date,
        answers=answers,
    )
    output_path = _get_output_path(date, sop_id, input_title)
    output_path.write_text(content, encoding="utf-8")

    print(f"\n✓ 经验日志已写入：{output_path}")
    return output_path


# ── AI Session 触发的 Prompt 链（不需要运行代码）────────────────────────────

AI_SESSION_EXTRACTION_PROMPT = """
你刚刚完成了一次逆向工程 session。请按以下格式自动生成经验复盘文档：

**输入信息**
- SOP 类型：{sop_id}
- 输入标题：{input_title}
- 输入类型：{input_kind}
- 日期：{date}

**请依次回答以下 6 个问题，然后按标准格式写入 docs/reverse_engineering/experience_log/ 目录**：

Q1（输入类型与核心方法论）：
  这次逆向的输入类型是什么？识别出的核心分析框架是什么？

Q2（最重要的口径/缺陷发现）：
  发现了哪些数字陷阱、口径冲突或假设缺陷？（最多5条）
  格式：calibration_issues 格式（ID、类型、描述、对系统设计的影响）

Q3（最耗时的决策点）：
  哪3个决策点消耗了最多时间？为什么？如果重来会怎么做？

Q4（如果重来会不同的地方）：
  更早做的事 / 更晚做的事 / 根本不做的事，各1–2条

Q5（产出的可迁移设计模式）：
  产出的设计中，哪些部分是通用的（可迁移到其他场景）？命名并抽象

Q6（给下次同类逆向的3条建议）：
  最重要的3条经验，每条包含「为什么重要」

**输出文件路径**：docs/reverse_engineering/experience_log/{date}-{sop_id}-{slug}.md
**文件格式**：遵循
docs/reverse_engineering/experience_log/2026-07-29-gtm-report-reverse-experience.md 的格式
"""

# ── CLI 入口 ──────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="逆向工程经验萃取器 — session 结束后记录学习"
    )
    parser.add_argument("--sop", required=True, choices=["sop_a", "sop_b", "sop_c"],
                        help="本次使用的 SOP 类型")
    parser.add_argument("--input-title", required=True,
                        help="输入标题（如：PBK全渠道报告）")
    parser.add_argument("--input-kind",
                        choices=["html_report", "skill_file", "github_repo",
                                 "pdf_document", "codebase_snap"],
                        default="html_report",
                        help="输入类型")
    parser.add_argument("--print-prompt", action="store_true",
                        help="打印 AI session 触发的 prompt，而不是交互式填写")

    args = parser.parse_args()
    date = datetime.now(tz=UTC).strftime("%Y-%m-%d")

    if args.print_prompt:
        slug = args.input_title.lower().replace(" ", "-")[:40]
        print(AI_SESSION_EXTRACTION_PROMPT.format(
            sop_id=args.sop,
            input_title=args.input_title,
            input_kind=args.input_kind,
            date=date,
            slug=slug,
        ))
        return

    extract_experience_interactive(
        sop_id=args.sop,
        input_title=args.input_title,
        input_kind=args.input_kind,
    )


if __name__ == "__main__":
    main()

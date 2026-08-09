from __future__ import annotations

from decimal import Decimal
from uuid import UUID

from app.channel.cards.completion import CompletionView, build_completion_card


def _view() -> CompletionView:
    return CompletionView(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000001"),
        report_id=UUID("00000000-0000-4000-8000-000000000002"),
        report_version=7,
        executive_summary="本月实验指标在安全边界内上涨。",
        high_risk_inferences=2,
        missing_channels=("slack", "email"),
        citation_coverage=Decimal("0.92"),
        numeric_verification_status="ok",
        user_report_url="https://example.test/reports/7",
    )


def _texts(card: dict[str, object]) -> str:
    chunks: list[str] = []

    def walk(node: object) -> None:
        if isinstance(node, dict):
            if isinstance(node.get("text"), dict):
                text = node["text"]
                if isinstance(text, dict) and isinstance(text.get("content"), str):
                    chunks.append(text["content"])
            if isinstance(node.get("content"), str):
                chunks.append(node["content"])
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(card)
    return "\n".join(chunks)


def test_completion_card_contains_required_completion_fields() -> None:
    card = build_completion_card(_view())
    text = _texts(card.payload)

    assert "Deep Research 完成" == card.payload["header"]["title"]["content"]
    assert "执行摘要" in text
    assert "本月实验指标在安全边界内上涨。" in text
    assert "高风险推断：2" in text
    assert "缺失渠道：slack, email" in text
    assert "引用覆盖：0.92" in text
    assert "数值验证：ok" in text
    assert "报告版本：7" in text
    assert "追问本报告" in text
    assert "重新验证" in text

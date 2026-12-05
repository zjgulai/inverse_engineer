from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest
from pydantic import AnyHttpUrl, SecretStr, ValidationError

from app.channel.cards.completion import (
    AuthorizedReportLink,
    CompletionView,
    SignedCardAction,
    build_completion_card,
)


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _revalidate_action() -> SignedCardAction:
    return SignedCardAction(
        action="revalidate",
        action_token=SecretStr("rca1.k1.CCCC.DDDD"),
    )


def _view(
    *,
    report_link: AuthorizedReportLink | None = None,
    actions: tuple[SignedCardAction, ...] = (_revalidate_action(),),
    report_status: str = "ready",
    superseded_by_version: int | None = None,
) -> CompletionView:
    return CompletionView(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000001"),
        report_id=UUID("00000000-0000-4000-8000-000000000002"),
        report_version=7,
        executive_summary="本月实验指标在安全边界内上涨。",
        high_risk_inferences=2,
        missing_channels=("web_page", "news_gdelt"),
        citation_coverage=Decimal("0.92"),
        numeric_verification_status="已验证",
        report_status=report_status,
        superseded_by_version=superseded_by_version,
        cost_consumed_usd=Decimal("1.25"),
        duration_seconds=3721,
        stage_state="render_report/succeeded",
        report_link=report_link,
        actions=actions,
    )


def _texts(payload: dict[str, object]) -> str:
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

    walk(payload)
    return "\n".join(chunks)


def test_completion_card_renders_version_facts_and_signed_actions() -> None:
    card = build_completion_card(_view())
    text = _texts(card.payload)
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert "Deep Research 完成" == card.payload["header"]["title"]["content"]
    assert card.idempotency_key == (
        "completion-card:00000000-0000-4000-8000-000000000001:"
        "00000000-0000-4000-8000-000000000002:7"
    )
    assert "执行摘要" in text
    assert "本月实验指标在安全边界内上涨。" in text
    assert "高风险推断：2" in text
    assert "缺失渠道：web_page, news_gdelt" in text
    assert "引用覆盖：0.92" in text
    assert "数值验证：已验证" in text
    assert "报告版本：7" in text
    assert "报告状态：ready" in text
    assert "预算消耗：USD 1.25" in text
    assert "已运行：01:02:01" in text
    assert "阶段状态：render_report/succeeded" in text
    assert "重新验证" in text
    assert "追问本报告" not in text
    assert "报告链接暂未开放" in text
    assert '"url"' not in serialized
    assert "/reports/" not in serialized
    assert re.search(r"[0-9a-f]{64}", serialized) is None


def test_completion_card_revalidate_button_carries_signed_token_value() -> None:
    signed = _revalidate_action()
    card = build_completion_card(_view(actions=(signed,)))

    values: list[dict[str, object]] = []

    def walk(node: object) -> None:
        if isinstance(node, dict):
            value = node.get("value")
            if isinstance(value, dict):
                values.append(value)
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(card.payload)
    revalidate = [value for value in values if value.get("action") == "revalidate"]
    assert len(revalidate) == 1
    assert revalidate[0]["kind"] == "report_card"
    assert revalidate[0]["task_id"] == "00000000-0000-4000-8000-000000000001"
    assert revalidate[0]["report_id"] == "00000000-0000-4000-8000-000000000002"
    assert revalidate[0]["action_token"] == signed.action_token.get_secret_value()


def test_completion_card_without_issued_actions_renders_disabled_state() -> None:
    card = build_completion_card(_view(actions=()))
    text = _texts(card.payload)
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert "重新验证" not in text
    assert "追问本报告" not in text
    assert "报告链接暂未开放" in text
    assert "报告操作暂未开放" in text
    assert "rca1." not in serialized
    assert '"url"' not in serialized


def test_completion_card_renders_only_authorized_report_links() -> None:
    link = AuthorizedReportLink(
        url=AnyHttpUrl("https://reports.example.test/r/7"),
        expires_at=_dt("2026-11-07T13:00:00+00:00"),
    )
    card = build_completion_card(_view(report_link=link))
    text = _texts(card.payload)
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert "查看报告" in text
    assert "报告链接暂未开放" not in text
    assert serialized.count('"url"') == 1
    assert "https://reports.example.test/r/7" in serialized


def test_completion_card_reports_superseded_version_pointer() -> None:
    card = build_completion_card(
        _view(report_status="superseded", superseded_by_version=8)
    )
    text = _texts(card.payload)

    assert "报告状态：superseded" in text
    assert "已被版本 8 取代" in text


def test_completion_view_requires_superseded_pointer_to_match_status() -> None:
    with pytest.raises(ValidationError):
        _view(report_status="ready", superseded_by_version=8)


def test_completion_card_serialized_payload_has_no_secret_leakage() -> None:
    card = build_completion_card(_view())
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert "rt1." not in serialized
    assert "rpa1." not in serialized
    assert re.search(r"[0-9a-f]{64}", serialized) is None

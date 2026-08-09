from __future__ import annotations

from decimal import Decimal
from typing import Any
from uuid import UUID

from app.core.types import ContractModel, NonEmptyStr


class CompletionView(ContractModel):
    tenant_key: NonEmptyStr
    task_id: UUID
    report_id: UUID
    report_version: int
    executive_summary: NonEmptyStr
    high_risk_inferences: int
    missing_channels: tuple[NonEmptyStr, ...] = ()
    citation_coverage: Decimal
    numeric_verification_status: NonEmptyStr
    user_report_url: NonEmptyStr


class CompletionCard(ContractModel):
    idempotency_key: NonEmptyStr
    payload: dict[str, Any]


def build_completion_card(view: CompletionView) -> CompletionCard:
    if not isinstance(view, CompletionView):
        raise TypeError("build_completion_card requires a CompletionView")
    if view.report_version < 1:
        raise ValueError("report_version must be at least 1")

    missing_channels = ", ".join(view.missing_channels) if view.missing_channels else "无"

    elements: list[dict[str, Any]] = [
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": "执行摘要",
            },
        },
        {"tag": "div", "text": {"tag": "plain_text", "content": view.executive_summary}},
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"高风险推断：{view.high_risk_inferences}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"缺失渠道：{missing_channels}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"引用覆盖：{view.citation_coverage}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"数值验证：{view.numeric_verification_status}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"报告版本：{view.report_version}",
            },
        },
        {
            "tag": "action",
            "actions": [
                {
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": "追问本报告"},
                    "url": view.user_report_url,
                },
                {
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": "重新验证"},
                    "value": {
                        "task_id": str(view.task_id),
                        "report_id": str(view.report_id),
                    },
                },
            ],
        },
    ]

    return CompletionCard(
        idempotency_key=f"completion-card:{view.task_id}:{view.report_id}:{view.report_version}",
        payload={
            "schema": "2.0",
            "header": {
                "title": {
                    "tag": "plain_text",
                    "content": "Deep Research 完成",
                }
            },
            "body": {"elements": elements},
        },
    )

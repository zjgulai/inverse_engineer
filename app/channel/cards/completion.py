from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from typing import Any, Literal, Self
from uuid import UUID

from pydantic import AnyHttpUrl, Field, PositiveInt, SecretStr, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr

ActionName = Literal["cancel", "follow_up", "revalidate"]

_ACTION_LABELS: dict[str, str] = {
    "cancel": "取消任务",
    "follow_up": "追问本报告",
    "revalidate": "重新验证",
}

_DISABLED_LINK_MESSAGE = "报告链接暂未开放，报告查看功能等待授权开通。"
_DISABLED_ACTIONS_MESSAGE = "报告操作暂未开放，操作功能等待授权开通。"


class SignedCardAction(ContractModel):
    """One card action bound to a token from the approved card action service."""

    action: ActionName
    action_token: SecretStr


class AuthorizedReportLink(ContractModel):
    """A report link issued by an approved ReportLinkIssuer; never built before RP-D1."""

    url: AnyHttpUrl
    expires_at: AwareUTCDateTime


class CompletionView(ContractModel):
    tenant_key: NonEmptyStr
    task_id: UUID
    report_id: UUID
    report_version: PositiveInt
    executive_summary: NonEmptyStr
    high_risk_inferences: int = Field(ge=0)
    missing_channels: tuple[NonEmptyStr, ...] = ()
    citation_coverage: Decimal
    numeric_verification_status: NonEmptyStr
    report_status: NonEmptyStr
    superseded_by_version: PositiveInt | None = None
    cost_consumed_usd: Decimal
    duration_seconds: int = Field(ge=0)
    stage_state: NonEmptyStr | None = None
    report_link: AuthorizedReportLink | None = None
    actions: tuple[SignedCardAction, ...] = ()

    @model_validator(mode="after")
    def validate_superseded_pointer(self) -> Self:
        if self.superseded_by_version is not None and self.report_status != "superseded":
            raise ValueError("superseded_by_version requires report_status 'superseded'")
        return self


class CompletionCard(ContractModel):
    idempotency_key: NonEmptyStr
    payload: dict[str, Any]


def _format_duration(seconds: int) -> str:
    if seconds < 0:
        raise ValueError("duration_seconds must be non-negative")
    hours, remainder = divmod(int(timedelta(seconds=seconds).total_seconds()), 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def _action_value(view: CompletionView, action: SignedCardAction) -> dict[str, Any]:
    value: dict[str, Any] = {
        "kind": "report_card",
        "action": action.action,
        "task_id": str(view.task_id),
        "action_token": action.action_token.get_secret_value(),
    }
    if action.action in {"follow_up", "revalidate"}:
        value["report_id"] = str(view.report_id)
    return value


def build_completion_card(view: CompletionView) -> CompletionCard:
    if not isinstance(view, CompletionView):
        raise TypeError("build_completion_card requires a CompletionView")

    missing_channels = ", ".join(view.missing_channels) if view.missing_channels else "无"

    elements: list[dict[str, Any]] = [
        {
            "tag": "div",
            "text": {"tag": "plain_text", "content": "执行摘要"},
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
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"报告状态：{view.report_status}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"预算消耗：USD {view.cost_consumed_usd}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"已运行：{_format_duration(view.duration_seconds)}",
            },
        },
    ]

    if view.stage_state is not None:
        elements.append(
            {
                "tag": "div",
                "text": {
                    "tag": "plain_text",
                    "content": f"阶段状态：{view.stage_state}",
                },
            }
        )
    if view.superseded_by_version is not None:
        elements.append(
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": f"本报告已被版本 {view.superseded_by_version} 取代",
                    }
                ],
            }
        )
    if view.report_link is None:
        elements.append(
            {
                "tag": "note",
                "elements": [{"tag": "plain_text", "content": _DISABLED_LINK_MESSAGE}],
            }
        )
    if not view.actions:
        elements.append(
            {
                "tag": "note",
                "elements": [
                    {"tag": "plain_text", "content": _DISABLED_ACTIONS_MESSAGE}
                ],
            }
        )

    buttons: list[dict[str, Any]] = []
    if view.report_link is not None:
        buttons.append(
            {
                "tag": "button",
                "text": {"tag": "plain_text", "content": "查看报告"},
                "url": str(view.report_link.url),
            }
        )
    for action in view.actions:
        buttons.append(
            {
                "tag": "button",
                "text": {
                    "tag": "plain_text",
                    "content": _ACTION_LABELS[action.action],
                },
                "value": _action_value(view, action),
            }
        )
    if buttons:
        elements.append({"tag": "action", "actions": buttons})

    return CompletionCard(
        idempotency_key=(
            f"completion-card:{view.task_id}:{view.report_id}:{view.report_version}"
        ),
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

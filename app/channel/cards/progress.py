from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

from app.channel.cards.completion import SignedCardAction
from app.core.types import ContractModel, NonEmptyStr
from app.tasks.contracts import TaskStageView, TaskState


class TaskProgressView(ContractModel):
    tenant_key: NonEmptyStr
    task_id: UUID
    task_state: TaskState
    current_stage: TaskStageView | None = None
    completed_sources: int
    failed_sources: int
    supported_claims: int
    contested_claims: int
    insufficient_claims: int
    evidence_gaps: tuple[NonEmptyStr, ...] = ()
    elapsed_seconds: int
    budget_consumed_usd: Decimal
    cancel_action: SignedCardAction | None = None


class TaskProgressCard(ContractModel):
    idempotency_key: NonEmptyStr
    payload: dict[str, Any]


def _duration_text(seconds: int) -> str:
    if seconds < 0:
        raise ValueError("elapsed_seconds must be non-negative")
    elapsed = timedelta(seconds=seconds)
    whole = int(elapsed.total_seconds())
    hours, remainder = divmod(whole, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def build_progress_card(view: TaskProgressView) -> TaskProgressCard:
    if not isinstance(view, TaskProgressView):
        raise TypeError("build_progress_card requires a TaskProgressView")
    if view.elapsed_seconds < 0:
        raise ValueError("elapsed_seconds must be non-negative")

    stage_text = "未开始"
    if view.current_stage is not None:
        stage_text = (
            f"{view.current_stage.stage_name.value} / {view.current_stage.state} "
            f"(attempt {view.current_stage.attempt})"
        )

    elements: list[dict[str, Any]] = [
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"任务状态：{view.task_state.value}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"当前阶段：{stage_text}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": (
                    f"来源完成：{view.completed_sources}，来源失败：{view.failed_sources}"
                ),
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": (
                    f"支持结论：{view.supported_claims}，争议结论：{view.contested_claims}，"
                    f"不足结论：{view.insufficient_claims}"
                ),
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": (
                    f"证据缺口：{', '.join(view.evidence_gaps) if view.evidence_gaps else '无'}"
                ),
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"已运行：{_duration_text(view.elapsed_seconds)}",
            },
        },
        {
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": f"预算消耗：USD {view.budget_consumed_usd}",
            },
        },
    ]

    if view.cancel_action is not None:
        elements.append(
            {
                "tag": "action",
                "actions": [
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "取消任务"},
                        "type": "danger",
                        "value": {
                            "kind": "report_card",
                            "action": "cancel",
                            "task_id": str(view.task_id),
                            "action_token": (
                                view.cancel_action.action_token.get_secret_value()
                            ),
                        },
                    },
                ],
            }
        )

    payload: dict[str, Any] = {
        "schema": "2.0",
        "header": {
            "title": {"tag": "plain_text", "content": "研究进度"},
        },
        "body": {
            "elements": elements,
        },
    }
    if view.current_stage is not None and view.current_stage.stage_revision:
        payload["body"]["elements"].append(
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": f"阶段修订：{view.current_stage.stage_revision}",
                    }
                ],
            }
        )

    if view.current_stage is None and view.task_state in {
        TaskState.AWAITING_APPROVAL,
        TaskState.QUEUED,
    }:
        payload["body"]["elements"].append(
            {
                "tag": "note",
                "elements": [{"tag": "plain_text", "content": "阶段信息正在收集"}],
            }
        )

    card_revision = (
        view.current_stage.stage_revision if view.current_stage else view.task_state.value
    )

    return TaskProgressCard(
        idempotency_key=(
            f"progress-card:{view.task_id}:{view.task_state.value}:{card_revision}"
        ),
        payload=payload,
    )

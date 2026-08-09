from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from app.channel.cards.progress import TaskProgressView, build_progress_card
from app.tasks.contracts import TaskStageView, TaskState


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _view(*, task_state: TaskState, can_cancel: bool) -> TaskProgressView:
    return TaskProgressView(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000001"),
        task_state=task_state,
        current_stage=TaskStageView(
            task_id=UUID("00000000-0000-4000-8000-000000000001"),
            stage_name="retrieve_knowledge",
            stage_revision=4,
            attempt=2,
            state="running",
            retryable=True,
            cancel_requested_at=None,
            started_at=_dt("2026-08-01T10:00:00+00:00"),
            finished_at=None,
        ),
        completed_sources=12,
        failed_sources=2,
        supported_claims=5,
        contested_claims=3,
        insufficient_claims=1,
        evidence_gaps=("missing-locators", "model-coverage"),
        elapsed_seconds=3721,
        budget_consumed_usd=Decimal("12.34"),
        can_cancel=can_cancel,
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
                chunks.append(node["content"])  # for action labels
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(card)
    return "\n".join(chunks)


def test_progress_card_includes_counts_and_cancel_button_when_cancellable() -> None:
    card = build_progress_card(_view(task_state=TaskState.RUNNING, can_cancel=True))
    text = _texts(card.payload)

    assert card.idempotency_key == "progress-card:00000000-0000-4000-8000-000000000001:RUNNING:4"
    assert "任务状态：RUNNING" in text
    assert "当前阶段：retrieve_knowledge / running (attempt 2)" in text
    assert "来源完成：12，来源失败：2" in text
    assert "支持结论：5，争议结论：3，不足结论：1" in text
    assert "证据缺口：missing-locators, model-coverage" in text
    assert "已运行：01:02:01" in text
    assert "预算消耗：USD 12.34" in text
    assert "取消任务" in text


def test_progress_card_with_non_cancellable_state_has_no_cancel_button() -> None:
    card = build_progress_card(_view(task_state=TaskState.PARTIAL, can_cancel=False))
    text = _texts(card.payload)

    assert "任务状态：PARTIAL" in text
    assert "取消任务" not in text

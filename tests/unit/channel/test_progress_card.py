from __future__ import annotations

import hashlib
import hmac
import json
from base64 import urlsafe_b64decode
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr, ValidationError

from app.channel.cards.completion import SignedCardAction
from app.channel.cards.progress import TaskProgressView, build_progress_card
from app.channel.handlers import PepperedCardActionIssuer
from app.tasks.contracts import TaskStageView, TaskState

_ISSUER_NOW = datetime(2026, 11, 7, 12, 0, 0, tzinfo=UTC)
_TAG_DOMAIN = b"gtm.card-action.v1\n"


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _cancel_action() -> SignedCardAction:
    return SignedCardAction(
        action="cancel",
        action_token=SecretStr("rca1.test.AAAA.BBBB"),
    )


def _view(
    *,
    task_state: TaskState,
    cancel_action: SignedCardAction | None,
) -> TaskProgressView:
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
        cancel_action=cancel_action,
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
                chunks.append(node["content"])  # for action labels
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(payload)
    return "\n".join(chunks)


def _button_values(payload: dict[str, object]) -> list[dict[str, object]]:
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

    walk(payload)
    return values


def test_progress_card_counts_render_without_fake_urls() -> None:
    card = build_progress_card(
        _view(task_state=TaskState.RUNNING, cancel_action=_cancel_action())
    )
    text = _texts(card.payload)
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert card.idempotency_key == "progress-card:00000000-0000-4000-8000-000000000001:RUNNING:4"
    assert "任务状态：RUNNING" in text
    assert "当前阶段：retrieve_knowledge / running (attempt 2)" in text
    assert "来源完成：12，来源失败：2" in text
    assert "支持结论：5，争议结论：3，不足结论：1" in text
    assert "证据缺口：missing-locators, model-coverage" in text
    assert "已运行：01:02:01" in text
    assert "预算消耗：USD 12.34" in text
    assert "取消任务" in text
    assert '"url"' not in serialized
    assert "https://example.com" not in serialized
    assert "/reports/" not in serialized


def test_progress_card_cancel_button_carries_signed_action_token() -> None:
    signed = _cancel_action()
    card = build_progress_card(
        _view(task_state=TaskState.RUNNING, cancel_action=signed)
    )
    serialized = json.dumps(card.payload, ensure_ascii=False)

    cancel_values = [
        value for value in _button_values(card.payload) if value.get("action") == "cancel"
    ]
    assert len(cancel_values) == 1
    assert cancel_values[0]["kind"] == "report_card"
    assert cancel_values[0]["task_id"] == "00000000-0000-4000-8000-000000000001"
    assert (
        cancel_values[0]["action_token"] == signed.action_token.get_secret_value()
    )
    assert "rca1." in serialized


def test_progress_card_without_cancel_action_has_no_cancel_button() -> None:
    card = build_progress_card(_view(task_state=TaskState.PARTIAL, cancel_action=None))
    text = _texts(card.payload)
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert "任务状态：PARTIAL" in text
    assert "取消任务" not in text
    assert "rca1." not in serialized
    assert '"url"' not in serialized


def test_progress_card_serialized_payload_has_no_secret_or_url_leakage() -> None:
    card = build_progress_card(
        _view(task_state=TaskState.RUNNING, cancel_action=_cancel_action())
    )
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert '"url"' not in serialized
    assert "https://" not in serialized
    assert "/reports/" not in serialized
    assert "rt1." not in serialized
    assert "rpa1." not in serialized


def test_card_action_issuer_pins_binding_expiry_and_signature_format() -> None:
    issuer = PepperedCardActionIssuer(
        active_key_id="k1",
        peppers={"k1": SecretStr("p" * 32)},
        clock=lambda: _ISSUER_NOW,
    )
    report_id = uuid4()
    signed = issuer.issue(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000001"),
        action="revalidate",
        report_id=report_id,
        report_version=3,
    )
    raw = signed.action_token.get_secret_value()
    assert signed.action == "revalidate"

    prefix, key_id, payload_b64, tag_b64 = raw.split(".")
    assert prefix == "rca1"
    assert key_id == "k1"
    binding = json.loads(
        urlsafe_b64decode(payload_b64 + "=" * (-len(payload_b64) % 4)).decode("utf-8")
    )
    assert binding == {
        "tenant_key": "tenant-a",
        "task_id": "00000000-0000-4000-8000-000000000001",
        "action": "revalidate",
        "report_id": str(report_id),
        "report_version": 3,
        "issued_at": _ISSUER_NOW.isoformat(),
        "expires_at": (_ISSUER_NOW + timedelta(seconds=3600)).isoformat(),
    }
    canonical = json.dumps(
        binding, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    expected_tag = hmac.new(
        b"p" * 32,
        _TAG_DOMAIN + canonical,
        hashlib.sha256,
    ).digest()
    assert urlsafe_b64decode(tag_b64 + "=" * (-len(tag_b64) % 4)) == expected_tag

    other = PepperedCardActionIssuer(
        active_key_id="k1",
        peppers={"k1": SecretStr("q" * 32)},
        clock=lambda: _ISSUER_NOW,
    )
    assert (
        other.issue(
            tenant_key="tenant-a",
            task_id=UUID("00000000-0000-4000-8000-000000000001"),
            action="revalidate",
            report_id=report_id,
            report_version=3,
        ).action_token.get_secret_value()
        != raw
    )


def test_card_action_issuer_requires_report_binding_for_report_actions() -> None:
    issuer = PepperedCardActionIssuer(
        active_key_id="k1", peppers={"k1": SecretStr("p" * 32)}
    )
    task_id = UUID("00000000-0000-4000-8000-000000000001")

    cancel = issuer.issue(tenant_key="tenant-a", task_id=task_id, action="cancel")
    assert cancel.action == "cancel"
    raw_cancel = cancel.action_token.get_secret_value()
    payload_b64 = raw_cancel.split(".")[2]
    binding = json.loads(
        urlsafe_b64decode(payload_b64 + "=" * (-len(payload_b64) % 4)).decode("utf-8")
    )
    assert binding["report_id"] is None
    assert binding["report_version"] is None

    with pytest.raises(ValueError):
        issuer.issue(tenant_key="tenant-a", task_id=task_id, action="cancel", report_id=uuid4())
    with pytest.raises(ValueError):
        issuer.issue(tenant_key="tenant-a", task_id=task_id, action="revalidate")
    with pytest.raises(ValueError):
        issuer.issue(
            tenant_key="tenant-a",
            task_id=task_id,
            action="follow_up",
            report_id=uuid4(),
        )


def test_card_action_issuer_enforces_keyring_hygiene_and_ttl_bounds() -> None:
    with pytest.raises(ValueError):
        PepperedCardActionIssuer(active_key_id="k1", peppers={"k2": SecretStr("p" * 32)})
    with pytest.raises(ValueError):
        PepperedCardActionIssuer(active_key_id="k/1", peppers={"k/1": SecretStr("p" * 32)})
    with pytest.raises(ValueError):
        PepperedCardActionIssuer(active_key_id="k1", peppers={"k1": SecretStr("short")})
    with pytest.raises(ValueError):
        PepperedCardActionIssuer(
            active_key_id="k1",
            peppers={"k1": SecretStr("p" * 32)},
            ttl_seconds=0,
        )
    with pytest.raises(ValueError):
        PepperedCardActionIssuer(
            active_key_id="k1",
            peppers={"k1": SecretStr("p" * 32)},
            ttl_seconds=14 * 24 * 3600 + 1,
        )


def test_progress_view_rejects_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        TaskProgressView(
            **{
                **_view(
                    task_state=TaskState.RUNNING,
                    cancel_action=None,
                ).model_dump(),
                "can_cancel": True,
            }
        )

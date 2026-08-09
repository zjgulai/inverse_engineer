from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, cast

from lark_channel import (
    CardActionEvent as SDKCardActionEvent,
)
from lark_channel import (
    CommentEvent as SDKCommentEvent,
)
from lark_channel import (
    FeishuChannel,
    InboundConfig,
    PolicyConfig,
    SafetyConfig,
    SecurityConfig,
    TransportConfig,
)
from lark_channel import (
    InboundMessage as SDKInboundMessage,
)

from app.channel.contracts import (
    InboundCardAction,
    InboundDocumentComment,
    InboundEvent,
    InboundMessage,
)
from app.config import Settings


class InboundHandler(Protocol):
    async def handle(self, event: InboundEvent) -> object: ...


def _utc_from_feishu_timestamp(value: int | str | None) -> datetime:
    if value is None:
        raise ValueError("Feishu event timestamp is required")
    try:
        numeric = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("Feishu event timestamp must be an integer") from exc
    if numeric <= 0:
        raise ValueError("Feishu event timestamp must be positive")
    if numeric >= 100_000_000_000_000_000:
        divisor = 1_000_000_000
    elif numeric >= 100_000_000_000_000:
        divisor = 1_000_000
    elif numeric >= 100_000_000_000:
        divisor = 1_000
    else:
        divisor = 1
    seconds, subsecond = divmod(numeric, divisor)
    try:
        return datetime.fromtimestamp(seconds, tz=UTC) + timedelta(
            microseconds=(subsecond * 1_000_000) // divisor
        )
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError("Feishu event timestamp is outside the supported range") from exc


def _mapping_at(value: object, *keys: str) -> Mapping[str, object] | None:
    current = value
    for key in keys:
        if not isinstance(current, Mapping):
            return None
        current = current.get(key)
    return current if isinstance(current, Mapping) else None


def _scalar_at(value: object, *keys: str) -> object | None:
    current = value
    for key in keys:
        if not isinstance(current, Mapping):
            return None
        current = current.get(key)
    return current


def _json_identity(value: object) -> str:
    try:
        return json.dumps(value, sort_keys=True, ensure_ascii=False)
    except (TypeError, ValueError):
        return repr(value)


def _card_action_identity(event: SDKCardActionEvent) -> str:
    action = event.action
    extras = {
        name: getattr(action, name)
        for name in ("form_value", "input_value", "options", "checked")
        if getattr(action, name) is not None
    }
    canonical = _json_identity(
        {
            "tag": action.tag or "",
            "value": action.value,
            "extras": extras,
        }
    ).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()
    return f"card:{event.message_id}:{event.operator.open_id}:{digest}"


def _json_value(value: object) -> object:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, Mapping):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return _json_identity(value)


def _action_values(value: object) -> dict[str, object]:
    if isinstance(value, Mapping):
        result = {
            str(key) if str(key) else "value": _json_value(item)
            for key, item in value.items()
        }
        if result:
            return result
    return {"value": _json_value(value)}


def _form_values(value: object) -> dict[str, object] | None:
    if not isinstance(value, Mapping):
        return None
    return {str(key) if str(key) else "value": _json_value(item) for key, item in value.items()}


def _card_event_timestamp(event: SDKCardActionEvent) -> int | str | None:
    for path in (
        ("header", "create_time"),
        ("event", "create_time"),
        ("event", "action_time"),
        ("create_time",),
        ("action_time",),
    ):
        value = _scalar_at(event.raw, *path)
        if value is not None:
            return value if isinstance(value, (int, str)) else None
    return None


def normalize_message(
    tenant_key: str,
    event: SDKInboundMessage,
    *,
    native_event_id: str | None = None,
    strict_content_text: bool = False,
) -> InboundMessage | None:
    """Map the public Channel SDK message dataclass into the canonical contract.

    Channel SDK 1.2 does not expose the envelope event ID on its public message
    handler. Callers that receive it through a future SDK hook can pass it via
    ``native_event_id``; otherwise the SDK's stable message ID is the durable
    fallback.
    """

    conversation = event.conversation
    if conversation.chat_type in {"group", "topic"} and not event.mentioned_bot:
        return None
    actor_open_id = event.sender.open_id
    if not actor_open_id:
        raise ValueError("Feishu message sender open_id is required")
    if strict_content_text:
        content_text = event.safe_content_text
    else:
        content_text = event.safe_content_text or event.body_text or event.content_text
    return InboundMessage(
        event_kind="message",
        tenant_key=tenant_key,
        ingress_event_key=native_event_id or f"message:{event.id}",
        actor_open_id=actor_open_id,
        event_at=_utc_from_feishu_timestamp(event.create_time),
        message_id=event.id,
        chat_id=conversation.chat_id,
        thread_key=conversation.thread_id or conversation.chat_id,
        content_text=content_text,
    )


def normalize_card_action(
    tenant_key: str,
    event: SDKCardActionEvent,
) -> InboundCardAction:
    actor_open_id = event.operator.open_id
    if not actor_open_id:
        raise ValueError("Feishu card operator open_id is required")
    action_values = _action_values(event.action.value)
    action_value_name = action_values.get("action")
    action_name = (
        action_value_name
        if isinstance(action_value_name, str) and action_value_name
        else event.action.name or event.action.tag
    )
    if not action_name:
        raise ValueError("Feishu card action name is required")
    return InboundCardAction(
        event_kind="card_action",
        tenant_key=tenant_key,
        ingress_event_key=_card_action_identity(event),
        actor_open_id=actor_open_id,
        event_at=_utc_from_feishu_timestamp(_card_event_timestamp(event)),
        message_id=event.message_id or None,
        chat_id=event.chat_id,
        action_name=action_name,
        action_value=action_values,
        form_value=_form_values(event.action.form_value),
    )


def _comment_content(raw: Mapping[str, Any]) -> str:
    candidates: tuple[object | None, ...] = (
        raw.get("content"),
        _scalar_at(raw, "comment", "content"),
        _scalar_at(raw, "reply", "content"),
    )
    for candidate in candidates:
        if isinstance(candidate, str):
            return candidate
        if isinstance(candidate, Mapping):
            text = candidate.get("text")
            if isinstance(text, str):
                return text
    return ""


def normalize_document_comment(
    tenant_key: str,
    event: SDKCommentEvent,
) -> InboundDocumentComment:
    actor_open_id = event.operator.open_id
    if not actor_open_id:
        raise ValueError("Feishu comment operator open_id is required")
    return InboundDocumentComment(
        event_kind="document_comment",
        tenant_key=tenant_key,
        ingress_event_key=f"comment:{event.file_token}:{event.comment_id}",
        actor_open_id=actor_open_id,
        event_at=_utc_from_feishu_timestamp(event.timestamp),
        message_id=None,
        document_id=event.file_token,
        comment_id=event.comment_id,
        parent_comment_id=event.reply_id,
        content_text=_comment_content(event.raw),
    )


class FeishuChannelAdapter:
    """Thin lifecycle and mapping boundary around the official Channel SDK.

    Construction is network-free. ``connect`` is deliberately explicit so a
    disabled or incompletely configured deployment cannot contact Feishu.
    """

    def __init__(self, settings: Settings, ingress_handler: InboundHandler) -> None:
        tenant_key = settings.feishu_tenant_key
        app_id = settings.feishu_app_id
        app_secret = settings.feishu_app_secret
        api_base_url = settings.feishu_api_base_url
        account_base_url = settings.feishu_account_base_url
        if (
            not settings.feishu_channel_enabled
            or tenant_key is None
            or app_id is None
            or app_secret is None
            or api_base_url is None
            or account_base_url is None
        ):
            raise ValueError("enabled Feishu channel configuration is incomplete")

        self._tenant_key = tenant_key
        self._ingress_handler = ingress_handler
        self._strict_content_text = settings.feishu_security_mode == "strict"
        self.account_base_url = str(account_base_url).rstrip("/")
        transport_kind = "ws" if settings.feishu_transport == "websocket" else "webhook"
        self.sdk_channel = FeishuChannel(
            app_id=app_id.get_secret_value(),
            app_secret=app_secret.get_secret_value(),
            encrypt_key=(
                settings.feishu_encrypt_key.get_secret_value()
                if settings.feishu_encrypt_key is not None
                else None
            ),
            verification_token=(
                settings.feishu_verification_token.get_secret_value()
                if settings.feishu_verification_token is not None
                else None
            ),
            domain=str(api_base_url).rstrip("/"),
            transport=TransportConfig(kind=transport_kind),
            policy=PolicyConfig(require_mention=True),
            safety=SafetyConfig(
                stale_message_window_ms=(
                    settings.feishu_stale_message_window_seconds * 1000
                )
            ),
            inbound=InboundConfig(include_raw=True, emit_raw_events=False),
            security=SecurityConfig(
                mode=settings.feishu_security_mode,
                strict_content_text=self._strict_content_text,
            ),
        )
        self.sdk_channel.on("message", self._handle_message)
        self.sdk_channel.on("cardAction", self._handle_card_action)
        self.sdk_channel.on("comment", self._handle_comment)

    async def _handle_message(self, event: SDKInboundMessage) -> None:
        normalized = normalize_message(
            self._tenant_key,
            event,
            strict_content_text=self._strict_content_text,
        )
        if normalized is not None:
            await self._ingress_handler.handle(normalized)

    async def _handle_card_action(self, event: SDKCardActionEvent) -> None:
        await self._ingress_handler.handle(
            normalize_card_action(self._tenant_key, event)
        )

    async def _handle_comment(self, event: SDKCommentEvent) -> None:
        await self._ingress_handler.handle(
            normalize_document_comment(self._tenant_key, event)
        )

    async def connect(self) -> None:
        await self.sdk_channel.start_background()

    async def disconnect(self) -> None:
        await self.sdk_channel.stop_background()

    async def handle_webhook_request(
        self,
        headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, bytes]:
        return cast(
            tuple[int, bytes],
            await self.sdk_channel.handle_webhook_request(headers, body),
        )


def build_feishu_channel(
    settings: Settings,
    ingress_handler: InboundHandler,
) -> FeishuChannelAdapter | None:
    if not settings.feishu_channel_enabled:
        return None
    return FeishuChannelAdapter(settings, ingress_handler)

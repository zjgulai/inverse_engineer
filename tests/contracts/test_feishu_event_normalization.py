import hashlib
import json
from datetime import UTC, datetime

from lark_channel import (
    CardActionEvent as SDKCardActionEvent,
)
from lark_channel import (
    CardActionPayload,
    CommentOperator,
    Conversation,
    EventOperator,
    Identity,
    TextContent,
)
from lark_channel import (
    CommentEvent as SDKCommentEvent,
)
from lark_channel import (
    InboundMessage as SDKInboundMessage,
)

from app.channel.contracts import (
    InboundCardAction,
    InboundDocumentComment,
    InboundMessage,
)
from app.channel.feishu import (
    build_feishu_channel,
    normalize_card_action,
    normalize_document_comment,
    normalize_message,
)
from app.config import Settings

EVENT_AT = datetime(2026, 1, 1, tzinfo=UTC)
EVENT_AT_MS = 1_767_225_600_000
EVENT_AT_US = EVENT_AT_MS * 1_000


class _RecordingIngress:
    async def handle(self, event: object) -> None:
        del event


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "app_env": "test",
        "database_url": "postgresql+asyncpg://agent:password@db.internal/agent",
        "migration_database_url": (
            "postgresql+asyncpg://migrator:password@db.internal/agent"
        ),
        "test_database_url": (
            "postgresql+asyncpg://agent_test:password@db.internal/agent_test"
        ),
        "redis_url": "redis://redis.internal:6379/0",
        "object_store_endpoint": "https://objects.internal.example.com",
        "object_store_bucket": "gtm-agent",
        "object_store_region": "us-west-2",
        "object_store_access_key": "object-access-key",
        "object_store_secret_key": "object-store-secret",
        "report_token_active_key_id": "key-1",
        "report_token_peppers": {"key-1": "report-pepper"},
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def test_channel_transport_is_feature_disabled_without_deployment_configuration() -> None:
    assert build_feishu_channel(_settings(), _RecordingIngress()) is None


def test_enabled_channel_uses_only_api_domain_and_official_safety_configuration() -> None:
    adapter = build_feishu_channel(
        _settings(
            feishu_channel_enabled=True,
            feishu_tenant_key="tenant-a",
            feishu_app_id="cli_test",
            feishu_app_secret="secret",
            feishu_api_base_url="https://open.private-feishu.example.com",
            feishu_account_base_url="https://accounts.private-feishu.example.com",
            feishu_transport="websocket",
            feishu_security_mode="audit",
            feishu_stale_message_window_seconds=900,
        ),
        _RecordingIngress(),
    )

    assert adapter is not None
    sdk_config = adapter.sdk_channel.config
    assert sdk_config.domain == "https://open.private-feishu.example.com"
    assert sdk_config.transport.kind == "ws"
    assert sdk_config.policy.require_mention is True
    assert sdk_config.safety.stale_message_window_ms == 900_000
    assert sdk_config.security.mode == "audit"
    assert adapter.account_base_url == "https://accounts.private-feishu.example.com"
    assert adapter.sdk_channel.is_ready is False


def test_normalizes_sdk_dm_and_prefers_header_event_identity() -> None:
    sdk_event = SDKInboundMessage(
        id="om_dm_001",
        create_time=EVENT_AT_MS,
        conversation=Conversation(chat_id="oc_dm", chat_type="p2p"),
        sender=Identity(open_id="ou_dm_actor"),
        content=TextContent(text="show pipeline risk"),
        content_text="show pipeline risk",
        safe_content_text="show pipeline risk",
        body_text="show pipeline risk",
    )

    normalized = normalize_message(
        "tenant-a",
        sdk_event,
        native_event_id="evt-message-dm",
    )

    assert normalized == InboundMessage(
        event_kind="message",
        tenant_key="tenant-a",
        ingress_event_key="evt-message-dm",
        actor_open_id="ou_dm_actor",
        event_at=EVENT_AT,
        message_id="om_dm_001",
        chat_id="oc_dm",
        thread_key="oc_dm",
        content_text="show pipeline risk",
    )


def test_normalizes_group_mention_and_ignores_unmentioned_group_message() -> None:
    sdk_event = SDKInboundMessage(
        id="om_group_001",
        create_time=EVENT_AT_MS,
        conversation=Conversation(
            chat_id="oc_group",
            chat_type="group",
            thread_id="omt_root",
        ),
        sender=Identity(open_id="ou_group_actor"),
        content=TextContent(text="@bot compare segments"),
        content_text="@bot compare segments",
        safe_content_text="compare segments",
        body_text="compare segments",
        mentioned_bot=True,
    )

    normalized = normalize_message("tenant-a", sdk_event)

    assert normalized == InboundMessage(
        event_kind="message",
        tenant_key="tenant-a",
        ingress_event_key="message:om_group_001",
        actor_open_id="ou_group_actor",
        event_at=EVENT_AT,
        message_id="om_group_001",
        chat_id="oc_group",
        thread_key="omt_root",
        content_text="compare segments",
    )
    assert normalize_message(
        "tenant-a",
        SDKInboundMessage(
            id="om_group_ignored",
            create_time=EVENT_AT_MS,
            conversation=Conversation(chat_id="oc_group", chat_type="group"),
            sender=Identity(open_id="ou_group_actor"),
            content=TextContent(text="human-only discussion"),
            content_text="human-only discussion",
            safe_content_text="human-only discussion",
            mentioned_bot=False,
        ),
    ) is None


def test_duplicate_sdk_message_delivery_normalizes_to_the_same_idempotency_key() -> None:
    sdk_event = SDKInboundMessage(
        id="om_duplicate",
        create_time=EVENT_AT_MS,
        conversation=Conversation(chat_id="oc_dm", chat_type="p2p"),
        sender=Identity(open_id="ou_actor"),
        content=TextContent(text="same delivery"),
        content_text="same delivery",
        safe_content_text="same delivery",
    )

    first = normalize_message("tenant-a", sdk_event, native_event_id="evt-duplicate")
    second = normalize_message("tenant-a", sdk_event, native_event_id="evt-duplicate")

    assert first == second
    assert first is not None
    assert first.ingress_event_key == "evt-duplicate"


def test_normalizes_sdk_card_action_with_sdk_stable_action_identity() -> None:
    sdk_event = SDKCardActionEvent(
        message_id="om_card",
        chat_id="oc_card",
        operator=EventOperator(open_id="ou_operator"),
        action=CardActionPayload(
            tag="button",
            value={
                "revision": 2,
                "action": "approve",
                "action_token": "sensitive-token",
            },
            form_value={"source_budget": 24, "markets": ["US", "CA"]},
        ),
        raw={
            "header": {
                "event_id": "evt-card-envelope",
                "create_time": str(EVENT_AT_US),
            }
        },
    )

    normalized = normalize_card_action("tenant-a", sdk_event)

    identity_payload = {
        "tag": "button",
        "value": {
            "revision": 2,
            "action": "approve",
            "action_token": "sensitive-token",
        },
        "extras": {
            "form_value": {"source_budget": 24, "markets": ["US", "CA"]}
        },
    }
    identity_digest = hashlib.sha256(
        json.dumps(identity_payload, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()
    assert normalized == InboundCardAction(
        event_kind="card_action",
        tenant_key="tenant-a",
        ingress_event_key=f"card:om_card:ou_operator:{identity_digest}",
        actor_open_id="ou_operator",
        event_at=EVENT_AT,
        message_id="om_card",
        chat_id="oc_card",
        action_name="approve",
        action_value={
            "action": "approve",
            "revision": 2,
            "action_token": "sensitive-token",
        },
        form_value={"source_budget": 24, "markets": ["US", "CA"]},
    )
    assert "sensitive-token" not in normalized.ingress_event_key


def test_normalizes_sdk_document_comment_without_fetching_comment_body() -> None:
    sdk_event = SDKCommentEvent(
        file_token="docx_001",
        file_type="docx",
        comment_id="comment_001",
        reply_id="comment_parent",
        operator=CommentOperator(open_id="ou_commenter"),
        mentioned_bot=True,
        timestamp=EVENT_AT_MS,
        raw={"content": "review this evidence"},
    )

    normalized = normalize_document_comment("tenant-a", sdk_event)

    assert normalized == InboundDocumentComment(
        event_kind="document_comment",
        tenant_key="tenant-a",
        ingress_event_key="comment:docx_001:comment_001",
        actor_open_id="ou_commenter",
        event_at=EVENT_AT,
        message_id=None,
        document_id="docx_001",
        comment_id="comment_001",
        parent_comment_id="comment_parent",
        content_text="review this evidence",
    )

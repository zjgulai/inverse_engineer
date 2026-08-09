import asyncio
import os
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.channel.contracts import InboundMessage
from app.channel.handlers import FeishuIngressHandler, IngressOutcome
from app.config import Settings
from app.db.session import create_session_factory, require_test_database_url
from app.identity.service import DatabaseIdentityService
from app.main import create_app

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


class _RecordingWebhook:
    def __init__(self) -> None:
        self.calls: list[tuple[dict[str, str], bytes]] = []

    async def handle_webhook_request(
        self,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, bytes]:
        self.calls.append((dict(headers), body))
        return 202, b'{"sdk":"validated"}'


def _disabled_settings() -> Settings:
    return Settings(
        _env_file=None,
        app_env="test",
        database_url="postgresql+asyncpg://agent:password@db.internal/agent",
        migration_database_url=(
            "postgresql+asyncpg://migrator:password@db.internal/agent"
        ),
        test_database_url=(
            "postgresql+asyncpg://agent_test:password@db.internal/agent_test"
        ),
        redis_url="redis://redis.internal:6379/0",
        object_store_endpoint="https://objects.internal.example.com",
        object_store_bucket="gtm-agent",
        object_store_region="us-west-2",
        object_store_access_key="object-access-key",
        object_store_secret_key="object-store-secret",
        report_token_active_key_id="key-1",
        report_token_peppers={"key-1": "report-pepper"},
    )


@pytest.mark.asyncio
async def test_webhook_route_delegates_opaque_headers_and_body_to_sdk_boundary() -> None:
    webhook = _RecordingWebhook()
    application = create_app(settings=_disabled_settings(), feishu_webhook=webhook)
    raw_body = b'{"encrypt":"opaque-ciphertext"}'

    async with AsyncClient(
        transport=ASGITransport(app=application),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/integrations/feishu/events",
            content=raw_body,
            headers={"X-Lark-Signature": "opaque-signature"},
        )

    assert response.status_code == 202
    assert response.content == b'{"sdk":"validated"}'
    assert webhook.calls[0][0]["x-lark-signature"] == "opaque-signature"
    assert webhook.calls[0][1] == raw_body


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _seed_feishu_identity(
    engine: AsyncEngine,
    tenant_key: str,
    open_id: str,
) -> UUID:
    principal_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, display_name) "
                "VALUES (:tenant_key, :tenant_key)"
            ),
            {"tenant_key": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "external_key": f"feishu:{open_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO user_identities "
                "(tenant_key, principal_id, provider, app_scoped_open_id) "
                "VALUES (:tenant_key, :principal_id, 'feishu', :open_id)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "open_id": open_id,
            },
        )
    return principal_id


async def _exercise_ingress() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"ingress-{uuid4()}"
    open_id = "ou_ingress_actor"
    try:
        principal_id = await _seed_feishu_identity(engine, tenant_key, open_id)
        session_factory = create_session_factory(engine)
        handler = FeishuIngressHandler(
            session_factory=session_factory,
            identity_service=DatabaseIdentityService(session_factory),
            handler_version="foundation-v1",
        )
        event = InboundMessage(
            event_kind="message",
            tenant_key=tenant_key,
            ingress_event_key="evt-ingress-001",
            actor_open_id=open_id,
            event_at=datetime(2026, 1, 1, tzinfo=UTC),
            message_id="om_ingress_001",
            chat_id="oc_ingress",
            thread_key="oc_ingress",
            content_text="analyze funnel risk",
        )

        accepted = await handler.handle(event)
        duplicate = await handler.handle(event)
        unauthorized = await handler.handle(
            event.model_copy(
                update={
                    "ingress_event_key": "evt-unauthorized",
                    "actor_open_id": "ou_unknown",
                }
            )
        )

        assert accepted.outcome is IngressOutcome.ACCEPTED
        assert duplicate.outcome is IngressOutcome.DUPLICATE
        assert duplicate.inbound_event_id == accepted.inbound_event_id
        assert duplicate.correlation_id == accepted.correlation_id
        assert accepted.correlation_id is not None
        assert unauthorized.outcome is IngressOutcome.UNAUTHORIZED
        assert unauthorized.inbound_event_id is None
        assert unauthorized.safe_reply == "Access denied."

        async with engine.connect() as connection:
            inbound_rows = (
                await connection.execute(
                    text(
                        "SELECT actor_principal_id, event_kind, status, payload_hash, "
                        "correlation_id "
                        "FROM inbound_events WHERE tenant_key = :tenant_key"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).all()
            outbox_rows = (
                await connection.execute(
                    text(
                        "SELECT event_type, payload, correlation_id FROM outbox_events "
                        "WHERE tenant_key = :tenant_key"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).all()
            task_count = (
                await connection.execute(
                    text(
                        "SELECT count(*) FROM research_tasks "
                        "WHERE tenant_key = :tenant_key"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).scalar_one()

        assert len(inbound_rows) == 1
        assert inbound_rows[0][0:3] == (principal_id, "message", "accepted")
        assert len(inbound_rows[0].payload_hash) == 64
        assert inbound_rows[0].correlation_id == accepted.correlation_id
        assert len(outbox_rows) == 1
        assert outbox_rows[0].event_type == "inbound.route_requested"
        assert outbox_rows[0].payload["inbound_event_id"] == str(
            accepted.inbound_event_id
        )
        assert outbox_rows[0].payload["event"]["content_text"] == "analyze funnel risk"
        assert outbox_rows[0].payload["correlation_id"] == str(accepted.correlation_id)
        assert outbox_rows[0].correlation_id == accepted.correlation_id
        assert task_count == 0
    finally:
        await engine.dispose()


def test_feishu_ingress_persists_identity_event_and_outbox_once() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_ingress())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous

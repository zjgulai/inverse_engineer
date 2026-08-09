import asyncio
import math
import os
from datetime import UTC, datetime
from time import perf_counter
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.channel.contracts import InboundMessage
from app.channel.handlers import FeishuIngressHandler, IngressOutcome
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import Principal, PrincipalKind

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
EVENT_COUNT = 1_000


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


class _FixedIdentityService:
    def __init__(self, principal: Principal) -> None:
        self._principal = principal

    async def resolve_feishu_user(
        self,
        tenant_key: str,
        app_scoped_open_id: str,
    ) -> Principal:
        assert tenant_key == self._principal.tenant_key
        assert app_scoped_open_id == "ou_performance"
        return self._principal


async def _exercise_transaction_commit_latency() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"performance-{uuid4()}"
    principal_id = uuid4()
    try:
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
                    "VALUES (:tenant_key, :principal_id, 'user', 'performance-user')"
                ),
                {"tenant_key": tenant_key, "principal_id": principal_id},
            )

        principal = Principal(
            principal_id=principal_id,
            tenant_key=tenant_key,
            kind=PrincipalKind.USER,
            active=True,
        )
        handler = FeishuIngressHandler(
            session_factory=create_session_factory(engine),
            identity_service=_FixedIdentityService(principal),
            handler_version="performance-v1",
        )
        events = [
            InboundMessage(
                event_kind="message",
                tenant_key=tenant_key,
                ingress_event_key=f"evt-performance-{index:04d}",
                actor_open_id="ou_performance",
                event_at=datetime(2026, 1, 1, tzinfo=UTC),
                message_id=f"om_performance_{index:04d}",
                chat_id="oc_performance",
                thread_key="oc_performance",
                content_text=f"question {index}",
            )
            for index in range(EVENT_COUNT)
        ]

        latencies: list[float] = []
        for event in events:
            started_at = perf_counter()
            result = await handler.handle(event)
            latencies.append(perf_counter() - started_at)
            assert result.outcome is IngressOutcome.ACCEPTED

        for event in events:
            duplicate = await handler.handle(event)
            assert duplicate.outcome is IngressOutcome.DUPLICATE

        p95_index = math.ceil(len(latencies) * 0.95) - 1
        transaction_commit_p95_seconds = sorted(latencies)[p95_index]

        async with engine.connect() as connection:
            counts = (
                await connection.execute(
                    text(
                        "SELECT "
                        "(SELECT count(*) FROM inbound_events WHERE tenant_key = :tenant_key), "
                        "(SELECT count(*) FROM outbox_events WHERE tenant_key = :tenant_key), "
                        "(SELECT count(*) FROM research_tasks WHERE tenant_key = :tenant_key)"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).one()

        assert transaction_commit_p95_seconds < 2.0
        assert counts == (EVENT_COUNT, EVENT_COUNT, 0)
    finally:
        await engine.dispose()


def test_feishu_ingress_transaction_commit_p95_and_authoritative_dedup() -> None:
    """This is application commit latency, not a real Feishu protocol ACK metric."""

    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_transaction_commit_latency())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous

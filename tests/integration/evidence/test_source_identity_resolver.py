import asyncio
import os
from uuid import UUID, uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.connectors.contracts import ConnectorKind, DiscoveredSource, SourceTier
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.transport import (
    FeishuAccessCredential,
    FeishuCredentialSubject,
    FeishuReadTransport,
)
from app.connectors.runtime import build_feishu_knowledge_runtime
from app.db.models.evidence import Source
from app.db.models.identity import Resource
from app.db.session import create_session_factory, require_test_database_url
from app.evidence.repository import EvidenceRepository
from app.identity.contracts import AccessContext

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


class FakeCredentialProvider:
    def __init__(self, tenant_key: str) -> None:
        self._tenant_key = tenant_key

    async def get_credential(self, credential_id: UUID) -> FeishuAccessCredential:
        return FeishuAccessCredential(
            token=SecretStr(str(credential_id)),
            tenant_key=self._tenant_key,
            subject=FeishuCredentialSubject.TENANT,
            user_id=None,
        )


class KnowledgeSettings:
    feishu_knowledge_enabled = True
    feishu_knowledge_wiki_space_ids = ("space1",)
    feishu_knowledge_docx_ids: tuple[str, ...] = ()
    feishu_knowledge_bitable_app_tokens: tuple[str, ...] = ()
    feishu_knowledge_spreadsheet_tokens: tuple[str, ...] = ()


def _test_database_url() -> str:
    return require_test_database_url(
        os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL)
    )


async def _exercise_resolver() -> None:
    engine = create_async_engine(_test_database_url())
    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(
            lambda _: (_ for _ in ()).throw(
                AssertionError("identity resolution must not perform network I/O")
            )
        ),
    )
    tenant_key = f"source-resolver-{uuid4()}"
    tenant_id = uuid4()
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_id, tenant_key, display_name) "
                    "VALUES (:tenant_id, :tenant_key, :tenant_key)"
                ),
                {"tenant_id": tenant_id, "tenant_key": tenant_key},
            )

        session_factory = create_session_factory(engine)
        runtime = build_feishu_knowledge_runtime(
            settings=KnowledgeSettings(),
            transport=FeishuReadTransport(
                client=client,
                credentials=FakeCredentialProvider(tenant_key),
            ),
            session_factory=session_factory,
        )
        resolver: EvidenceRepository = runtime.identities
        access = AccessContext(
            tenant_key=tenant_key,
            tenant_id=tenant_id,
            user_id=uuid4(),
            chat_principal_id=None,
            credential_id=uuid4(),
            acl_epoch=0,
        )
        discovered = DiscoveredSource(
            tenant_key=tenant_key,
            external_id="space1:wikNode1",
            connector_name=ConnectorKind.FEISHU_WIKI,
            source_locator="wiki://space1/wikNode1",
            source_tier=SourceTier.T1,
            resource_external_id="wiki:space1:wikNode1",
            root_external_id="wiki-space:space1",
        )

        first = await resolver.resolve(discovered, access)
        moved = await resolver.resolve(
            discovered.model_copy(
                update={"source_locator": "wiki://space1/archive/wikNode1"}
            ),
            access,
        )
        await resolver.verify(moved, access)

        assert first.source_id == moved.source_id
        assert first.resource_id == moved.resource_id
        assert moved.source_locator == "wiki://space1/archive/wikNode1"
        assert moved.external_id == "space1:wikNode1"

        with pytest.raises(ConnectorError) as lineage_error:
            await resolver.resolve(
                discovered.model_copy(
                    update={"resource_external_id": "wiki:space1:other-resource"}
                ),
                access,
            )
        assert lineage_error.value.failure.code is ConnectorFailureCode.FORBIDDEN

        blocked = discovered.model_copy(
            update={
                "external_id": "blocked-space:node2",
                "source_locator": "wiki://blocked-space/node2",
                "resource_external_id": "wiki:blocked-space:node2",
                "root_external_id": "wiki-space:blocked-space",
            }
        )
        with pytest.raises(ConnectorError) as blocked_error:
            await resolver.resolve(blocked, access)
        assert blocked_error.value.failure.code is ConnectorFailureCode.FORBIDDEN

        forged = moved.model_copy(update={"resource_id": uuid4()})
        with pytest.raises(ConnectorError) as captured:
            await resolver.verify(forged, access)
        assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN

        async with session_factory() as session:
            source_count = await session.scalar(
                select(func.count())
                .select_from(Source)
                .where(Source.tenant_key == tenant_key)
            )
            resource_count = await session.scalar(
                select(func.count())
                .select_from(Resource)
                .where(Resource.tenant_key == tenant_key)
            )
            persisted = await session.scalar(
                select(Source).where(
                    Source.tenant_key == tenant_key,
                    Source.source_id == first.source_id,
                )
            )

        assert source_count == 1
        assert resource_count == 1
        assert persisted is not None
        assert persisted.source_locator == "wiki://space1/archive/wikNode1"
        assert persisted.resource_id == first.resource_id
        assert persisted.acl_lineage == {
            "approved_root_external_id": "wiki-space:space1",
            "resource_external_id": "wiki:space1:wikNode1",
        }
    finally:
        await client.aclose()
        await engine.dispose()


def test_discovered_source_is_persisted_before_it_becomes_a_source_ref() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_resolver())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous

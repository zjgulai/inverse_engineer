import json
from collections.abc import Callable
from typing import Any, cast
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.contracts import (
    ConnectorKind,
    DiscoveredSource,
    DiscoveryRequest,
    SourceRef,
    SourceTier,
)
from app.connectors.errors import (
    ConnectorError,
    ConnectorFailureCode,
    connector_failure_error,
)
from app.connectors.feishu.transport import FeishuAccessCredential, FeishuCredentialSubject
from app.identity.contracts import AccessContext
from app.research.contracts import ConnectorKind as ResearchConnectorKind

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000701")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000702")
USER_ID = UUID("00000000-0000-4000-8000-000000000703")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000704")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000705")


class FakeCredentialProvider:
    async def get_credential(self, credential_id: UUID) -> FeishuAccessCredential:
        assert credential_id == CREDENTIAL_ID
        return FeishuAccessCredential(
            token=SecretStr("offline-token"),
            tenant_key="tenant-a",
            subject=FeishuCredentialSubject.TENANT,
            user_id=None,
        )


class FakeSourceVerifier:
    async def verify(self, source: SourceRef, access: AccessContext) -> None:
        if (
            source.tenant_key != access.tenant_key
            or source.source_id != SOURCE_ID
            or source.resource_id != RESOURCE_ID
        ):
            raise connector_failure_error(
                source.connector_name,
                ConnectorFailureCode.FORBIDDEN,
                source.source_locator,
            )


def _access() -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=CREDENTIAL_ID,
        acl_epoch=9,
    )


async def _no_sleep(_: float) -> None:
    return None


def _registry(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    approved_roots: object | None = None,
    source_verifier: object | None = None,
    social_connectors: object | None = None,
) -> tuple[object, httpx.AsyncClient]:
    from app.connectors.feishu.allowlist import FeishuApprovedRoots
    from app.connectors.feishu.transport import FeishuReadTransport
    from app.connectors.registry import _build_feishu_connector_registry

    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(handler),
    )
    transport = FeishuReadTransport(
        client=client,
        credentials=FakeCredentialProvider(),
        sleep=_no_sleep,
    )
    if approved_roots is None:
        approved_roots = FeishuApprovedRoots(
            wiki_space_ids=frozenset({"space1"}),
            docx_ids=frozenset({"document1", "doxDocument1"}),
            bitable_app_tokens=frozenset({"app1", "appToken1"}),
            spreadsheet_tokens=frozenset({"sheet1", "shtSpreadsheet1"}),
        )
    if source_verifier is None:
        source_verifier = FakeSourceVerifier()
    return (
        _build_feishu_connector_registry(
            transport,
            approved_roots,
            source_verifier,
            social_connectors=social_connectors,
        ),
        client,
    )


class _SocialConnectorStub:
    def __init__(
        self,
        *,
        platform: str = "social",
        discovered: list[DiscoveredSource] | None = None,
        fetch_result: object = None,
    ) -> None:
        self.platform = platform
        self.discovered = discovered or []
        self.fetch_result = fetch_result
        self.discover_calls = 0
        self.fetch_calls: list[str] = []
        self.refresh_calls: list[str] = []

    async def discover(self, *_args: object, **_kwargs: object) -> list[DiscoveredSource]:
        self.discover_calls += 1
        return list(self.discovered)

    async def fetch(self, source: SourceRef, *_args: object) -> object:
        self.fetch_calls.append(source.external_id)
        return self.fetch_result

    async def refresh(self, source: SourceRef, *_args: object) -> object:
        assert isinstance(source, SourceRef)
        self.refresh_calls.append(source.external_id)
        return self.fetch_result


def _social_discovered(platform: str, post_id: str) -> DiscoveredSource:
    return DiscoveredSource(
        tenant_key="tenant-a",
        external_id=f"{platform}:{post_id}",
        connector_name=ConnectorKind.PUBLIC_SOCIAL,
        source_locator=f"{platform}://{post_id}",
        source_tier=SourceTier.T4,
        resource_external_id=f"{platform}:{post_id}",
        root_external_id=None,
    )


def _social_source(platform: str, post_id: str) -> SourceRef:
    return SourceRef(
        tenant_key="tenant-a",
        external_id=f"{platform}:{post_id}",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.PUBLIC_SOCIAL,
        source_locator=f"{platform}://{post_id}",
        source_tier=SourceTier.T4,
        resource_id=None,
        root_source_id=None,
    )


def test_registry_is_closed_to_the_four_read_only_feishu_connectors() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        raise AssertionError("registry construction must not perform network I/O")

    registry, client = _registry(handler)
    try:
        assert registry.kinds == frozenset(
            {
                ConnectorKind.FEISHU_WIKI,
                ConnectorKind.FEISHU_DOCX,
                ConnectorKind.FEISHU_BITABLE,
                ConnectorKind.FEISHU_SHEETS,
            }
        )
        with pytest.raises(LookupError, match="not registered"):
            registry.get(ConnectorKind.WEB_PAGE)
        assert "register" not in dir(registry)
    finally:
        import asyncio

        asyncio.run(client.aclose())


@pytest.mark.parametrize(
    "kind",
    [
        ResearchConnectorKind.YOUTUBE,
        ResearchConnectorKind.INSTAGRAM,
        ResearchConnectorKind.TIKTOK,
        ResearchConnectorKind.PINTEREST,
        ResearchConnectorKind.REDDIT,
    ],
)
@pytest.mark.asyncio
async def test_registry_normalizes_research_social_kinds(kind: ResearchConnectorKind) -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        raise AssertionError("registry construction must not perform network I/O")

    registry, client = _registry(
        handler,
        social_connectors={kind: _SocialConnectorStub(platform=kind.value)},
    )
    try:
        assert ConnectorKind.PUBLIC_SOCIAL in registry.kinds
        assert registry.get(ConnectorKind.PUBLIC_SOCIAL) is not None
    finally:
        await client.aclose()


def test_registry_rejects_undiscoverable_social_connector_kind() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        raise AssertionError("registry construction must not perform network I/O")

    with pytest.raises(ValueError, match="must identify a platform"):
        _registry(
            handler,
            social_connectors={ConnectorKind.PUBLIC_SOCIAL: _SocialConnectorStub()},
        )


@pytest.mark.asyncio
async def test_registry_aggregates_research_social_kinds() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        raise AssertionError("registry construction must not perform network I/O")

    youtube = _SocialConnectorStub(
        platform="youtube",
        discovered=[_social_discovered("youtube", "yt1"), _social_discovered("youtube", "yt2")],
        fetch_result="youtube-artifact",
    )
    instagram = _SocialConnectorStub(
        platform="instagram",
        discovered=[_social_discovered("instagram", "ig1")],
        fetch_result="instagram-artifact",
    )

    registry, client = _registry(
        handler,
        social_connectors={
            ResearchConnectorKind.YOUTUBE: youtube,
            ResearchConnectorKind.INSTAGRAM: instagram,
        },
    )
    try:
        social = registry.get(ConnectorKind.PUBLIC_SOCIAL)
        request = DiscoveryRequest(
            access=_access(),
            query="*",
            connector_names=(ConnectorKind.PUBLIC_SOCIAL,),
            approved_root_external_ids=("root1",),
            limit=3,
        )
        discovered = await social.discover(request)
        assert len(discovered) == 3
        assert discovered[0].external_id == "youtube:yt1"
        assert discovered[2].external_id == "instagram:ig1"
        assert youtube.discover_calls == 1
        assert instagram.discover_calls == 1

        assert await social.fetch(_social_source("youtube", "yt1"), _access()) == "youtube-artifact"
        assert await social.fetch(
            _social_source("instagram", "ig1"),
            _access(),
        ) == "instagram-artifact"
        assert await social.refresh(
            _social_source("instagram", "ig1"),
            _access(),
        ) == "instagram-artifact"
        assert youtube.fetch_calls == ["youtube:yt1"]
        assert instagram.fetch_calls == ["instagram:ig1"]
        assert instagram.refresh_calls == ["instagram:ig1"]
        with pytest.raises(ConnectorError) as captured:
            await social.fetch(_social_source("reddit", "r1"), _access())
        assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_registry_skips_research_social_discovery_when_social_not_requested() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        raise AssertionError("registry construction must not perform network I/O")

    youtube = _SocialConnectorStub(
        platform="youtube",
        discovered=[_social_discovered("youtube", "yt1")],
    )
    instagram = _SocialConnectorStub(
        platform="instagram",
        discovered=[_social_discovered("instagram", "ig1")],
    )

    registry, client = _registry(
        handler,
        social_connectors={
            ResearchConnectorKind.YOUTUBE: youtube,
            ResearchConnectorKind.INSTAGRAM: instagram,
        },
    )
    try:
        social = registry.get(ConnectorKind.PUBLIC_SOCIAL)
        request = DiscoveryRequest(
            access=_access(),
            query="*",
            connector_names=(ConnectorKind.FEISHU_WIKI,),
            approved_root_external_ids=("root1",),
            limit=3,
        )

        discovered = await social.discover(request)
        assert discovered == []
        assert youtube.discover_calls == 0
        assert instagram.discover_calls == 0
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_registry_wires_wiki_to_real_docx_reader() -> None:
    metadata_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal metadata_calls
        path = request.url.path
        if path == "/open-apis/wiki/v2/spaces/get_node":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "node": {
                            "space_id": "space1",
                            "node_token": "wikNode1",
                            "obj_token": "doxDocument1",
                            "obj_type": "docx",
                            "title": "Launch Brief",
                            "obj_edit_time": "1720000001",
                            "has_child": False,
                        }
                    },
                },
            )
        if path == "/open-apis/docx/v1/documents/doxDocument1":
            metadata_calls += 1
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "document": {
                            "document_id": "doxDocument1",
                            "revision_id": 4,
                            "title": "Launch Brief",
                        }
                    },
                },
            )
        assert path.endswith("/doxDocument1/blocks")
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [{"block_id": "block1", "block_type": 2}],
                    "has_more": False,
                },
            },
        )

    registry, client = _registry(handler)
    source = SourceRef(
        tenant_key="tenant-a",
        external_id="space1:wikNode1",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.FEISHU_WIKI,
        source_locator="wiki://space1/wikNode1",
        source_tier=SourceTier.T1,
        resource_id=RESOURCE_ID,
        root_source_id=None,
    )
    try:
        artifact = await registry.get(ConnectorKind.FEISHU_WIKI).fetch(source, _access())
    finally:
        await client.aclose()

    payload = json.loads(artifact.body or b"{}")
    assert metadata_calls == 2
    assert payload["document_id"] == "doxDocument1"
    assert payload["blocks"][0]["block_id"] == "block1"


@pytest.mark.asyncio
async def test_unresolved_discovery_cannot_reach_any_connector_fetch() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": {}})

    registry, client = _registry(handler)
    try:
        for kind in registry.kinds:
            discovered = DiscoveredSource(
                tenant_key="tenant-a",
                external_id="external1",
                connector_name=kind,
                source_locator=f"{kind.value}://external1",
                source_tier=SourceTier.T1,
                resource_external_id=f"{kind.value}:external1",
                root_external_id=None,
            )
            with pytest.raises(TypeError, match="resolved SourceRef"):
                await registry.get(kind).fetch(discovered, _access())
    finally:
        await client.aclose()

    assert calls == 0


@pytest.mark.parametrize(
    ("kind", "root", "malformed_data"),
    [
        (ConnectorKind.FEISHU_WIKI, "space1", {"items": "not-a-list"}),
        (ConnectorKind.FEISHU_DOCX, "document1", {"document": []}),
        (ConnectorKind.FEISHU_BITABLE, "app1", {"app": []}),
        (ConnectorKind.FEISHU_SHEETS, "sheet1", {"spreadsheet": []}),
    ],
)
@pytest.mark.asyncio
async def test_connector_schema_failures_are_typed_and_fail_closed(
    kind: ConnectorKind,
    root: str,
    malformed_data: dict[str, object],
) -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"code": 0, "data": malformed_data})

    registry, client = _registry(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await registry.get(kind).discover(
                DiscoveryRequest(
                    access=_access(),
                    query="*",
                    connector_names=(kind,),
                    approved_root_external_ids=(root,),
                    limit=10,
                )
            )
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE


@pytest.mark.parametrize(
    ("kind", "external_id"),
    [
        (ConnectorKind.FEISHU_WIKI, "blocked-space:node1"),
        (ConnectorKind.FEISHU_DOCX, "blocked-document"),
        (ConnectorKind.FEISHU_BITABLE, "blocked-app"),
        (ConnectorKind.FEISHU_SHEETS, "blocked-sheet"),
    ],
)
@pytest.mark.asyncio
async def test_config_allowlist_blocks_discovery_and_fetch_before_network(
    kind: ConnectorKind,
    external_id: str,
) -> None:
    from app.connectors.feishu.allowlist import FeishuApprovedRoots

    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": {}})

    approved_roots = FeishuApprovedRoots()
    registry, client = _registry(handler, approved_roots=approved_roots)
    source = SourceRef(
        tenant_key="tenant-a",
        external_id=external_id,
        source_id=SOURCE_ID,
        connector_name=kind,
        source_locator=f"{kind.value}://{external_id}",
        source_tier=SourceTier.T1,
        resource_id=RESOURCE_ID,
        root_source_id=None,
    )
    requested_root = external_id.partition(":")[0]
    try:
        with pytest.raises(ConnectorError) as discovery_error:
            await registry.get(kind).discover(
                DiscoveryRequest(
                    access=_access(),
                    query="*",
                    connector_names=(kind,),
                    approved_root_external_ids=(requested_root,),
                    limit=10,
                )
            )
        with pytest.raises(ConnectorError) as fetch_error:
            await registry.get(kind).fetch(source, _access())
    finally:
        await client.aclose()

    assert discovery_error.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert fetch_error.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == 0


@pytest.mark.asyncio
async def test_forged_source_binding_is_verified_before_network() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": {}})

    registry, client = _registry(handler)
    forged = SourceRef(
        tenant_key="tenant-a",
        external_id="doxDocument1",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.FEISHU_DOCX,
        source_locator="docx://doxDocument1",
        source_tier=SourceTier.T1,
        resource_id=UUID("00000000-0000-4000-8000-000000000799"),
        root_source_id=None,
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await registry.get(ConnectorKind.FEISHU_DOCX).fetch(forged, _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == 0


@pytest.mark.asyncio
async def test_runtime_factory_always_compiles_roots_from_settings() -> None:
    from app.connectors.feishu.transport import FeishuReadTransport
    from app.connectors.runtime import build_feishu_knowledge_runtime

    class DisabledSettings:
        feishu_knowledge_enabled = False
        feishu_knowledge_wiki_space_ids = ("space1",)
        feishu_knowledge_docx_ids: tuple[str, ...] = ()
        feishu_knowledge_bitable_app_tokens: tuple[str, ...] = ()
        feishu_knowledge_spreadsheet_tokens: tuple[str, ...] = ()

    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": {}})

    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(handler),
    )
    transport = FeishuReadTransport(
        client=client,
        credentials=FakeCredentialProvider(),
        sleep=_no_sleep,
    )
    runtime = build_feishu_knowledge_runtime(
        settings=DisabledSettings(),
        transport=transport,
        session_factory=cast(Any, object()),
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await runtime.registry.get(ConnectorKind.FEISHU_WIKI).discover(
                DiscoveryRequest(
                    access=_access(),
                    query="*",
                    connector_names=(ConnectorKind.FEISHU_WIKI,),
                    approved_root_external_ids=("space1",),
                    limit=10,
                )
            )
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == 0


@pytest.mark.asyncio
async def test_runtime_factory_accepts_research_social_connectors() -> None:
    from app.connectors.feishu.transport import FeishuReadTransport
    from app.connectors.runtime import build_feishu_knowledge_runtime

    class DisabledSettings:
        feishu_knowledge_enabled = False
        feishu_knowledge_wiki_space_ids = ("space1",)
        feishu_knowledge_docx_ids: tuple[str, ...] = ()
        feishu_knowledge_bitable_app_tokens: tuple[str, ...] = ()
        feishu_knowledge_spreadsheet_tokens: tuple[str, ...] = ()

    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"code": 0, "data": {}})
        ),
    )
    transport = FeishuReadTransport(
        client=client,
        credentials=FakeCredentialProvider(),
        sleep=_no_sleep,
    )
    social_connector = _SocialConnectorStub()
    runtime = build_feishu_knowledge_runtime(
        settings=DisabledSettings(),
        transport=transport,
        session_factory=cast(Any, object()),
        social_connectors={ResearchConnectorKind.YOUTUBE: social_connector},
    )
    try:
        assert ConnectorKind.PUBLIC_SOCIAL in runtime.registry.kinds
        assert runtime.registry.get(ConnectorKind.PUBLIC_SOCIAL) is social_connector
    finally:
        await client.aclose()

from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.contracts import ConnectorKind, DiscoveryRequest, SourceRef, SourceTier
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.transport import FeishuAccessCredential, FeishuCredentialSubject
from app.identity.contracts import AccessContext

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000601")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000602")
USER_ID = UUID("00000000-0000-4000-8000-000000000603")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000604")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000605")
NOW = datetime(2026, 7, 30, 12, tzinfo=UTC)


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
        assert source.resource_id == RESOURCE_ID
        assert source.tenant_key == access.tenant_key


class FakeObjectReader:
    def __init__(self, native_revision: str = "child-revision-7") -> None:
        self.native_revision = native_revision
        self.calls: list[str] = []

    async def read_object(self, external_id: str, access: AccessContext) -> object:
        from app.connectors.feishu.objects import FeishuObjectSnapshot

        assert access.tenant_key == "tenant-a"
        self.calls.append(external_id)
        return FeishuObjectSnapshot(
            body=b'{"document":"content"}',
            media_type="application/vnd.feishu.docx+json",
            native_revision=self.native_revision,
            modified_at=None,
            captured_at=NOW,
            event_time=None,
            source_hash="a" * 64,
        )


def _access() -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=CREDENTIAL_ID,
        acl_epoch=8,
    )


def _source() -> SourceRef:
    return SourceRef(
        tenant_key="tenant-a",
        external_id="space1:wikNode1",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.FEISHU_WIKI,
        source_locator="wiki://space1/wikNode1",
        source_tier=SourceTier.T1,
        resource_id=RESOURCE_ID,
        root_source_id=None,
    )


async def _no_sleep(_: float) -> None:
    return None


def _connector(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    readers: dict[str, FakeObjectReader] | None = None,
) -> tuple[object, httpx.AsyncClient]:
    from app.connectors.feishu.transport import FeishuReadTransport
    from app.connectors.feishu.wiki import FeishuWikiConnector

    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(handler),
    )
    transport = FeishuReadTransport(
        client=client,
        credentials=FakeCredentialProvider(),
        sleep=_no_sleep,
    )
    return (
        FeishuWikiConnector(
            transport=transport,
            approved_root_ids=frozenset({"space1"}),
            source_verifier=FakeSourceVerifier(),
            object_readers=readers or {},
        ),
        client,
    )


@pytest.mark.asyncio
async def test_wiki_continues_empty_pages_and_maps_node_to_external_identity() -> None:
    space_page = 0
    node_page = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal space_page, node_page
        path = request.url.path
        if path == "/open-apis/wiki/v2/spaces":
            space_page += 1
            if space_page == 1:
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "items": [],
                            "has_more": True,
                            "page_token": "space-next",
                        },
                    },
                )
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {"space_id": "space1", "name": "Approved"},
                            {"space_id": "space2", "name": "Not approved"},
                        ],
                        "has_more": False,
                    },
                },
            )
        assert path == "/open-apis/wiki/v2/spaces/space1/nodes"
        node_page += 1
        if node_page == 1:
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "space_id": "space1",
                                "node_token": "wikIgnore",
                                "obj_token": "doxIgnore",
                                "obj_type": "docx",
                                "title": "Unrelated",
                                "obj_edit_time": "1720000000",
                                "has_child": False,
                            }
                        ],
                        "has_more": True,
                        "page_token": "node-next",
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [
                        {
                            "space_id": "space1",
                            "node_token": "wikNode1",
                            "obj_token": "doxDocument1",
                            "obj_type": "docx",
                            "title": "Launch Brief",
                            "obj_edit_time": "1720000001",
                            "has_child": False,
                        }
                    ],
                    "has_more": False,
                },
            },
        )

    connector, client = _connector(handler)
    try:
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="launch",
                connector_names=(ConnectorKind.FEISHU_WIKI,),
                approved_root_external_ids=("space1",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    assert space_page == 2
    assert node_page == 2
    assert len(found) == 1
    assert found[0].external_id == "space1:wikNode1"
    assert found[0].source_locator == "wiki://space1/wikNode1"
    assert found[0].resource_external_id == "wiki:space1:wikNode1"
    assert found[0].root_external_id == "wiki-space:space1"


@pytest.mark.asyncio
async def test_wiki_traverses_child_nodes_and_continues_an_empty_child_page() -> None:
    child_page = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal child_page
        if request.url.path == "/open-apis/wiki/v2/spaces":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [{"space_id": "space1", "name": "Approved"}],
                        "has_more": False,
                    },
                },
            )
        assert request.url.path == "/open-apis/wiki/v2/spaces/space1/nodes"
        parent = request.url.params.get("parent_node_token")
        if parent is None:
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "space_id": "space1",
                                "node_token": "wikParent",
                                "obj_token": "doxParent",
                                "obj_type": "docx",
                                "title": "Folder",
                                "obj_edit_time": "1720000000",
                                "has_child": True,
                            }
                        ],
                        "has_more": False,
                    },
                },
            )
        assert parent == "wikParent"
        child_page += 1
        if child_page == 1:
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [],
                        "has_more": True,
                        "page_token": "child-next",
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [
                        {
                            "space_id": "space1",
                            "node_token": "wikChild",
                            "obj_token": "doxChild",
                            "obj_type": "docx",
                            "parent_node_token": "wikParent",
                            "title": "Launch Child Brief",
                            "obj_edit_time": "1720000001",
                            "has_child": False,
                        }
                    ],
                    "has_more": False,
                },
            },
        )

    connector, client = _connector(handler)
    try:
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="launch",
                connector_names=(ConnectorKind.FEISHU_WIKI,),
                approved_root_external_ids=("space1",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    assert child_page == 2
    assert [item.external_id for item in found] == ["space1:wikChild"]
    assert found[0].source_locator == "wiki://space1/wikParent/wikChild"


@pytest.mark.asyncio
async def test_wiki_rejects_a_repeated_pagination_token() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls > 2:
            raise AssertionError("repeated page token must fail before a third request")
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [],
                    "has_more": True,
                    "page_token": "repeated-token",
                },
            },
        )

    connector, client = _connector(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.discover(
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

    assert calls == 2
    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE


@pytest.mark.asyncio
async def test_wiki_cursor_binds_node_metadata_and_child_revision() -> None:
    title = "Launch Brief"
    reader = FakeObjectReader()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/open-apis/wiki/v2/spaces/get_node"
        assert request.url.params["token"] == "wikNode1"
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
                        "parent_node_token": "wikParent",
                        "title": title,
                        "obj_edit_time": "1720000001",
                        "has_child": False,
                    }
                },
            },
        )

    connector, client = _connector(handler, readers={"docx": reader})
    try:
        first = await connector.fetch(_source(), _access())
        second = await connector.refresh(_source(), _access())
        title = "Renamed Launch Brief"
        renamed = await connector.fetch(_source(), _access())
        reader.native_revision = "child-revision-8"
        child_changed = await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert first.revision.native_revision == second.revision.native_revision
    assert renamed.revision.native_revision != second.revision.native_revision
    assert child_changed.revision.native_revision != renamed.revision.native_revision
    assert first.source_hash == renamed.source_hash == child_changed.source_hash
    assert first.body == b'{"document":"content"}'
    assert first.source.source_locator == "wiki://space1/wikParent/wikNode1"
    assert reader.calls == ["doxDocument1"] * 4


@pytest.mark.asyncio
async def test_wiki_unsupported_child_type_fails_without_reader_fallback() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "node": {
                        "space_id": "space1",
                        "node_token": "wikNode1",
                        "obj_token": "mindMap1",
                        "obj_type": "mindnote",
                        "title": "Unsupported",
                        "obj_edit_time": "1720000001",
                        "has_child": False,
                    }
                },
            },
        )

    connector, client = _connector(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.SOURCE_UNAVAILABLE

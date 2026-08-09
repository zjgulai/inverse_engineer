import json
from collections.abc import Callable
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.contracts import (
    ConnectorKind,
    DiscoveryRequest,
    SourceRef,
    SourceTier,
)
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.transport import FeishuAccessCredential, FeishuCredentialSubject
from app.identity.contracts import AccessContext

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000301")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000302")
USER_ID = UUID("00000000-0000-4000-8000-000000000303")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000304")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000305")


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


def _access() -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=CREDENTIAL_ID,
        acl_epoch=3,
    )


def _source() -> SourceRef:
    return SourceRef(
        tenant_key="tenant-a",
        external_id="doxcnDocument1",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.FEISHU_DOCX,
        source_locator="docx://doxcnDocument1",
        source_tier=SourceTier.T1,
        resource_id=RESOURCE_ID,
        root_source_id=None,
    )


async def _no_sleep(_: float) -> None:
    return None


def _connector(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    max_consistency_attempts: int = 3,
) -> tuple[object, httpx.AsyncClient]:
    from app.connectors.feishu.docx import FeishuDocxConnector
    from app.connectors.feishu.transport import FeishuReadTransport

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
        FeishuDocxConnector(
            transport=transport,
            approved_root_ids=frozenset({"doxcnDocument1"}),
            source_verifier=FakeSourceVerifier(),
            max_consistency_attempts=max_consistency_attempts,
        ),
        client,
    )


@pytest.mark.asyncio
async def test_docx_discovery_is_allowlist_scoped_and_returns_external_identity() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "document": {
                        "document_id": "doxcnDocument1",
                        "revision_id": 7,
                        "title": "Launch Plan",
                    }
                },
            },
        )

    connector, client = _connector(handler)
    try:
        empty = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="launch",
                connector_names=(ConnectorKind.FEISHU_DOCX,),
                approved_root_external_ids=(),
                limit=10,
            )
        )
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="launch",
                connector_names=(ConnectorKind.FEISHU_DOCX,),
                approved_root_external_ids=("doxcnDocument1",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    assert empty == []
    assert calls == 1
    assert len(found) == 1
    assert found[0].external_id == "doxcnDocument1"
    assert found[0].resource_external_id == "docx:doxcnDocument1"
    assert "source_id" not in found[0].model_dump()


@pytest.mark.asyncio
async def test_docx_retries_revision_drift_without_committing_mixed_blocks() -> None:
    metadata_revisions = iter((1, 2, 2, 2))
    block_round = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal block_round
        if request.url.path.endswith("/doxcnDocument1"):
            revision = next(metadata_revisions)
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "document": {
                            "document_id": "doxcnDocument1",
                            "revision_id": revision,
                            "title": "Launch Plan",
                        }
                    },
                },
            )
        assert request.url.path.endswith("/doxcnDocument1/blocks")
        assert request.url.params["document_revision_id"] == "-1"
        page_token = request.url.params.get("page_token")
        if page_token is None:
            block_round += 1
            marker = "stale" if block_round == 1 else "fresh"
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [{"block_id": f"{marker}-1", "block_type": 2}],
                        "has_more": True,
                        "page_token": f"{marker}-next",
                    },
                },
            )
        marker = "stale" if block_round == 1 else "fresh"
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [{"block_id": f"{marker}-2", "block_type": 2}],
                    "has_more": False,
                },
            },
        )

    connector, client = _connector(handler, max_consistency_attempts=2)
    try:
        artifact = await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    payload = json.loads(artifact.body or b"{}")
    assert artifact.revision.native_revision == "2"
    assert artifact.revision.content_sha256 == artifact.source_hash
    assert [item["block_id"] for item in payload["blocks"]] == [
        "fresh-1",
        "fresh-2",
    ]


@pytest.mark.asyncio
async def test_docx_comment_only_revision_change_reuses_content_hash() -> None:
    revision = 10
    metadata_call = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal metadata_call, revision
        if request.url.path.endswith("/doxcnDocument1"):
            metadata_call += 1
            response = httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "document": {
                            "document_id": "doxcnDocument1",
                            "revision_id": revision,
                            "title": "Unchanged Content",
                        }
                    },
                },
            )
            if metadata_call % 2 == 0:
                revision += 1
            return response
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [
                        {
                            "block_id": "block-1",
                            "block_type": 2,
                            "text": {"elements": [{"text_run": {"content": "same"}}]},
                        }
                    ],
                    "has_more": False,
                },
            },
        )

    connector, client = _connector(handler)
    try:
        first = await connector.fetch(_source(), _access())
        second = await connector.refresh(_source(), _access())
    finally:
        await client.aclose()

    assert first.revision.native_revision == "10"
    assert second.revision.native_revision == "11"
    assert first.source_hash == second.source_hash
    assert first.body == second.body


@pytest.mark.asyncio
async def test_docx_persistent_revision_drift_fails_closed() -> None:
    revision = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal revision
        if request.url.path.endswith("/doxcnDocument1"):
            revision += 1
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "document": {
                            "document_id": "doxcnDocument1",
                            "revision_id": revision,
                            "title": "Moving",
                        }
                    },
                },
            )
        return httpx.Response(
            200,
            json={"code": 0, "data": {"items": [], "has_more": False}},
        )

    connector, client = _connector(handler, max_consistency_attempts=2)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.STALE_REVISION


@pytest.mark.asyncio
async def test_docx_rejects_response_identity_mismatch() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/blocks"):
            return httpx.Response(
                200,
                json={"code": 0, "data": {"items": [], "has_more": False}},
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "document": {
                        "document_id": "differentDocument",
                        "revision_id": 1,
                        "title": "Wrong document",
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

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE

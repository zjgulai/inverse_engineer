import asyncio
import hashlib
from uuid import uuid4

import pytest
from pydantic import SecretStr

from app.core.errors import ResourceNotFound
from app.reports.storage import (
    ArtifactHashMismatch,
    ArtifactStore,
    InMemoryArtifactStore,
    S3ArtifactStore,
)


async def _exercise_store(store: ArtifactStore, tenant_key: str) -> None:
    body = b"verified GTM report artifact"
    content_hash = hashlib.sha256(body).hexdigest()
    metadata = {"report-id": str(uuid4()), "version": "1"}

    first = await store.put_once(
        tenant_key=tenant_key,
        content_hash=content_hash,
        body=body,
        media_type="text/html; charset=utf-8",
        metadata=metadata,
    )
    repeated = await store.put_once(
        tenant_key=tenant_key,
        content_hash=content_hash,
        body=body,
        media_type="text/html; charset=utf-8",
        metadata=metadata,
    )
    assert repeated == first
    assert first.object_key.startswith(f"{tenant_key}/sha256/")
    assert first.size_bytes == len(body)

    loaded = await store.get(tenant_key=tenant_key, content_hash=content_hash)
    assert loaded.body == body
    assert loaded.content_hash == content_hash
    assert loaded.media_type == "text/html; charset=utf-8"
    assert loaded.metadata == metadata

    with pytest.raises(ArtifactHashMismatch):
        await store.put_once(
            tenant_key=tenant_key,
            content_hash="0" * 64,
            body=body,
            media_type="text/html",
            metadata={},
        )
    with pytest.raises(ResourceNotFound):
        await store.get(tenant_key=tenant_key, content_hash="f" * 64)
    with pytest.raises(ResourceNotFound):
        await store.get(tenant_key=f"other-{tenant_key}", content_hash=content_hash)


def test_in_memory_artifact_store_contract() -> None:
    asyncio.run(_exercise_store(InMemoryArtifactStore(), f"artifact-memory-{uuid4()}"))


def test_local_s3_artifact_store_contract() -> None:
    store = S3ArtifactStore(
        endpoint_url="http://127.0.0.1:59000",
        bucket=f"artifact-contract-{uuid4()}",
        region="us-east-1",
        access_key=SecretStr("local_only_access"),
        secret_key=SecretStr("local_only_secret"),
    )
    asyncio.run(_exercise_store(store, f"artifact-s3-{uuid4()}"))

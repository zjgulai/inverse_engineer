from datetime import UTC, datetime
from uuid import UUID

import pytest

from app.connectors.contracts import SourceTier
from app.retrieval.cache import (
    CachedRetrievalRank,
    RedisRetrievalCache,
    RetrievalCacheAction,
    RetrievalCacheContext,
    RetrievalCacheObservation,
)
from app.retrieval.contracts import (
    RetrievalAccessSnapshot,
    RetrievalHit,
    RetrievalScoreState,
    access_snapshot_fingerprint,
)

NOW = datetime(2026, 7, 31, 2, tzinfo=UTC)
USER_ID = UUID("00000000-0000-4910-8000-000000000001")
RESOURCE_ID = UUID("00000000-0000-4910-8000-000000000002")
CHUNK_ID = UUID("00000000-0000-4910-8000-000000000003")
SOURCE_ID = UUID("00000000-0000-4910-8000-000000000004")


class MemoryRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    async def get(self, name: str) -> str | None:
        return self.values.get(name)

    async def set(self, name: str, value: str, *, ex: int) -> bool:
        assert ex == 60
        self.values[name] = value
        return True


class RecordingObserver:
    def __init__(self) -> None:
        self.events: list[RetrievalCacheObservation] = []

    async def record(self, event: RetrievalCacheObservation) -> None:
        self.events.append(event)


def _snapshot(
    *,
    tenant_key: str = "tenant-cache",
    user_id: UUID = USER_ID,
    acl_epoch: int = 3,
    allowed: frozenset[UUID] = frozenset({RESOURCE_ID}),
) -> RetrievalAccessSnapshot:
    return RetrievalAccessSnapshot(
        snapshot_id=UUID("00000000-0000-4910-8000-000000000005"),
        tenant_key=tenant_key,
        user_id=user_id,
        acl_epoch=acl_epoch,
        allowed_resource_ids=allowed,
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint(allowed),
    )


def _context(
    *,
    snapshot: RetrievalAccessSnapshot | None = None,
    generation: int = 11,
    reranker_model: str = "approved-reranker-v1",
) -> RetrievalCacheContext:
    return RetrievalCacheContext(
        snapshot=snapshot or _snapshot(),
        index_generation=generation,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="confidential launch plan",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model=reranker_model,
        reranker_template_version="rerank@1",
    )


def _hit(*, resource_id: UUID | None = RESOURCE_ID) -> RetrievalHit:
    return RetrievalHit(
        chunk_id=CHUNK_ID,
        source_id=SOURCE_ID,
        resource_id=resource_id,
        text="Authorized confidential launch plan",
        source_locator="docx://authorized/block-1",
        event_time=NOW,
        captured_at=NOW,
        source_tier=SourceTier.T1,
        lexical_score=0.9,
        vector_score=0.8,
        rerank_score=1.0,
    )


@pytest.mark.asyncio
async def test_cache_round_trips_only_authorized_hits_and_observes_hashes_not_text() -> None:
    backend = MemoryRedis()
    observer = RecordingObserver()
    cache = RedisRetrievalCache(backend, ttl_seconds=60, observer=observer)
    context = _context()

    await cache.put(context, (_hit(),))
    cached = await cache.get(context)

    assert cached == (
        CachedRetrievalRank(
            chunk_id=CHUNK_ID,
            source_id=SOURCE_ID,
            resource_id=RESOURCE_ID,
            lexical_score=0.9,
            vector_score=0.8,
            rerank_score=1.0,
        ),
    )
    assert [event.action for event in observer.events] == [
        RetrievalCacheAction.WRITE,
        RetrievalCacheAction.HIT,
    ]
    assert observer.events[0].chunk_ids == (CHUNK_ID,)
    assert observer.events[0].resource_ids == (RESOURCE_ID,)
    assert observer.events[0].text_hashes
    assert "Authorized confidential" not in observer.events[0].model_dump_json()
    stored = next(iter(backend.values.values()))
    assert '"tenant_key":"tenant-cache"' in stored
    assert '"acl_epoch":3' in stored
    assert '"index_generation":11' in stored
    assert '"reranker_model":"approved-reranker-v1"' in stored
    assert "Authorized confidential" not in stored
    assert "docx://authorized" not in stored


@pytest.mark.asyncio
async def test_cache_rejects_hits_outside_the_current_allowed_set_before_write() -> None:
    backend = MemoryRedis()
    cache = RedisRetrievalCache(backend, ttl_seconds=60)

    for hit in (_hit(resource_id=None), _hit(resource_id=UUID(int=999))):
        with pytest.raises(ValueError, match="authorized"):
            await cache.put(_context(), (hit,))

    assert backend.values == {}


@pytest.mark.asyncio
async def test_cache_rejects_revalidated_material_from_the_ranked_hit_cache() -> None:
    backend = MemoryRedis()
    cache = RedisRetrievalCache(backend, ttl_seconds=60)
    revalidated = RetrievalHit.model_validate(
        {
            **_hit().model_dump(),
            "score_state": RetrievalScoreState.REVALIDATED,
            "lexical_score": None,
            "vector_score": None,
            "rerank_score": None,
        }
    )

    with pytest.raises(ValueError, match="ranked"):
        await cache.put(_context(), (revalidated,))

    assert backend.values == {}


@pytest.mark.asyncio
async def test_cache_never_reuses_an_entry_after_acl_or_generation_changes() -> None:
    backend = MemoryRedis()
    observer = RecordingObserver()
    cache = RedisRetrievalCache(backend, ttl_seconds=60, observer=observer)
    old = _context()
    await cache.put(old, (_hit(),))

    revoked_snapshot = _snapshot(
        acl_epoch=4,
        allowed=frozenset(),
    )
    assert await cache.get(_context(snapshot=revoked_snapshot)) is None
    assert await cache.get(_context(generation=12)) is None
    assert await cache.get(_context(reranker_model="approved-reranker-v2")) is None

    assert [event.action for event in observer.events] == [
        RetrievalCacheAction.WRITE,
        RetrievalCacheAction.MISS,
        RetrievalCacheAction.MISS,
        RetrievalCacheAction.MISS,
    ]


@pytest.mark.asyncio
async def test_cache_rejects_payload_identity_mismatch_even_if_backend_returns_wrong_key() -> None:
    backend = MemoryRedis()
    observer = RecordingObserver()
    cache = RedisRetrievalCache(backend, ttl_seconds=60, observer=observer)
    old = _context()
    await cache.put(old, (_hit(),))
    raw = next(iter(backend.values.values()))

    changed = _context(generation=12)
    backend.values[changed.cache_key] = raw

    assert await cache.get(changed) is None
    assert observer.events[-1].action is RetrievalCacheAction.REJECTED
    assert observer.events[-1].safe_error_code == "CACHE_IDENTITY_MISMATCH"


class FailingRedis:
    def __init__(self, *, fail_get: bool = False, fail_set: bool = False) -> None:
        self.fail_get = fail_get
        self.fail_set = fail_set

    async def get(self, name: str) -> str | None:
        if self.fail_get:
            raise ConnectionError("redis unavailable")
        return None

    async def set(self, name: str, value: str, *, ex: int) -> bool:
        if self.fail_set:
            raise ConnectionError("redis unavailable")
        return True


class FailingObserver:
    async def record(self, event: RetrievalCacheObservation) -> None:
        raise RuntimeError("observer unavailable")


@pytest.mark.asyncio
async def test_cache_backend_and_observer_failures_degrade_without_breaking_qa() -> None:
    read_cache = RedisRetrievalCache(
        FailingRedis(fail_get=True),
        ttl_seconds=60,
        observer=FailingObserver(),
    )
    assert await read_cache.get(_context()) is None

    write_cache = RedisRetrievalCache(
        FailingRedis(fail_set=True),
        ttl_seconds=60,
        observer=FailingObserver(),
    )
    await write_cache.put(_context(), (_hit(),))

    observer_only = RedisRetrievalCache(
        MemoryRedis(),
        ttl_seconds=60,
        observer=FailingObserver(),
    )
    assert await observer_only.get(_context()) is None
    await observer_only.put(_context(), (_hit(),))

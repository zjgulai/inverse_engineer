from __future__ import annotations

import hashlib
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field, ValidationError

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.retrieval.contracts import (
    RetrievalAccessSnapshot,
    RetrievalHit,
    RetrievalScoreState,
)
from app.retrieval.sql import build_retrieval_cache_key


class RetrievalCacheAction(StrEnum):
    HIT = "hit"
    MISS = "miss"
    WRITE = "write"
    REJECTED = "rejected"


class RetrievalCacheContext(ContractModel):
    snapshot: RetrievalAccessSnapshot
    index_generation: int = Field(ge=0)
    embedding_model: NonEmptyStr
    embedding_dimensions: int = Field(gt=0)
    query: NonEmptyStr
    retrieval_policy_version: NonEmptyStr
    reranker_model: NonEmptyStr
    reranker_template_version: NonEmptyStr

    @property
    def cache_key(self) -> str:
        return build_retrieval_cache_key(
            snapshot=self.snapshot,
            index_generation=self.index_generation,
            embedding_model=self.embedding_model,
            embedding_dimensions=self.embedding_dimensions,
            query=self.query,
            retrieval_policy_version=self.retrieval_policy_version,
            reranker_model=self.reranker_model,
            reranker_template_version=self.reranker_template_version,
        )


class RetrievalCacheObservation(ContractModel):
    action: RetrievalCacheAction
    cache_key: NonEmptyStr
    tenant_key: NonEmptyStr
    user_id: UUID
    acl_epoch: int = Field(ge=0)
    access_fingerprint: SHA256Hex
    index_generation: int = Field(ge=0)
    chunk_ids: tuple[UUID, ...]
    source_ids: tuple[UUID, ...]
    resource_ids: tuple[UUID, ...]
    text_hashes: tuple[SHA256Hex, ...]
    safe_error_code: NonEmptyStr | None = None


class RetrievalCacheObserver(Protocol):
    async def record(self, event: RetrievalCacheObservation) -> None: ...


class RedisCacheClient(Protocol):
    async def get(self, name: str) -> bytes | str | None: ...

    async def set(self, name: str, value: str, *, ex: int) -> object: ...


class _RetrievalCacheIdentity(ContractModel):
    tenant_key: NonEmptyStr
    user_id: UUID
    acl_epoch: int = Field(ge=0)
    access_fingerprint: SHA256Hex
    index_generation: int = Field(ge=0)
    embedding_model: NonEmptyStr
    embedding_dimensions: int = Field(gt=0)
    query_hash: SHA256Hex
    retrieval_policy_version: NonEmptyStr
    reranker_model: NonEmptyStr
    reranker_template_version: NonEmptyStr


class CachedRetrievalRank(ContractModel):
    """Cache-safe ranking metadata; evidence text always comes from PostgreSQL."""

    chunk_id: UUID
    source_id: UUID
    resource_id: UUID
    lexical_score: float = Field(allow_inf_nan=False)
    vector_score: float = Field(allow_inf_nan=False)
    rerank_score: float = Field(allow_inf_nan=False)


class _RetrievalCacheEntry(ContractModel):
    identity: _RetrievalCacheIdentity
    ranks: tuple[CachedRetrievalRank, ...]


class RedisRetrievalCache:
    def __init__(
        self,
        client: RedisCacheClient,
        *,
        ttl_seconds: int,
        observer: RetrievalCacheObserver | None = None,
    ) -> None:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        self._client = client
        self._ttl_seconds = ttl_seconds
        self._observer = observer

    async def get(
        self,
        context: RetrievalCacheContext,
    ) -> tuple[CachedRetrievalRank, ...] | None:
        try:
            raw = await self._client.get(context.cache_key)
        except Exception:
            await self._observe(
                action=RetrievalCacheAction.REJECTED,
                context=context,
                ranks=(),
                safe_error_code="CACHE_BACKEND_READ_UNAVAILABLE",
            )
            return None
        if raw is None:
            await self._observe(
                action=RetrievalCacheAction.MISS,
                context=context,
                ranks=(),
            )
            return None
        try:
            entry = _RetrievalCacheEntry.model_validate_json(raw)
        except (ValidationError, ValueError, TypeError):
            await self._observe(
                action=RetrievalCacheAction.REJECTED,
                context=context,
                ranks=(),
                safe_error_code="CACHE_PAYLOAD_INVALID",
            )
            return None
        if entry.identity != self._identity(context):
            await self._observe(
                action=RetrievalCacheAction.REJECTED,
                context=context,
                ranks=(),
                safe_error_code="CACHE_IDENTITY_MISMATCH",
            )
            return None
        try:
            self._require_authorized_ranks(context, entry.ranks)
        except ValueError:
            await self._observe(
                action=RetrievalCacheAction.REJECTED,
                context=context,
                ranks=(),
                safe_error_code="CACHE_AUTHORIZATION_MISMATCH",
            )
            return None
        await self._observe(
            action=RetrievalCacheAction.HIT,
            context=context,
            ranks=entry.ranks,
        )
        return entry.ranks

    async def put(
        self,
        context: RetrievalCacheContext,
        hits: tuple[RetrievalHit, ...],
    ) -> None:
        self._require_authorized_hits(context, hits)
        ranks = tuple(self._rank_from_hit(hit) for hit in hits)
        entry = _RetrievalCacheEntry(
            identity=self._identity(context),
            ranks=ranks,
        )
        try:
            await self._client.set(
                context.cache_key,
                entry.model_dump_json(),
                ex=self._ttl_seconds,
            )
        except Exception:
            await self._observe(
                action=RetrievalCacheAction.REJECTED,
                context=context,
                ranks=ranks,
                safe_error_code="CACHE_BACKEND_WRITE_UNAVAILABLE",
            )
            return
        await self._observe(
            action=RetrievalCacheAction.WRITE,
            context=context,
            ranks=ranks,
            text_hashes=tuple(
                hashlib.sha256(hit.text.encode("utf-8")).hexdigest()
                for hit in hits
            ),
        )

    @staticmethod
    def _identity(context: RetrievalCacheContext) -> _RetrievalCacheIdentity:
        return _RetrievalCacheIdentity(
            tenant_key=context.snapshot.tenant_key,
            user_id=context.snapshot.user_id,
            acl_epoch=context.snapshot.acl_epoch,
            access_fingerprint=context.snapshot.fingerprint,
            index_generation=context.index_generation,
            embedding_model=context.embedding_model,
            embedding_dimensions=context.embedding_dimensions,
            query_hash=hashlib.sha256(
                context.query.strip().encode("utf-8")
            ).hexdigest(),
            retrieval_policy_version=context.retrieval_policy_version,
            reranker_model=context.reranker_model,
            reranker_template_version=context.reranker_template_version,
        )

    @staticmethod
    def _rank_from_hit(hit: RetrievalHit) -> CachedRetrievalRank:
        if hit.resource_id is None:
            raise ValueError("cache hit requires a resource ID")
        if (
            hit.lexical_score is None
            or hit.vector_score is None
            or hit.rerank_score is None
        ):
            raise ValueError("cache hit requires ranked scores")
        return CachedRetrievalRank(
            chunk_id=hit.chunk_id,
            source_id=hit.source_id,
            resource_id=hit.resource_id,
            lexical_score=hit.lexical_score,
            vector_score=hit.vector_score,
            rerank_score=hit.rerank_score,
        )

    @staticmethod
    def _require_authorized_ranks(
        context: RetrievalCacheContext,
        ranks: tuple[CachedRetrievalRank, ...],
    ) -> None:
        chunk_ids = [rank.chunk_id for rank in ranks]
        if len(chunk_ids) != len(set(chunk_ids)):
            raise ValueError("cache ranks must have unique chunk IDs")
        if any(
            rank.resource_id not in context.snapshot.allowed_resource_ids
            for rank in ranks
        ):
            raise ValueError("cache may contain only currently authorized ranks")

    @staticmethod
    def _require_authorized_hits(
        context: RetrievalCacheContext,
        hits: tuple[RetrievalHit, ...],
    ) -> None:
        chunk_ids = [hit.chunk_id for hit in hits]
        if len(chunk_ids) != len(set(chunk_ids)):
            raise ValueError("cache hits must have unique chunk IDs")
        if any(hit.score_state is not RetrievalScoreState.RANKED for hit in hits):
            raise ValueError("cache may contain only ranked retrieval hits")
        if any(
            hit.resource_id is None
            or hit.resource_id not in context.snapshot.allowed_resource_ids
            for hit in hits
        ):
            raise ValueError("cache may contain only currently authorized hits")

    async def _observe(
        self,
        *,
        action: RetrievalCacheAction,
        context: RetrievalCacheContext,
        ranks: tuple[CachedRetrievalRank, ...],
        text_hashes: tuple[str, ...] = (),
        safe_error_code: str | None = None,
    ) -> None:
        if self._observer is None:
            return
        try:
            await self._observer.record(
                RetrievalCacheObservation(
                    action=action,
                    cache_key=context.cache_key,
                    tenant_key=context.snapshot.tenant_key,
                    user_id=context.snapshot.user_id,
                    acl_epoch=context.snapshot.acl_epoch,
                    access_fingerprint=context.snapshot.fingerprint,
                    index_generation=context.index_generation,
                    chunk_ids=tuple(rank.chunk_id for rank in ranks),
                    source_ids=tuple(rank.source_id for rank in ranks),
                    resource_ids=tuple(rank.resource_id for rank in ranks),
                    text_hashes=text_hashes,
                    safe_error_code=safe_error_code,
                )
            )
        except Exception:
            return

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.contracts import SourceTier
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr
from app.normalization.lexemes import tokenize_lexemes
from app.retrieval.contracts import RetrievalAccessSnapshot

_CURRENT_STATE_SQL = text(
    """
    SELECT epoch.acl_epoch, index_state.generation
    FROM tenants AS tenant
    JOIN principals AS principal
      ON principal.tenant_key = tenant.tenant_key
     AND principal.principal_id = :user_id
     AND principal.kind = 'user'
     AND principal.active IS TRUE
    JOIN principal_acl_epochs AS epoch
      ON epoch.tenant_key = principal.tenant_key
     AND epoch.principal_id = principal.principal_id
    JOIN knowledge_index_state AS index_state
      ON index_state.tenant_key = tenant.tenant_key
    WHERE tenant.tenant_key = :tenant_key
      AND tenant.active IS TRUE
    FOR SHARE OF epoch, index_state
    """
)

_VALID_SNAPSHOT_SQL = text(
    """
    SELECT 1
    FROM acl_check_runs
    WHERE tenant_key = :tenant_key
      AND acl_check_run_id = :snapshot_id
      AND user_id = :user_id
      AND acl_epoch = :acl_epoch
      AND status = 'succeeded'
      AND fingerprint = :fingerprint
    """
)

_ELIGIBLE_CTE = """
WITH current_epoch AS MATERIALIZED (
    SELECT principal.principal_id
    FROM tenants AS tenant
    JOIN principals AS principal
      ON principal.tenant_key = tenant.tenant_key
     AND principal.principal_id = :user_id
     AND principal.kind = 'user'
     AND principal.active IS TRUE
    JOIN principal_acl_epochs AS epoch
      ON epoch.tenant_key = principal.tenant_key
     AND epoch.principal_id = principal.principal_id
     AND epoch.acl_epoch = :acl_epoch
    WHERE tenant.tenant_key = :tenant_key
      AND tenant.active IS TRUE
),
snapshot_epoch AS MATERIALIZED (
    SELECT 1
    FROM current_epoch
    JOIN acl_check_runs AS snapshot
      ON snapshot.tenant_key = :tenant_key
     AND snapshot.acl_check_run_id = :snapshot_id
     AND snapshot.user_id = current_epoch.principal_id
     AND snapshot.acl_epoch = :acl_epoch
     AND snapshot.status = 'succeeded'
     AND snapshot.fingerprint = :fingerprint
),
authorized_resources(resource_id) AS MATERIALIZED (
    SELECT supplied.resource_id
    FROM unnest(CAST(:allowed_resource_ids AS uuid[])) AS supplied(resource_id)
    JOIN acl_check_entries AS entry
      ON entry.tenant_key = :tenant_key
     AND entry.acl_check_run_id = :snapshot_id
     AND entry.resource_id = supplied.resource_id
     AND entry.permission = 'view'
     AND entry.allowed IS TRUE
     AND entry.decision_code = 'allowed'
),
eligible AS MATERIALIZED (
    SELECT
        chunk.chunk_id,
        source.source_id,
        source.resource_id,
        chunk.content_text,
        source.source_locator,
        revision.event_time,
        revision.captured_at,
        source.source_tier,
        chunk.fts_document,
        chunk.embedding,
        chunk.embedding_model,
        chunk.embedding_dimensions
    FROM snapshot_epoch
    JOIN authorized_resources AS authorized ON TRUE
    JOIN resources AS resource
      ON resource.tenant_key = :tenant_key
     AND resource.resource_id = authorized.resource_id
     AND resource.status = 'active'
    JOIN sources AS source
      ON source.tenant_key = resource.tenant_key
     AND source.resource_id = resource.resource_id
     AND source.status = 'active'
    JOIN source_sync_state AS sync_state
      ON sync_state.tenant_key = source.tenant_key
     AND sync_state.source_id = source.source_id
     AND sync_state.sync_status = 'succeeded'
    JOIN source_revisions AS revision
      ON revision.tenant_key = sync_state.tenant_key
     AND revision.source_id = sync_state.source_id
     AND revision.source_revision_id = sync_state.current_source_revision_id
     AND revision.status = 'active'
    JOIN chunks AS chunk
      ON chunk.tenant_key = revision.tenant_key
     AND chunk.source_revision_id = revision.source_revision_id
     AND chunk.status = 'active'
     AND chunk.untrusted_content IS TRUE
    WHERE chunk.tenant_key = :tenant_key
)
"""

LEXICAL_SEARCH_SQL = _ELIGIBLE_CTE + """
, query AS MATERIALIZED (
    SELECT websearch_to_tsquery('simple'::regconfig, :lexical_query) AS value
)
SELECT
    eligible.chunk_id,
    eligible.source_id,
    eligible.resource_id,
    eligible.content_text,
    eligible.source_locator,
    eligible.event_time,
    eligible.captured_at,
    eligible.source_tier,
    ts_rank_cd(eligible.fts_document, query.value) AS score
FROM eligible
CROSS JOIN query
WHERE eligible.fts_document @@ query.value
ORDER BY score DESC, eligible.chunk_id ASC
LIMIT 40
"""

VECTOR_SEARCH_SQL = _ELIGIBLE_CTE + """
SELECT
    eligible.chunk_id,
    eligible.source_id,
    eligible.resource_id,
    eligible.content_text,
    eligible.source_locator,
    eligible.event_time,
    eligible.captured_at,
    eligible.source_tier,
    1 - (eligible.embedding <=> CAST(:query_embedding AS vector)) AS score,
    eligible.embedding <=> CAST(:query_embedding AS vector) AS distance
FROM eligible
WHERE eligible.embedding IS NOT NULL
  AND eligible.embedding_model = :embedding_model
  AND eligible.embedding_dimensions = :embedding_dimensions
  AND vector_dims(eligible.embedding) = :embedding_dimensions
  AND vector_norm(eligible.embedding) > 0
ORDER BY distance ASC, eligible.chunk_id ASC
LIMIT 40
"""

REVALIDATE_MATERIAL_SQL = _ELIGIBLE_CTE + """
, current_index_state AS MATERIALIZED (
    SELECT generation
    FROM knowledge_index_state
    WHERE tenant_key = :tenant_key
),
requested(chunk_id, source_id, resource_id, ordinal) AS MATERIALIZED (
    SELECT chunk_id, source_id, resource_id, ordinal
    FROM unnest(
        CAST(:chunk_ids AS uuid[]),
        CAST(:source_ids AS uuid[]),
        CAST(:resource_ids AS uuid[])
    ) WITH ORDINALITY AS request(chunk_id, source_id, resource_id, ordinal)
),
matched AS MATERIALIZED (
    SELECT
        requested.ordinal,
        eligible.chunk_id,
        eligible.source_id,
        eligible.resource_id,
        eligible.content_text,
        eligible.source_locator,
        eligible.event_time,
        eligible.captured_at,
        eligible.source_tier
    FROM requested
    JOIN eligible
      ON eligible.chunk_id = requested.chunk_id
     AND eligible.source_id = requested.source_id
     AND eligible.resource_id = requested.resource_id
)
SELECT
    EXISTS(SELECT 1 FROM current_epoch) AS epoch_valid,
    EXISTS(SELECT 1 FROM snapshot_epoch) AS snapshot_valid,
    CASE
        WHEN CAST(:expected_generation AS bigint) IS NULL THEN TRUE
        ELSE EXISTS(
            SELECT 1
            FROM current_index_state
            WHERE generation = CAST(:expected_generation AS bigint)
        )
    END AS generation_valid,
    matched.ordinal,
    matched.chunk_id,
    matched.source_id,
    matched.resource_id,
    matched.content_text,
    matched.source_locator,
    matched.event_time,
    matched.captured_at,
    matched.source_tier
FROM (SELECT 1) AS guard
LEFT JOIN matched ON TRUE
ORDER BY matched.ordinal
"""


class RetrievalCandidate(ContractModel):
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID
    text: NonEmptyStr
    source_locator: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime
    source_tier: SourceTier
    lexical_score: float = Field(allow_inf_nan=False)
    vector_score: float = Field(allow_inf_nan=False)


class RetrievalMaterialIdentity(ContractModel):
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID


class RevalidatedRetrievalMaterial(ContractModel):
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID
    text: NonEmptyStr
    source_locator: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime
    source_tier: SourceTier


class HybridSearchResult(ContractModel):
    lexical: tuple[RetrievalCandidate, ...]
    vector: tuple[RetrievalCandidate, ...]
    index_generation: int = Field(ge=0)


class StaleRetrievalSnapshot(RuntimeError):
    def __init__(self, safe_error_code: str) -> None:
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class StaleRetrievalGeneration(RuntimeError):
    """Signals that a cache generation changed before exact material reload."""


@dataclass(frozen=True)
class _SearchParameters:
    values: dict[str, Any]
    query_vector: str


def _query_vector(
    values: tuple[float, ...],
    expected_dimensions: int,
) -> str:
    if len(values) != expected_dimensions:
        raise ValueError("query embedding dimensions do not match")
    if any(not math.isfinite(value) for value in values):
        raise ValueError("query embedding must contain finite values")
    if not any(value != 0 for value in values):
        raise ValueError("query embedding cannot be the zero vector")
    return "[" + ",".join(repr(float(value)) for value in values) + "]"


def _row_candidate(row: Any, *, branch: str) -> RetrievalCandidate:
    score = float(row.score)
    if not math.isfinite(score):
        raise ValueError("retrieval score must be finite")
    return RetrievalCandidate(
        chunk_id=row.chunk_id,
        source_id=row.source_id,
        resource_id=row.resource_id,
        text=row.content_text,
        source_locator=row.source_locator,
        event_time=row.event_time,
        captured_at=row.captured_at,
        source_tier=SourceTier(row.source_tier),
        lexical_score=score if branch == "lexical" else 0.0,
        vector_score=score if branch == "vector" else 0.0,
    )


def _row_revalidated_material(row: Any) -> RevalidatedRetrievalMaterial:
    return RevalidatedRetrievalMaterial(
        chunk_id=row.chunk_id,
        source_id=row.source_id,
        resource_id=row.resource_id,
        text=row.content_text,
        source_locator=row.source_locator,
        event_time=row.event_time,
        captured_at=row.captured_at,
        source_tier=SourceTier(row.source_tier),
    )


class PostgresHybridRetriever:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def current_generation(self, snapshot: RetrievalAccessSnapshot) -> int:
        async with self._session_factory() as session, session.begin():
            return await self._validate_snapshot(session, snapshot)

    async def reload(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        identities: tuple[RetrievalMaterialIdentity, ...],
        expected_generation: int | None = None,
    ) -> tuple[RevalidatedRetrievalMaterial, ...]:
        if expected_generation is not None and expected_generation < 0:
            raise ValueError("expected_generation cannot be negative")
        identity_keys = [
            (identity.chunk_id, identity.source_id, identity.resource_id)
            for identity in identities
        ]
        if len(identity_keys) != len(set(identity_keys)):
            raise ValueError("revalidation material identities must be unique")
        async with self._session_factory() as session, session.begin():
            rows = list(
                await session.execute(
                    text(REVALIDATE_MATERIAL_SQL),
                    {
                        "tenant_key": snapshot.tenant_key,
                        "user_id": snapshot.user_id,
                        "acl_epoch": snapshot.acl_epoch,
                        "snapshot_id": snapshot.snapshot_id,
                        "fingerprint": snapshot.fingerprint,
                        "allowed_resource_ids": sorted(
                            snapshot.allowed_resource_ids,
                            key=str,
                        ),
                        "chunk_ids": [identity.chunk_id for identity in identities],
                        "source_ids": [identity.source_id for identity in identities],
                        "resource_ids": [
                            identity.resource_id for identity in identities
                        ],
                        "expected_generation": expected_generation,
                    },
                )
            )
        if not rows or not rows[0].epoch_valid:
            raise StaleRetrievalSnapshot("STALE_ACL_EPOCH")
        if not rows[0].snapshot_valid:
            raise StaleRetrievalSnapshot("STALE_ACL_SNAPSHOT")
        if not rows[0].generation_valid:
            raise StaleRetrievalGeneration
        return tuple(
            _row_revalidated_material(row)
            for row in rows
            if row.chunk_id is not None
        )

    async def search(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        query: str,
        query_embedding: tuple[float, ...],
        embedding_model: str,
        embedding_dimensions: int,
    ) -> HybridSearchResult:
        parameters = self._parameters(
            snapshot=snapshot,
            query_embedding=query_embedding,
            embedding_model=embedding_model,
            embedding_dimensions=embedding_dimensions,
        )
        lexemes = tokenize_lexemes(query)
        if not query.strip():
            raise ValueError("query cannot be empty")
        async with self._session_factory() as session, session.begin():
            generation = await self._validate_snapshot(session, snapshot)
            if not snapshot.allowed_resource_ids:
                return HybridSearchResult(
                    lexical=(),
                    vector=(),
                    index_generation=generation,
                )
            lexical_rows: list[Any] = []
            if lexemes:
                lexical_query = " OR ".join(f'"{token}"' for token in lexemes)
                lexical_result = await session.execute(
                    text(LEXICAL_SEARCH_SQL),
                    {**parameters.values, "lexical_query": lexical_query},
                )
                lexical_rows = list(lexical_result)
            vector_result = await session.execute(
                text(VECTOR_SEARCH_SQL),
                {
                    **parameters.values,
                    "query_embedding": parameters.query_vector,
                },
            )
            return HybridSearchResult(
                lexical=tuple(
                    _row_candidate(row, branch="lexical") for row in lexical_rows
                ),
                vector=tuple(
                    _row_candidate(row, branch="vector") for row in vector_result
                ),
                index_generation=generation,
            )

    async def explain_vector(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        query_embedding: tuple[float, ...],
        embedding_model: str,
        embedding_dimensions: int,
    ) -> str:
        parameters = self._parameters(
            snapshot=snapshot,
            query_embedding=query_embedding,
            embedding_model=embedding_model,
            embedding_dimensions=embedding_dimensions,
        )
        async with self._session_factory() as session, session.begin():
            await self._validate_snapshot(session, snapshot)
            result = await session.execute(
                text("EXPLAIN (FORMAT JSON, COSTS FALSE) " + VECTOR_SEARCH_SQL),
                {
                    **parameters.values,
                    "query_embedding": parameters.query_vector,
                },
            )
            return json.dumps(result.scalar_one(), separators=(",", ":"))

    @staticmethod
    def _parameters(
        *,
        snapshot: RetrievalAccessSnapshot,
        query_embedding: tuple[float, ...],
        embedding_model: str,
        embedding_dimensions: int,
    ) -> _SearchParameters:
        if embedding_dimensions <= 0:
            raise ValueError("embedding_dimensions must be positive")
        if not embedding_model.strip():
            raise ValueError("embedding_model is required")
        query_vector = _query_vector(query_embedding, embedding_dimensions)
        return _SearchParameters(
            values={
                "tenant_key": snapshot.tenant_key,
                "user_id": snapshot.user_id,
                "acl_epoch": snapshot.acl_epoch,
                "snapshot_id": snapshot.snapshot_id,
                "fingerprint": snapshot.fingerprint,
                "allowed_resource_ids": sorted(
                    snapshot.allowed_resource_ids,
                    key=str,
                ),
                "embedding_model": embedding_model,
                "embedding_dimensions": embedding_dimensions,
            },
            query_vector=query_vector,
        )

    @staticmethod
    async def _validate_snapshot(
        session: AsyncSession,
        snapshot: RetrievalAccessSnapshot,
    ) -> int:
        state = (
            await session.execute(
                _CURRENT_STATE_SQL,
                {
                    "tenant_key": snapshot.tenant_key,
                    "user_id": snapshot.user_id,
                },
            )
        ).one_or_none()
        if state is None or state.acl_epoch != snapshot.acl_epoch:
            raise StaleRetrievalSnapshot("STALE_ACL_EPOCH")
        valid_snapshot = await session.scalar(
            _VALID_SNAPSHOT_SQL,
            {
                "tenant_key": snapshot.tenant_key,
                "snapshot_id": snapshot.snapshot_id,
                "user_id": snapshot.user_id,
                "acl_epoch": snapshot.acl_epoch,
                "fingerprint": snapshot.fingerprint,
            },
        )
        if valid_snapshot is None:
            raise StaleRetrievalSnapshot("STALE_ACL_SNAPSHOT")
        return int(state.generation)


def build_retrieval_cache_key(
    *,
    snapshot: RetrievalAccessSnapshot,
    index_generation: int,
    embedding_model: str,
    embedding_dimensions: int,
    query: str,
    retrieval_policy_version: str,
    reranker_model: str,
    reranker_template_version: str,
) -> str:
    if index_generation < 0:
        raise ValueError("index_generation cannot be negative")
    if embedding_dimensions <= 0:
        raise ValueError("embedding_dimensions must be positive")
    normalized_query = query.strip()
    if not normalized_query:
        raise ValueError("query cannot be empty")
    payload = {
        "acl_epoch": snapshot.acl_epoch,
        "access_fingerprint": snapshot.fingerprint,
        "embedding_dimensions": embedding_dimensions,
        "embedding_model": embedding_model.strip(),
        "index_generation": index_generation,
        "query_hash": hashlib.sha256(normalized_query.encode("utf-8")).hexdigest(),
        "reranker_model": reranker_model.strip(),
        "reranker_template_version": reranker_template_version.strip(),
        "retrieval_policy_version": retrieval_policy_version.strip(),
        "tenant_key": snapshot.tenant_key,
        "user_id": str(snapshot.user_id),
    }
    if not all(
        payload[key]
        for key in (
            "embedding_model",
            "reranker_model",
            "reranker_template_version",
            "retrieval_policy_version",
        )
    ):
        raise ValueError("cache key versions and model are required")
    canonical = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    return "retrieval:v1:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()

from __future__ import annotations

from typing import Protocol
from uuid import UUID, uuid5

from pydantic import SecretStr
from sqlalchemy.exc import SQLAlchemyError

from app.core.types import ContractModel, NonEmptyStr
from app.models.contracts import ModelBudget
from app.models.embedding import (
    EmbeddingBudget,
    EmbeddingGateway,
    EmbeddingRequest,
)
from app.retrieval.cache import CachedRetrievalRank, RetrievalCacheContext
from app.retrieval.contracts import (
    RetrievalAccessSnapshot,
    RetrievalHit,
    RetrievalScoreState,
)
from app.retrieval.question_rewriter import ResolvedQuestion
from app.retrieval.rerank import RerankRequest, StructuredReranker
from app.retrieval.rrf import fuse_ranked_candidates
from app.retrieval.sql import (
    HybridSearchResult,
    RetrievalMaterialIdentity,
    RevalidatedRetrievalMaterial,
    StaleRetrievalGeneration,
    StaleRetrievalSnapshot,
)
from app.retrieval.sufficiency import EvidenceItem, EvidenceReference
from app.validation.numeric_tokens import extract_numeric_tokens


class RetrievalExecutionContext(ContractModel):
    request_id: UUID
    task_id: UUID
    tenant_key: NonEmptyStr
    model_name: NonEmptyStr
    credential_id: UUID | None
    budget: ModelBudget


class RetrievalRoundUnavailable(RuntimeError):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class HybridRetriever(Protocol):
    async def current_generation(self, snapshot: RetrievalAccessSnapshot) -> int: ...

    async def search(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        query: str,
        query_embedding: tuple[float, ...],
        embedding_model: str,
        embedding_dimensions: int,
    ) -> HybridSearchResult: ...

    async def reload(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        identities: tuple[RetrievalMaterialIdentity, ...],
        expected_generation: int | None = None,
    ) -> tuple[RevalidatedRetrievalMaterial, ...]: ...


class RetrievalCache(Protocol):
    async def get(
        self,
        context: RetrievalCacheContext,
    ) -> tuple[CachedRetrievalRank, ...] | None: ...

    async def put(
        self,
        context: RetrievalCacheContext,
        hits: tuple[RetrievalHit, ...],
    ) -> None: ...


class EvidenceRoundRetriever(Protocol):
    async def revalidate(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        references: tuple[EvidenceReference, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]: ...

    async def retrieve(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        facet_ids: tuple[str, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]: ...


class ProductionEvidenceRoundRetriever:
    def __init__(
        self,
        *,
        embedding_gateway: EmbeddingGateway,
        hybrid_retriever: HybridRetriever,
        reranker: StructuredReranker,
        cache: RetrievalCache,
        embedding_model: str,
        embedding_dimensions: int,
        embedding_budget: EmbeddingBudget,
        retrieval_policy_version: str,
        reranker_template_version: str,
    ) -> None:
        if not embedding_model.strip():
            raise ValueError("embedding_model is required")
        if embedding_dimensions <= 0:
            raise ValueError("embedding_dimensions must be positive")
        if not retrieval_policy_version.strip() or not reranker_template_version.strip():
            raise ValueError("retrieval and reranker versions are required")
        self._embedding_gateway = embedding_gateway
        self._hybrid_retriever = hybrid_retriever
        self._reranker = reranker
        self._cache = cache
        self._embedding_model = embedding_model
        self._embedding_dimensions = embedding_dimensions
        self._embedding_budget = embedding_budget
        self._retrieval_policy_version = retrieval_policy_version
        self._reranker_template_version = reranker_template_version

    async def revalidate(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        references: tuple[EvidenceReference, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]:
        self._validate_identity(snapshot, execution)
        if not 2 <= round_number <= 3:
            raise ValueError("revalidation round_number must be 2 or 3")
        handles = [reference.citation_handle for reference in references]
        chunk_ids = [reference.chunk_id for reference in references]
        identities = tuple(
            RetrievalMaterialIdentity(
                chunk_id=reference.chunk_id,
                source_id=reference.source_id,
                resource_id=reference.resource_id,
            )
            for reference in references
        )
        if len(handles) != len(set(handles)) or len(chunk_ids) != len(set(chunk_ids)):
            raise ValueError("revalidation references must be unique")
        facet_by_id = {facet.facet_id: facet for facet in question.requested_facets}
        for reference in references:
            if reference.citation_handle != uuid5(
                execution.request_id,
                f"evidence:{reference.chunk_id}",
            ):
                raise ValueError("revalidation citation handle is not canonical")
            if len(reference.supported_facets) != len(set(reference.supported_facets)):
                raise ValueError("revalidation reference facets must be unique")
            if any(
                facet_id not in facet_by_id for facet_id in reference.supported_facets
            ):
                raise ValueError("revalidation reference contains an unknown facet")

        try:
            materials = await self._hybrid_retriever.reload(
                snapshot=snapshot,
                identities=identities,
            )
        except StaleRetrievalSnapshot as error:
            raise RetrievalRoundUnavailable(error.safe_error_code) from error
        except SQLAlchemyError as error:
            raise RetrievalRoundUnavailable(
                "RETRIEVAL_DATABASE_UNAVAILABLE"
            ) from error
        material_by_identity: dict[
            tuple[UUID, UUID, UUID], RevalidatedRetrievalMaterial
        ] = {}
        requested_identities = {
            (identity.chunk_id, identity.source_id, identity.resource_id)
            for identity in identities
        }
        for loaded_material in materials:
            identity = (
                loaded_material.chunk_id,
                loaded_material.source_id,
                loaded_material.resource_id,
            )
            if identity not in requested_identities:
                raise ValueError("revalidation returned unexpected material")
            if identity in material_by_identity:
                raise ValueError("revalidation returned duplicate material")
            if loaded_material.resource_id not in snapshot.allowed_resource_ids:
                raise ValueError("revalidation returned unauthorized material")
            material_by_identity[identity] = loaded_material

        items: list[EvidenceItem] = []
        for reference in references:
            current_material = material_by_identity.get(
                (reference.chunk_id, reference.source_id, reference.resource_id)
            )
            if current_material is None:
                continue
            requires_numeric = any(
                facet_by_id[facet_id].requires_numeric
                for facet_id in reference.supported_facets
            )
            items.append(
                EvidenceItem(
                    citation_handle=reference.citation_handle,
                    hit=RetrievalHit(
                        chunk_id=current_material.chunk_id,
                        source_id=current_material.source_id,
                        resource_id=current_material.resource_id,
                        text=current_material.text,
                        source_locator=current_material.source_locator,
                        event_time=current_material.event_time,
                        captured_at=current_material.captured_at,
                        source_tier=current_material.source_tier,
                        score_state=RetrievalScoreState.REVALIDATED,
                        lexical_score=None,
                        vector_score=None,
                        rerank_score=None,
                    ),
                    supported_facets=reference.supported_facets,
                    current=True,
                    active=True,
                    authorized=True,
                    numeric_grounded=(
                        bool(extract_numeric_tokens(current_material.text))
                        if requires_numeric
                        else None
                    ),
                    conflicting_facets=(),
                )
            )
        return tuple(items)

    async def retrieve(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        facet_ids: tuple[str, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]:
        self._validate_identity(snapshot, execution)
        if not 1 <= round_number <= 3:
            raise ValueError("round_number must be between 1 and 3")
        if len(facet_ids) != len(set(facet_ids)):
            raise ValueError("requested facet IDs must be unique")
        facet_by_id = {facet.facet_id: facet for facet in question.requested_facets}
        if any(facet_id not in facet_by_id for facet_id in facet_ids):
            raise ValueError("requested facet is not part of the resolved question")

        hit_by_chunk: dict[UUID, RetrievalHit] = {}
        facets_by_chunk: dict[UUID, list[str]] = {}
        for facet_id in facet_ids:
            query = self._facet_query(question, facet_id)
            try:
                generation = await self._hybrid_retriever.current_generation(snapshot)
            except StaleRetrievalSnapshot as error:
                raise RetrievalRoundUnavailable(error.safe_error_code) from error
            except SQLAlchemyError as error:
                raise RetrievalRoundUnavailable(
                    "RETRIEVAL_DATABASE_UNAVAILABLE"
                ) from error
            cache_context = self._cache_context(
                snapshot=snapshot,
                query=query,
                generation=generation,
                reranker_model=execution.model_name,
            )
            cached_ranks = await self._cache.get(cache_context)
            hits: tuple[RetrievalHit, ...] | None = None
            if cached_ranks is not None:
                hits = await self._reload_cached_ranks(
                    snapshot=snapshot,
                    ranks=cached_ranks,
                    expected_generation=generation,
                )
            if hits is None:
                embedding_request_id = uuid5(
                    execution.request_id,
                    f"embedding:{round_number}:{facet_id}",
                )
                embedding = await self._embedding_gateway.embed(
                    EmbeddingRequest(
                        request_id=embedding_request_id,
                        tenant_key=execution.tenant_key,
                        task_id=execution.task_id,
                        model_name=self._embedding_model,
                        texts=(SecretStr(query),),
                        input_source_ids=(),
                        credential_id=execution.credential_id,
                        expected_dimensions=self._embedding_dimensions,
                        budget=self._embedding_budget,
                    )
                )
                if (
                    embedding.request_id != embedding_request_id
                    or embedding.model_name != self._embedding_model
                    or embedding.dimensions != self._embedding_dimensions
                    or len(embedding.vectors) != 1
                ):
                    raise ValueError("embedding response does not match the facet request")
                try:
                    search = await self._hybrid_retriever.search(
                        snapshot=snapshot,
                        query=query,
                        query_embedding=embedding.vectors[0],
                        embedding_model=self._embedding_model,
                        embedding_dimensions=self._embedding_dimensions,
                    )
                except StaleRetrievalSnapshot as error:
                    raise RetrievalRoundUnavailable(error.safe_error_code) from error
                except SQLAlchemyError as error:
                    raise RetrievalRoundUnavailable(
                        "RETRIEVAL_DATABASE_UNAVAILABLE"
                    ) from error
                fused = fuse_ranked_candidates(
                    lexical=search.lexical,
                    vector=search.vector,
                )
                hits = await self._reranker.rerank(
                    RerankRequest(
                        request_id=uuid5(
                            execution.request_id,
                            f"rerank:{round_number}:{facet_id}",
                        ),
                        tenant_key=execution.tenant_key,
                        task_id=execution.task_id,
                        model_name=execution.model_name,
                        credential_id=execution.credential_id,
                        prompt_template_version=self._reranker_template_version,
                        query=SecretStr(query),
                        candidates=fused,
                        budget=execution.budget,
                    )
                )
                await self._cache.put(
                    self._cache_context(
                        snapshot=snapshot,
                        query=query,
                        generation=search.index_generation,
                        reranker_model=execution.model_name,
                    ),
                    hits,
                )
            self._require_authorized_hits(snapshot, hits)
            for hit in hits:
                existing = hit_by_chunk.get(hit.chunk_id)
                if existing is not None and existing.model_dump(
                    exclude={"lexical_score", "vector_score", "rerank_score"}
                ) != hit.model_dump(
                    exclude={"lexical_score", "vector_score", "rerank_score"}
                ):
                    raise ValueError("same chunk resolved to conflicting retrieval material")
                hit_by_chunk.setdefault(hit.chunk_id, hit)
                supported = facets_by_chunk.setdefault(hit.chunk_id, [])
                if facet_id not in supported:
                    supported.append(facet_id)

        items: list[EvidenceItem] = []
        for chunk_id, hit in hit_by_chunk.items():
            supported_facets = tuple(facets_by_chunk[chunk_id])
            requires_numeric = any(
                facet_by_id[facet_id].requires_numeric for facet_id in supported_facets
            )
            items.append(
                EvidenceItem(
                    citation_handle=uuid5(
                        execution.request_id,
                        f"evidence:{chunk_id}",
                    ),
                    hit=hit,
                    supported_facets=supported_facets,
                    current=True,
                    active=True,
                    authorized=True,
                    numeric_grounded=(
                        bool(extract_numeric_tokens(hit.text))
                        if requires_numeric
                        else None
                    ),
                    conflicting_facets=(),
                )
            )
        return tuple(items)

    @staticmethod
    def _validate_identity(
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
    ) -> None:
        if snapshot.tenant_key != execution.tenant_key:
            raise ValueError("retrieval execution crossed the snapshot tenant")

    @staticmethod
    def _facet_query(question: ResolvedQuestion, facet_id: str) -> str:
        facet_by_id = {facet.facet_id: facet for facet in question.requested_facets}
        facet = facet_by_id[facet_id]
        parts = [
            question.original_question,
            facet.description,
            *(
                f"{constraint.kind.value}: {constraint.value}"
                for constraint in question.constraints
            ),
        ]
        return " | ".join(parts)

    def _cache_context(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        query: str,
        generation: int,
        reranker_model: str,
    ) -> RetrievalCacheContext:
        return RetrievalCacheContext(
            snapshot=snapshot,
            index_generation=generation,
            embedding_model=self._embedding_model,
            embedding_dimensions=self._embedding_dimensions,
            query=query,
            retrieval_policy_version=self._retrieval_policy_version,
            reranker_model=reranker_model,
            reranker_template_version=self._reranker_template_version,
        )

    async def _reload_cached_ranks(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        ranks: tuple[CachedRetrievalRank, ...],
        expected_generation: int,
    ) -> tuple[RetrievalHit, ...] | None:
        identities = tuple(
            RetrievalMaterialIdentity(
                chunk_id=rank.chunk_id,
                source_id=rank.source_id,
                resource_id=rank.resource_id,
            )
            for rank in ranks
        )
        identity_keys = [
            (identity.chunk_id, identity.source_id, identity.resource_id)
            for identity in identities
        ]
        if len(identity_keys) != len(set(identity_keys)):
            raise ValueError("cached retrieval identities must be unique")
        if any(
            identity.resource_id not in snapshot.allowed_resource_ids
            for identity in identities
        ):
            raise ValueError("cached retrieval identity is unauthorized")
        try:
            materials = await self._hybrid_retriever.reload(
                snapshot=snapshot,
                identities=identities,
                expected_generation=expected_generation,
            )
        except StaleRetrievalGeneration:
            return None
        except StaleRetrievalSnapshot as error:
            raise RetrievalRoundUnavailable(error.safe_error_code) from error
        except SQLAlchemyError as error:
            raise RetrievalRoundUnavailable(
                "RETRIEVAL_DATABASE_UNAVAILABLE"
            ) from error
        material_by_identity: dict[
            tuple[UUID, UUID, UUID], RevalidatedRetrievalMaterial
        ] = {}
        requested_identities = set(identity_keys)
        for material in materials:
            identity = (material.chunk_id, material.source_id, material.resource_id)
            if identity not in requested_identities:
                raise ValueError("cache reload returned unexpected material")
            if identity in material_by_identity:
                raise ValueError("cache reload returned duplicate material")
            if material.resource_id not in snapshot.allowed_resource_ids:
                raise ValueError("cache reload returned unauthorized material")
            material_by_identity[identity] = material
        if len(material_by_identity) != len(ranks):
            return None
        return tuple(
            RetrievalHit(
                chunk_id=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].chunk_id,
                source_id=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].source_id,
                resource_id=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].resource_id,
                text=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].text,
                source_locator=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].source_locator,
                event_time=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].event_time,
                captured_at=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].captured_at,
                source_tier=material_by_identity[
                    (rank.chunk_id, rank.source_id, rank.resource_id)
                ].source_tier,
                score_state=RetrievalScoreState.RANKED,
                lexical_score=rank.lexical_score,
                vector_score=rank.vector_score,
                rerank_score=rank.rerank_score,
            )
            for rank in ranks
        )

    @staticmethod
    def _require_authorized_hits(
        snapshot: RetrievalAccessSnapshot,
        hits: tuple[RetrievalHit, ...],
    ) -> None:
        chunk_ids = [hit.chunk_id for hit in hits]
        if len(chunk_ids) != len(set(chunk_ids)):
            raise ValueError("retrieval hits must have unique chunk IDs")
        if any(hit.score_state is not RetrievalScoreState.RANKED for hit in hits):
            raise ValueError("retrieval ranking requires ranked hits")
        if any(
            hit.resource_id is None
            or hit.resource_id not in snapshot.allowed_resource_ids
            for hit in hits
        ):
            raise ValueError("retrieval returned evidence outside the authorized set")

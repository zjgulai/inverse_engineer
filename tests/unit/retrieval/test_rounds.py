from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid5

import pytest
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from app.connectors.contracts import SourceTier
from app.models.contracts import ModelBudget, ModelRequest
from app.models.embedding import (
    EmbeddingBudget,
    EmbeddingRequest,
    EmbeddingResponse,
)
from app.retrieval.cache import CachedRetrievalRank
from app.retrieval.contracts import (
    RetrievalAccessSnapshot,
    RetrievalHit,
    RetrievalScoreState,
    access_snapshot_fingerprint,
)
from app.retrieval.question_rewriter import RequestedFacet, ResolvedQuestion
from app.retrieval.rerank import RerankItem, RerankOutput, StructuredReranker
from app.retrieval.rounds import (
    ProductionEvidenceRoundRetriever,
    RetrievalExecutionContext,
    RetrievalRoundUnavailable,
)
from app.retrieval.sql import (
    HybridSearchResult,
    RetrievalCandidate,
    RetrievalMaterialIdentity,
    RevalidatedRetrievalMaterial,
    StaleRetrievalGeneration,
    StaleRetrievalSnapshot,
)
from app.retrieval.sufficiency import EvidenceReference
from app.sessions.qa_context import ConfirmedConstraint, ConstraintKind

NOW = datetime(2026, 7, 31, 1, tzinfo=UTC)
REQUEST_ID = UUID("00000000-0000-4900-8000-000000000001")
TASK_ID = UUID("00000000-0000-4900-8000-000000000002")
USER_ID = UUID("00000000-0000-4900-8000-000000000003")
RESOURCE_ID = UUID("00000000-0000-4900-8000-000000000004")
SOURCE_ID = UUID("00000000-0000-4900-8000-000000000005")
CHUNK_ID = UUID("00000000-0000-4900-8000-000000000006")


def test_retrieval_hit_score_state_distinguishes_ranked_from_revalidated() -> None:
    common = {
        "chunk_id": CHUNK_ID,
        "source_id": SOURCE_ID,
        "resource_id": RESOURCE_ID,
        "text": "Approved revenue is USD 1,200.",
        "source_locator": "docx://launch/block-1",
        "event_time": NOW,
        "captured_at": NOW,
        "source_tier": SourceTier.T1,
    }

    ranked = RetrievalHit(
        **common,
        lexical_score=0.9,
        vector_score=0.8,
        rerank_score=1.0,
    )
    revalidated = RetrievalHit(
        **common,
        score_state=RetrievalScoreState.REVALIDATED,
        lexical_score=None,
        vector_score=None,
        rerank_score=None,
    )

    assert ranked.score_state is RetrievalScoreState.RANKED
    assert revalidated.score_state is RetrievalScoreState.REVALIDATED
    for invalid in (
        {**common, "lexical_score": None, "vector_score": 0.8, "rerank_score": 1.0},
        {
            **common,
            "score_state": "revalidated",
            "lexical_score": 0.9,
            "vector_score": None,
            "rerank_score": None,
        },
    ):
        with pytest.raises(ValidationError, match="score"):
            RetrievalHit.model_validate(invalid)


class RecordingEmbeddingGateway:
    def __init__(self) -> None:
        self.requests: list[EmbeddingRequest] = []

    async def embed(self, request: EmbeddingRequest) -> EmbeddingResponse:
        self.requests.append(request)
        return EmbeddingResponse(
            request_id=request.request_id,
            model_name=request.model_name,
            dimensions=3,
            vectors=((1.0, 0.0, 0.0),),
            input_tokens=3,
            cost_usd=Decimal("0.001"),
        )


class RecordingHybridRetriever:
    def __init__(self) -> None:
        self.queries: list[str] = []

    async def current_generation(self, snapshot: RetrievalAccessSnapshot) -> int:
        return 17

    async def search(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        query: str,
        query_embedding: tuple[float, ...],
        embedding_model: str,
        embedding_dimensions: int,
    ) -> HybridSearchResult:
        self.queries.append(query)
        candidate = RetrievalCandidate(
            chunk_id=CHUNK_ID,
            source_id=SOURCE_ID,
            resource_id=RESOURCE_ID,
            text="Approved revenue is USD 1,200.",
            source_locator="docx://launch/block-1",
            event_time=NOW,
            captured_at=NOW,
            source_tier=SourceTier.T1,
            lexical_score=0.9,
            vector_score=0.8,
        )
        return HybridSearchResult(
            lexical=(candidate,),
            vector=(candidate,),
            index_generation=17,
        )

    async def reload(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        identities: tuple[RetrievalMaterialIdentity, ...],
        expected_generation: int | None = None,
    ) -> tuple[RevalidatedRetrievalMaterial, ...]:
        raise AssertionError("retrieve must not use the revalidation path")


class RevalidatingHybridRetriever(RecordingHybridRetriever):
    def __init__(self) -> None:
        super().__init__()
        self.identities: tuple[RetrievalMaterialIdentity, ...] = ()

    async def reload(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        identities: tuple[RetrievalMaterialIdentity, ...],
        expected_generation: int | None = None,
    ) -> tuple[RevalidatedRetrievalMaterial, ...]:
        self.identities = identities
        return (
            RevalidatedRetrievalMaterial(
                chunk_id=CHUNK_ID,
                source_id=SOURCE_ID,
                resource_id=RESOURCE_ID,
                text="Current approved revenue is USD 1,350.",
                source_locator="docx://launch/current-block-1",
                event_time=NOW,
                captured_at=NOW,
                source_tier=SourceTier.T1,
            ),
        )


class FailingRevalidationHybridRetriever(RecordingHybridRetriever):
    def __init__(self, error: Exception) -> None:
        super().__init__()
        self._error = error

    async def reload(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        identities: tuple[RetrievalMaterialIdentity, ...],
        expected_generation: int | None = None,
    ) -> tuple[RevalidatedRetrievalMaterial, ...]:
        raise self._error


class ChangingGenerationHybridRetriever(RecordingHybridRetriever):
    async def reload(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        identities: tuple[RetrievalMaterialIdentity, ...],
        expected_generation: int | None = None,
    ) -> tuple[RevalidatedRetrievalMaterial, ...]:
        raise StaleRetrievalGeneration


class FailingGenerationHybridRetriever(RecordingHybridRetriever):
    def __init__(self, error: Exception) -> None:
        super().__init__()
        self._error = error

    async def current_generation(self, snapshot: RetrievalAccessSnapshot) -> int:
        raise self._error


class SelectingGateway:
    def __init__(self) -> None:
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[RerankOutput],
    ) -> RerankOutput:
        self.requests.append(request)
        prompt = __import__("json").loads(request.prompt.get_secret_value())
        return output_type(
            items=(
                RerankItem(
                    chunk_id=UUID(prompt["candidates"][0]["chunk_id"]),
                    score=1.0,
                ),
            )
        )


class EmptyRecordingCache:
    def __init__(self) -> None:
        self.reads: list[object] = []
        self.writes: list[tuple[object, tuple[object, ...]]] = []

    async def get(self, context: object) -> None:
        self.reads.append(context)
        return None

    async def put(self, context: object, hits: tuple[object, ...]) -> None:
        self.writes.append((context, hits))


class RankOnlyCache(EmptyRecordingCache):
    async def get(self, context: object) -> tuple[CachedRetrievalRank, ...]:
        self.reads.append(context)
        return (
            CachedRetrievalRank(
                chunk_id=CHUNK_ID,
                source_id=SOURCE_ID,
                resource_id=RESOURCE_ID,
                lexical_score=0.9,
                vector_score=0.8,
                rerank_score=1.0,
            ),
        )


def _snapshot() -> RetrievalAccessSnapshot:
    allowed = frozenset({RESOURCE_ID})
    return RetrievalAccessSnapshot(
        snapshot_id=UUID("00000000-0000-4900-8000-000000000007"),
        tenant_key="tenant-rounds",
        user_id=USER_ID,
        acl_epoch=4,
        allowed_resource_ids=allowed,
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint(allowed),
    )


def _question() -> ResolvedQuestion:
    return ResolvedQuestion(
        original_question="Assess the enterprise launch",
        normalized_question="MODEL TEXT MUST NOT DEFINE RETRIEVAL SCOPE",
        constraints=(
            ConfirmedConstraint(kind=ConstraintKind.MARKET, value="US"),
        ),
        requested_facets=(
            RequestedFacet(
                facet_id="positioning",
                description="approved positioning evidence",
            ),
            RequestedFacet(
                facet_id="revenue",
                description="approved revenue evidence",
                requires_numeric=True,
            ),
        ),
        retrieval_query="must-not-be-used-as-a-label-aware-query",
    )


def _execution() -> RetrievalExecutionContext:
    return RetrievalExecutionContext(
        request_id=REQUEST_ID,
        task_id=TASK_ID,
        tenant_key="tenant-rounds",
        model_name="approved-model-v1",
        credential_id=UUID("00000000-0000-4900-8000-000000000008"),
        budget=ModelBudget(
            max_input_tokens=4_000,
            max_output_tokens=500,
            max_cost_usd=Decimal("0.25"),
            max_wall_seconds=20,
        ),
    )


@pytest.mark.asyncio
async def test_round_retriever_assigns_facets_only_after_each_facet_specific_rerank() -> None:
    embeddings = RecordingEmbeddingGateway()
    hybrid = RecordingHybridRetriever()
    model = SelectingGateway()
    cache = EmptyRecordingCache()
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=embeddings,
        hybrid_retriever=hybrid,
        reranker=StructuredReranker(model),
        cache=cache,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )

    items = await retriever.retrieve(
        snapshot=_snapshot(),
        execution=_execution(),
        question=_question(),
        facet_ids=("positioning", "revenue"),
        round_number=1,
    )

    assert len(items) == 1
    assert items[0].hit.chunk_id == CHUNK_ID
    assert items[0].supported_facets == ("positioning", "revenue")
    assert items[0].numeric_grounded is True
    assert items[0].citation_handle == uuid5(REQUEST_ID, f"evidence:{CHUNK_ID}")
    assert hybrid.queries == [
        "Assess the enterprise launch | approved positioning evidence | market: US",
        "Assess the enterprise launch | approved revenue evidence | market: US",
    ]
    assert all("must-not-be-used" not in query for query in hybrid.queries)
    assert all("golden" not in query.casefold() for query in hybrid.queries)
    assert len(embeddings.requests) == 2
    assert len(model.requests) == 2
    assert len(cache.writes) == 2


@pytest.mark.asyncio
async def test_round_retriever_rejects_unknown_or_duplicate_requested_facet_ids() -> None:
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=RecordingEmbeddingGateway(),
        hybrid_retriever=RecordingHybridRetriever(),
        reranker=StructuredReranker(SelectingGateway()),
        cache=EmptyRecordingCache(),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )

    for facet_ids in (("unknown",), ("revenue", "revenue")):
        with pytest.raises(ValueError, match="facet"):
            await retriever.retrieve(
                snapshot=_snapshot(),
                execution=_execution(),
                question=_question(),
                facet_ids=facet_ids,
                round_number=1,
            )


@pytest.mark.asyncio
async def test_cache_hit_reloads_current_postgres_material_before_evidence_use() -> None:
    embeddings = RecordingEmbeddingGateway()
    hybrid = RevalidatingHybridRetriever()
    model = SelectingGateway()
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=embeddings,
        hybrid_retriever=hybrid,
        reranker=StructuredReranker(model),
        cache=RankOnlyCache(),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )

    items = await retriever.retrieve(
        snapshot=_snapshot(),
        execution=_execution(),
        question=_question(),
        facet_ids=("revenue",),
        round_number=1,
    )

    assert hybrid.identities == (
        RetrievalMaterialIdentity(
            chunk_id=CHUNK_ID,
            source_id=SOURCE_ID,
            resource_id=RESOURCE_ID,
        ),
    )
    assert items[0].hit.text == "Current approved revenue is USD 1,350."
    assert items[0].hit.source_locator == "docx://launch/current-block-1"
    assert items[0].hit.score_state is RetrievalScoreState.RANKED
    assert items[0].hit.rerank_score == 1.0
    assert embeddings.requests == []
    assert model.requests == []


@pytest.mark.asyncio
async def test_cache_hit_generation_change_forces_full_search_and_rerank() -> None:
    embeddings = RecordingEmbeddingGateway()
    hybrid = ChangingGenerationHybridRetriever()
    model = SelectingGateway()
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=embeddings,
        hybrid_retriever=hybrid,
        reranker=StructuredReranker(model),
        cache=RankOnlyCache(),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )

    items = await retriever.retrieve(
        snapshot=_snapshot(),
        execution=_execution(),
        question=_question(),
        facet_ids=("revenue",),
        round_number=1,
    )

    assert items[0].hit.text == "Approved revenue is USD 1,200."
    assert len(embeddings.requests) == 1
    assert len(model.requests) == 1
    assert hybrid.queries == [
        "Assess the enterprise launch | approved revenue evidence | market: US"
    ]


@pytest.mark.asyncio
async def test_round_revalidate_uses_exact_current_material_without_inventing_scores() -> None:
    hybrid = RevalidatingHybridRetriever()
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=RecordingEmbeddingGateway(),
        hybrid_retriever=hybrid,
        reranker=StructuredReranker(SelectingGateway()),
        cache=EmptyRecordingCache(),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )
    reference = EvidenceReference(
        citation_handle=uuid5(REQUEST_ID, f"evidence:{CHUNK_ID}"),
        chunk_id=CHUNK_ID,
        source_id=SOURCE_ID,
        resource_id=RESOURCE_ID,
        supported_facets=("revenue",),
    )

    items = await retriever.revalidate(
        snapshot=_snapshot(),
        execution=_execution(),
        question=_question(),
        references=(reference,),
        round_number=2,
    )

    assert hybrid.identities == (
        RetrievalMaterialIdentity(
            chunk_id=CHUNK_ID,
            source_id=SOURCE_ID,
            resource_id=RESOURCE_ID,
        ),
    )
    assert len(items) == 1
    assert items[0].citation_handle == reference.citation_handle
    assert items[0].hit.text == "Current approved revenue is USD 1,350."
    assert items[0].hit.source_locator == "docx://launch/current-block-1"
    assert items[0].hit.score_state is RetrievalScoreState.REVALIDATED
    assert items[0].hit.lexical_score is None
    assert items[0].hit.vector_score is None
    assert items[0].hit.rerank_score is None
    assert items[0].numeric_grounded is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("database_error", "safe_error_code"),
    [
        (StaleRetrievalSnapshot("STALE_ACL_EPOCH"), "STALE_ACL_EPOCH"),
        (SQLAlchemyError("database unavailable"), "RETRIEVAL_DATABASE_UNAVAILABLE"),
    ],
)
async def test_round_revalidate_maps_database_failures_to_safe_errors(
    database_error: Exception,
    safe_error_code: str,
) -> None:
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=RecordingEmbeddingGateway(),
        hybrid_retriever=FailingRevalidationHybridRetriever(database_error),
        reranker=StructuredReranker(SelectingGateway()),
        cache=EmptyRecordingCache(),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )
    reference = EvidenceReference(
        citation_handle=uuid5(REQUEST_ID, f"evidence:{CHUNK_ID}"),
        chunk_id=CHUNK_ID,
        source_id=SOURCE_ID,
        resource_id=RESOURCE_ID,
        supported_facets=("revenue",),
    )

    with pytest.raises(RetrievalRoundUnavailable) as captured:
        await retriever.revalidate(
            snapshot=_snapshot(),
            execution=_execution(),
            question=_question(),
            references=(reference,),
            round_number=2,
        )

    assert captured.value.safe_error_code == safe_error_code


@pytest.mark.asyncio
async def test_round_retrieve_maps_stale_snapshot_to_a_safe_error() -> None:
    retriever = ProductionEvidenceRoundRetriever(
        embedding_gateway=RecordingEmbeddingGateway(),
        hybrid_retriever=FailingGenerationHybridRetriever(
            StaleRetrievalSnapshot("STALE_ACL_EPOCH")
        ),
        reranker=StructuredReranker(SelectingGateway()),
        cache=EmptyRecordingCache(),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        embedding_budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("0.10"),
            max_wall_seconds=10,
        ),
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_template_version="rerank@1",
    )

    with pytest.raises(RetrievalRoundUnavailable) as captured:
        await retriever.retrieve(
            snapshot=_snapshot(),
            execution=_execution(),
            question=_question(),
            facet_ids=("revenue",),
            round_number=1,
        )

    assert captured.value.safe_error_code == "STALE_ACL_EPOCH"

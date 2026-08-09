from datetime import UTC, datetime
from uuid import UUID

import pytest

from app.connectors.contracts import SourceTier
from app.retrieval.contracts import (
    RetrievalAccessSnapshot,
    access_snapshot_fingerprint,
)
from app.retrieval.rrf import fuse_ranked_candidates
from app.retrieval.sql import RetrievalCandidate, build_retrieval_cache_key


def _candidate(index: int, *, lexical: float = 0.0, vector: float = 0.0) -> RetrievalCandidate:
    return RetrievalCandidate(
        chunk_id=UUID(f"00000000-0000-4000-8000-{index:012d}"),
        source_id=UUID(f"00000000-0000-4001-8000-{index:012d}"),
        resource_id=UUID(f"00000000-0000-4002-8000-{index:012d}"),
        text=f"candidate-{index}",
        source_locator=f"docx://candidate-{index}",
        event_time=None,
        captured_at=datetime(2026, 7, 30, 18, tzinfo=UTC),
        source_tier=SourceTier.T1,
        lexical_score=lexical,
        vector_score=vector,
    )


def test_rrf_uses_one_based_k60_ranks_and_stable_tie_breaks() -> None:
    first = _candidate(1, lexical=9.0)
    shared_lexical = _candidate(2, lexical=8.0)
    shared_vector = shared_lexical.model_copy(update={"vector_score": 0.95})
    third = _candidate(3, vector=0.90)

    fused = fuse_ranked_candidates(
        lexical=(first, shared_lexical),
        vector=(shared_vector, third),
    )

    assert [item.chunk_id for item in fused] == [
        shared_lexical.chunk_id,
        first.chunk_id,
        third.chunk_id,
    ]
    assert fused[0].rrf_score == pytest.approx((1 / 62) + (1 / 61))
    assert fused[0].lexical_rank == 2
    assert fused[0].vector_rank == 1
    assert fused[1].rrf_score == pytest.approx(1 / 61)
    assert fused[2].rrf_score == pytest.approx(1 / 62)


def test_rrf_rejects_duplicate_branch_ids_and_limits_to_stable_top_30() -> None:
    candidates = tuple(_candidate(index, lexical=100 - index) for index in range(1, 36))

    fused = fuse_ranked_candidates(lexical=candidates, vector=())

    assert len(fused) == 30
    assert [item.chunk_id for item in fused] == [item.chunk_id for item in candidates[:30]]
    with pytest.raises(ValueError, match="duplicate chunk"):
        fuse_ranked_candidates(lexical=(candidates[0], candidates[0]), vector=())


def test_cache_key_is_user_snapshot_index_model_query_and_policy_scoped() -> None:
    resource_id = UUID("00000000-0000-4002-8000-000000000001")
    first = RetrievalAccessSnapshot(
        snapshot_id=UUID("00000000-0000-4003-8000-000000000001"),
        tenant_key="tenant-a",
        user_id=UUID("00000000-0000-4004-8000-000000000001"),
        acl_epoch=7,
        allowed_resource_ids=frozenset({resource_id}),
        checked_at=datetime(2026, 7, 30, 18, tzinfo=UTC),
        fingerprint=access_snapshot_fingerprint({resource_id}),
    )
    second_user = first.model_copy(
        update={"user_id": UUID("00000000-0000-4004-8000-000000000002")}
    )

    base = build_retrieval_cache_key(
        snapshot=first,
        index_generation=11,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="Confidential launch plan",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    changed_user = build_retrieval_cache_key(
        snapshot=second_user,
        index_generation=11,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="Confidential launch plan",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    changed_generation = build_retrieval_cache_key(
        snapshot=first,
        index_generation=12,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="Confidential launch plan",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    changed_reranker_model = build_retrieval_cache_key(
        snapshot=first,
        index_generation=11,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="Confidential launch plan",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v2",
        reranker_template_version="rerank@1",
    )

    assert base.startswith("retrieval:v1:")
    assert base != changed_user
    assert base != changed_generation
    assert base != changed_reranker_model
    assert "Confidential" not in base

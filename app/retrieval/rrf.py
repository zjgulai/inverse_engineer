from __future__ import annotations

from collections.abc import Sequence

from pydantic import Field

from app.retrieval.sql import RetrievalCandidate


class FusedCandidate(RetrievalCandidate):
    lexical_rank: int | None = Field(default=None, ge=1)
    vector_rank: int | None = Field(default=None, ge=1)
    rrf_score: float = Field(gt=0, allow_inf_nan=False)


def _by_id(
    candidates: Sequence[RetrievalCandidate],
    *,
    branch: str,
) -> dict[object, tuple[int, RetrievalCandidate]]:
    result: dict[object, tuple[int, RetrievalCandidate]] = {}
    for rank, candidate in enumerate(candidates, start=1):
        if candidate.chunk_id in result:
            raise ValueError(f"duplicate chunk in {branch} branch")
        result[candidate.chunk_id] = (rank, candidate)
    return result


def fuse_ranked_candidates(
    *,
    lexical: Sequence[RetrievalCandidate],
    vector: Sequence[RetrievalCandidate],
    k: int = 60,
    limit: int = 30,
) -> tuple[FusedCandidate, ...]:
    if k <= 0 or limit <= 0:
        raise ValueError("RRF k and limit must be positive")
    lexical_by_id = _by_id(lexical, branch="lexical")
    vector_by_id = _by_id(vector, branch="vector")
    fused: list[FusedCandidate] = []
    for chunk_id in lexical_by_id.keys() | vector_by_id.keys():
        lexical_entry = lexical_by_id.get(chunk_id)
        vector_entry = vector_by_id.get(chunk_id)
        lexical_rank, lexical_candidate = lexical_entry or (None, None)
        vector_rank, vector_candidate = vector_entry or (None, None)
        base = lexical_candidate or vector_candidate
        assert base is not None
        if lexical_candidate is not None and vector_candidate is not None:
            lexical_identity = lexical_candidate.model_dump(
                exclude={"lexical_score", "vector_score"}
            )
            vector_identity = vector_candidate.model_dump(
                exclude={"lexical_score", "vector_score"}
            )
            if lexical_identity != vector_identity:
                raise ValueError("cross-branch candidate identity mismatch")
        score = 0.0
        if lexical_rank is not None:
            score += 1 / (k + lexical_rank)
        if vector_rank is not None:
            score += 1 / (k + vector_rank)
        fused.append(
            FusedCandidate(
                **base.model_dump(exclude={"lexical_score", "vector_score"}),
                lexical_score=(
                    lexical_candidate.lexical_score
                    if lexical_candidate is not None
                    else 0.0
                ),
                vector_score=(
                    vector_candidate.vector_score
                    if vector_candidate is not None
                    else 0.0
                ),
                lexical_rank=lexical_rank,
                vector_rank=vector_rank,
                rrf_score=score,
            )
        )
    fused.sort(key=lambda candidate: (-candidate.rrf_score, str(candidate.chunk_id)))
    return tuple(fused[:limit])

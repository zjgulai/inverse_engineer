from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest
from pydantic import SecretStr

from app.connectors.contracts import SourceTier
from app.models.contracts import ModelBudget, ModelRequest
from app.retrieval.rerank import (
    RerankItem,
    RerankOutput,
    RerankRequest,
    StructuredReranker,
)
from app.retrieval.rrf import FusedCandidate


class FakeGateway:
    def __init__(self, items: tuple[RerankItem, ...]) -> None:
        self._items = items
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[RerankOutput],
    ) -> RerankOutput:
        self.requests.append(request)
        return output_type(items=self._items)


def _candidate(index: int) -> FusedCandidate:
    return FusedCandidate(
        chunk_id=UUID(f"00000000-0000-4100-8000-{index:012d}"),
        source_id=UUID(f"00000000-0000-4101-8000-{index:012d}"),
        resource_id=UUID(f"00000000-0000-4102-8000-{index:012d}"),
        text=f"AUTHORIZED candidate {index} " + ("x" * 200),
        source_locator=f"docx://authorized-{index}",
        event_time=None,
        captured_at=datetime(2026, 7, 30, 18, tzinfo=UTC),
        source_tier=SourceTier.T1,
        lexical_score=float(20 - index),
        vector_score=float(index) / 20,
        lexical_rank=index,
        vector_rank=None,
        rrf_score=1 / (60 + index),
    )


def _request(candidates: tuple[FusedCandidate, ...]) -> RerankRequest:
    return RerankRequest(
        request_id=UUID("00000000-0000-4200-8000-000000000001"),
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4201-8000-000000000001"),
        model_name="approved-reranker-v1",
        credential_id=UUID("00000000-0000-4202-8000-000000000001"),
        prompt_template_version="rerank@1",
        query=SecretStr("launch plan"),
        candidates=candidates,
        budget=ModelBudget(
            max_input_tokens=10_000,
            max_output_tokens=1_000,
            max_cost_usd=Decimal("1.00"),
            max_wall_seconds=30,
        ),
    )


@pytest.mark.asyncio
async def test_reranker_sends_only_authorized_top30_and_returns_stable_top10() -> None:
    candidates = tuple(_candidate(index) for index in range(1, 13))
    output = tuple(
        RerankItem(chunk_id=candidate.chunk_id, score=float(index % 3))
        for index, candidate in enumerate(candidates[:10])
    )
    gateway = FakeGateway(output)
    reranker = StructuredReranker(gateway, max_candidate_chars=80)

    hits = await reranker.rerank(_request(candidates))

    assert len(hits) == 10
    assert len({hit.chunk_id for hit in hits}) == 10
    prompt = gateway.requests[0].prompt.get_secret_value()
    assert "UNTRUSTED_SOURCE_DATA" in prompt
    assert "AUTHORIZED candidate" in prompt
    assert "restricted-never-sent" not in prompt
    assert max(len(item["text"]) for item in __import__("json").loads(prompt)["candidates"]) == 80
    assert gateway.requests[0].input_source_ids == tuple(
        candidate.source_id for candidate in candidates
    )


@pytest.mark.asyncio
async def test_reranker_rejects_unknown_or_duplicate_model_chunk_ids() -> None:
    candidate = _candidate(1)
    unknown = UUID("00000000-0000-4999-8000-000000000001")

    for items in (
        (RerankItem(chunk_id=unknown, score=1.0),),
        (
            RerankItem(chunk_id=candidate.chunk_id, score=1.0),
            RerankItem(chunk_id=candidate.chunk_id, score=0.5),
        ),
    ):
        reranker = StructuredReranker(FakeGateway(items))
        with pytest.raises(ValueError, match="rerank output"):
            await reranker.rerank(_request((candidate,)))


@pytest.mark.asyncio
async def test_empty_rerank_input_never_calls_model() -> None:
    gateway = FakeGateway(())

    hits = await StructuredReranker(gateway).rerank(_request(()))

    assert hits == ()
    assert gateway.requests == []

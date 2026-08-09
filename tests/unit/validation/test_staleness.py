from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from app.validation.staleness import (
    PostgresStalePropagator,
    PropagationResult,
    StalenessEvent,
)


def _make_session_mock(*, chunk_ids: list[str], claim_ids: set[str] | None = None) -> object:
    session = MagicMock()
    session.execute = AsyncMock()
    session.commit = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=None)

    chunk_rows = [(cid,) for cid in chunk_ids]
    session.execute.side_effect = _build_side_effect(chunk_rows, claim_ids)
    return session


def _build_side_effect(
    chunk_rows: list[tuple[str]],
    claim_ids: set[str] | None,
) -> object:
    async def side_effect(stmt: object, params: dict | None = None) -> MagicMock:
        stmt_text = str(stmt) if hasattr(stmt, "__str__") else ""
        result = MagicMock()
        if "UPDATE chunks" in stmt_text:
            result.fetchall.return_value = chunk_rows
        elif "UPDATE claim_evidence" in stmt_text:
            result.fetchall.return_value = [(cid,) for cid in (claim_ids or set())]
        elif "SELECT DISTINCT r.report_id" in stmt_text:
            if claim_ids:
                result.fetchall.return_value = [(uuid4(),), (uuid4(),)]
            else:
                result.fetchall.return_value = []
        else:
            result.fetchall.return_value = []
        return result

    return AsyncMock(side_effect=side_effect)


def _factory_with_session(session: MagicMock) -> MagicMock:
    return MagicMock(return_value=session)


@pytest.mark.asyncio
async def test_source_modified_stales_active_chunks() -> None:
    source_id = uuid4()
    session = _make_session_mock(chunk_ids=["chunk-a", "chunk-b", "chunk-c"])
    propagator = PostgresStalePropagator(_factory_with_session(session))

    result = await propagator.propagate(source_id, StalenessEvent.SOURCE_MODIFIED)

    assert result.source_id == source_id
    assert result.event is StalenessEvent.SOURCE_MODIFIED
    assert result.stale_chunk_count == 3
    assert session.commit.called


@pytest.mark.asyncio
async def test_source_deleted_cascades_to_chunks_claims_reports() -> None:
    source_id = uuid4()
    claim_a = str(uuid4())
    claim_b = str(uuid4())
    session = _make_session_mock(
        chunk_ids=["chunk-d", "chunk-e"],
        claim_ids={claim_a, claim_b},
    )
    propagator = PostgresStalePropagator(_factory_with_session(session))

    result = await propagator.propagate(source_id, StalenessEvent.SOURCE_DELETED)

    assert result.source_id == source_id
    assert result.event is StalenessEvent.SOURCE_DELETED
    assert result.stale_chunk_count == 2
    assert len(result.stale_claim_ids) == 2
    assert len(result.stale_report_ids) == 2


@pytest.mark.asyncio
async def test_no_active_chunks_returns_empty() -> None:
    source_id = uuid4()
    session = _make_session_mock(chunk_ids=[])
    propagator = PostgresStalePropagator(_factory_with_session(session))

    result = await propagator.propagate(source_id, StalenessEvent.REVISION_CHANGED)

    assert result.stale_chunk_count == 0
    assert result.stale_claim_ids == ()
    assert result.stale_report_ids == ()


@pytest.mark.asyncio
async def test_revision_changed_is_idempotent_for_stale_chunks() -> None:
    source_id = uuid4()
    session = _make_session_mock(chunk_ids=["chunk-f"], claim_ids={str(uuid4())})
    propagator = PostgresStalePropagator(_factory_with_session(session))

    result = await propagator.propagate(source_id, StalenessEvent.REVISION_CHANGED)
    assert result.stale_chunk_count == 1


def test_propagation_result_pydantic_roundtrip() -> None:
    cid = uuid4()
    rid = uuid4()
    result = PropagationResult(
        source_id=uuid4(),
        event=StalenessEvent.SOURCE_MODIFIED,
        stale_chunk_count=5,
        stale_claim_ids=(cid,),
        stale_report_ids=(rid,),
    )
    data = result.model_dump(mode="json")
    reloaded = PropagationResult.model_validate(data)
    assert reloaded.stale_chunk_count == 5
    assert reloaded.stale_claim_ids == (cid,)
    assert reloaded.stale_report_ids == (rid,)

from __future__ import annotations

from collections.abc import Callable
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field

from app.core.types import ContractModel


class StalenessEvent(StrEnum):
    SOURCE_MODIFIED = "source_modified"
    SOURCE_DELETED = "source_deleted"
    REVISION_CHANGED = "revision_changed"


class PropagationResult(ContractModel):
    source_id: UUID
    event: StalenessEvent
    stale_chunk_count: int = Field(ge=0)
    stale_claim_ids: tuple[UUID, ...] = ()
    stale_report_ids: tuple[UUID, ...] = ()


class StalePropagator(Protocol):
    """source 变更时将 staleness 级联传播到 Chunk → Claim → Report。"""

    async def propagate(
        self,
        source_id: UUID,
        event: StalenessEvent,
    ) -> PropagationResult: ...


class PostgresStalePropagator:
    """基于 PostgreSQL 的 staleness 级联传播器。

    source 变更 → 沿 source_hash 级联标记所有关联 Chunk 为 stale,
    再将被 stale Chunk 支持的 Claim 标记 stale,
    最后将相关 Report 版本标记 stale。
    """

    def __init__(self, session_factory: Callable[..., object]) -> None:
        self._session_factory = session_factory

    async def propagate(
        self,
        source_id: UUID,
        event: StalenessEvent,
    ) -> PropagationResult:

        from sqlalchemy import text

        async with self._session_factory() as session:  # type: ignore[attr-defined]
            chunk_result = await session.execute(
                text(
                    "UPDATE chunks SET status = 'stale' "
                    "WHERE source_revision_id IN ("
                    "  SELECT source_revision_id FROM source_revisions "
                    "  WHERE source_id = :source_id AND status = 'active'"
                    ") AND status = 'active' "
                    "RETURNING chunk_id"
                ),
                {"source_id": source_id},
            )
            stale_chunks = [row[0] for row in chunk_result.fetchall()]

            stale_claim_ids: tuple[UUID, ...] = ()
            stale_report_ids: tuple[UUID, ...] = ()

            if stale_chunks:
                claim_result = await session.execute(
                    text(
                        "UPDATE claim_evidence "
                        "SET evidence_valid = false "
                        "WHERE chunk_id = ANY(:chunk_ids) AND evidence_valid = true "
                        "RETURNING claim_id"
                    ),
                    {"chunk_ids": stale_chunks},
                )
                affected_claims = {row[0] for row in claim_result.fetchall()}
                if affected_claims:
                    await session.execute(
                        text(
                            "UPDATE claims SET validation_state = 'stale' "
                            "WHERE claim_id = ANY(:claim_ids) "
                            "AND validation_state NOT IN ('rejected', 'stale')"
                        ),
                        {"claim_ids": list(affected_claims)},
                    )
                    report_result = await session.execute(
                        text(
                            "SELECT DISTINCT r.report_id FROM reports r "
                            "JOIN report_bundle_claims rbc ON rbc.report_id = r.report_id "
                            "WHERE rbc.claim_id = ANY(:claim_ids) "
                            "AND r.deleted_at IS NULL"
                        ),
                        {"claim_ids": list(affected_claims)},
                    )
                    affected_reports = {row[0] for row in report_result.fetchall()}
                    if affected_reports:
                        await session.execute(
                            text(
                                "UPDATE report_versions "
                                "SET report_status = 'stale' "
                                "WHERE report_id = ANY(:report_ids) "
                                "AND report_status NOT IN ('superseded', 'stale')"
                            ),
                            {"report_ids": list(affected_reports)},
                        )
                    stale_claim_ids = tuple(affected_claims)
                    stale_report_ids = tuple(affected_reports)

            await session.commit()

        return PropagationResult(
            source_id=source_id,
            event=event,
            stale_chunk_count=len(stale_chunks),
            stale_claim_ids=stale_claim_ids,
            stale_report_ids=stale_report_ids,
        )

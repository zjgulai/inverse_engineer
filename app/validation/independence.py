"""Root-source independence checker.

Determines whether evidence supporting a claim comes from truly
independent sources by tracing each source to its unique root.
10 reposts = 1 root.  Filing + articles quoting it ≠ independent.
GDELT never roots evidence.  Unknown root ≠ independent.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel
from app.db.models.evidence import ClaimEvidence, Source


class IndependenceLevel(StrEnum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    INSUFFICIENT = "insufficient"


class IndependenceResult(ContractModel):
    claim_id: UUID
    level: IndependenceLevel
    distinct_root_count: int
    root_source_ids: frozenset[UUID] = Field(default_factory=frozenset)
    total_evidence_count: int = 0
    detail: str = ""


class RootSourceSet:
    def __init__(self, root_ids: frozenset[UUID]) -> None:
        self._roots = root_ids

    @property
    def count(self) -> int:
        return len(self._roots)

    @property
    def roots(self) -> frozenset[UUID]:
        return self._roots

    def __repr__(self) -> str:
        return f"RootSourceSet(count={self.count}, roots={self._roots})"


class IndependenceCheck(Protocol):
    async def check_independence(
        self, claim_id: UUID, evidence_ids: frozenset[UUID]
    ) -> IndependenceResult: ...


class PostgresIndependenceChecker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def check_independence(
        self, claim_id: UUID, evidence_ids: frozenset[UUID]
    ) -> IndependenceResult:
        if not evidence_ids:
            return IndependenceResult(
                claim_id=claim_id,
                level=IndependenceLevel.INSUFFICIENT,
                distinct_root_count=0,
                detail="no evidence provided",
            )

        async with self._session_factory() as session:
            roots = await self._collect_distinct_roots(session, claim_id)

        root_count = len(roots)
        if root_count >= 2:
            return IndependenceResult(
                claim_id=claim_id,
                level=IndependenceLevel.HIGH,
                distinct_root_count=root_count,
                root_source_ids=roots,
                total_evidence_count=len(evidence_ids),
                detail=f"{root_count} distinct independent roots",
            )
        if root_count == 1:
            return IndependenceResult(
                claim_id=claim_id,
                level=IndependenceLevel.MEDIUM,
                distinct_root_count=1,
                root_source_ids=roots,
                total_evidence_count=len(evidence_ids),
                detail="single independent root found",
            )
        return IndependenceResult(
            claim_id=claim_id,
            level=IndependenceLevel.LOW,
            distinct_root_count=0,
            total_evidence_count=len(evidence_ids),
            detail="no independent roots; evidence may share a root or be non-rootable",
        )

    async def _collect_distinct_roots(
        self, session: AsyncSession, claim_id: UUID
    ) -> frozenset[UUID]:
        rows = (
            await session.execute(
                select(ClaimEvidence.root_source_id, Source.connector_name)
                .join(
                    Source,
                    (Source.tenant_key == ClaimEvidence.tenant_key)
                    & (Source.source_id == ClaimEvidence.root_source_id),
                    isouter=True,
                )
                .where(ClaimEvidence.claim_id == claim_id)
            )
        ).all()

        roots: set[UUID] = set()
        for root_id, connector_name in rows:
            if self._is_valid_independent_root(root_id, connector_name):
                roots.add(root_id)
        return frozenset(roots)

    @staticmethod
    def _is_valid_independent_root(
        root_id: UUID, connector_name: str | None
    ) -> bool:
        if connector_name is None:
            return False
        prefix = (
            connector_name.lower().split("_")[0]
            if "_" in connector_name
            else connector_name.lower()
        )
        if prefix == "gdeltevent":
            return False
        return True

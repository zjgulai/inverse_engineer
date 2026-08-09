"""Source lineage — tracking canonical-to-derived relationships across sources.

Every source has exactly one root.  Lineage is traced through
CANONICAL / REDIRECT / CITE / SYNDICATE / MIRROR / DERIVED edges
to that unique root.  Certain source classes cannot serve as root:
GDELT events never root evidence; unknown roots are not independent.
SEC root = accession; social root = platform/account/content_id.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel
from app.db.models.evidence import Source


class SourceLineageRelation(StrEnum):
    CANONICAL = "canonical"
    REDIRECT = "redirect"
    CITE = "cite"
    SYNDICATE = "syndicate"
    MIRROR = "mirror"
    DERIVED = "derived"


class SourceLineageRecord(ContractModel):
    from_source_id: UUID
    to_source_id: UUID
    relation: SourceLineageRelation
    root_source_id: UUID


class LineageStore(Protocol):
    async def get_root_source_id(self, source_id: UUID) -> UUID: ...


_NON_ROOT_CONNECTOR_PREFIXES: frozenset[str] = frozenset({"gdeltevent"})


class PostgresLineageStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def get_root_source_id(self, source_id: UUID) -> UUID:
        async with self._session_factory() as session:
            return await self._resolve_root(session, source_id)

    async def _resolve_root(
        self, session: AsyncSession, source_id: UUID
    ) -> UUID:
        visited: set[UUID] = set()
        current = source_id
        while current not in visited:
            visited.add(current)
            source = await session.scalar(
                select(Source).where(Source.source_id == current)
            )
            if source is None:
                return current
            if source.root_source_id is not None and source.root_source_id != current:
                current = source.root_source_id
                continue
            return current
        return source_id

    def is_independent_root(self, source_id: UUID, connector_name: str) -> bool:
        prefix = (
            connector_name.lower().split("_")[0]
            if "_" in connector_name
            else connector_name.lower()
        )
        if prefix in _NON_ROOT_CONNECTOR_PREFIXES:
            return False
        return True

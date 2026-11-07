"""Tenant-scoped, exact-Evidence root-source independence checks."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field
from sqlalchemy import and_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.connectors.contracts import ConnectorKind
from app.core.types import ContractModel
from app.db.models.evidence import (
    Chunk,
    Claim,
    ClaimEvidence,
    Source,
    SourceRevision,
    SourceSyncState,
)

_INDEPENDENT_CONNECTORS = frozenset(
    {
        ConnectorKind.FEISHU_WIKI.value,
        ConnectorKind.FEISHU_DOCX.value,
        ConnectorKind.FEISHU_BITABLE.value,
        ConnectorKind.FEISHU_SHEETS.value,
        ConnectorKind.WEB_PAGE.value,
        ConnectorKind.OFFICIAL_FILING.value,
        ConnectorKind.PUBLIC_SOCIAL.value,
    }
)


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
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
        evidence_ids: frozenset[UUID],
    ) -> IndependenceResult: ...


class PostgresIndependenceChecker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def check_independence(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
        evidence_ids: frozenset[UUID],
    ) -> IndependenceResult:
        if not evidence_ids:
            return self._result(claim_id, frozenset(), 0)

        async with self._session_factory() as session:
            roots, evidence_count = await self._collect_distinct_roots(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                claim_id=claim_id,
                evidence_ids=evidence_ids,
            )
        return self._result(claim_id, roots, evidence_count)

    @staticmethod
    def _result(
        claim_id: UUID,
        roots: frozenset[UUID],
        evidence_count: int,
    ) -> IndependenceResult:
        root_count = len(roots)
        if evidence_count == 0:
            level = IndependenceLevel.INSUFFICIENT
            detail = "no exact valid current evidence provided"
        elif root_count >= 2:
            level = IndependenceLevel.HIGH
            detail = f"{root_count} distinct independent roots"
        elif root_count == 1:
            level = IndependenceLevel.MEDIUM
            detail = "single independent root found"
        else:
            level = IndependenceLevel.LOW
            detail = "evidence has no eligible independent root"
        return IndependenceResult(
            claim_id=claim_id,
            level=level,
            distinct_root_count=root_count,
            root_source_ids=roots,
            total_evidence_count=evidence_count,
            detail=detail,
        )

    @classmethod
    async def _collect_distinct_roots(
        cls,
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
        evidence_ids: frozenset[UUID],
    ) -> tuple[frozenset[UUID], int]:
        material_source = aliased(Source, name="material_source")
        root_source = aliased(Source, name="root_source")
        rows = (
            await session.execute(
                select(
                    ClaimEvidence.root_source_id.label("recorded_root_source_id"),
                    material_source.source_id.label("material_source_id"),
                    material_source.root_source_id.label("material_root_source_id"),
                    material_source.connector_name.label("material_connector_name"),
                    material_source.status.label("material_status"),
                    root_source.connector_name.label("root_connector_name"),
                    root_source.root_source_id.label("root_root_source_id"),
                    root_source.status.label("root_status"),
                )
                .select_from(ClaimEvidence)
                .join(
                    Claim,
                    and_(
                        Claim.tenant_key == ClaimEvidence.tenant_key,
                        Claim.claim_id == ClaimEvidence.claim_id,
                    ),
                )
                .join(
                    Chunk,
                    and_(
                        Chunk.tenant_key == ClaimEvidence.tenant_key,
                        Chunk.chunk_id == ClaimEvidence.chunk_id,
                    ),
                )
                .join(
                    SourceRevision,
                    and_(
                        SourceRevision.tenant_key == Chunk.tenant_key,
                        SourceRevision.source_revision_id == Chunk.source_revision_id,
                    ),
                )
                .join(
                    material_source,
                    and_(
                        material_source.tenant_key == SourceRevision.tenant_key,
                        material_source.source_id == SourceRevision.source_id,
                    ),
                )
                .join(
                    SourceSyncState,
                    and_(
                        SourceSyncState.tenant_key == material_source.tenant_key,
                        SourceSyncState.source_id == material_source.source_id,
                    ),
                )
                .join(
                    root_source,
                    and_(
                        root_source.tenant_key == ClaimEvidence.tenant_key,
                        root_source.source_id == ClaimEvidence.root_source_id,
                    ),
                )
                .where(
                    Claim.tenant_key == tenant_key,
                    Claim.task_id == task_id,
                    Claim.claim_id == claim_id,
                    ClaimEvidence.tenant_key == tenant_key,
                    ClaimEvidence.claim_id == claim_id,
                    ClaimEvidence.claim_evidence_id.in_(evidence_ids),
                    ClaimEvidence.relation == "supports",
                    ClaimEvidence.evidence_valid.is_(True),
                    ClaimEvidence.entailment_verified.is_(True),
                    Chunk.status == "active",
                    SourceRevision.status == "active",
                    material_source.status == "active",
                    SourceSyncState.sync_status == "succeeded",
                    SourceSyncState.current_source_revision_id
                    == Chunk.source_revision_id,
                )
                .order_by(ClaimEvidence.claim_evidence_id)
            )
        ).mappings().all()

        roots = {
            root_id
            for row in rows
            if (
                root_id := cls._validated_root_id(
                    material_source_id=row["material_source_id"],
                    material_root_source_id=row["material_root_source_id"],
                    recorded_root_source_id=row["recorded_root_source_id"],
                    material_connector_name=row["material_connector_name"],
                    material_status=row["material_status"],
                    root_connector_name=row["root_connector_name"],
                    root_root_source_id=row["root_root_source_id"],
                    root_status=row["root_status"],
                )
            )
            is not None
        }
        return frozenset(roots), len(rows)

    @classmethod
    def _validated_root_id(
        cls,
        *,
        material_source_id: UUID,
        material_root_source_id: UUID | None,
        recorded_root_source_id: UUID,
        material_connector_name: str | None,
        material_status: str,
        root_connector_name: str | None,
        root_root_source_id: UUID | None,
        root_status: str,
    ) -> UUID | None:
        expected_root_id = material_root_source_id or material_source_id
        if recorded_root_source_id != expected_root_id:
            return None
        if material_status != "active" or root_status != "active":
            return None
        if root_root_source_id is not None:
            return None
        if not cls._is_valid_independent_root(
            material_source_id,
            material_connector_name,
        ):
            return None
        if not cls._is_valid_independent_root(
            recorded_root_source_id,
            root_connector_name,
        ):
            return None
        return recorded_root_source_id

    @staticmethod
    def _is_valid_independent_root(
        root_id: UUID,
        connector_name: str | None,
    ) -> bool:
        return bool(root_id and connector_name in _INDEPENDENT_CONNECTORS)

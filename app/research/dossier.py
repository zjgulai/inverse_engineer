"""Research Dossier — final assembly of research output.

Produces a ResearchDossier summarizing the research task:
- PARTIAL: budget/deadline/source_failure WITH publishable validated evidence
- FAILED_FINAL: zero publishable Claim
- Duplicate reconciliation → return existing dossier

'insufficient' Claim → excluded from Executive Summary.
'contested' Claim → preserve both stances.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr
from app.db.models.evidence import Claim


class DossierStatus(StrEnum):
    PARTIAL = "partial"
    COMPLETE = "complete"
    FAILED_FINAL = "failed_final"


class DossierClaimSummary(ContractModel):
    claim_id: UUID
    statement: NonEmptyStr
    confidence: str
    validation_state: str
    is_contested: bool = False
    is_insufficient: bool = False


class ResearchDossier(ContractModel):
    dossier_id: UUID
    task_id: UUID
    task_status: DossierStatus
    executive_summary_claim_ids: tuple[UUID, ...]
    body_claim_ids: tuple[UUID, ...]
    excluded_claim_ids: tuple[UUID, ...]
    claim_summaries: tuple[DossierClaimSummary, ...]
    missing_sources: tuple[NonEmptyStr, ...]
    gaps: tuple[NonEmptyStr, ...]
    unresolved_contradictions: tuple[UUID, ...]
    budget_spent: str = "0"
    quality_score: str = "0"
    stop_reason: str = ""
    data_cutoff: str = ""
    created_at: str = ""


class DossierBuilder(Protocol):
    async def build(self, task_id: UUID) -> ResearchDossier: ...


class PostgresDossierBuilder:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def build(self, task_id: UUID) -> ResearchDossier:
        async with self._session_factory() as session:
            claims = (
                await session.execute(
                    select(Claim).where(Claim.task_id == task_id)
                )
            ).scalars().all()

            if not claims:
                return self._failed_final(task_id, "no claims produced")

            summaries: list[DossierClaimSummary] = []
            executive: list[UUID] = []
            body: list[UUID] = []
            excluded: list[UUID] = []

            for c in claims:
                summary = DossierClaimSummary(
                    claim_id=c.claim_id,
                    statement=c.statement,
                    confidence=c.confidence_level,
                    validation_state=c.validation_state,
                    is_contested=(c.validation_state == "contested"),
                    is_insufficient=(c.confidence_level == "insufficient"),
                )
                summaries.append(summary)

                if c.confidence_level == "insufficient":
                    excluded.append(c.claim_id)
                elif summary.is_contested:
                    body.append(c.claim_id)
                elif c.confidence_level == "high":
                    executive.append(c.claim_id)
                elif c.validation_state == "supported":
                    if c.confidence_level in ("high", "medium"):
                        executive.append(c.claim_id)
                    else:
                        body.append(c.claim_id)
                else:
                    body.append(c.claim_id)

            publishable = [c for c in claims if c.confidence_level != "insufficient"]

            if not publishable:
                return self._failed_final(task_id, "zero publishable claims")

            status = DossierStatus.COMPLETE if not excluded else DossierStatus.PARTIAL

            return ResearchDossier(
                dossier_id=task_id,
                task_id=task_id,
                task_status=status,
                executive_summary_claim_ids=tuple(executive),
                body_claim_ids=tuple(body),
                excluded_claim_ids=tuple(excluded),
                claim_summaries=tuple(summaries),
                missing_sources=(),
                gaps=(),
                unresolved_contradictions=(),
                stop_reason="evidence_sufficient",
            )

    @staticmethod
    def _failed_final(task_id: UUID, reason: str) -> ResearchDossier:
        return ResearchDossier(
            dossier_id=task_id,
            task_id=task_id,
            task_status=DossierStatus.FAILED_FINAL,
            executive_summary_claim_ids=(),
            body_claim_ids=(),
            excluded_claim_ids=(),
            claim_summaries=(),
            missing_sources=(),
            gaps=(),
            unresolved_contradictions=(),
            stop_reason=reason,
        )

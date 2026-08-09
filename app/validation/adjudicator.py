"""Claim Adjudicator — assigns confidence levels based on evidence strength.

High: reproducible calculation OR ≥ 2 truly independent T0-T2 roots, no conflict.
Medium: 1 T0-T2 + independent corroboration OR multiple T3/T4 consistent.
Low: single source / social sample / org signal / interpretation correlation.
Insufficient: source doesn't support / window mismatch / can't reproduce.

Contested → preserve both stances.  Insufficient → excluded from Executive Summary.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel
from app.db.models.evidence import Claim, ClaimEvidence, Source
from app.evidence.contracts import ValidationState


class AdjudicationConfidence(StrEnum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    INSUFFICIENT = "insufficient"


class AdjudicationResult(ContractModel):
    claim_id: UUID
    confidence: AdjudicationConfidence
    validation_state: str
    independent_roots: int = 0
    total_evidence: int = 0
    tier_distribution: dict[str, int] = Field(default_factory=dict)
    contested: bool = False
    detail: str = ""


class ClaimAdjudicator(Protocol):
    async def adjudicate(self, claim_id: UUID) -> AdjudicationResult: ...


class PostgresClaimAdjudicator:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def adjudicate(self, claim_id: UUID) -> AdjudicationResult:
        async with self._session_factory() as session:
            claim_row = await session.scalar(
                select(Claim).where(Claim.claim_id == claim_id)
            )
            if claim_row is None:
                return AdjudicationResult(
                    claim_id=claim_id,
                    confidence=AdjudicationConfidence.INSUFFICIENT,
                    validation_state=ValidationState.REJECTED,
                    detail="claim not found",
                )

            evidence_rows = (
                await session.execute(
                    select(
                        ClaimEvidence.relation,
                        ClaimEvidence.root_source_id,
                        Source.source_tier,
                    )
                    .join(
                        Source,
                        (Source.tenant_key == ClaimEvidence.tenant_key)
                        & (Source.source_id == ClaimEvidence.root_source_id),
                        isouter=True,
                    )
                    .where(ClaimEvidence.claim_id == claim_id)
                )
            ).all()

            return self._classify(claim_id, claim_row, list(evidence_rows))  # type: ignore[arg-type]

    @staticmethod
    def _classify(
        claim_id: UUID,
        claim: Claim,
        evidence_rows: list[tuple[str, UUID | None, str | None]],
    ) -> AdjudicationResult:
        if not evidence_rows:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.INSUFFICIENT,
                validation_state=ValidationState.REJECTED,
                detail="no evidence attached",
            )

        has_contradiction = any(
            rel == "contradicts" for rel, _unused, _unused2 in evidence_rows
        )
        supporting: list[tuple[str, UUID | None, str | None]] = [
            (_r, root, tier)
            for _r, root, tier in evidence_rows
            if _r == "supports"
        ]
        contradicting: list[tuple[str, UUID | None, str | None]] = [
            (_r, root, tier)
            for _r, root, tier in evidence_rows
            if _r == "contradicts"
        ]

        if has_contradiction and not supporting:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.INSUFFICIENT,
                validation_state=ValidationState.CONTESTED,
                contested=True,
                total_evidence=len(evidence_rows),
                detail="all evidence contradicts the claim",
            )

        roots: set[UUID] = set()
        tier_counts: dict[str, int] = {}
        for _rel, root_id, tier in supporting:
            if root_id is not None:
                roots.add(root_id)
            tier_counts[tier or "unknown"] = tier_counts.get(tier or "unknown", 0) + 1

        independent_roots = len(roots)
        distinct_t0_t2 = len({
            root_id
            for _rel, root_id, tier in supporting
            if tier in ("T0", "T1", "T2") and root_id is not None
        })

        if distinct_t0_t2 >= 2 and not contradicting:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.HIGH,
                validation_state=ValidationState.SUPPORTED,
                independent_roots=independent_roots,
                total_evidence=len(evidence_rows),
                tier_distribution=tier_counts,
                contested=bool(contradicting),
                detail="2+ independent T0-T2 roots without contradiction",
            )

        if claim.claim_type == "calculation" and claim.metric_definition_id is not None:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.HIGH,
                validation_state=ValidationState.SUPPORTED,
                independent_roots=independent_roots,
                total_evidence=len(evidence_rows),
                tier_distribution=tier_counts,
                contested=bool(contradicting),
                detail="reproducible calculation",
            )

        if distinct_t0_t2 == 1 and independent_roots >= 2:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.MEDIUM,
                validation_state=ValidationState.SUPPORTED,
                independent_roots=independent_roots,
                total_evidence=len(evidence_rows),
                tier_distribution=tier_counts,
                contested=bool(contradicting),
                detail="one T0-T2 with independent corroboration",
            )

        t3_t4_consistent = sum(
            1 for _rel, root_id, tier in supporting
            if tier in ("T3", "T4")
        )
        if t3_t4_consistent >= 2 and distinct_t0_t2 == 0:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.MEDIUM,
                validation_state=ValidationState.SUPPORTED,
                independent_roots=independent_roots,
                total_evidence=len(evidence_rows),
                tier_distribution=tier_counts,
                contested=bool(contradicting),
                detail="multiple T3/T4 sources consistent",
            )

        if independent_roots == 1:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.LOW,
                validation_state=ValidationState.SUPPORTED,
                independent_roots=1,
                total_evidence=len(evidence_rows),
                tier_distribution=tier_counts,
                contested=bool(contradicting),
                detail="single source or shared root",
            )

        return AdjudicationResult(
            claim_id=claim_id,
            confidence=AdjudicationConfidence.LOW,
            validation_state=(
            ValidationState.SUPPORTED if not contradicting
            else ValidationState.CONTESTED
        ),
            independent_roots=independent_roots,
            total_evidence=len(evidence_rows),
            tier_distribution=tier_counts,
            contested=bool(contradicting),
            detail="single social sample or org signal",
        )
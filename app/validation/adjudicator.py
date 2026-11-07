"""Tenant/task scoped Claim adjudication with atomic hash-chain audit."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Protocol, TypedDict
from uuid import UUID

from pydantic import Field
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.types import ContractModel
from app.db.models.evidence import (
    Chunk,
    Claim,
    ClaimEvidence,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.research import claim_contradictions
from app.db.models.runtime import ResearchTask
from app.evidence.contracts import ValidationState
from app.validation.independence import PostgresIndependenceChecker
from app.validation.metrics import verify_succeeded_metric_claim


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


class _ExactEvidenceRow(TypedDict):
    claim_evidence_id: UUID
    material_source_id: UUID
    relation: str
    root_source_id: UUID | None
    source_tier: str | None
    numeric_reproduced: bool | None
    material_root_source_id: UUID | None
    recorded_root_source_id: UUID
    evidence_valid: bool
    entailment_verified: bool


class ClaimAdjudicator(Protocol):
    async def adjudicate(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
    ) -> AdjudicationResult: ...


class PostgresClaimAdjudicator:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
    ) -> None:
        self._session_factory = session_factory
        self._audit_service = audit_service

    async def adjudicate(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
    ) -> AdjudicationResult:
        async with self._session_factory() as session, session.begin():
            claim = (
                await session.execute(
                    select(Claim)
                    .where(
                        Claim.tenant_key == tenant_key,
                        Claim.task_id == task_id,
                        Claim.claim_id == claim_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if claim is None:
                return AdjudicationResult(
                    claim_id=claim_id,
                    confidence=AdjudicationConfidence.INSUFFICIENT,
                    validation_state=ValidationState.REJECTED,
                    detail="claim unavailable in requested scope",
                )
            task = (
                await session.execute(
                    select(ResearchTask).where(
                        ResearchTask.tenant_key == tenant_key,
                        ResearchTask.task_id == task_id,
                    )
                )
            ).scalar_one()
            evidence_rows = await self._load_exact_evidence(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                claim_id=claim_id,
            )
            contradiction_ids = tuple(
                (
                    await session.scalars(
                        select(claim_contradictions.c.contradiction_id)
                        .where(
                            claim_contradictions.c.tenant_key == tenant_key,
                            claim_contradictions.c.task_id == task_id,
                            or_(
                                claim_contradictions.c.claim_id_a == claim_id,
                                claim_contradictions.c.claim_id_b == claim_id,
                            ),
                        )
                        .order_by(claim_contradictions.c.contradiction_id)
                    )
                ).all()
            )
            all_numeric_reproduced = self._all_numeric_evidence_reproduced(
                evidence_rows
            )
            calculation_replay = None
            if (
                claim.claim_type == "calculation"
                and claim.metric_definition_id is not None
            ):
                calculation_replay = await verify_succeeded_metric_claim(
                    session,
                    tenant_key=tenant_key,
                    task_id=task_id,
                    claim_id=claim_id,
                    metric_definition_id=claim.metric_definition_id,
                    model_run_id=claim.model_run_id,
                )
            classified_rows = [
                (row["relation"], row["root_source_id"], row["source_tier"])
                for row in evidence_rows
            ]
            result = self._classify(
                claim_id,
                claim,
                classified_rows,
                calculation_verified=calculation_replay is not None,
                all_numeric_reproduced=all_numeric_reproduced,
                has_unresolved_contradiction=bool(contradiction_ids),
            )
            await session.execute(
                update(Claim)
                .where(
                    Claim.tenant_key == tenant_key,
                    Claim.task_id == task_id,
                    Claim.claim_id == claim_id,
                )
                .values(
                    confidence_level=result.confidence.value,
                    validation_state=result.validation_state,
                )
            )
            occurred_at = await session.scalar(select(func.statement_timestamp()))
            assert isinstance(occurred_at, datetime)
            result_hash = self._result_hash(result)
            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=tenant_key,
                    correlation_id=task.correlation_id,
                    actor_principal_id=None,
                    action="claim.adjudicate",
                    object_type="claim",
                    object_id=str(claim_id),
                    task_id=task_id,
                    session_id=task.session_id,
                    model_run_id=claim.model_run_id,
                    prompt_template_version=None,
                    input_source_ids=self._audit_input_source_ids(evidence_rows),
                    parameters_summary_hash=self._audit_parameters_hash(
                        evidence_rows,
                        contradiction_ids,
                        (
                            calculation_replay.model_dump(mode="python")
                            if calculation_replay is not None
                            else None
                        ),
                    ),
                    result_hash=result_hash,
                    occurred_at=occurred_at,
                    outcome=AuditOutcome.SUCCESS,
                    safe_error_code=None,
                ),
            )
            return result

    @staticmethod
    def _all_numeric_evidence_reproduced(
        evidence_rows: list[_ExactEvidenceRow],
    ) -> bool:
        supporting_rows = [
            row for row in evidence_rows if row["relation"] == "supports"
        ]
        return bool(supporting_rows) and all(
            row["numeric_reproduced"] is True for row in supporting_rows
        )

    @staticmethod
    def _audit_input_source_ids(
        evidence_rows: list[_ExactEvidenceRow],
    ) -> tuple[UUID, ...]:
        return tuple(
            sorted(
                {row["material_source_id"] for row in evidence_rows},
                key=str,
            )
        )

    @staticmethod
    def _audit_parameters_hash(
        evidence_rows: list[_ExactEvidenceRow],
        contradiction_ids: tuple[UUID, ...],
        metric_replay: Mapping[str, object] | None = None,
    ) -> str:
        evidence_snapshot = [
            {
                "claim_evidence_id": str(row["claim_evidence_id"]),
                "material_source_id": str(row["material_source_id"]),
                "material_root_source_id": (
                    str(row["material_root_source_id"])
                    if row["material_root_source_id"] is not None
                    else None
                ),
                "recorded_root_source_id": str(row["recorded_root_source_id"]),
                "validated_root_source_id": (
                    str(row["root_source_id"])
                    if row["root_source_id"] is not None
                    else None
                ),
                "relation": row["relation"],
                "source_tier": row["source_tier"],
                "evidence_valid": row["evidence_valid"],
                "entailment_verified": row["entailment_verified"],
                "numeric_reproduced": row["numeric_reproduced"],
            }
            for row in sorted(evidence_rows, key=lambda value: str(value["claim_evidence_id"]))
        ]
        replay_snapshot = (
            {
                key: str(value) if isinstance(value, UUID) else value
                for key, value in sorted(metric_replay.items())
            }
            if metric_replay is not None
            else None
        )
        canonical = json.dumps(
            {
                "evidence": evidence_snapshot,
                "contradiction_ids": sorted(str(value) for value in contradiction_ids),
                "metric_replay": replay_snapshot,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @staticmethod
    def _result_hash(result: AdjudicationResult) -> str:
        canonical = json.dumps(
            result.model_dump(mode="json"),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @staticmethod
    async def _load_exact_evidence(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
    ) -> list[_ExactEvidenceRow]:
        material_source = aliased(Source, name="material_source")
        root_source = aliased(Source, name="root_source")
        rows = list(
            (
                await session.execute(
                    select(
                        ClaimEvidence.claim_evidence_id,
                        ClaimEvidence.relation,
                        ClaimEvidence.root_source_id,
                        ClaimEvidence.evidence_valid,
                        ClaimEvidence.entailment_verified,
                        ClaimEvidence.numeric_reproduced,
                        material_source.source_id.label("material_source_id"),
                        material_source.root_source_id.label("material_root_source_id"),
                        material_source.connector_name.label("material_connector_name"),
                        material_source.status.label("material_status"),
                        material_source.source_tier.label("material_source_tier"),
                        root_source.connector_name.label("root_connector_name"),
                        root_source.root_source_id.label("root_root_source_id"),
                        root_source.status.label("root_status"),
                        root_source.source_tier,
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
                            SourceRevision.source_revision_id
                            == Chunk.source_revision_id,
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
                    .with_for_update(
                        read=True,
                        of=(
                            ClaimEvidence,
                            Chunk,
                            SourceRevision,
                            material_source,
                            SourceSyncState,
                            root_source,
                        ),
                    )
                )
            ).mappings()
        )
        exact_rows: list[_ExactEvidenceRow] = []
        for row in rows:
            root_id = PostgresIndependenceChecker._validated_root_id(
                material_source_id=row["material_source_id"],
                material_root_source_id=row["material_root_source_id"],
                recorded_root_source_id=row["root_source_id"],
                material_connector_name=row["material_connector_name"],
                material_status=row["material_status"],
                root_connector_name=row["root_connector_name"],
                root_root_source_id=row["root_root_source_id"],
                root_status=row["root_status"],
            )
            root_tier = row["source_tier"]
            material_tier = row["material_source_tier"]
            exact_rows.append(
                {
                    "claim_evidence_id": row["claim_evidence_id"],
                    "material_source_id": row["material_source_id"],
                    "material_root_source_id": row["material_root_source_id"],
                    "recorded_root_source_id": row["root_source_id"],
                    "relation": str(row["relation"]),
                    "root_source_id": root_id,
                    "source_tier": (
                        root_tier if root_id is not None else material_tier
                    ),
                    "numeric_reproduced": row["numeric_reproduced"],
                    "evidence_valid": bool(row["evidence_valid"]),
                    "entailment_verified": bool(row["entailment_verified"]),
                }
            )
        return exact_rows

    @staticmethod
    def _classify(
        claim_id: UUID,
        claim: Claim,
        evidence_rows: list[tuple[str, UUID | None, str | None]],
        *,
        calculation_verified: bool = False,
        all_numeric_reproduced: bool = False,
        has_unresolved_contradiction: bool = False,
    ) -> AdjudicationResult:
        if not evidence_rows:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=AdjudicationConfidence.INSUFFICIENT,
                validation_state=ValidationState.REJECTED,
                detail="no exact valid current evidence attached",
            )

        supporting = [row for row in evidence_rows if row[0] == "supports"]
        contradicting = [row for row in evidence_rows if row[0] == "contradicts"]
        if contradicting or has_unresolved_contradiction:
            return AdjudicationResult(
                claim_id=claim_id,
                confidence=(
                    AdjudicationConfidence.MEDIUM
                    if supporting
                    else AdjudicationConfidence.INSUFFICIENT
                ),
                validation_state=ValidationState.CONTESTED,
                contested=True,
                total_evidence=len(evidence_rows),
                detail="valid evidence contains an unresolved contradiction",
            )

        roots = {root for _relation, root, _tier in supporting if root is not None}
        tier_counts: dict[str, int] = {}
        for _relation, _root, tier in supporting:
            key = tier or "unknown"
            tier_counts[key] = tier_counts.get(key, 0) + 1
        high_tier_roots = {
            root
            for _relation, root, tier in supporting
            if root is not None and tier in {"T0", "T1", "T2"}
        }
        common = {
            "claim_id": claim_id,
            "independent_roots": len(roots),
            "total_evidence": len(evidence_rows),
            "tier_distribution": tier_counts,
        }
        if claim.claim_type == "calculation":
            if calculation_verified and all_numeric_reproduced:
                return AdjudicationResult(
                    **common,
                    confidence=AdjudicationConfidence.HIGH,
                    validation_state=ValidationState.SUPPORTED,
                    detail="exact reproducible calculation",
                )
            return AdjudicationResult(
                **common,
                confidence=AdjudicationConfidence.INSUFFICIENT,
                validation_state=ValidationState.REJECTED,
                detail="calculation lacks exact reproducible persisted facts",
            )
        if len(high_tier_roots) >= 2:
            return AdjudicationResult(
                **common,
                confidence=AdjudicationConfidence.HIGH,
                validation_state=ValidationState.SUPPORTED,
                detail="2+ independent T0-T2 roots without contradiction",
            )
        if len(high_tier_roots) == 1 and len(roots) >= 2:
            return AdjudicationResult(
                **common,
                confidence=AdjudicationConfidence.MEDIUM,
                validation_state=ValidationState.SUPPORTED,
                detail="one T0-T2 root with independent corroboration",
            )
        lower_tier_roots = {
            root
            for _relation, root, tier in supporting
            if root is not None and tier in {"T3", "T4"}
        }
        if len(lower_tier_roots) >= 2:
            return AdjudicationResult(
                **common,
                confidence=AdjudicationConfidence.MEDIUM,
                validation_state=ValidationState.SUPPORTED,
                detail="multiple T3/T4 roots consistent",
            )
        return AdjudicationResult(
            **common,
            confidence=AdjudicationConfidence.LOW,
            validation_state=ValidationState.SUPPORTED,
            detail=("single source or shared root" if roots else "no eligible root"),
        )

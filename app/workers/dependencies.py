"""Read-only dependencies required to bind Worker output to exact Evidence."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Protocol, cast
from uuid import UUID

from sqlalchemy import and_, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr
from app.db.models.evidence import (
    ACLCheckEntry,
    ACLCheckRun,
    Chunk,
    Claim,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.research import (
    research_evidence_bundle_members,
    research_evidence_bundle_versions,
    research_worker_execution_specs,
    research_worker_runs,
    worker_output_commits,
)
from app.evidence.contracts import ClaimRecord

if TYPE_CHECKING:
    from app.workers.contracts import MetricRequest


class WorkerEvidenceMaterial(ContractModel):
    source_id: UUID
    root_source_id: UUID
    source_revision_id: UUID
    chunk_id: UUID
    resource_id: UUID | None
    source_locator: NonEmptyStr
    content_text: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime


class WorkerEvidenceReader(Protocol):
    async def load(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        evidence_bundle_version: int,
        allowed_source_ids: frozenset[UUID],
    ) -> tuple[WorkerEvidenceMaterial, ...]: ...


class PriorClaimReader(Protocol):
    async def load_validated(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        evidence_bundle_version: int,
        claim_ids: tuple[UUID, ...],
    ) -> tuple[ClaimRecord, ...]: ...


class VerifiedMembershipClaimReader(Protocol):
    async def load_verified_membership(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        approved_subquestion_id: UUID,
        evidence_bundle_version: int,
        claim_ids: tuple[UUID, ...],
    ) -> tuple[ClaimRecord, ...]: ...


class WorkerEvidenceReadError(RuntimeError):
    safe_error_code = "WORKER_EVIDENCE_READ_CONFLICT"

    def __init__(self, _detail: str) -> None:
        super().__init__(self.safe_error_code)


class PriorClaimReadError(RuntimeError):
    safe_error_code = "PRIOR_CLAIM_READ_CONFLICT"

    def __init__(self, _detail: str) -> None:
        super().__init__(self.safe_error_code)


class DatabaseWorkerEvidenceReader:
    """Reload only exact, still-current members of one persisted Bundle."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def load(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        evidence_bundle_version: int,
        allowed_source_ids: frozenset[UUID],
    ) -> tuple[WorkerEvidenceMaterial, ...]:
        try:
            async with self._session_factory.begin() as session:
                bundle_exists = await session.scalar(
                    select(research_evidence_bundle_versions.c.acl_snapshot_id)
                    .join(
                        ACLCheckRun,
                        and_(
                            ACLCheckRun.tenant_key
                            == research_evidence_bundle_versions.c.tenant_key,
                            ACLCheckRun.acl_check_run_id
                            == research_evidence_bundle_versions.c.acl_snapshot_id,
                        ),
                    )
                    .where(
                        research_evidence_bundle_versions.c.tenant_key == tenant_key,
                        research_evidence_bundle_versions.c.task_id == task_id,
                        research_evidence_bundle_versions.c.evidence_bundle_version
                        == evidence_bundle_version,
                        ACLCheckRun.status == "succeeded",
                    )
                )
                if bundle_exists is None:
                    raise WorkerEvidenceReadError("bundle is missing or unverified")

                member_coordinates = (
                    await session.execute(
                        select(
                            research_evidence_bundle_members.c.chunk_id,
                            research_evidence_bundle_members.c.source_id,
                        ).where(
                            research_evidence_bundle_members.c.tenant_key == tenant_key,
                            research_evidence_bundle_members.c.task_id == task_id,
                            research_evidence_bundle_members.c.evidence_bundle_version
                            == evidence_bundle_version,
                        )
                    )
                ).tuples().all()
                bundle_source_ids = {source_id for _, source_id in member_coordinates}
                if not allowed_source_ids.issubset(bundle_source_ids):
                    raise WorkerEvidenceReadError(
                        "allowed source is not an exact Bundle member"
                    )
                if not allowed_source_ids:
                    return ()

                expected_chunk_ids = {
                    chunk_id
                    for chunk_id, source_id in member_coordinates
                    if source_id in allowed_source_ids
                }
                rows = (
                    await session.execute(
                        self._current_member_query(
                            tenant_key=tenant_key,
                            task_id=task_id,
                            evidence_bundle_version=evidence_bundle_version,
                            allowed_source_ids=allowed_source_ids,
                        )
                    )
                ).mappings().all()
                if {row["chunk_id"] for row in rows} != expected_chunk_ids:
                    raise WorkerEvidenceReadError(
                        "Bundle member no longer matches current material"
                    )
                return tuple(
                    WorkerEvidenceMaterial.model_validate(row)
                    for row in sorted(
                        rows,
                        key=lambda row: (str(row["source_id"]), str(row["chunk_id"])),
                    )
                )
        except WorkerEvidenceReadError:
            raise
        except (SQLAlchemyError, TypeError, ValueError):
            raise WorkerEvidenceReadError("database material validation failed") from None

    @staticmethod
    def _current_member_query(
        *,
        tenant_key: str,
        task_id: UUID,
        evidence_bundle_version: int,
        allowed_source_ids: frozenset[UUID],
    ) -> Any:
        member = research_evidence_bundle_members
        bundle = research_evidence_bundle_versions
        return (
            select(
                member.c.source_id.label("source_id"),
                member.c.root_source_id.label("root_source_id"),
                member.c.source_revision_id.label("source_revision_id"),
                member.c.chunk_id.label("chunk_id"),
                member.c.resource_id.label("resource_id"),
                member.c.source_locator.label("source_locator"),
                Chunk.content_text.label("content_text"),
                member.c.event_time.label("event_time"),
                member.c.captured_at.label("captured_at"),
            )
            .select_from(
                member.join(
                    bundle,
                    and_(
                        bundle.c.tenant_key == member.c.tenant_key,
                        bundle.c.task_id == member.c.task_id,
                        bundle.c.evidence_bundle_version
                        == member.c.evidence_bundle_version,
                    ),
                )
                .join(
                    ACLCheckEntry,
                    and_(
                        ACLCheckEntry.tenant_key == member.c.tenant_key,
                        ACLCheckEntry.acl_check_run_id == bundle.c.acl_snapshot_id,
                        ACLCheckEntry.resource_id == member.c.resource_id,
                        ACLCheckEntry.allowed.is_(True),
                    ),
                )
                .join(
                    Chunk,
                    and_(
                        Chunk.tenant_key == member.c.tenant_key,
                        Chunk.chunk_id == member.c.chunk_id,
                        Chunk.source_revision_id == member.c.source_revision_id,
                    ),
                )
                .join(
                    SourceRevision,
                    and_(
                        SourceRevision.tenant_key == member.c.tenant_key,
                        SourceRevision.source_id == member.c.source_id,
                        SourceRevision.source_revision_id
                        == member.c.source_revision_id,
                    ),
                )
                .join(
                    Source,
                    and_(
                        Source.tenant_key == member.c.tenant_key,
                        Source.source_id == member.c.source_id,
                    ),
                )
                .join(
                    SourceSyncState,
                    and_(
                        SourceSyncState.tenant_key == member.c.tenant_key,
                        SourceSyncState.source_id == member.c.source_id,
                    ),
                )
            )
            .where(
                member.c.tenant_key == tenant_key,
                member.c.task_id == task_id,
                member.c.evidence_bundle_version == evidence_bundle_version,
                member.c.source_id.in_(allowed_source_ids),
                Source.status == "active",
                SourceRevision.status == "active",
                Chunk.status == "active",
                Chunk.untrusted_content.is_(True),
                SourceSyncState.sync_status == "succeeded",
                SourceSyncState.current_source_revision_id
                == member.c.source_revision_id,
                func.coalesce(Source.root_source_id, Source.source_id)
                == member.c.root_source_id,
                Source.resource_id.is_not_distinct_from(member.c.resource_id),
                Source.source_locator == member.c.source_locator,
                Chunk.content_hash == member.c.content_hash,
                Chunk.locator_hash == member.c.locator_hash,
                SourceRevision.event_time.is_not_distinct_from(member.c.event_time),
                SourceRevision.captured_at == member.c.captured_at,
            )
        )


class DatabaseVerifiedMembershipClaimReader:
    """Load exact current Claims from verified commits without adjudication claims."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def load_verified_membership(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        approved_subquestion_id: UUID,
        evidence_bundle_version: int,
        claim_ids: tuple[UUID, ...],
    ) -> tuple[ClaimRecord, ...]:
        return await self._load(
            tenant_key=tenant_key,
            task_id=task_id,
            approved_subquestion_id=approved_subquestion_id,
            evidence_bundle_version=evidence_bundle_version,
            claim_ids=claim_ids,
            validation_states=("draft", "supported", "contested"),
        )

    async def load_validated(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        evidence_bundle_version: int,
        claim_ids: tuple[UUID, ...],
    ) -> tuple[ClaimRecord, ...]:
        """Compatibility surface for existing callers pending runtime spec wiring."""

        return await self._load(
            tenant_key=tenant_key,
            task_id=task_id,
            approved_subquestion_id=None,
            evidence_bundle_version=evidence_bundle_version,
            claim_ids=claim_ids,
            validation_states=("supported", "contested"),
        )

    async def _load(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        approved_subquestion_id: UUID | None,
        evidence_bundle_version: int,
        claim_ids: tuple[UUID, ...],
        validation_states: tuple[str, ...],
    ) -> tuple[ClaimRecord, ...]:
        try:
            if len(set(claim_ids)) != len(claim_ids):
                raise PriorClaimReadError("claim IDs must be unique")
            async with self._session_factory.begin() as session:
                bundle_exists = await session.scalar(
                    select(research_evidence_bundle_versions.c.acl_snapshot_id)
                    .join(
                        ACLCheckRun,
                        and_(
                            ACLCheckRun.tenant_key
                            == research_evidence_bundle_versions.c.tenant_key,
                            ACLCheckRun.acl_check_run_id
                            == research_evidence_bundle_versions.c.acl_snapshot_id,
                        ),
                    )
                    .where(
                        research_evidence_bundle_versions.c.tenant_key == tenant_key,
                        research_evidence_bundle_versions.c.task_id == task_id,
                        research_evidence_bundle_versions.c.evidence_bundle_version
                        == evidence_bundle_version,
                        ACLCheckRun.status == "succeeded",
                    )
                )
                if bundle_exists is None:
                    raise PriorClaimReadError("bundle is missing or unverified")
                if not claim_ids:
                    return ()

                from app.evidence.ledger import (  # avoid a contracts import cycle
                    LedgerOutputMembershipConflict,
                    verify_worker_output_commit_membership,
                )

                commit_query = select(worker_output_commits.c.worker_run_id).where(
                    worker_output_commits.c.tenant_key == tenant_key,
                    worker_output_commits.c.task_id == task_id,
                    worker_output_commits.c.evidence_bundle_version
                    == evidence_bundle_version,
                )
                if approved_subquestion_id is not None:
                    commit_query = commit_query.join(
                        research_worker_runs,
                        and_(
                            research_worker_runs.c.tenant_key
                            == worker_output_commits.c.tenant_key,
                            research_worker_runs.c.task_id
                            == worker_output_commits.c.task_id,
                            research_worker_runs.c.worker_run_id
                            == worker_output_commits.c.worker_run_id,
                        ),
                    ).join(
                        research_worker_execution_specs,
                        and_(
                            research_worker_execution_specs.c.tenant_key
                            == research_worker_runs.c.tenant_key,
                            research_worker_execution_specs.c.task_id
                            == research_worker_runs.c.task_id,
                            research_worker_execution_specs.c.work_item_id
                            == research_worker_runs.c.work_item_id,
                            research_worker_execution_specs.c.approved_subquestion_id
                            == approved_subquestion_id,
                        ),
                    )
                worker_run_ids = (
                    await session.execute(commit_query)
                ).scalars().all()
                verified_claim_ids: set[UUID] = set()
                try:
                    for worker_run_id in worker_run_ids:
                        commit = await verify_worker_output_commit_membership(
                            session,
                            tenant_key=tenant_key,
                            task_id=task_id,
                            worker_run_id=worker_run_id,
                            expected_evidence_bundle_version=evidence_bundle_version,
                        )
                        verified_claim_ids.update(commit.claim_ids)
                except LedgerOutputMembershipConflict:
                    raise PriorClaimReadError(
                        "Bundle has an invalid Worker output commit"
                    ) from None
                if not set(claim_ids).issubset(verified_claim_ids):
                    raise PriorClaimReadError(
                        "claim is not a verified member of the Bundle"
                    )

                rows = (
                    await session.execute(
                        select(Claim).where(
                            Claim.tenant_key == tenant_key,
                            Claim.task_id == task_id,
                            Claim.claim_id.in_(claim_ids),
                            Claim.validation_state.in_(validation_states),
                            (
                                Claim.valid_until.is_(None)
                                | (Claim.valid_until > func.statement_timestamp())
                            ),
                        )
                    )
                ).scalars().all()
                row_by_id = {row.claim_id: row for row in rows}
                if set(row_by_id) != set(claim_ids):
                    raise PriorClaimReadError("claim is not currently validated")
                return tuple(
                    ClaimRecord(
                        claim_id=row.claim_id,
                        task_id=row.task_id,
                        claim_type=row.claim_type,
                        statement=row.statement,
                        subject_entity_ids=row.subject_entity_ids,
                        metric_definition_id=row.metric_definition_id,
                        event_time_start=row.event_time_start,
                        event_time_end=row.event_time_end,
                        valid_until=row.valid_until,
                        confidence_level=row.confidence_level,
                        validation_state=row.validation_state,
                        created_by_worker=row.created_by_worker,
                        model_run_id=row.model_run_id,
                    )
                    for claim_id in claim_ids
                    for row in (row_by_id[claim_id],)
                )
        except PriorClaimReadError:
            raise
        except (SQLAlchemyError, TypeError, ValueError):
            raise PriorClaimReadError("database Claim validation failed") from None


DatabasePriorClaimReader = DatabaseVerifiedMembershipClaimReader


def _canonical_decimal(value: Decimal) -> str:
    """Serialize a finite Decimal without using the ambient Decimal context."""
    sign, digits, raw_exponent = value.as_tuple()
    exponent = cast(int, raw_exponent)
    coefficient = "".join(str(digit) for digit in digits).lstrip("0") or "0"
    if coefficient == "0":
        return "0"
    while exponent < 0 and coefficient.endswith("0"):
        coefficient = coefficient[:-1]
        exponent += 1
    prefix = "-" if sign else ""
    if exponent >= 0:
        return prefix + coefficient + ("0" * exponent)
    split_at = len(coefficient) + exponent
    if split_at > 0:
        return prefix + coefficient[:split_at] + "." + coefficient[split_at:]
    return prefix + "0." + ("0" * -split_at) + coefficient


def canonical_worker_contract_json(
    materials: tuple[WorkerEvidenceMaterial, ...], request: MetricRequest
) -> str:
    """Return stable JSON for unordered exact materials and one metric request."""
    request_payload = request.model_dump(mode="json")
    material_payloads = [material.model_dump(mode="json") for material in materials]
    material_pairs = {
        (material["source_id"], material["chunk_id"]) for material in material_payloads
    }
    if len(material_pairs) != len(material_payloads):
        raise ValueError("duplicate material source/chunk identity")
    material_chunk_ids = {material["chunk_id"] for material in material_payloads}
    if len(material_chunk_ids) != len(material_payloads):
        raise ValueError("duplicate material chunk_id")
    for operand in request_payload["operands"]:
        operand["value"] = _canonical_decimal(Decimal(operand["value"]))
        if (operand["source_id"], operand["chunk_id"]) not in material_pairs:
            raise ValueError("metric operand source/chunk must match supplied material")
    request_payload["operands"] = sorted(
        request_payload["operands"],
        key=lambda operand: (
            operand["source_id"],
            operand["chunk_id"],
            operand["operand_id"],
        ),
    )
    payload = {
        "materials": sorted(
            material_payloads,
            key=lambda material: (
                material["source_id"],
                material["chunk_id"],
                material["source_revision_id"],
            ),
        ),
        "request": request_payload,
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def canonical_worker_contract_hash(
    materials: tuple[WorkerEvidenceMaterial, ...], request: MetricRequest
) -> str:
    return hashlib.sha256(
        canonical_worker_contract_json(materials, request).encode("utf-8")
    ).hexdigest()

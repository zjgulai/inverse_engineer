"""Immutable research dossier assembly from exact PostgreSQL facts."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Protocol, cast
from uuid import UUID, uuid5

from pydantic import Field, ValidationError, model_validator
from sqlalchemy import and_, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import (
    AwareUTCDateTime,
    ContractModel,
    NonEmptyStr,
    SHA256Hex,
)
from app.db.models.evidence import (
    ACLCheckRun,
    Chunk,
    Claim,
    ClaimEvidence,
    ModelRun,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.research import (
    claim_contradictions,
    evidence_gaps,
    research_budgets,
    research_contract_approvals,
    research_contracts,
    research_dossier_versions,
    research_evidence_bundle_versions,
    research_source_failures,
    research_worker_runs,
    worker_output_commits,
)
from app.db.models.runtime import ResearchTask
from app.evidence.contracts import EvidenceGap
from app.evidence.ledger import (
    MEMBERSHIP_SCHEMA_VERSION,
    LedgerOutputMembershipConflict,
    VerifiedWorkerOutputCommit,
    verify_worker_output_commit_membership,
)
from app.research.budget import BudgetSnapshot
from app.research.contracts import SourceFailure
from app.validation.metrics import VerifiedMetricClaim, verify_succeeded_metric_claim


class DossierStatus(StrEnum):
    COMPLETED = "COMPLETED"
    PARTIAL = "PARTIAL"


class DossierClaimSummary(ContractModel):
    claim_id: UUID
    statement: NonEmptyStr
    confidence: NonEmptyStr
    validation_state: NonEmptyStr
    is_contested: bool = False
    is_insufficient: bool = False
    validation_facts_hash: SHA256Hex | None = None


class ResearchDossier(ContractModel):
    tenant_key: NonEmptyStr
    dossier_id: UUID
    dossier_revision: int = Field(ge=1)
    task_id: UUID
    research_contract_revision: int = Field(ge=1)
    evidence_bundle_version: int = Field(ge=1)
    task_status: DossierStatus
    executive_summary_claim_ids: tuple[UUID, ...]
    body_claim_ids: tuple[UUID, ...]
    excluded_claim_ids: tuple[UUID, ...]
    claim_summaries: tuple[DossierClaimSummary, ...]
    missing_sources: tuple[SourceFailure, ...]
    gaps: tuple[EvidenceGap, ...]
    unresolved_contradictions: tuple[UUID, ...]
    budget: BudgetSnapshot
    stop_reason: NonEmptyStr
    data_cutoff_at: AwareUTCDateTime | None

    @model_validator(mode="after")
    def validate_coordinates(self) -> ResearchDossier:
        claim_groups = (
            self.executive_summary_claim_ids,
            self.body_claim_ids,
            self.excluded_claim_ids,
        )
        flattened = tuple(claim_id for group in claim_groups for claim_id in group)
        if len(flattened) != len(set(flattened)):
            raise ValueError("dossier claim classifications must be disjoint")
        summary_ids = tuple(summary.claim_id for summary in self.claim_summaries)
        if len(summary_ids) != len(set(summary_ids)):
            raise ValueError("dossier claim summaries must be unique")
        if set(summary_ids) != set(flattened):
            raise ValueError("dossier summaries must cover every classified claim")
        if self.budget.task_id != self.task_id:
            raise ValueError("dossier budget must belong to the exact task")
        return self


class DossierBuildError(ValueError):
    """Fail-closed dossier build outcome with a stable safe code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class DossierBuilder(Protocol):
    async def build(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_contract_revision: int,
        expected_evidence_bundle_version: int,
    ) -> ResearchDossier: ...


@dataclass(frozen=True)
class _EvidenceFact:
    claim_id: UUID
    claim_evidence_id: UUID
    relation: str
    entailment_verified: bool
    evidence_valid: bool
    numeric_reproduced: bool | None
    chunk_id: UUID
    chunk_status: str
    source_revision_id: UUID
    revision_status: str
    source_id: UUID
    source_status: str
    sync_status: str | None
    current_source_revision_id: UUID | None
    event_time: datetime | None
    captured_at: datetime

    @property
    def is_current_valid_support(self) -> bool:
        return (
            self.relation == "supports"
            and self.entailment_verified
            and self.evidence_valid
            and self.chunk_status == "active"
            and self.revision_status == "active"
            and self.source_status == "active"
            and self.sync_status == "succeeded"
            and self.current_source_revision_id == self.source_revision_id
        )

    @property
    def cutoff_at(self) -> datetime:
        if self.event_time is None:
            return self.captured_at
        return max(self.event_time, self.captured_at)

    def canonical(self) -> dict[str, object]:
        return {
            "claim_evidence_id": str(self.claim_evidence_id),
            "relation": self.relation,
            "entailment_verified": self.entailment_verified,
            "evidence_valid": self.evidence_valid,
            "numeric_reproduced": self.numeric_reproduced,
            "chunk_id": str(self.chunk_id),
            "chunk_status": self.chunk_status,
            "source_revision_id": str(self.source_revision_id),
            "revision_status": self.revision_status,
            "source_id": str(self.source_id),
            "source_status": self.source_status,
            "sync_status": self.sync_status,
            "current_source_revision_id": (
                None
                if self.current_source_revision_id is None
                else str(self.current_source_revision_id)
            ),
            "event_time": _json_datetime(self.event_time),
            "captured_at": _json_datetime(self.captured_at),
        }


def _json_datetime(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.isoformat().replace("+00:00", "Z")


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _calculation_replay_payload(
    replay: VerifiedMetricClaim | None,
) -> dict[str, object] | None:
    if replay is None:
        return None
    return replay.model_dump(mode="json")


def _dossier_semantic_payload(dossier: ResearchDossier) -> dict[str, object]:
    return {
        "schema": "m1a-research-dossier-v1",
        "tenant_key": dossier.tenant_key,
        "dossier_id": str(dossier.dossier_id),
        "task_id": str(dossier.task_id),
        "research_contract_revision": dossier.research_contract_revision,
        "evidence_bundle_version": dossier.evidence_bundle_version,
        "task_status": dossier.task_status.value,
        "executive_summary_claim_ids": [
            str(value) for value in dossier.executive_summary_claim_ids
        ],
        "body_claim_ids": [str(value) for value in dossier.body_claim_ids],
        "excluded_claim_ids": [str(value) for value in dossier.excluded_claim_ids],
        "claim_summaries": [
            summary.model_dump(mode="json") for summary in dossier.claim_summaries
        ],
        "missing_sources": [
            failure.model_dump(mode="json") for failure in dossier.missing_sources
        ],
        "gaps": [gap.model_dump(mode="json") for gap in dossier.gaps],
        "unresolved_contradictions": [
            str(value) for value in dossier.unresolved_contradictions
        ],
        "budget": dossier.budget.model_dump(mode="json"),
        "stop_reason": dossier.stop_reason,
        "data_cutoff_at": _json_datetime(dossier.data_cutoff_at),
    }


def _budget_snapshot(row: Any) -> BudgetSnapshot:
    max_cost = Decimal(row.max_cost_usd)
    reserved_cost = Decimal(row.reserved_cost_usd)
    spent_cost = Decimal(row.spent_cost_usd)
    source_limit = int(row.source_limit)
    reserved_sources = int(row.reserved_source_slots)
    consumed_sources = int(row.consumed_source_slots)
    return BudgetSnapshot(
        task_id=row.task_id,
        max_cost_usd=max_cost,
        reserved_cost_usd=reserved_cost,
        spent_cost_usd=spent_cost,
        remaining_cost_usd=max_cost - reserved_cost - spent_cost,
        source_limit=source_limit,
        reserved_source_slots=reserved_sources,
        consumed_source_slots=consumed_sources,
        remaining_source_slots=source_limit - reserved_sources - consumed_sources,
    )


class PostgresDossierBuilder:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def build(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_contract_revision: int,
        expected_evidence_bundle_version: int,
    ) -> ResearchDossier:
        for attempt in range(2):
            try:
                return await self._build_once(
                    tenant_key=tenant_key,
                    task_id=task_id,
                    expected_contract_revision=expected_contract_revision,
                    expected_evidence_bundle_version=expected_evidence_bundle_version,
                )
            except IntegrityError as error:
                is_dossier_unique_conflict = (
                    getattr(error.orig, "sqlstate", None) == "23505"
                    and error.statement is not None
                    and "INSERT INTO research_dossier_versions" in error.statement
                )
                if not is_dossier_unique_conflict:
                    raise
                if attempt == 1:
                    raise DossierBuildError("DOSSIER_CONCURRENT_CONFLICT") from error
        raise AssertionError("bounded dossier build retry exhausted")

    async def _build_once(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_contract_revision: int,
        expected_evidence_bundle_version: int,
    ) -> ResearchDossier:
        if not tenant_key.strip():
            raise DossierBuildError("DOSSIER_SCOPE_MISMATCH")
        if expected_contract_revision < 1:
            raise DossierBuildError("CONTRACT_REVISION_MISMATCH")
        if expected_evidence_bundle_version < 1:
            raise DossierBuildError("EVIDENCE_BUNDLE_VERSION_MISMATCH")

        async with self._session_factory() as session, session.begin():
            await session.connection(
                execution_options={"isolation_level": "REPEATABLE READ"}
            )
            build_as_of_at = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(build_as_of_at, datetime):
                raise DossierBuildError("DOSSIER_FACT_SNAPSHOT_INVALID")
            task = (
                await session.execute(
                    select(ResearchTask)
                    .where(
                        ResearchTask.tenant_key == tenant_key,
                        ResearchTask.task_id == task_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if task is None:
                raise DossierBuildError("DOSSIER_SCOPE_MISMATCH")
            if task.state in {"CANCELLED", "FAILED_FINAL"}:
                raise DossierBuildError("TASK_NOT_DOSSIER_ELIGIBLE")

            contract = (
                await session.execute(
                    select(
                        research_contracts.c.contract_id,
                        research_contracts.c.current_revision,
                    ).where(
                        research_contracts.c.tenant_key == tenant_key,
                        research_contracts.c.task_id == task_id,
                    )
                )
            ).one_or_none()
            if (
                contract is None
                or contract.current_revision != expected_contract_revision
            ):
                raise DossierBuildError("CONTRACT_REVISION_MISMATCH")
            approval_exists = await session.scalar(
                select(func.count())
                .select_from(research_contract_approvals)
                .where(
                    research_contract_approvals.c.tenant_key == tenant_key,
                    research_contract_approvals.c.task_id == task_id,
                    research_contract_approvals.c.contract_id == contract.contract_id,
                    research_contract_approvals.c.revision
                    == expected_contract_revision,
                )
            )
            if approval_exists != 1:
                raise DossierBuildError("CONTRACT_REVISION_MISMATCH")

            latest_bundle_version = await session.scalar(
                select(func.max(research_evidence_bundle_versions.c.evidence_bundle_version))
                .where(
                    research_evidence_bundle_versions.c.tenant_key == tenant_key,
                    research_evidence_bundle_versions.c.task_id == task_id,
                )
            )
            bundle = (
                await session.execute(
                    select(research_evidence_bundle_versions)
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
                        == expected_evidence_bundle_version,
                        ACLCheckRun.status == "succeeded",
                    )
                )
            ).one_or_none()
            if (
                bundle is None
                or latest_bundle_version != expected_evidence_bundle_version
            ):
                raise DossierBuildError("EVIDENCE_BUNDLE_VERSION_MISMATCH")

            budget_row = (
                await session.execute(
                    select(research_budgets).where(
                        research_budgets.c.tenant_key == tenant_key,
                        research_budgets.c.task_id == task_id,
                        research_budgets.c.contract_id == contract.contract_id,
                        research_budgets.c.contract_revision
                        == expected_contract_revision,
                    )
                )
            ).one_or_none()
            if budget_row is None:
                raise DossierBuildError("CONTRACT_REVISION_MISMATCH")
            budget = _budget_snapshot(budget_row)

            commit_rows = tuple(
                (
                    await session.execute(
                        select(
                            worker_output_commits,
                            ModelRun.status.label("model_status"),
                            ModelRun.request_id.label("model_request_id"),
                            ModelRun.output_hash.label("model_output_hash"),
                        )
                        .join(
                            research_worker_runs,
                            and_(
                                research_worker_runs.c.tenant_key
                                == worker_output_commits.c.tenant_key,
                                research_worker_runs.c.task_id
                                == worker_output_commits.c.task_id,
                                research_worker_runs.c.worker_run_id
                                == worker_output_commits.c.worker_run_id,
                            ),
                        )
                        .outerjoin(
                            ModelRun,
                            and_(
                                ModelRun.tenant_key
                                == worker_output_commits.c.tenant_key,
                                ModelRun.task_id == worker_output_commits.c.task_id,
                                ModelRun.model_run_id
                                == worker_output_commits.c.model_run_id,
                            ),
                        )
                        .where(
                            worker_output_commits.c.tenant_key == tenant_key,
                            worker_output_commits.c.task_id == task_id,
                            worker_output_commits.c.evidence_bundle_version
                            == expected_evidence_bundle_version,
                            research_worker_runs.c.status == "succeeded",
                        )
                        .order_by(worker_output_commits.c.worker_run_id)
                    )
                ).mappings()
            )
            verified_commits: list[VerifiedWorkerOutputCommit] = []
            owned_members: dict[str, set[object]] = {
                "observation_ids": set(),
                "claim_ids": set(),
                "claim_evidence_ids": set(),
                "metric_request_ids": set(),
                "metric_operand_keys": set(),
                "gap_ids": set(),
                "contradiction_ids": set(),
            }
            try:
                for commit_row in commit_rows:
                    verified = await verify_worker_output_commit_membership(
                        session,
                        tenant_key=tenant_key,
                        task_id=task_id,
                        worker_run_id=commit_row["worker_run_id"],
                        expected_evidence_bundle_version=(
                            expected_evidence_bundle_version
                        ),
                    )
                    gap_only = bool(verified.gap_ids) and not (
                        verified.observation_ids
                        or verified.claim_ids
                        or verified.claim_evidence_ids
                        or verified.metric_request_ids
                        or verified.metric_operand_keys
                        or verified.contradiction_ids
                        or verified.counterevidence_review_ids
                    )
                    if gap_only and verified.schema_version == MEMBERSHIP_SCHEMA_VERSION:
                        model_binding_valid = (
                            verified.model_run_id is not None
                            and commit_row["model_status"] == "succeeded"
                            and commit_row["model_request_id"]
                            == verified.worker_run_id
                            and commit_row["model_output_hash"] is not None
                        )
                    elif gap_only:
                        if verified.model_run_id is None:
                            model_binding_valid = (
                                commit_row["model_status"] is None
                                and commit_row["model_request_id"] is None
                                and commit_row["model_output_hash"] is None
                            )
                        else:
                            model_binding_valid = (
                                commit_row["model_status"] == "failed"
                                and commit_row["model_request_id"]
                                == verified.worker_run_id
                                and commit_row["model_output_hash"] is None
                            )
                    else:
                        model_binding_valid = (
                            verified.model_run_id is not None
                            and commit_row["model_status"] == "succeeded"
                            and commit_row["model_request_id"]
                            == verified.worker_run_id
                            and commit_row["model_output_hash"] is not None
                        )
                    if not model_binding_valid:
                        raise LedgerOutputMembershipConflict(
                            "worker output ModelRun binding is invalid"
                        )
                    for member_name in owned_members:
                        members = set(getattr(verified, member_name))
                        if owned_members[member_name].intersection(members):
                            raise LedgerOutputMembershipConflict(
                                "worker output manifests overlap"
                            )
                        owned_members[member_name].update(members)
                    verified_commits.append(verified)
            except LedgerOutputMembershipConflict as error:
                raise DossierBuildError(
                    "DOSSIER_OUTPUT_MEMBERSHIP_CONFLICT"
                ) from error

            verified_claim_ids = tuple(
                sorted(cast(set[UUID], owned_members["claim_ids"]), key=str)
            )
            verified_claim_evidence_ids = tuple(
                sorted(
                    cast(set[UUID], owned_members["claim_evidence_ids"]), key=str
                )
            )
            verified_gap_ids = tuple(
                sorted(cast(set[UUID], owned_members["gap_ids"]), key=str)
            )
            verified_contradiction_ids = tuple(
                sorted(
                    cast(set[UUID], owned_members["contradiction_ids"]), key=str
                )
            )
            verified_commit_by_claim = {
                claim_id: commit
                for commit in verified_commits
                for claim_id in commit.claim_ids
            }

            claims = tuple(
                (
                    await session.execute(
                        select(Claim)
                        .where(
                            Claim.tenant_key == tenant_key,
                            Claim.task_id == task_id,
                            Claim.claim_id.in_(verified_claim_ids),
                        )
                        .order_by(Claim.claim_id)
                    )
                )
                .scalars()
                .unique()
                .all()
            )
            claim_ids = tuple(claim.claim_id for claim in claims)
            evidence_by_claim = await self._load_evidence_facts(
                session,
                tenant_key=tenant_key,
                claim_ids=claim_ids,
                claim_evidence_ids=verified_claim_evidence_ids,
            )
            calculation_replays = await self._load_calculation_replays(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                claims=claims,
            )
            contradiction_rows = tuple(
                (
                    await session.execute(
                        select(claim_contradictions)
                        .where(
                            claim_contradictions.c.tenant_key == tenant_key,
                            claim_contradictions.c.task_id == task_id,
                            claim_contradictions.c.contradiction_id.in_(
                                verified_contradiction_ids
                            ),
                        )
                        .order_by(claim_contradictions.c.contradiction_id)
                    )
                ).all()
            )
            gap_rows = tuple(
                (
                    await session.execute(
                        select(evidence_gaps)
                        .where(
                            evidence_gaps.c.tenant_key == tenant_key,
                            evidence_gaps.c.task_id == task_id,
                            evidence_gaps.c.gap_id.in_(verified_gap_ids),
                        )
                        .order_by(evidence_gaps.c.gap_id)
                    )
                ).all()
            )
            failure_rows = tuple(
                (
                    await session.execute(
                        select(research_source_failures)
                        .where(
                            research_source_failures.c.tenant_key == tenant_key,
                            research_source_failures.c.task_id == task_id,
                            research_source_failures.c.evidence_bundle_version
                            == expected_evidence_bundle_version,
                        )
                        .order_by(research_source_failures.c.source_id)
                    )
                ).all()
            )

            publishable_by_claim = {
                claim.claim_id: self._has_publishable_validation(
                    claim,
                    evidence_by_claim.get(claim.claim_id, ()),
                    calculation_replays.get(claim.claim_id),
                    build_as_of_at=build_as_of_at,
                )
                for claim in claims
            }
            contradiction_pairs = {
                frozenset((row.claim_id_a, row.claim_id_b))
                for row in contradiction_rows
            }

            executive: list[UUID] = []
            body: list[UUID] = []
            excluded: list[UUID] = []
            for claim in claims:
                valid = publishable_by_claim[claim.claim_id]
                if claim.validation_state == "supported" and valid:
                    if claim.confidence_level in {"high", "medium"}:
                        executive.append(claim.claim_id)
                    elif claim.confidence_level == "low":
                        body.append(claim.claim_id)
                    else:
                        excluded.append(claim.claim_id)
                elif claim.validation_state == "contested" and valid:
                    has_opposing_position = any(
                        claim.claim_id in pair
                        and all(publishable_by_claim.get(identifier, False) for identifier in pair)
                        for pair in contradiction_pairs
                    )
                    if has_opposing_position:
                        body.append(claim.claim_id)
                    else:
                        excluded.append(claim.claim_id)
                else:
                    excluded.append(claim.claim_id)

            publishable_ids = tuple(executive + body)
            if not publishable_ids:
                raise DossierBuildError("ZERO_PUBLISHABLE_CLAIMS")

            summaries = tuple(
                DossierClaimSummary(
                    claim_id=claim.claim_id,
                    statement=claim.statement,
                    confidence=claim.confidence_level,
                    validation_state=claim.validation_state,
                    is_contested=claim.validation_state == "contested",
                    is_insufficient=claim.confidence_level == "insufficient",
                    validation_facts_hash=_sha256(
                        {
                            "claim": {
                                "tenant_key": claim.tenant_key,
                                "claim_id": str(claim.claim_id),
                                "task_id": str(claim.task_id),
                                "claim_type": claim.claim_type,
                                "statement": claim.statement,
                                "subject_entity_ids": [
                                    str(value) for value in claim.subject_entity_ids
                                ],
                                "metric_definition_id": (
                                    None
                                    if claim.metric_definition_id is None
                                    else str(claim.metric_definition_id)
                                ),
                                "event_time_start": _json_datetime(
                                    claim.event_time_start
                                ),
                                "event_time_end": _json_datetime(claim.event_time_end),
                                "valid_until": _json_datetime(claim.valid_until),
                                "confidence_level": claim.confidence_level,
                                "validation_state": claim.validation_state,
                                "created_by_worker": claim.created_by_worker,
                                "model_run_id": str(claim.model_run_id),
                                "created_at": _json_datetime(claim.created_at),
                            },
                            "is_current": (
                                claim.valid_until is None
                                or claim.valid_until > build_as_of_at
                            ),
                            "verified_commit": self._verified_commit_coordinates(
                                verified_commit_by_claim[claim.claim_id]
                            ),
                            "calculation_replay": _calculation_replay_payload(
                                calculation_replays.get(claim.claim_id)
                            ),
                            "evidence": [
                                fact.canonical()
                                for fact in evidence_by_claim.get(claim.claim_id, ())
                            ],
                        }
                    ),
                )
                for claim in claims
            )
            gaps = tuple(
                EvidenceGap(
                    gap_id=row.gap_id,
                    tenant_key=row.tenant_key,
                    task_id=row.task_id,
                    subquestion_id=row.subquestion_id,
                    description=row.description,
                    caused_by=row.caused_by,
                )
                for row in gap_rows
            )
            missing_sources = tuple(
                SourceFailure(
                    source_id=row.source_id,
                    source_locator=row.source_locator,
                    connector_name=row.connector_name,
                    code=row.code,
                    detail=row.detail,
                    failed_at=row.failed_at,
                )
                for row in failure_rows
            )
            contradictions = tuple(row.contradiction_id for row in contradiction_rows)
            cutoff_candidates = [
                fact.cutoff_at
                for claim_id in publishable_ids
                for fact in evidence_by_claim.get(claim_id, ())
                if fact.is_current_valid_support
            ]
            cutoff_candidates.extend(row.failed_at for row in failure_rows)
            data_cutoff_at = max(cutoff_candidates, default=None)
            if data_cutoff_at is None:
                raise DossierBuildError("ZERO_PUBLISHABLE_CLAIMS")

            material_limitation = bool(
                missing_sources
                or gaps
                or contradictions
                or excluded
                or budget.remaining_cost_usd == 0
                or budget.remaining_source_slots == 0
                or task.state == "PARTIAL"
            )
            status = (
                DossierStatus.PARTIAL
                if material_limitation
                else DossierStatus.COMPLETED
            )
            stop_reason = self._stop_reason(
                gap_rows=gap_rows,
                has_source_failures=bool(missing_sources),
                has_contradictions=bool(contradictions),
                has_excluded=bool(excluded),
                budget=budget,
                task_state=task.state,
            )
            dossier_id = uuid5(task_id, f"m1a-research-dossier:{tenant_key}")

            def assemble_dossier(revision: int) -> ResearchDossier:
                return ResearchDossier(
                    tenant_key=tenant_key,
                    dossier_id=dossier_id,
                    dossier_revision=revision,
                    task_id=task_id,
                    research_contract_revision=expected_contract_revision,
                    evidence_bundle_version=expected_evidence_bundle_version,
                    task_status=status,
                    executive_summary_claim_ids=tuple(executive),
                    body_claim_ids=tuple(body),
                    excluded_claim_ids=tuple(excluded),
                    claim_summaries=summaries,
                    missing_sources=missing_sources,
                    gaps=gaps,
                    unresolved_contradictions=contradictions,
                    budget=budget,
                    stop_reason=stop_reason,
                    data_cutoff_at=data_cutoff_at,
                )

            current_dossier = assemble_dossier(1)
            dossier_hash = _sha256(_dossier_semantic_payload(current_dossier))
            existing_rows = tuple(
                await session.execute(
                    select(research_dossier_versions)
                    .where(
                        research_dossier_versions.c.tenant_key == tenant_key,
                        research_dossier_versions.c.task_id == task_id,
                    )
                    .order_by(research_dossier_versions.c.version)
                )
            )
            validated_rows: list[tuple[Any, ResearchDossier]] = []
            for expected_ordinal, existing in enumerate(existing_rows, start=1):
                try:
                    persisted_replay = ResearchDossier.model_validate(
                        existing.dossier_payload
                    )
                except (TypeError, ValidationError) as error:
                    raise DossierBuildError("DOSSIER_REPLAY_CONFLICT") from error
                if (
                    existing.version != expected_ordinal
                    or existing.tenant_key != tenant_key
                    or existing.task_id != task_id
                    or existing.dossier_id != dossier_id
                    or existing.contract_id != contract.contract_id
                    or existing.contract_revision
                    != persisted_replay.research_contract_revision
                    or existing.evidence_bundle_version
                    != persisted_replay.evidence_bundle_version
                    or existing.task_status != persisted_replay.task_status.value
                    or existing.data_cutoff_at != persisted_replay.data_cutoff_at
                    or persisted_replay.tenant_key != existing.tenant_key
                    or persisted_replay.task_id != existing.task_id
                    or persisted_replay.dossier_id != existing.dossier_id
                    or persisted_replay.dossier_revision != existing.version
                    or _canonical_json(existing.dossier_payload)
                    != _canonical_json(persisted_replay.model_dump(mode="json"))
                    or existing.dossier_hash
                    != _sha256(_dossier_semantic_payload(persisted_replay))
                ):
                    raise DossierBuildError("DOSSIER_REPLAY_CONFLICT")
                validated_rows.append((existing, persisted_replay))

            matching_rows = tuple(
                (row, persisted)
                for row, persisted in validated_rows
                if row.dossier_hash == dossier_hash
            )
            if len(matching_rows) > 1:
                raise DossierBuildError("DOSSIER_REPLAY_CONFLICT")
            if matching_rows:
                existing, persisted_replay = matching_rows[0]
                expected_replay = assemble_dossier(existing.version)
                if (
                    persisted_replay != expected_replay
                    or _canonical_json(existing.dossier_payload)
                    != _canonical_json(expected_replay.model_dump(mode="json"))
                ):
                    raise DossierBuildError("DOSSIER_REPLAY_CONFLICT")
                return expected_replay

            next_revision = len(validated_rows) + 1
            dossier = assemble_dossier(next_revision)
            await session.execute(
                research_dossier_versions.insert().values(
                    tenant_key=tenant_key,
                    dossier_id=dossier_id,
                    task_id=task_id,
                    version=next_revision,
                    contract_id=contract.contract_id,
                    contract_revision=expected_contract_revision,
                    evidence_bundle_version=expected_evidence_bundle_version,
                    task_status=status.value,
                    dossier_payload=dossier.model_dump(mode="json"),
                    dossier_hash=dossier_hash,
                    data_cutoff_at=data_cutoff_at,
                )
            )
            return dossier

    @staticmethod
    async def _load_evidence_facts(
        session: AsyncSession,
        *,
        tenant_key: str,
        claim_ids: tuple[UUID, ...],
        claim_evidence_ids: tuple[UUID, ...],
    ) -> dict[UUID, tuple[_EvidenceFact, ...]]:
        if not claim_ids or not claim_evidence_ids:
            return {}
        rows = (
            await session.execute(
                select(
                    ClaimEvidence.claim_id,
                    ClaimEvidence.claim_evidence_id,
                    ClaimEvidence.relation,
                    ClaimEvidence.entailment_verified,
                    ClaimEvidence.evidence_valid,
                    ClaimEvidence.numeric_reproduced,
                    Chunk.chunk_id,
                    Chunk.status.label("chunk_status"),
                    SourceRevision.source_revision_id,
                    SourceRevision.status.label("revision_status"),
                    Source.source_id,
                    Source.status.label("source_status"),
                    SourceSyncState.sync_status,
                    SourceSyncState.current_source_revision_id,
                    SourceRevision.event_time,
                    SourceRevision.captured_at,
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
                    Source,
                    and_(
                        Source.tenant_key == SourceRevision.tenant_key,
                        Source.source_id == SourceRevision.source_id,
                    ),
                )
                .outerjoin(
                    SourceSyncState,
                    and_(
                        SourceSyncState.tenant_key == Source.tenant_key,
                        SourceSyncState.source_id == Source.source_id,
                    ),
                )
                .where(
                    ClaimEvidence.tenant_key == tenant_key,
                    ClaimEvidence.claim_id.in_(claim_ids),
                    ClaimEvidence.claim_evidence_id.in_(claim_evidence_ids),
                )
                .order_by(ClaimEvidence.claim_id, ClaimEvidence.claim_evidence_id)
            )
        ).all()
        grouped: dict[UUID, list[_EvidenceFact]] = {}
        for row in rows:
            grouped.setdefault(row.claim_id, []).append(
                _EvidenceFact(
                    claim_id=row.claim_id,
                    claim_evidence_id=row.claim_evidence_id,
                    relation=row.relation,
                    entailment_verified=row.entailment_verified,
                    evidence_valid=row.evidence_valid,
                    numeric_reproduced=row.numeric_reproduced,
                    chunk_id=row.chunk_id,
                    chunk_status=row.chunk_status,
                    source_revision_id=row.source_revision_id,
                    revision_status=row.revision_status,
                    source_id=row.source_id,
                    source_status=row.source_status,
                    sync_status=row.sync_status,
                    current_source_revision_id=row.current_source_revision_id,
                    event_time=row.event_time,
                    captured_at=row.captured_at,
                )
            )
        return {claim_id: tuple(facts) for claim_id, facts in grouped.items()}

    @staticmethod
    async def _load_calculation_replays(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        claims: tuple[Claim, ...],
    ) -> dict[UUID, VerifiedMetricClaim | None]:
        replays: dict[UUID, VerifiedMetricClaim | None] = {}
        for claim in claims:
            if claim.claim_type != "calculation":
                continue
            if claim.metric_definition_id is None:
                replays[claim.claim_id] = None
                continue
            replays[claim.claim_id] = await verify_succeeded_metric_claim(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                claim_id=claim.claim_id,
                metric_definition_id=claim.metric_definition_id,
                model_run_id=claim.model_run_id,
            )
        return replays

    @staticmethod
    def _has_publishable_validation(
        claim: Claim,
        evidence_facts: tuple[_EvidenceFact, ...],
        calculation_replay: VerifiedMetricClaim | None,
        *,
        build_as_of_at: datetime,
    ) -> bool:
        if claim.valid_until is not None and claim.valid_until <= build_as_of_at:
            return False
        supporting = tuple(
            fact for fact in evidence_facts if fact.is_current_valid_support
        )
        if not supporting:
            return False
        if claim.claim_type == "calculation":
            return calculation_replay is not None and all(
                fact.numeric_reproduced is True for fact in supporting
            )
        return True

    @staticmethod
    def _verified_commit_coordinates(
        commit: VerifiedWorkerOutputCommit,
    ) -> dict[str, object]:
        return {
            "tenant_key": commit.tenant_key,
            "task_id": str(commit.task_id),
            "worker_run_id": str(commit.worker_run_id),
            "output_hash": commit.output_hash,
            "model_run_id": str(commit.model_run_id),
            "evidence_bundle_version": commit.evidence_bundle_version,
            "manifest_hash": commit.manifest_hash,
        }

    @staticmethod
    def _stop_reason(
        *,
        gap_rows: tuple[Any, ...],
        has_source_failures: bool,
        has_contradictions: bool,
        has_excluded: bool,
        budget: BudgetSnapshot,
        task_state: str,
    ) -> str:
        gap_causes = {str(row.caused_by).casefold() for row in gap_rows}
        if any("deadline" in cause for cause in gap_causes):
            return "deadline_reached"
        if budget.remaining_cost_usd == 0:
            return "budget_exhausted"
        if budget.remaining_source_slots == 0:
            return "source_budget_exhausted"
        if has_source_failures:
            return "source_failure"
        if gap_rows:
            return "evidence_gap"
        if has_contradictions:
            return "unresolved_contradiction"
        if has_excluded:
            return "evidence_limitations"
        if task_state == "PARTIAL":
            return "partial_runtime"
        return "evidence_sufficient"

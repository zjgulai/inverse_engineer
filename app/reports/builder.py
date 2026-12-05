"""ReportBundle assembly from exact PostgreSQL dossier facts."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID, uuid5

from pydantic import ValidationError
from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models.evidence import (
    ACLCheckRun,
    Chunk,
    Claim,
    ClaimEvidence,
    KnowledgeIndexState,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.reports import Report
from app.db.models.research import (
    research_contract_revisions,
    research_contracts,
    research_dossier_versions,
    research_evidence_bundle_versions,
)
from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
    EvidenceRelation,
    ValidationState,
)
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportEvidence,
    ReportSection,
    ValidationSummary,
)
from app.reports.publication import _derive_validation_summary, validate_report_bundle
from app.research.contracts import ResearchContract
from app.research.dossier import ResearchDossier, _dossier_semantic_payload, _sha256
from app.validation.metrics import verify_succeeded_metric_claim

_WORKER_SECTIONS: Mapping[str, ReportSection] = {
    "channel_radar": ReportSection.CHANNEL_ANALYSIS,
    "voc_jtbd": ReportSection.VOC_JTBD,
    "red_team": ReportSection.ADVERSARIAL_AUDIT,
}


class ReportBuildError(ValueError):
    """Fail-closed report bundle build outcome with a stable safe code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class ReportBundleBuilder(Protocol):
    async def build(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        report_id: UUID,
        dossier_id: UUID,
        dossier_revision: int,
    ) -> ReportBundle: ...


@dataclass(frozen=True)
class ReportEvidenceFact:
    """One exact claim-evidence row joined to its current chunk/source chain."""

    claim_id: UUID
    claim_evidence_id: UUID
    chunk_id: UUID
    relation: EvidenceRelation
    root_source_id: UUID
    entailment_verified: bool
    evidence_valid: bool
    numeric_reproduced: bool | None
    source_id: UUID
    source_revision_id: UUID
    source_root_source_id: UUID | None
    source_locator: str
    chunk_status: str
    revision_status: str
    source_status: str
    sync_status: str | None
    current_source_revision_id: UUID | None
    locator_span: str
    quote: str

    @property
    def is_current_valid(self) -> bool:
        return (
            self.entailment_verified
            and self.evidence_valid
            and self.chunk_status == "active"
            and self.revision_status == "active"
            and self.source_status == "active"
            and self.sync_status == "succeeded"
            and self.current_source_revision_id == self.source_revision_id
        )

    @property
    def bound_root_source_id(self) -> UUID:
        if self.source_root_source_id is not None:
            return self.source_root_source_id
        return self.source_id


def _section_for(claim: ClaimRecord) -> ReportSection:
    return _WORKER_SECTIONS.get(claim.created_by_worker, ReportSection.REASONING_CHAIN)


def _evidence_record(
    tenant_key: str, fact: ReportEvidenceFact
) -> ClaimEvidenceRecord:
    return ClaimEvidenceRecord(
        claim_evidence_id=fact.claim_evidence_id,
        tenant_key=tenant_key,
        claim_id=fact.claim_id,
        chunk_id=fact.chunk_id,
        relation=fact.relation,
        root_source_id=fact.root_source_id,
        entailment_verified=fact.entailment_verified,
        evidence_valid=fact.evidence_valid,
        numeric_reproduced=fact.numeric_reproduced,
    )


def assemble_report_bundle(
    *,
    tenant_key: str,
    task_id: UUID,
    report_id: UUID,
    report_version: int,
    dossier: ResearchDossier,
    contract: ResearchContract,
    claims: Mapping[UUID, ClaimRecord],
    evidence: Mapping[UUID, tuple[ReportEvidenceFact, ...]],
    metric_replays: Mapping[UUID, bool],
    generated_at: datetime,
    audit_id: UUID,
) -> ReportBundle:
    """Assemble one publishable bundle from exact facts, failing closed on drift."""

    if dossier.tenant_key != tenant_key or dossier.task_id != task_id:
        raise ReportBuildError("DOSSIER_SCOPE_MISMATCH")
    if (
        contract.task_id != task_id
        or contract.revision != dossier.research_contract_revision
    ):
        raise ReportBuildError("CONTRACT_REVISION_MISMATCH")
    if report_version < 1:
        raise ReportBuildError("REPORT_VERSION_INVALID")

    classified_ids = (*dossier.executive_summary_claim_ids, *dossier.body_claim_ids)
    supplied_ids = set(claims)
    if (
        supplied_ids != set(classified_ids)
        or supplied_ids & set(dossier.excluded_claim_ids)
    ):
        raise ReportBuildError("CLAIM_OUTSIDE_DOSSIER")

    summaries = {summary.claim_id: summary for summary in dossier.claim_summaries}
    section_by_claim: dict[UUID, ReportSection] = {}
    evidence_records_by_claim: dict[UUID, tuple[ClaimEvidenceRecord, ...]] = {}
    counter_records_by_claim: dict[UUID, tuple[ClaimEvidenceRecord, ...]] = {}
    for claim_id in sorted(classified_ids, key=str):
        claim = claims[claim_id]
        summary = summaries[claim_id]
        if claim.task_id != task_id:
            raise ReportBuildError("CLAIM_SCOPE_MISMATCH")
        if (
            claim.statement != summary.statement
            or claim.confidence_level.value != summary.confidence
            or claim.validation_state.value != summary.validation_state
        ):
            raise ReportBuildError("CLAIM_DOSSIER_MISMATCH")

        facts = evidence.get(claim_id, ())
        fact_ids = [fact.claim_evidence_id for fact in facts]
        if len(fact_ids) != len(set(fact_ids)):
            raise ReportBuildError("EVIDENCE_DUPLICATE")
        for fact in facts:
            if not fact.is_current_valid:
                raise ReportBuildError("EVIDENCE_NOT_CURRENT")
            if fact.root_source_id != fact.bound_root_source_id:
                raise ReportBuildError("EVIDENCE_ROOT_MISMATCH")
        supporting = tuple(
            sorted(
                (fact for fact in facts if fact.relation is EvidenceRelation.SUPPORTS),
                key=lambda fact: fact.claim_evidence_id,
            )
        )
        counter = tuple(
            sorted(
                (
                    fact
                    for fact in facts
                    if fact.relation is EvidenceRelation.CONTRADICTS
                ),
                key=lambda fact: fact.claim_evidence_id,
            )
        )
        if not supporting:
            raise ReportBuildError("EVIDENCE_SUPPORT_MISSING")
        if claim.validation_state is ValidationState.CONTESTED and not counter:
            raise ReportBuildError("EVIDENCE_SIDE_MISSING")
        if claim.claim_type is ClaimType.CALCULATION:
            replay_verified = metric_replays.get(claim_id) is True
            all_reproduced = all(
                fact.numeric_reproduced is True for fact in supporting
            )
            if not replay_verified or not all_reproduced:
                raise ReportBuildError("METRIC_REPLAY_MISSING")

        section_by_claim[claim_id] = _section_for(claim)
        evidence_records_by_claim[claim_id] = tuple(
            _evidence_record(tenant_key, fact) for fact in supporting
        )
        counter_records_by_claim[claim_id] = tuple(
            _evidence_record(tenant_key, fact) for fact in counter
        )

    order_by_section: dict[ReportSection, int] = {}
    report_claims: list[ReportClaim] = []
    for claim_id in sorted(classified_ids, key=str):
        section = section_by_claim[claim_id]
        order = order_by_section.get(section, 0)
        order_by_section[section] = order + 1
        report_claims.append(
            ReportClaim(
                claim=claims[claim_id],
                section=section,
                order=order,
                evidence=evidence_records_by_claim[claim_id],
                counter_evidence=counter_records_by_claim[claim_id],
            )
        )

    evidence_map = tuple(
        sorted(
            (
                ReportEvidence(
                    claim_evidence_id=fact.claim_evidence_id,
                    claim_id=fact.claim_id,
                    chunk_id=fact.chunk_id,
                    source_id=fact.source_id,
                    source_revision_id=fact.source_revision_id,
                    root_source_id=fact.root_source_id,
                    source_locator=fact.source_locator,
                    locator_span=fact.locator_span,
                    is_stale=False,
                    quote=fact.quote,
                    citation_id=None,
                )
                for facts in evidence.values()
                for fact in facts
            ),
            key=lambda item: item.claim_evidence_id,
        )
    )

    # report_version is the neutral pre-publish placeholder; the publish
    # service owns immutable version allocation.
    base = ReportBundle(
        tenant_key=tenant_key,
        task_id=task_id,
        report_id=report_id,
        report_version=report_version,
        audit_id=audit_id,
        research_contract=contract,
        generated_at=generated_at,
        data_cutoff_at=dossier.data_cutoff_at,
        executive_claim_ids=tuple(dossier.executive_summary_claim_ids),
        claims=tuple(report_claims),
        recommendations=(),
        evidence_map=evidence_map,
        missing_sources=tuple(dossier.missing_sources),
        validation_summary=ValidationSummary(
            publishable_claims=0,
            supported_claims=0,
            contested_claims=0,
            insufficient_claims=0,
            rejected_claims=0,
            stale_claims=0,
            missing_sources=len(dossier.missing_sources),
        ),
    )
    bundle = base.model_copy(
        update={"validation_summary": _derive_validation_summary(base)}
    )
    validate_report_bundle(bundle)
    return bundle


class PostgresReportBundleBuilder:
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
        report_id: UUID,
        dossier_id: UUID,
        dossier_revision: int,
    ) -> ReportBundle:
        return await self._build_once(
            tenant_key=tenant_key,
            task_id=task_id,
            report_id=report_id,
            dossier_id=dossier_id,
            dossier_revision=dossier_revision,
        )

    async def _build_once(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        report_id: UUID,
        dossier_id: UUID,
        dossier_revision: int,
    ) -> ReportBundle:
        if not tenant_key.strip():
            raise ReportBuildError("REPORT_SCOPE_MISMATCH")
        if dossier_revision < 1:
            raise ReportBuildError("DOSSIER_SCOPE_MISMATCH")

        async with self._session_factory() as session, session.begin():
            await session.connection(
                execution_options={"isolation_level": "REPEATABLE READ"}
            )
            generated_at = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(generated_at, datetime):
                raise ReportBuildError("REPORT_FACT_SNAPSHOT_INVALID")

            report = (
                await session.execute(
                    select(Report).where(
                        Report.tenant_key == tenant_key,
                        Report.report_id == report_id,
                    )
                )
            ).scalar_one_or_none()
            if report is None or report.task_id != task_id:
                raise ReportBuildError("REPORT_SCOPE_MISMATCH")

            dossier = await self._load_dossier(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                dossier_id=dossier_id,
                dossier_revision=dossier_revision,
            )
            contract = await self._load_contract(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                dossier=dossier,
            )
            bundle_snapshot = await self._verify_bundle_acl_snapshot(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                dossier=dossier,
            )

            classified_ids = (
                *dossier.executive_summary_claim_ids,
                *dossier.body_claim_ids,
            )
            claim_rows = tuple(
                (
                    await session.execute(
                        select(Claim)
                        .where(
                            Claim.tenant_key == tenant_key,
                            Claim.task_id == task_id,
                            Claim.claim_id.in_(classified_ids),
                        )
                        .order_by(Claim.claim_id)
                    )
                )
                .scalars()
                .unique()
                .all()
            )
            claim_records: dict[UUID, ClaimRecord] = {}
            for claim_row in claim_rows:
                if (
                    claim_row.valid_until is not None
                    and claim_row.valid_until <= generated_at
                ):
                    raise ReportBuildError("CLAIM_EXPIRED")
                claim_records[claim_row.claim_id] = ClaimRecord(
                    claim_id=claim_row.claim_id,
                    task_id=claim_row.task_id,
                    claim_type=claim_row.claim_type,
                    statement=claim_row.statement,
                    subject_entity_ids=list(claim_row.subject_entity_ids),
                    metric_definition_id=claim_row.metric_definition_id,
                    event_time_start=claim_row.event_time_start,
                    event_time_end=claim_row.event_time_end,
                    valid_until=claim_row.valid_until,
                    confidence_level=claim_row.confidence_level,
                    validation_state=claim_row.validation_state,
                    created_by_worker=claim_row.created_by_worker,
                    model_run_id=claim_row.model_run_id,
                )
            metric_replays = await self._load_metric_replays(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                claim_rows=claim_rows,
            )
            evidence_facts = await self._load_evidence_facts(
                session,
                tenant_key=tenant_key,
                claim_ids=classified_ids,
            )
            # Retrieval currency is checked after exact binding so a mutated
            # fact reports its precise fail-closed code before the coarser
            # generation gate.
            await self._verify_retrieval_currency(
                session,
                tenant_key=tenant_key,
                bundle_snapshot=bundle_snapshot,
            )
            audit_id = uuid5(
                task_id,
                "m1a-report-build-audit:"
                f"{tenant_key}:{report_id}:{dossier_id}:{dossier.dossier_revision}",
            )
            return assemble_report_bundle(
                tenant_key=tenant_key,
                task_id=task_id,
                report_id=report_id,
                report_version=1,
                dossier=dossier,
                contract=contract,
                claims=claim_records,
                evidence=evidence_facts,
                metric_replays=metric_replays,
                generated_at=generated_at,
                audit_id=audit_id,
            )

    @staticmethod
    async def _load_dossier(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        dossier_id: UUID,
        dossier_revision: int,
    ) -> ResearchDossier:
        dossier_row = (
            await session.execute(
                select(research_dossier_versions).where(
                    research_dossier_versions.c.tenant_key == tenant_key,
                    research_dossier_versions.c.task_id == task_id,
                    research_dossier_versions.c.version == dossier_revision,
                )
            )
        ).one_or_none()
        if dossier_row is None or dossier_row.dossier_id != dossier_id:
            raise ReportBuildError("DOSSIER_SCOPE_MISMATCH")
        try:
            dossier = ResearchDossier.model_validate(dossier_row.dossier_payload)
        except (TypeError, ValidationError) as error:
            raise ReportBuildError("DOSSIER_REPLAY_CONFLICT") from error
        if (
            dossier.tenant_key != tenant_key
            or dossier.task_id != task_id
            or dossier.dossier_id != dossier_id
            or dossier.dossier_revision != dossier_row.version
            or dossier_row.contract_revision != dossier.research_contract_revision
            or dossier_row.evidence_bundle_version != dossier.evidence_bundle_version
            or dossier_row.task_status != dossier.task_status.value
            or dossier_row.data_cutoff_at != dossier.data_cutoff_at
            or dossier_row.dossier_hash != _sha256(_dossier_semantic_payload(dossier))
        ):
            raise ReportBuildError("DOSSIER_REPLAY_CONFLICT")
        return dossier

    @staticmethod
    async def _load_contract(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        dossier: ResearchDossier,
    ) -> ResearchContract:
        contract_row = (
            await session.execute(
                select(research_contracts).where(
                    research_contracts.c.tenant_key == tenant_key,
                    research_contracts.c.task_id == task_id,
                )
            )
        ).one_or_none()
        if (
            contract_row is None
            or contract_row.current_revision != dossier.research_contract_revision
        ):
            raise ReportBuildError("CONTRACT_REVISION_MISMATCH")
        revision_row = (
            await session.execute(
                select(research_contract_revisions).where(
                    research_contract_revisions.c.tenant_key == tenant_key,
                    research_contract_revisions.c.task_id == task_id,
                    research_contract_revisions.c.contract_id
                    == contract_row.contract_id,
                    research_contract_revisions.c.revision
                    == dossier.research_contract_revision,
                )
            )
        ).one_or_none()
        if revision_row is None:
            raise ReportBuildError("CONTRACT_REVISION_MISMATCH")
        try:
            contract = ResearchContract.model_validate(revision_row.contract_payload)
        except (TypeError, ValidationError) as error:
            raise ReportBuildError("CONTRACT_REVISION_MISMATCH") from error
        if (
            contract.contract_hash != revision_row.contract_hash
            or contract.revision != dossier.research_contract_revision
            or contract.task_id != task_id
        ):
            raise ReportBuildError("CONTRACT_REVISION_MISMATCH")
        return contract

    @staticmethod
    async def _verify_bundle_acl_snapshot(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        dossier: ResearchDossier,
    ) -> tuple[UUID, int, int]:
        """Return (acl_run_user_id, acl_epoch, index_generation) after validation."""

        bundle_row = (
            await session.execute(
                select(research_evidence_bundle_versions).where(
                    research_evidence_bundle_versions.c.tenant_key == tenant_key,
                    research_evidence_bundle_versions.c.task_id == task_id,
                    research_evidence_bundle_versions.c.evidence_bundle_version
                    == dossier.evidence_bundle_version,
                )
            )
        ).one_or_none()
        if bundle_row is None:
            raise ReportBuildError("EVIDENCE_BUNDLE_VERSION_MISMATCH")
        acl_run = (
            await session.execute(
                select(ACLCheckRun).where(
                    ACLCheckRun.tenant_key == tenant_key,
                    ACLCheckRun.acl_check_run_id == bundle_row.acl_snapshot_id,
                )
            )
        ).scalar_one_or_none()
        if acl_run is None or acl_run.status != "succeeded":
            raise ReportBuildError("EVIDENCE_BUNDLE_VERSION_MISMATCH")
        return acl_run.user_id, acl_run.acl_epoch, bundle_row.index_generation

    @staticmethod
    async def _verify_retrieval_currency(
        session: AsyncSession,
        *,
        tenant_key: str,
        bundle_snapshot: tuple[UUID, int, int],
    ) -> None:
        acl_user_id, acl_epoch, index_generation = bundle_snapshot
        newer_epoch_count = await session.scalar(
            select(func.count())
            .select_from(ACLCheckRun)
            .where(
                ACLCheckRun.tenant_key == tenant_key,
                ACLCheckRun.user_id == acl_user_id,
                ACLCheckRun.status == "succeeded",
                ACLCheckRun.acl_epoch > acl_epoch,
            )
        )
        if newer_epoch_count:
            raise ReportBuildError("ACL_EPOCH_ADVANCED")
        index_row = (
            await session.execute(
                select(KnowledgeIndexState).where(
                    KnowledgeIndexState.tenant_key == tenant_key
                )
            )
        ).scalar_one_or_none()
        current_generation = index_row.generation if index_row is not None else 0
        if current_generation != index_generation:
            raise ReportBuildError("INDEX_GENERATION_MISMATCH")

    @staticmethod
    async def _load_metric_replays(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_rows: tuple[Claim, ...],
    ) -> dict[UUID, bool]:
        metric_replays: dict[UUID, bool] = {}
        for claim_row in claim_rows:
            if claim_row.claim_type != "calculation":
                continue
            if claim_row.metric_definition_id is None:
                metric_replays[claim_row.claim_id] = False
                continue
            replay = await verify_succeeded_metric_claim(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                claim_id=claim_row.claim_id,
                metric_definition_id=claim_row.metric_definition_id,
                model_run_id=claim_row.model_run_id,
            )
            metric_replays[claim_row.claim_id] = replay is not None
        return metric_replays

    @staticmethod
    async def _load_evidence_facts(
        session: AsyncSession,
        *,
        tenant_key: str,
        claim_ids: tuple[UUID, ...],
    ) -> dict[UUID, tuple[ReportEvidenceFact, ...]]:
        if not claim_ids:
            return {}
        evidence_ids = frozenset(
            (
                await session.execute(
                    select(ClaimEvidence.claim_evidence_id).where(
                        ClaimEvidence.tenant_key == tenant_key,
                        ClaimEvidence.claim_id.in_(claim_ids),
                    )
                )
            ).scalars()
        )
        evidence_rows = (
            await session.execute(
                select(
                    ClaimEvidence.claim_id,
                    ClaimEvidence.claim_evidence_id,
                    ClaimEvidence.relation,
                    ClaimEvidence.entailment_verified,
                    ClaimEvidence.evidence_valid,
                    ClaimEvidence.numeric_reproduced,
                    ClaimEvidence.root_source_id.label("claim_evidence_root_id"),
                    Chunk.chunk_id,
                    Chunk.status.label("chunk_status"),
                    Chunk.spans,
                    Chunk.content_text,
                    SourceRevision.source_revision_id,
                    SourceRevision.status.label("revision_status"),
                    Source.source_id,
                    Source.root_source_id.label("source_root_id"),
                    Source.source_locator,
                    Source.status.label("source_status"),
                    SourceSyncState.sync_status,
                    SourceSyncState.current_source_revision_id,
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
                )
                .order_by(ClaimEvidence.claim_id, ClaimEvidence.claim_evidence_id)
            )
        ).all()
        if len(evidence_rows) != len(evidence_ids):
            raise ReportBuildError("EVIDENCE_BINDING_INCOMPLETE")

        grouped: dict[UUID, list[ReportEvidenceFact]] = {}
        for row in evidence_rows:
            fact = ReportEvidenceFact(
                claim_id=row.claim_id,
                claim_evidence_id=row.claim_evidence_id,
                chunk_id=row.chunk_id,
                relation=EvidenceRelation(row.relation),
                root_source_id=row.claim_evidence_root_id,
                entailment_verified=row.entailment_verified,
                evidence_valid=row.evidence_valid,
                numeric_reproduced=row.numeric_reproduced,
                source_id=row.source_id,
                source_revision_id=row.source_revision_id,
                source_root_source_id=row.source_root_id,
                source_locator=row.source_locator,
                chunk_status=row.chunk_status,
                revision_status=row.revision_status,
                source_status=row.source_status,
                sync_status=row.sync_status,
                current_source_revision_id=row.current_source_revision_id,
                locator_span=json.dumps(
                    row.spans,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                quote=row.content_text,
            )
            if not fact.is_current_valid:
                raise ReportBuildError("EVIDENCE_NOT_CURRENT")
            if fact.root_source_id != fact.bound_root_source_id:
                raise ReportBuildError("EVIDENCE_ROOT_MISMATCH")
            grouped.setdefault(row.claim_id, []).append(fact)
        return {
            claim_id: tuple(facts) for claim_id, facts in grouped.items()
        }

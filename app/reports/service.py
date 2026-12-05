"""Immutable, idempotent and concurrency-safe report publishing."""

from __future__ import annotations

from hashlib import sha256
from json import dumps
from typing import Any, Protocol, cast
from uuid import UUID, uuid4, uuid5

from pydantic import NonNegativeInt, ValidationError
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import DomainError, ResourceNotFound
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.reports import (
    Report,
    ReportVersion,
    ReportVersionClaim,
    ReportVersionEvidence,
    ReportVersionManifest,
)
from app.db.models.research import research_dossier_versions
from app.db.models.runtime import OutboxEvent
from app.reports.contracts import ReportBundle
from app.reports.publication import validate_report_bundle
from app.reports.renderer import ReportRenderer
from app.reports.storage import ArtifactStore
from app.research.dossier import ResearchDossier, _dossier_semantic_payload, _sha256

_PROMPT_TEMPLATE_VERSION = "report-service@1"
_MEDIA_TYPE = "text/html; charset=utf-8"
# Runtime coordinates: they differ between builds of identical report content.
_RUNTIME_BUNDLE_FIELDS = frozenset({"report_version", "audit_id", "generated_at"})
_REPORT_READY_STATUSES = frozenset({"draft", "failed", "stale"})
COMPLETION_EVENT_TYPE = "report.publish.completed"


class PublishedReport(ContractModel):
    report_id: str
    report_version: NonNegativeInt
    content_hash: SHA256Hex
    artifact_key: str
    media_type: str
    status: str
    summary: str
    created_at: AwareUTCDateTime


class ReportVersionView(ContractModel):
    report_id: str
    report_version: NonNegativeInt
    status: str
    content_hash: SHA256Hex
    artifact_key: str
    media_type: str
    html: str


class ReportRowVersionConflict(DomainError):
    code = "REPORT_ROW_VERSION_CONFLICT"
    public_message = "Report changed concurrently; retry with the current row version."


class ReportVersionNotRevalidated(DomainError):
    code = "LEGACY_NOT_REVALIDATED"
    public_message = "Report version predates immutable lineage and cannot be served."


class ReportPublishRejected(DomainError):
    code = "REPORT_PUBLISH_REJECTED"
    public_message = "Report publish was rejected."

    def __init__(self, *, reason_code: str, audit_context_id: UUID) -> None:
        super().__init__(audit_context_id=audit_context_id)
        self.reason_code = reason_code


class ReportService(Protocol):
    async def publish(
        self,
        *,
        bundle: ReportBundle,
        expected_report_row_version: int,
        idempotency_key: NonEmptyStr,
    ) -> PublishedReport: ...

    async def get_version(
        self,
        *,
        tenant_key: str,
        report_id: UUID,
        report_version: int,
    ) -> ReportVersionView: ...


class DatabaseReportService:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        artifact_store: ArtifactStore,
        audit_service: AuditService,
        renderer: ReportRenderer | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._artifact_store = artifact_store
        self._audit_service = audit_service
        self._renderer = renderer or ReportRenderer()

    async def publish(
        self,
        *,
        bundle: ReportBundle,
        expected_report_row_version: int,
        idempotency_key: NonEmptyStr,
    ) -> PublishedReport:
        if not idempotency_key.strip():
            raise ValueError("idempotency_key must be non-empty")
        if expected_report_row_version < 1:
            raise ValueError("expected_report_row_version must be a positive row version")
        validate_report_bundle(bundle)
        summary_text = executive_summary_text(bundle)
        if not summary_text:
            raise ReportPublishRejected(
                reason_code="EXECUTIVE_SUMMARY_MISSING",
                audit_context_id=report_id_for_error(bundle.report_id),
            )
        bundle_hash = bundle_content_hash(bundle)
        audit_correlation_id = uuid5(
            bundle.task_id,
            f"report-publish:{bundle.tenant_key}:{bundle.report_id}:{idempotency_key}",
        )

        async with self._session_factory() as session, session.begin():
            occurred_at = await session.scalar(select(func.statement_timestamp()))
            report = (
                await session.execute(
                    select(Report)
                    .where(
                        Report.tenant_key == bundle.tenant_key,
                        Report.report_id == bundle.report_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if report is None or report.task_id != bundle.task_id:
                raise ResourceNotFound(audit_context_id=report_id_for_error(bundle.report_id))

            existing = (
                await session.scalars(
                    select(ReportVersion)
                    .join(
                        ReportVersionManifest,
                        (ReportVersionManifest.tenant_key == ReportVersion.tenant_key)
                        & (ReportVersionManifest.report_id == ReportVersion.report_id)
                        & (ReportVersionManifest.report_version == ReportVersion.version),
                    )
                    .where(
                        ReportVersion.tenant_key == bundle.tenant_key,
                        ReportVersion.report_id == bundle.report_id,
                        ReportVersionManifest.bundle_hash == bundle_hash,
                    )
                    .order_by(ReportVersion.version.desc())
                    .limit(1)
                )
            ).first()
            if existing is not None:
                return PublishedReport(
                    report_id=str(existing.report_id),
                    report_version=existing.version,
                    content_hash=existing.content_hash,
                    artifact_key=existing.artifact_key,
                    media_type=existing.media_type,
                    status=existing.status,
                    summary=existing.summary or "",
                    created_at=existing.created_at,
                )

            dossier = await self._load_current_dossier(
                session,
                tenant_key=bundle.tenant_key,
                task_id=bundle.task_id,
                report_id=bundle.report_id,
            )
            _verify_bundle_matches_dossier(bundle, dossier)

            max_version = (
                await session.execute(
                    select(func.coalesce(func.max(ReportVersion.version), 0)).where(
                        ReportVersion.tenant_key == bundle.tenant_key,
                        ReportVersion.report_id == bundle.report_id,
                    )
                )
            ).scalar_one()
            report_version = int(max_version) + 1
            versioned_bundle = bundle.model_copy(update={"report_version": report_version})
            rendered = self._renderer.render(versioned_bundle)

            artifact = await self._artifact_store.put_once(
                tenant_key=bundle.tenant_key,
                content_hash=rendered.content_sha256,
                body=rendered.html.encode("utf-8"),
                media_type=_MEDIA_TYPE,
                metadata={
                    "report-id": str(bundle.report_id),
                    "report-version": str(report_version),
                },
            )

            session.add(
                ReportVersion(
                    tenant_key=bundle.tenant_key,
                    report_id=bundle.report_id,
                    version=report_version,
                    content_hash=artifact.content_hash,
                    artifact_key=artifact.object_key,
                    media_type=artifact.media_type,
                    status="ready",
                    summary=summary_text,
                )
            )
            session.add(
                ReportVersionManifest(
                    tenant_key=bundle.tenant_key,
                    report_id=bundle.report_id,
                    report_version=report_version,
                    bundle_hash=bundle_hash,
                    rendered_manifest_hash=rendered_manifest_hash(rendered.manifest),
                    executive_summary=summary_text,
                    dossier_id=dossier.dossier_id,
                    dossier_revision=dossier.dossier_revision,
                    contract_revision=dossier.research_contract_revision,
                    generated_at=versioned_bundle.generated_at,
                )
            )
            executive_ids = set(bundle.executive_claim_ids)
            for claim in sorted(
                bundle.claims,
                key=lambda item: (
                    item.section.value,
                    item.order,
                    str(item.claim.claim_id),
                ),
            ):
                session.add(
                    ReportVersionClaim(
                        tenant_key=bundle.tenant_key,
                        report_id=bundle.report_id,
                        report_version=report_version,
                        claim_id=claim.claim.claim_id,
                        section=claim.section.value,
                        claim_order=claim.order,
                        is_executive=claim.claim.claim_id in executive_ids,
                    )
                )
            for evidence in bundle.evidence_map:
                session.add(
                    ReportVersionEvidence(
                        tenant_key=bundle.tenant_key,
                        report_id=bundle.report_id,
                        report_version=report_version,
                        claim_evidence_id=evidence.claim_evidence_id,
                        claim_id=evidence.claim_id,
                        chunk_id=evidence.chunk_id,
                        source_id=evidence.source_id,
                        source_revision_id=evidence.source_revision_id,
                        resource_id=None,
                        root_source_id=evidence.root_source_id,
                    )
                )

            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=bundle.tenant_key,
                    correlation_id=audit_correlation_id,
                    actor_principal_id=None,
                    action="report.publish",
                    object_type="report",
                    object_id=str(bundle.report_id),
                    task_id=bundle.task_id,
                    session_id=None,
                    model_run_id=None,
                    prompt_template_version=_PROMPT_TEMPLATE_VERSION,
                    input_source_ids=(),
                    parameters_summary_hash=bundle_hash,
                    result_hash=artifact.content_hash,
                    occurred_at=occurred_at,
                    outcome=AuditOutcome.SUCCESS,
                    safe_error_code=None,
                ),
            )
            await session.execute(
                pg_insert(OutboxEvent)
                .values(
                    tenant_key=bundle.tenant_key,
                    outbox_event_id=uuid4(),
                    correlation_id=uuid5(
                        bundle.task_id,
                        "report-completion:"
                        f"{bundle.tenant_key}:{bundle.report_id}:{report_version}",
                    ),
                    aggregate_type="report",
                    aggregate_id=str(bundle.report_id),
                    event_type=COMPLETION_EVENT_TYPE,
                    idempotency_key=(
                        f"{COMPLETION_EVENT_TYPE}:{bundle.tenant_key}:"
                        f"{bundle.report_id}:{report_version}"
                    ),
                    payload={
                        "report_id": str(bundle.report_id),
                        "report_version": report_version,
                        "task_id": str(bundle.task_id),
                        "bundle_hash": bundle_hash,
                        "content_hash": artifact.content_hash,
                    },
                )
                .on_conflict_do_nothing(
                    index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
                )
            )

            new_status = (
                "ready" if report.status in _REPORT_READY_STATUSES else report.status
            )
            cas_result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(Report)
                    .where(
                        Report.tenant_key == bundle.tenant_key,
                        Report.report_id == bundle.report_id,
                        Report.row_version == expected_report_row_version,
                    )
                    .values(
                        current_version=report_version,
                        status=new_status,
                        row_version=Report.row_version + 1,
                    )
                ),
            )
            if cas_result.rowcount != 1:
                raise ReportRowVersionConflict(
                    audit_context_id=report_id_for_error(bundle.report_id)
                )

            version_row = (
                await session.execute(
                    select(ReportVersion).where(
                        ReportVersion.tenant_key == bundle.tenant_key,
                        ReportVersion.report_id == bundle.report_id,
                        ReportVersion.version == report_version,
                    )
                )
            ).scalar_one()
            return PublishedReport(
                report_id=str(bundle.report_id),
                report_version=report_version,
                content_hash=artifact.content_hash,
                artifact_key=artifact.object_key,
                media_type=artifact.media_type,
                status="ready",
                summary=summary_text,
                created_at=version_row.created_at,
            )

    async def get_version(
        self,
        *,
        tenant_key: str,
        report_id: UUID,
        report_version: int,
    ) -> ReportVersionView:
        parsed_report_id = report_id_for_error(report_id)
        async with self._session_factory() as session:
            version = (
                await session.execute(
                    select(ReportVersion).where(
                        ReportVersion.tenant_key == tenant_key,
                        ReportVersion.report_id == parsed_report_id,
                        ReportVersion.version == report_version,
                    )
                )
            ).scalar_one_or_none()
            if version is None:
                raise ResourceNotFound(audit_context_id=parsed_report_id)
            manifest = (
                await session.execute(
                    select(ReportVersionManifest).where(
                        ReportVersionManifest.tenant_key == tenant_key,
                        ReportVersionManifest.report_id == parsed_report_id,
                        ReportVersionManifest.report_version == report_version,
                    )
                )
            ).scalar_one_or_none()
            if manifest is None:
                raise ReportVersionNotRevalidated(audit_context_id=parsed_report_id)
            artifact = await self._artifact_store.get(
                tenant_key=tenant_key,
                content_hash=version.content_hash,
            )
            return ReportVersionView(
                report_id=str(version.report_id),
                report_version=version.version,
                status=version.status,
                content_hash=version.content_hash,
                artifact_key=version.artifact_key,
                media_type=version.media_type,
                html=artifact.body.decode("utf-8"),
            )

    async def _load_current_dossier(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        report_id: UUID,
    ) -> ResearchDossier:
        row = (
            await session.execute(
                select(
                    research_dossier_versions.c.version,
                    research_dossier_versions.c.dossier_payload,
                    research_dossier_versions.c.dossier_hash,
                )
                .where(
                    research_dossier_versions.c.tenant_key == tenant_key,
                    research_dossier_versions.c.task_id == task_id,
                )
                .order_by(research_dossier_versions.c.version.desc())
                .limit(1)
            )
        ).first()
        if row is None:
            raise _dossier_mismatch(report_id)
        try:
            dossier = ResearchDossier.model_validate(row.dossier_payload)
        except ValidationError as error:
            raise _dossier_mismatch(report_id) from error
        if (
            dossier.dossier_revision != row.version
            or dossier.tenant_key != tenant_key
            or dossier.task_id != task_id
            or row.dossier_hash != _sha256(_dossier_semantic_payload(dossier))
        ):
            raise _dossier_mismatch(report_id)
        return dossier


def bundle_content_hash(bundle: ReportBundle) -> SHA256Hex:
    """Canonical bundle identity over everything except runtime coordinates."""

    payload = bundle.model_dump(mode="json", exclude=set(_RUNTIME_BUNDLE_FIELDS))
    return _canonical_sha256(payload)


def rendered_manifest_hash(manifest: dict[str, object]) -> SHA256Hex:
    return _canonical_sha256(manifest)


def executive_summary_text(bundle: ReportBundle) -> str:
    """Real display text for the executive summary, never a content hash."""

    selected = set(bundle.executive_claim_ids)
    statements = [
        claim.claim.statement
        for claim in sorted(
            bundle.claims,
            key=lambda item: (item.section.value, item.order, str(item.claim.claim_id)),
        )
        if claim.claim.claim_id in selected
    ]
    return "\n".join(statements).strip()


def report_id_for_error(value: str | UUID) -> UUID:
    if isinstance(value, UUID):
        return value
    try:
        return UUID(value)
    except ValueError as error:
        raise ValueError("report_id must be a valid UUID") from error


def _canonical_sha256(payload: object) -> SHA256Hex:
    return sha256(
        dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()


def _dossier_mismatch(report_id: str | UUID) -> ReportPublishRejected:
    return ReportPublishRejected(
        reason_code="DOSSIER_REVISION_MISMATCH",
        audit_context_id=report_id_for_error(report_id),
    )


def _verify_bundle_matches_dossier(bundle: ReportBundle, dossier: ResearchDossier) -> None:
    """Fail closed unless the bundle is exactly the current dossier revision."""

    if dossier.tenant_key != bundle.tenant_key or dossier.task_id != bundle.task_id:
        raise _dossier_mismatch(bundle.report_id)
    if dossier.research_contract_revision != bundle.research_contract.revision:
        raise _dossier_mismatch(bundle.report_id)
    classified = {*dossier.executive_summary_claim_ids, *dossier.body_claim_ids}
    bundle_claim_ids = {claim.claim.claim_id for claim in bundle.claims}
    if bundle_claim_ids != set(classified):
        raise _dossier_mismatch(bundle.report_id)
    if set(bundle.executive_claim_ids) != set(dossier.executive_summary_claim_ids):
        raise _dossier_mismatch(bundle.report_id)
    if set(dossier.excluded_claim_ids) & bundle_claim_ids:
        raise _dossier_mismatch(bundle.report_id)
    summaries = {summary.claim_id: summary for summary in dossier.claim_summaries}
    for report_claim in bundle.claims:
        summary = summaries.get(report_claim.claim.claim_id)
        if summary is None:
            raise _dossier_mismatch(bundle.report_id)
        if (
            report_claim.claim.statement != summary.statement
            or report_claim.claim.confidence_level.value != summary.confidence
            or report_claim.claim.validation_state.value != summary.validation_state
        ):
            raise _dossier_mismatch(bundle.report_id)
    if tuple(bundle.missing_sources) != tuple(dossier.missing_sources):
        raise _dossier_mismatch(bundle.report_id)
    if bundle.data_cutoff_at != dossier.data_cutoff_at:
        raise _dossier_mismatch(bundle.report_id)

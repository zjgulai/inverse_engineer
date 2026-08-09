from __future__ import annotations

from hashlib import sha256
from json import dumps
from typing import Protocol
from uuid import UUID

from pydantic import NonNegativeInt
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import ResourceNotFound
from app.core.types import AwareUTCDateTime, ContractModel, SHA256Hex
from app.db.models.reports import Report, ReportVersion
from app.reports.contracts import ReportBundle
from app.reports.renderer import ReportRenderer
from app.reports.storage import ArtifactStore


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


class ReportService(Protocol):
    async def publish(self, bundle: ReportBundle) -> PublishedReport: ...

    async def get_version(self, report_id: str, report_version: int) -> ReportVersionView: ...

    async def mark_stale(self, report_id: str, reason: str) -> None: ...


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

    async def publish(self, bundle: ReportBundle) -> PublishedReport:
        bundle_hash = _bundle_hash(bundle)

        async with self._session_factory() as session, session.begin():
            report = (
                await session.execute(
                    select(Report)
                    .where(Report.tenant_key == bundle.tenant_key, Report.report_id == bundle.report_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if report is None:
                raise ResourceNotFound(audit_context_id=report_id_for_error(bundle.report_id))

            if report.task_id != bundle.task_id:
                raise ResourceNotFound(audit_context_id=report_id_for_error(bundle.report_id))

            existing = (
                await session.execute(
                    select(ReportVersion)
                    .where(
                        ReportVersion.tenant_key == bundle.tenant_key,
                        ReportVersion.report_id == bundle.report_id,
                        ReportVersion.summary == bundle_hash,
                    )
                    .order_by(ReportVersion.version.desc())
                )
            ).scalar_one_or_none()
            if existing is not None:
                return PublishedReport(
                    report_id=str(existing.report_id),
                    report_version=existing.version,
                    content_hash=existing.content_hash,
                    artifact_key=existing.artifact_key,
                    media_type=existing.media_type,
                    status=existing.status,
                    summary=existing.summary,
                    created_at=existing.created_at,
                )

            max_version = (
                await session.execute(
                    select(func.coalesce(func.max(ReportVersion.version), 0)).where(
                        ReportVersion.tenant_key == bundle.tenant_key,
                        ReportVersion.report_id == bundle.report_id,
                    )
                )
            ).scalar_one()
            report_version = max_version + 1

            versioned_bundle = bundle.model_copy(update={"report_version": report_version})
            rendered = self._renderer.render(versioned_bundle)
            audited_at = versioned_time()

            artifact = await self._artifact_store.put_once(
                tenant_key=bundle.tenant_key,
                content_hash=rendered.content_sha256,
                body=rendered.html.encode("utf-8"),
                media_type="text/html; charset=utf-8",
                metadata={
                    "report-id": str(bundle.report_id),
                    "report-version": str(report_version),
                },
            )

            report_version_row = ReportVersion(
                tenant_key=bundle.tenant_key,
                report_id=bundle.report_id,
                version=report_version,
                content_hash=artifact.content_hash,
                artifact_key=artifact.object_key,
                media_type=artifact.media_type,
                status="ready",
                summary=bundle_hash,
            )
            session.add(report_version_row)

            if report.current_version != report_version:
                report.current_version = report_version
            if report.status in {"draft", "failed", "stale"}:
                report.status = "ready"

            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=bundle.tenant_key,
                    actor_principal_id=None,
                    action="report.publish",
                    object_type="report",
                    object_id=str(bundle.report_id),
                    task_id=bundle.task_id,
                    session_id=None,
                    model_run_id=None,
                    prompt_template_version="report-service@1",
                    input_source_ids=(),
                    parameters_summary_hash=bundle_hash,
                    result_hash=rendered.content_sha256,
                    occurred_at=audited_at,
                    outcome=AuditOutcome.SUCCESS,
                    safe_error_code=None,
                ),
            )

            return PublishedReport(
                report_id=str(bundle.report_id),
                report_version=report_version,
                content_hash=artifact.content_hash,
                artifact_key=artifact.object_key,
                media_type=artifact.media_type,
                status="ready",
                summary=bundle_hash,
                created_at=report_version_row.created_at,
            )

    async def get_version(self, report_id: str, report_version: int) -> ReportVersionView:
        async with self._session_factory() as session:
            versions = (
                await session.execute(
                    select(ReportVersion).where(
                        ReportVersion.report_id == report_id,
                        ReportVersion.version == report_version,
                    )
                )
            ).all()
            if len(versions) != 1:
                if len(versions) == 0:
                    raise ResourceNotFound(audit_context_id=report_id_for_error(report_id))
                raise ResourceNotFound(audit_context_id=report_id_for_error(report_id))

            version = versions[0][0]
            if version is None:
                raise ResourceNotFound(audit_context_id=report_id_for_error(report_id))

            artifact = await self._artifact_store.get(
                tenant_key=version.tenant_key,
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

    async def mark_stale(self, report_id: str, reason: str) -> None:
        if not reason:
            raise ValueError("mark_stale reason must be non-empty")

        async with self._session_factory() as session, session.begin():
            report = (
                await session.execute(
                    select(Report).where(Report.report_id == report_id).with_for_update()
                )
            ).scalar_one_or_none()
            if report is None:
                raise ResourceNotFound(audit_context_id=report_id_for_error(report_id))
            if report.status == "stale":
                return

            report.status = "stale"

            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=report.tenant_key,
                    actor_principal_id=None,
                    action="report.stale",
                    object_type="report",
                    object_id=str(report_id),
                    task_id=None,
                    session_id=None,
                    model_run_id=None,
                    prompt_template_version="report-service@1",
                    input_source_ids=(),
                    parameters_summary_hash=None,
                    result_hash=None,
                    occurred_at=versioned_time(),
                    outcome=AuditOutcome.SUCCESS,
                    safe_error_code=None,
                ),
            )


def _bundle_hash(bundle: ReportBundle) -> SHA256Hex:
    payload = bundle.model_dump(mode="json", exclude={"report_version", "report_id"})
    return sha256(dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def report_id_for_error(value: str | UUID) -> UUID:
    if isinstance(value, UUID):
        return value
    try:
        return UUID(value)
    except ValueError as error:
        raise ValueError("report_id must be a valid UUID") from error


def versioned_time() -> AwareUTCDateTime:
    from datetime import UTC, datetime

    return datetime.now(UTC)

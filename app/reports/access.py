"""One linearizable report authorization and artifact read use case.

`DatabaseReportReadService.read` runs the Principal ACL epoch check, the
one-time token check, the grant check, the report lineage check, every
internal resource permission and the content-hash verified artifact read
inside a single PostgreSQL transaction, and appends the access audit event
in that same transaction. A concurrent revocation therefore either commits
before the read (which then denies) or waits behind the read's row locks.
"""

from __future__ import annotations

import hashlib
import hmac
from typing import Literal, Protocol, cast
from uuid import UUID, uuid4

from pydantic import SecretStr
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import AccessDenied, DomainError, ResourceNotFound
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.identity import (
    Principal as PrincipalRow,
)
from app.db.models.identity import (
    PrincipalMembership,
    Resource,
    ResourceACL,
)
from app.db.models.reports import (
    ReportVersionEvidence,
    ReportVersionManifest,
    ReportVersionStateEvent,
)
from app.identity.contracts import AccessContext, PrincipalKind
from app.identity.report_tokens import ReportAccessService, ReportScope
from app.reports.service import ReportVersionNotRevalidated
from app.reports.storage import ArtifactHashMismatch, ArtifactStore

EffectiveReportState = Literal["ready", "partial", "stale", "superseded"]


class AuthorizedReportView(ContractModel):
    tenant_key: NonEmptyStr
    user_id: UUID
    report_id: UUID
    report_version: int
    scope: ReportScope
    effective_state: EffectiveReportState
    content_hash: SHA256Hex
    media_type: NonEmptyStr
    html: str | None
    expires_at: AwareUTCDateTime


class ReportArtifactMismatch(DomainError):
    code = "REPORT_ARTIFACT_MISMATCH"
    public_message = "Report artifact content could not be verified."


class ReportReadService(Protocol):
    async def read(
        self,
        *,
        token: SecretStr,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
    ) -> AuthorizedReportView: ...


class DatabaseReportReadService:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        access_service: ReportAccessService,
        artifact_store: ArtifactStore,
        audit_service: AuditService,
    ) -> None:
        self._session_factory = session_factory
        self._access_service = access_service
        self._artifact_store = artifact_store
        self._audit_service = audit_service

    async def read(
        self,
        *,
        token: SecretStr,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
    ) -> AuthorizedReportView:
        async with self._session_factory() as session, session.begin():
            occurred_at = await session.scalar(select(func.statement_timestamp()))
            authorization = await self._access_service.authorize_in_session(
                session,
                token=token,
                access=access,
                report_id=report_id,
                report_version=report_version,
                scope=scope,
            )
            if scope == "content":
                await self._require_revalidated_manifest(
                    session,
                    tenant_key=access.tenant_key,
                    report_id=report_id,
                    report_version=report_version,
                )
            effective_state = await self._effective_state(
                session,
                tenant_key=access.tenant_key,
                report_id=report_id,
                report_version=report_version,
                report_status=authorization.report_status,
            )
            await self._require_internal_resource_permissions(
                session,
                access=access,
                report_id=report_id,
                report_version=report_version,
            )
            html = (
                await self._load_verified_html(
                    tenant_key=access.tenant_key,
                    content_hash=authorization.content_hash,
                )
                if scope == "content"
                else None
            )
            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=access.tenant_key,
                    actor_principal_id=access.user_id,
                    action=f"report.{scope}.read",
                    object_type="report",
                    object_id=str(report_id),
                    task_id=None,
                    session_id=None,
                    model_run_id=None,
                    prompt_template_version=None,
                    input_source_ids=(),
                    parameters_summary_hash=None,
                    result_hash=authorization.content_hash,
                    occurred_at=cast("AwareUTCDateTime", occurred_at),
                    outcome=AuditOutcome.ALLOW,
                    safe_error_code=None,
                ),
            )
            return AuthorizedReportView(
                tenant_key=access.tenant_key,
                user_id=access.user_id,
                report_id=report_id,
                report_version=report_version,
                scope=scope,
                effective_state=effective_state,
                content_hash=authorization.content_hash,
                media_type=authorization.media_type,
                html=html,
                expires_at=authorization.expires_at,
            )

    @staticmethod
    async def _require_revalidated_manifest(
        session: AsyncSession,
        *,
        tenant_key: str,
        report_id: UUID,
        report_version: int,
    ) -> None:
        manifest_exists = (
            await session.execute(
                select(ReportVersionManifest.report_id).where(
                    ReportVersionManifest.tenant_key == tenant_key,
                    ReportVersionManifest.report_id == report_id,
                    ReportVersionManifest.report_version == report_version,
                )
            )
        ).scalar_one_or_none()
        if manifest_exists is None:
            raise ReportVersionNotRevalidated(audit_context_id=report_id)

    @staticmethod
    async def _effective_state(
        session: AsyncSession,
        *,
        tenant_key: str,
        report_id: UUID,
        report_version: int,
        report_status: str,
    ) -> EffectiveReportState:
        latest_event = (
            await session.execute(
                select(ReportVersionStateEvent.state)
                .where(
                    ReportVersionStateEvent.tenant_key == tenant_key,
                    ReportVersionStateEvent.report_id == report_id,
                    ReportVersionStateEvent.report_version == report_version,
                )
                .order_by(
                    ReportVersionStateEvent.occurred_at.desc(),
                    ReportVersionStateEvent.state_event_id.desc(),
                )
                .limit(1)
            )
        ).scalar_one_or_none()
        if latest_event is not None:
            return cast("EffectiveReportState", latest_event)
        if report_status == "ready":
            return "ready"
        if report_status == "partial":
            return "partial"
        if report_status == "stale":
            return "stale"
        raise AccessDenied(audit_context_id=uuid4())

    @staticmethod
    async def _require_internal_resource_permissions(
        session: AsyncSession,
        *,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
    ) -> None:
        evidence_rows = (
            await session.scalars(
                select(ReportVersionEvidence.resource_id).where(
                    ReportVersionEvidence.tenant_key == access.tenant_key,
                    ReportVersionEvidence.report_id == report_id,
                    ReportVersionEvidence.report_version == report_version,
                    ReportVersionEvidence.resource_id.is_not(None),
                )
            )
        ).all()
        required = {resource for resource in evidence_rows if resource is not None}
        if not required:
            return
        allowed = set(
            (
                await session.scalars(
                    select(Resource.resource_id)
                    .join(
                        ResourceACL,
                        (ResourceACL.tenant_key == Resource.tenant_key)
                        & (ResourceACL.resource_id == Resource.resource_id),
                    )
                    .where(
                        Resource.tenant_key == access.tenant_key,
                        Resource.resource_id.in_(required),
                        Resource.status == "active",
                        ResourceACL.revoked_at.is_(None),
                        ResourceACL.permission == "read",
                        ResourceACL.principal_id.in_(
                            await _effective_principals(session, access)
                        ),
                    )
                )
            ).all()
        )
        if allowed != required:
            raise AccessDenied(audit_context_id=uuid4())

    async def _load_verified_html(self, *, tenant_key: str, content_hash: str) -> str:
        try:
            artifact = await self._artifact_store.get(
                tenant_key=tenant_key,
                content_hash=content_hash,
            )
        except ArtifactHashMismatch as error:
            raise ReportArtifactMismatch(audit_context_id=uuid4()) from error
        except ResourceNotFound as error:
            raise ReportArtifactMismatch(audit_context_id=uuid4()) from error
        if not hmac.compare_digest(
            hashlib.sha256(artifact.body).hexdigest(),
            content_hash,
        ):
            raise ReportArtifactMismatch(audit_context_id=uuid4())
        try:
            return artifact.body.decode("utf-8")
        except UnicodeDecodeError as error:
            raise ReportArtifactMismatch(audit_context_id=uuid4()) from error


async def _effective_principals(
    session: AsyncSession,
    access: AccessContext,
) -> set[UUID]:
    """Direct user plus chat principal plus transitively joined active groups.

    Mirrors the ACL expansion in `app.identity.service` for in-session use so
    the read use case evaluates permissions inside its own transaction.
    """

    effective = {access.user_id}
    if access.chat_principal_id is not None:
        effective.add(access.chat_principal_id)
    frontier = set(effective)
    group = aliased(PrincipalRow)
    while frontier:
        group_ids = set(
            (
                await session.scalars(
                    select(PrincipalMembership.group_principal_id)
                    .join(
                        group,
                        (group.tenant_key == PrincipalMembership.tenant_key)
                        & (group.principal_id == PrincipalMembership.group_principal_id),
                    )
                    .where(
                        PrincipalMembership.tenant_key == access.tenant_key,
                        PrincipalMembership.member_principal_id.in_(frontier),
                        PrincipalMembership.revoked_at.is_(None),
                        group.active.is_(True),
                        group.kind == PrincipalKind.GROUP.value,
                    )
                )
            ).all()
        )
        frontier = group_ids - effective
        effective.update(frontier)
    return effective

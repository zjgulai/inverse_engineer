from datetime import UTC, datetime
from typing import Annotated, Protocol
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import AccessDenied, ResourceNotFound
from app.identity.contracts import AccessContext
from app.identity.report_tokens import ReportAccessGrant, ReportAccessService
from app.reports.service import ReportService

_NO_STORE = {"Cache-Control": "private, no-store"}


class AccessContextBridge(Protocol):
    async def authenticate(self, request: Request) -> AccessContext | None: ...


def _not_found() -> HTTPException:
    return HTTPException(status_code=404, detail="Not found.", headers=_NO_STORE)


def _unauthorized() -> HTTPException:
    return HTTPException(status_code=401, detail="Not authenticated.", headers=_NO_STORE)


def _bearer_token(authorization: str | None) -> str | None:
    if authorization is None:
        return None
    scheme, separator, token = authorization.partition(" ")
    if separator != " " or scheme.lower() != "bearer" or not token or " " in token:
        return None
    return token


def create_report_router(
    access_service: ReportAccessService,
    audit_service: AuditService,
    report_service: ReportService,
    auth_bridge: AccessContextBridge | None,
) -> APIRouter:
    router = APIRouter()

    async def _authorize(
        request: Request,
        report_id: UUID,
        report_version: int,
        authorization: str | None,
        scope: str,
    ) -> ReportAccessGrant:
        if auth_bridge is None:
            raise _not_found()

        access = await auth_bridge.authenticate(request)
        if access is None:
            raise _not_found()

        token = _bearer_token(authorization)
        if token is None:
            await _append_access_audit(
                audit_service,
                access,
                report_id,
                AuditOutcome.DENY,
                "NOT_FOUND",
                action=f"report.{scope}.read",
            )
            raise _not_found()

        try:
            grant = await access_service.authorize(
                token=token,
                access=access,
                report_id=report_id,
                report_version=report_version,
                scope=scope,
            )
        except (AccessDenied, ResourceNotFound):
            await _append_access_audit(
                audit_service,
                access,
                report_id,
                AuditOutcome.DENY,
                "NOT_FOUND",
                action=f"report.{scope}.read",
            )
            raise _not_found() from None

        await _append_access_audit(
            audit_service,
            access,
            report_id,
            AuditOutcome.ALLOW,
            None,
            action=f"report.{scope}.read",
        )
        return grant

    @router.get("/reports/{report_id}/versions/{report_version}/metadata")
    async def report_metadata(
        request: Request,
        report_id: UUID,
        report_version: int,
        authorization: Annotated[str | None, Header()] = None,
    ) -> JSONResponse:
        grant = await _authorize(
            request=request,
            report_id=report_id,
            report_version=report_version,
            authorization=authorization,
            scope="metadata",
        )
        return JSONResponse(
            {
                "report_id": str(grant.report_id),
                "report_version": grant.report_version,
                "status": grant.status,
            },
            headers=_NO_STORE,
        )

    @router.get("/reports/{report_id}/versions/{report_version}")
    async def report_version(
        request: Request,
        report_id: UUID,
        report_version: int,
        authorization: Annotated[str | None, Header()] = None,
    ) -> Response:
        grant = await _authorize(
            request=request,
            report_id=report_id,
            report_version=report_version,
            authorization=authorization,
            scope="content",
        )
        version = await report_service.get_version(str(grant.report_id), report_version)
        return Response(
            content=version.html,
            media_type=version.media_type,
            headers=_NO_STORE,
        )

    return router


async def _append_access_audit(
    audit_service: AuditService,
    access: AccessContext,
    report_id: UUID,
    outcome: AuditOutcome,
    safe_error_code: str | None,
    action: str = "report.metadata.read",
) -> None:
    await audit_service.append(
        AuditEventDraft(
            tenant_key=access.tenant_key,
            actor_principal_id=access.user_id,
            action=action,
            object_type="report",
            object_id=str(report_id),
            task_id=None,
            session_id=None,
            model_run_id=None,
            prompt_template_version=None,
            input_source_ids=(),
            parameters_summary_hash=None,
            result_hash=None,
            occurred_at=datetime.now(UTC),
            outcome=outcome,
            safe_error_code=safe_error_code,
        )
    )

from datetime import UTC, datetime
from typing import Annotated, Protocol
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import SecretStr

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import DomainError
from app.identity.contracts import AccessContext
from app.identity.report_tokens import ReportScope
from app.reports.access import AuthorizedReportView, ReportReadService

CSP_POLICY = (
    "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; "
    "form-action 'none'; frame-ancestors 'none'"
)
_SECURITY_HEADERS = {
    "Cache-Control": "private, no-store",
    "Content-Security-Policy": CSP_POLICY,
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "Cross-Origin-Resource-Policy": "same-origin",
}


class AccessContextBridge(Protocol):
    async def authenticate(self, request: Request) -> AccessContext | None: ...


def _not_found() -> HTTPException:
    return HTTPException(status_code=404, detail="Not found.", headers=_SECURITY_HEADERS)


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=401,
        detail="Not authenticated.",
        headers=_SECURITY_HEADERS,
    )


def _bearer_token(authorization: str | None) -> str | None:
    if authorization is None:
        return None
    scheme, separator, token = authorization.partition(" ")
    if separator != " " or scheme.lower() != "bearer" or not token or " " in token:
        return None
    return token


async def _read_or_not_found(
    read_service: ReportReadService,
    audit_service: AuditService,
    *,
    access: AccessContext,
    authorization: str | None,
    report_id: UUID,
    report_version: int,
    scope: ReportScope,
) -> AuthorizedReportView:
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
        raise _not_found() from None
    try:
        return await read_service.read(
            token=SecretStr(token),
            access=access,
            report_id=report_id,
            report_version=report_version,
            scope=scope,
        )
    except DomainError:
        await _append_access_audit(
            audit_service,
            access,
            report_id,
            AuditOutcome.DENY,
            "NOT_FOUND",
            action=f"report.{scope}.read",
        )
        raise _not_found() from None


def create_report_router(
    read_service: ReportReadService,
    audit_service: AuditService,
    auth_bridge: AccessContextBridge | None,
) -> APIRouter:
    router = APIRouter()

    async def _authenticate(request: Request) -> AccessContext:
        if auth_bridge is None:
            raise _not_found()
        access = await auth_bridge.authenticate(request)
        if access is None:
            raise _unauthorized()
        return access

    @router.get("/reports/{report_id}/versions/{report_version}/metadata")
    async def report_metadata(
        request: Request,
        report_id: UUID,
        report_version: int,
        authorization: Annotated[str | None, Header()] = None,
    ) -> JSONResponse:
        access = await _authenticate(request)
        view = await _read_or_not_found(
            read_service,
            audit_service,
            access=access,
            authorization=authorization,
            report_id=report_id,
            report_version=report_version,
            scope="metadata",
        )
        return JSONResponse(
            {
                "report_id": str(view.report_id),
                "report_version": view.report_version,
                "status": view.effective_state,
            },
            headers=_SECURITY_HEADERS,
        )

    if auth_bridge is not None:

        @router.get("/reports/{report_id}/versions/{report_version}")
        async def report_version(
            request: Request,
            report_id: UUID,
            report_version: int,
            authorization: Annotated[str | None, Header()] = None,
        ) -> Response:
            access = await _authenticate(request)
            view = await _read_or_not_found(
                read_service,
                audit_service,
                access=access,
                authorization=authorization,
                report_id=report_id,
                report_version=report_version,
                scope="content",
            )
            if view.html is None:
                raise _not_found()
            return Response(
                content=view.html,
                media_type=view.media_type,
                headers=_SECURITY_HEADERS,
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

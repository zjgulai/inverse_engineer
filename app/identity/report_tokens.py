import base64
import hashlib
import hmac
import re
import secrets
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol
from uuid import UUID, uuid4

from pydantic import SecretStr
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.errors import AccessDenied
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr
from app.db.models.identity import Principal, PrincipalACLEpoch, Tenant
from app.db.models.reports import Report, ReportAccessToken, ReportGrant, ReportVersion
from app.identity.contracts import AccessContext, PrincipalKind

ReportScope = Literal["metadata", "content"]
_KEY_ID = re.compile(r"^[A-Za-z0-9_-]+$")


class ReportAccessGrant(ContractModel):
    tenant_key: NonEmptyStr
    user_id: UUID
    report_id: UUID
    report_version: int
    scope: ReportScope
    grant_id: UUID
    status: Literal["draft", "ready", "partial", "failed", "stale"]
    expires_at: AwareUTCDateTime


class ReportAccessService(Protocol):
    async def issue(
        self,
        *,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
        ttl_seconds: int,
    ) -> str: ...

    async def authorize(
        self,
        *,
        token: str,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
    ) -> ReportAccessGrant: ...


def _denied() -> AccessDenied:
    return AccessDenied(audit_context_id=uuid4())


class DatabaseReportAccessService:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        active_key_id: str,
        peppers: Mapping[str, SecretStr | str],
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if active_key_id not in peppers:
            raise ValueError("active report token key must exist in the pepper keyring")
        if any(not _KEY_ID.fullmatch(key_id) for key_id in peppers):
            raise ValueError("report token key IDs must be URL-safe")
        self._session_factory = session_factory
        self._active_key_id = active_key_id
        self._peppers = {
            key_id: (
                pepper.get_secret_value().encode("utf-8")
                if isinstance(pepper, SecretStr)
                else pepper.encode("utf-8")
            )
            for key_id, pepper in peppers.items()
        }
        if any(len(pepper) < 32 for pepper in self._peppers.values()):
            raise ValueError("report token peppers must contain at least 32 bytes")
        self._clock = clock or (lambda: datetime.now(UTC))

    async def issue(
        self,
        *,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
        ttl_seconds: int,
    ) -> str:
        if not 1 <= ttl_seconds <= 3600:
            raise ValueError("report token TTL must be between 1 and 3600 seconds")
        now = self._now()
        async with self._session_factory() as session, session.begin():
            await self._require_current_access(session, access)
            await self._require_report_version(
                session,
                access.tenant_key,
                report_id,
                report_version,
            )
            grant = (
                await session.execute(
                    select(ReportGrant).where(
                        ReportGrant.tenant_key == access.tenant_key,
                        ReportGrant.report_id == report_id,
                        ReportGrant.principal_id == access.user_id,
                        ReportGrant.scope == scope,
                        ReportGrant.acl_epoch_at_issue == access.acl_epoch,
                        ReportGrant.revoked_at.is_(None),
                        or_(ReportGrant.expires_at.is_(None), ReportGrant.expires_at > now),
                    )
                )
            ).scalar_one_or_none()
            if grant is None:
                raise _denied()

            random_segment = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=")
            raw_token = f"rt1.{self._active_key_id}.{random_segment.decode('ascii')}"
            token_digest = self._digest(raw_token, self._active_key_id)
            expires_at = now + timedelta(seconds=ttl_seconds)
            session.add(
                ReportAccessToken(
                    tenant_key=access.tenant_key,
                    token_id=uuid4(),
                    token_digest=token_digest,
                    pepper_key_id=self._active_key_id,
                    report_id=report_id,
                    report_version=report_version,
                    principal_id=access.user_id,
                    scope=scope,
                    grant_id=grant.grant_id,
                    acl_epoch_at_issue=access.acl_epoch,
                    issued_at=now,
                    expires_at=expires_at,
                )
            )
            await session.flush()
            return raw_token

    async def authorize(
        self,
        *,
        token: str,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
    ) -> ReportAccessGrant:
        key_id = self._parse_token(token)
        calculated_digest = self._digest(token, key_id)
        now = self._now()
        async with self._session_factory() as session, session.begin():
            await self._require_current_access(session, access)
            token_row = (
                await session.execute(
                    select(ReportAccessToken).where(
                        ReportAccessToken.tenant_key == access.tenant_key,
                        ReportAccessToken.token_digest == calculated_digest,
                    )
                )
            ).scalar_one_or_none()
            if token_row is None or not hmac.compare_digest(
                token_row.token_digest,
                calculated_digest,
            ):
                raise _denied()
            if (
                token_row.pepper_key_id != key_id
                or token_row.principal_id != access.user_id
                or token_row.report_id != report_id
                or token_row.report_version != report_version
                or token_row.scope != scope
                or token_row.acl_epoch_at_issue != access.acl_epoch
                or token_row.revoked_at is not None
                or token_row.expires_at <= now
            ):
                raise _denied()

            grant = (
                await session.execute(
                    select(ReportGrant).where(
                        ReportGrant.tenant_key == access.tenant_key,
                        ReportGrant.grant_id == token_row.grant_id,
                        ReportGrant.report_id == report_id,
                        ReportGrant.principal_id == access.user_id,
                        ReportGrant.scope == scope,
                        ReportGrant.acl_epoch_at_issue == access.acl_epoch,
                        ReportGrant.revoked_at.is_(None),
                        or_(ReportGrant.expires_at.is_(None), ReportGrant.expires_at > now),
                    )
                )
            ).scalar_one_or_none()
            if grant is None:
                raise _denied()
            report, version = await self._require_report_version(
                session,
                access.tenant_key,
                report_id,
                report_version,
            )
            if report.status in {"failed", "stale"} or version.status in {"failed", "stale"}:
                raise _denied()
            return ReportAccessGrant(
                tenant_key=access.tenant_key,
                user_id=access.user_id,
                report_id=report_id,
                report_version=report_version,
                scope=scope,
                grant_id=grant.grant_id,
                status=version.status,
                expires_at=token_row.expires_at,
            )

    async def revoke(self, *, token: str, access: AccessContext) -> None:
        key_id = self._parse_token(token)
        calculated_digest = self._digest(token, key_id)
        now = self._now()
        async with self._session_factory() as session, session.begin():
            await self._require_current_access(session, access)
            row = (
                await session.execute(
                    select(ReportAccessToken).where(
                        ReportAccessToken.tenant_key == access.tenant_key,
                        ReportAccessToken.token_digest == calculated_digest,
                        ReportAccessToken.principal_id == access.user_id,
                    )
                )
            ).scalar_one_or_none()
            if row is None or not hmac.compare_digest(row.token_digest, calculated_digest):
                raise _denied()
            row.revoked_at = now

    def _parse_token(self, token: str) -> str:
        parts = token.split(".")
        if len(parts) != 3 or parts[0] != "rt1" or parts[1] not in self._peppers:
            raise _denied()
        try:
            raw_random = base64.b64decode(
                parts[2] + "=" * (-len(parts[2]) % 4),
                altchars=b"-_",
                validate=True,
            )
        except ValueError as error:
            raise _denied() from error
        if len(raw_random) != 32:
            raise _denied()
        return parts[1]

    def _digest(self, raw_token: str, key_id: str) -> str:
        pepper = self._peppers.get(key_id)
        if pepper is None:
            raise _denied()
        return hmac.new(pepper, raw_token.encode("utf-8"), hashlib.sha256).hexdigest()

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None or now.utcoffset() != timedelta(0):
            raise ValueError("report token clock must return timezone-aware UTC")
        return now.astimezone(UTC)

    @staticmethod
    async def _require_current_access(
        session: AsyncSession,
        access: AccessContext,
    ) -> None:
        row = (
            await session.execute(
                select(
                    Tenant.tenant_id,
                    Principal.active,
                    Principal.kind,
                    PrincipalACLEpoch.acl_epoch,
                )
                .join(Principal, Principal.tenant_key == Tenant.tenant_key)
                .outerjoin(
                    PrincipalACLEpoch,
                    and_(
                        PrincipalACLEpoch.tenant_key == Principal.tenant_key,
                        PrincipalACLEpoch.principal_id == Principal.principal_id,
                    ),
                )
                .where(
                    Tenant.tenant_key == access.tenant_key,
                    Tenant.active.is_(True),
                    Principal.principal_id == access.user_id,
                )
            )
        ).one_or_none()
        if row is None:
            raise _denied()
        tenant_id, active, kind, acl_epoch = row
        if (
            tenant_id != access.tenant_id
            or not active
            or kind != PrincipalKind.USER.value
            or (acl_epoch or 0) != access.acl_epoch
        ):
            raise _denied()

    @staticmethod
    async def _require_report_version(
        session: AsyncSession,
        tenant_key: str,
        report_id: UUID,
        report_version: int,
    ) -> tuple[Report, ReportVersion]:
        row = (
            await session.execute(
                select(Report, ReportVersion)
                .join(
                    ReportVersion,
                    and_(
                        ReportVersion.tenant_key == Report.tenant_key,
                        ReportVersion.report_id == Report.report_id,
                    ),
                )
                .where(
                    Report.tenant_key == tenant_key,
                    Report.report_id == report_id,
                    ReportVersion.version == report_version,
                )
            )
        ).one_or_none()
        if row is None:
            raise _denied()
        return row[0], row[1]

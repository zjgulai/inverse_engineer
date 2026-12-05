from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from hashlib import sha256

import httpx

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    DiscoveredSource,
    DiscoveryRequest,
    RawArtifact,
    RevisionCursor,
    SourceRef,
    SourceTier,
    require_resolved_source,
)
from app.connectors.errors import (
    ConnectorFailureCode,
    connector_failure_error,
    malformed_connector_response,
)
from app.core.types import ContractModel, NonEmptyStr
from app.identity.contracts import AccessContext


class SocialCredential(ContractModel):
    credential_present: bool = True
    oauth_expires_at: datetime | None = None
    scopes: frozenset[str] = frozenset()
    account_scopes: frozenset[str] = frozenset()
    authorized: bool = True
    commercial_access: bool = False

    def has_oauth(self) -> bool:
        if not self.credential_present:
            return False
        if self.oauth_expires_at is None:
            return True
        return self.oauth_expires_at > datetime.now(UTC)

    def has_scope(self, scope: str) -> bool:
        return scope in self.scopes

    def has_account_scope(self, scope: str) -> bool:
        return scope in self.account_scopes


class SocialSourceFailure(ContractModel):
    connector_name: ConnectorKind
    code: ConnectorFailureCode
    detail: NonEmptyStr


class ConnectorCapability(ContractModel):
    connector_name: ConnectorKind
    available: bool
    limitations: tuple[SocialSourceFailure, ...] = ()


class PublicSocialConnector:
    kind = ConnectorKind.PUBLIC_SOCIAL
    platform = "social"
    required_scopes: tuple[str, ...] = ()
    required_account_scopes: tuple[str, ...] = ()
    requires_authorized: bool = False
    requires_commercial_access: bool = False

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        credential: SocialCredential | None = None,
        quota_remaining: int | None = None,
        policy_enabled: bool = True,
    ) -> None:
        self._client = client
        self._credential = credential or SocialCredential()
        self._quota_remaining = quota_remaining
        self._policy_enabled = policy_enabled
        self._now: Callable[[], datetime] = lambda: datetime.now(UTC)

    @property
    def quota_remaining(self) -> int | None:
        return self._quota_remaining

    def preflight(self) -> ConnectorCapability:
        limitations: list[SocialSourceFailure] = []

        if not self._policy_enabled:
            limitations.append(
                SocialSourceFailure(
                    connector_name=self.kind,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    detail="social connector policy is disabled",
                )
            )

        if not self._credential.credential_present:
            limitations.append(
                SocialSourceFailure(
                    connector_name=self.kind,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    detail="missing credentials",
                )
            )

        if self._credential.credential_present and not self._credential.has_oauth():
            limitations.append(
                SocialSourceFailure(
                    connector_name=self.kind,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    detail="oauth token is expired",
                )
            )

        if self.requires_authorized and not self._credential.authorized:
            limitations.append(
                SocialSourceFailure(
                    connector_name=self.kind,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    detail="connector is not authorized",
                )
            )

        if self.requires_commercial_access and not self._credential.commercial_access:
            limitations.append(
                SocialSourceFailure(
                    connector_name=self.kind,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    detail="commercial use is not approved",
                )
            )

        for scope in self.required_scopes:
            if not self._credential.has_scope(scope):
                limitations.append(
                    SocialSourceFailure(
                        connector_name=self.kind,
                        code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                        detail=f"missing scope: {scope}",
                    )
                )

        for scope in self.required_account_scopes:
            if not self._credential.has_account_scope(scope):
                limitations.append(
                    SocialSourceFailure(
                        connector_name=self.kind,
                        code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                        detail=f"missing account scope: {scope}",
                    )
                )

        if self._quota_remaining is not None and self._quota_remaining <= 0:
            limitations.append(
                SocialSourceFailure(
                    connector_name=self.kind,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    detail="quota exhausted",
                )
            )

        return ConnectorCapability(
            connector_name=self.kind,
            available=len(limitations) == 0,
            limitations=tuple(limitations),
        )

    def _consume_quota(self, amount: int = 1) -> None:
        if amount <= 0:
            return
        if self._quota_remaining is None:
            return
        if self._quota_remaining < amount:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.SOURCE_UNAVAILABLE,
                self.platform,
            )
        self._quota_remaining -= amount

    def _require_available(self, detail: str) -> None:
        capability = self.preflight()
        if capability.available:
            return
        if not capability.limitations:
            raise connector_failure_error(
                self.kind, ConnectorFailureCode.SOURCE_UNAVAILABLE, detail
            )
        raise connector_failure_error(
            self.kind,
            capability.limitations[0].code,
            detail,
        )

    async def _request_json(
        self,
        path: str,
        params: dict[str, str] | None = None,
    ) -> dict[str, object]:
        try:
            response = await self._client.get(path, params=params)
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPError as exc:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.SOURCE_UNAVAILABLE,
                path,
            ) from exc
        if not isinstance(payload, dict):
            raise malformed_connector_response(self.kind, path)
        return payload

    @staticmethod
    def _parse_observed_at(value: object) -> datetime | None:
        if not isinstance(value, str):
            return None
        normalized = value.strip().replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)

    def _to_artifact(
        self,
        source: SourceRef,
        payload: dict[str, object],
        *,
        observed_at: datetime | None,
    ) -> RawArtifact:
        body = {
            "platform": self.platform,
            "connector": self.kind.value,
            "source": {
                "external_id": source.external_id,
                "locator": source.source_locator,
            },
            "payload": payload,
        }
        body_bytes = json.dumps(
            body,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        body_hash = sha256(body_bytes).hexdigest()
        revision_payload = {
            "platform": self.platform,
            "connector": self.kind.value,
            "external_id": source.external_id,
            "body_hash": body_hash,
            "observed_at": observed_at.isoformat() if observed_at is not None else None,
        }
        revision = sha256(
            json.dumps(
                revision_payload,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        return RawArtifact(
            source=source,
            state=ArtifactState.ACTIVE,
            revision=RevisionCursor(
                native_revision=revision,
                modified_at=observed_at,
                content_sha256=body_hash,
            ),
            media_type="application/json",
            body=body_bytes,
            captured_at=self._now(),
            event_time=observed_at,
            source_hash=body_hash,
        )

    def _discovered_source(
        self,
        request: DiscoveryRequest,
        *,
        post_id: str,
        source_locator: str,
        root_external_id: str | None = None,
    ) -> DiscoveredSource:
        return DiscoveredSource(
            tenant_key=request.access.tenant_key,
            external_id=f"{self.platform}:{post_id}",
            connector_name=self.kind,
            source_locator=source_locator,
            source_tier=SourceTier.T3,
            resource_external_id=f"{self.platform}:{post_id}",
            root_external_id=root_external_id,
        )

    def _post_id_from_source(self, source: SourceRef) -> str:
        prefix = f"{self.platform}:"
        if not source.external_id.startswith(prefix):
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                source.source_locator,
            )
        post_id = source.external_id[len(prefix) :].strip()
        if not post_id:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                source.source_locator,
            )
        return post_id

    async def _prepare_fetch(
        self,
        source: SourceRef,
        access: AccessContext,
    ) -> SourceRef:
        source = require_resolved_source(source)
        if source.connector_name is not self.kind:
            raise ValueError("source connector does not match connector kind")
        self._require_available(source.source_locator)
        self._consume_quota(1)
        if access.tenant_key != source.tenant_key:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.FORBIDDEN,
                source.source_locator,
            )
        return source

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        self._require_available("discover")
        return []

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = require_resolved_source(source)
        _prepared = await self._prepare_fetch(source, access)
        _ = self._post_id_from_source(_prepared)
        return self._to_artifact(
            source=_prepared,
            payload={},
            observed_at=None,
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    def _read_string(self, value: object, fallback: str) -> str:
        if isinstance(value, str):
            stripped = value.strip()
            if stripped:
                return stripped
        return fallback

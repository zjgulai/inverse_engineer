from collections.abc import Mapping
from types import MappingProxyType

from app.connectors.contracts import (
    ConnectorKind,
    DiscoveredSource,
    DiscoveryRequest,
    RawArtifact,
    SourceConnector,
    SourceIdentityVerifier,
    SourceRef,
)
from app.connectors.errors import ConnectorFailureCode, connector_failure_error
from app.connectors.feishu.allowlist import FeishuApprovedRoots
from app.connectors.feishu.bitable import FeishuBitableConnector
from app.connectors.feishu.docx import FeishuDocxConnector
from app.connectors.feishu.sheets import FeishuSheetsConnector
from app.connectors.feishu.transport import FeishuReadTransport
from app.connectors.feishu.wiki import FeishuWikiConnector
from app.connectors.social.base import PublicSocialConnector
from app.identity.contracts import AccessContext


class ConnectorRegistry:
    def __init__(self, connectors: Mapping[ConnectorKind, SourceConnector]) -> None:
        self._connectors = MappingProxyType(dict(connectors))

    @property
    def kinds(self) -> frozenset[ConnectorKind]:
        return frozenset(self._connectors)

    def get(self, kind: ConnectorKind) -> SourceConnector:
        try:
            return self._connectors[kind]
        except KeyError as exc:
            raise LookupError(f"connector {kind.value!r} is not registered") from exc


_RESEARCH_SOCIAL_CONNECTORS = frozenset(
    {"youtube", "instagram", "tiktok", "pinterest", "reddit"}
)


class _PublicSocialConnectorRouter:
    kind = ConnectorKind.PUBLIC_SOCIAL

    def __init__(self, adapters: Mapping[str, SourceConnector]) -> None:
        if not adapters:
            raise ValueError("social router requires at least one adapter")
        self._adapters = MappingProxyType(dict(adapters))

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if ConnectorKind.PUBLIC_SOCIAL not in request.connector_names:
            return []
        merged: list[DiscoveredSource] = []
        for adapter in self._adapters.values():
            merged.extend(await adapter.discover(request))
            if len(merged) >= request.limit:
                break
        return merged[:request.limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        platform = self._platform_from_source(source)
        connector = self._adapters.get(platform)
        if connector is None:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                source.source_locator,
            )
        return await connector.fetch(source, access)

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        platform = self._platform_from_source(source)
        connector = self._adapters.get(platform)
        if connector is None:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                source.source_locator,
            )
        return await connector.refresh(source, access)

    @staticmethod
    def _platform_from_source(source: SourceRef) -> str:
        platform, separator, _ = source.external_id.partition(":")
        if not separator or not platform:
            raise connector_failure_error(
                ConnectorKind.PUBLIC_SOCIAL,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                source.source_locator,
            )
        return platform


def _normalize_connector_kind(kind: object) -> ConnectorKind:
    normalized = (
        kind.value
        if hasattr(kind, "value")
        else kind
    )
    if isinstance(normalized, ConnectorKind):
        return normalized
    if not isinstance(normalized, str):
        raise TypeError(f"unsupported connector kind type: {type(normalized)!r}")
    if normalized in _RESEARCH_SOCIAL_CONNECTORS:
        return ConnectorKind.PUBLIC_SOCIAL
    return ConnectorKind(normalized)


def _social_platform_from_kind(kind: object) -> str | None:
    normalized = (
        kind.value
        if hasattr(kind, "value")
        else kind
    )
    if isinstance(normalized, str):
        return normalized if normalized in _RESEARCH_SOCIAL_CONNECTORS else None
    return None


def _build_feishu_connector_registry(
    transport: FeishuReadTransport,
    approved_roots: FeishuApprovedRoots,
    source_verifier: SourceIdentityVerifier,
    *,
    web_connector: SourceConnector | None = None,
    official_filing_connector: SourceConnector | None = None,
    news_connector: SourceConnector | None = None,
    social_connectors: Mapping[object, SourceConnector] | None = None,
) -> ConnectorRegistry:
    docx = FeishuDocxConnector(
        transport=transport,
        approved_root_ids=approved_roots.docx_ids,
        source_verifier=source_verifier,
    )
    bitable = FeishuBitableConnector(
        transport=transport,
        approved_root_ids=approved_roots.bitable_app_tokens,
        source_verifier=source_verifier,
    )
    sheets = FeishuSheetsConnector(
        transport=transport,
        approved_root_ids=approved_roots.spreadsheet_tokens,
        source_verifier=source_verifier,
    )
    wiki = FeishuWikiConnector(
        transport=transport,
        approved_root_ids=approved_roots.wiki_space_ids,
        source_verifier=source_verifier,
        object_readers={
            "docx": docx,
            "bitable": bitable,
            "sheet": sheets,
        },
    )
    connectors: dict[ConnectorKind, SourceConnector] = {
        ConnectorKind.FEISHU_WIKI: wiki,
        ConnectorKind.FEISHU_DOCX: docx,
        ConnectorKind.FEISHU_BITABLE: bitable,
        ConnectorKind.FEISHU_SHEETS: sheets,
    }
    if web_connector is not None:
        connectors[ConnectorKind.WEB_PAGE] = web_connector
    if official_filing_connector is not None:
        connectors[ConnectorKind.OFFICIAL_FILING] = official_filing_connector
    if news_connector is not None:
        connectors[ConnectorKind.NEWS] = news_connector
    if social_connectors is not None:
        social_adapters: dict[str, SourceConnector] = {}
        for kind, connector in social_connectors.items():
            normalized = _normalize_connector_kind(kind)
            if normalized is not ConnectorKind.PUBLIC_SOCIAL:
                if normalized in connectors:
                    raise ValueError(
                        f"connector kind {normalized.value!r} is duplicated"
                    )
                connectors[normalized] = connector
                continue

            platform = _social_platform_from_kind(kind)
            if platform is None and isinstance(connector, PublicSocialConnector):
                platform = connector.platform
            if platform is None:
                raise ValueError(
                    f"social connector kind {normalized.value!r} must identify a platform"
                )
            if platform in social_adapters:
                raise ValueError(f"social connector platform {platform!r} is duplicated")
            social_adapters[platform] = connector

        if social_adapters:
            if len(social_adapters) == 1:
                connectors[ConnectorKind.PUBLIC_SOCIAL] = next(iter(social_adapters.values()))
            else:
                connectors[ConnectorKind.PUBLIC_SOCIAL] = _PublicSocialConnectorRouter(
                    social_adapters
                )
    return ConnectorRegistry(connectors)

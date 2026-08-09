from typing import Protocol, Self

from pydantic import Field

from app.connectors.contracts import ConnectorKind, DiscoveredSource
from app.connectors.errors import ConnectorFailureCode, connector_failure_error
from app.core.types import ContractModel, NonEmptyStr


class FeishuKnowledgeSettings(Protocol):
    feishu_knowledge_enabled: bool
    feishu_knowledge_wiki_space_ids: tuple[str, ...]
    feishu_knowledge_docx_ids: tuple[str, ...]
    feishu_knowledge_bitable_app_tokens: tuple[str, ...]
    feishu_knowledge_spreadsheet_tokens: tuple[str, ...]


class FeishuApprovedRoots(ContractModel):
    wiki_space_ids: frozenset[NonEmptyStr] = Field(default_factory=frozenset)
    docx_ids: frozenset[NonEmptyStr] = Field(default_factory=frozenset)
    bitable_app_tokens: frozenset[NonEmptyStr] = Field(default_factory=frozenset)
    spreadsheet_tokens: frozenset[NonEmptyStr] = Field(default_factory=frozenset)

    @classmethod
    def from_settings(cls, settings: FeishuKnowledgeSettings) -> Self:
        if not settings.feishu_knowledge_enabled:
            return cls()
        return cls(
            wiki_space_ids=frozenset(settings.feishu_knowledge_wiki_space_ids),
            docx_ids=frozenset(settings.feishu_knowledge_docx_ids),
            bitable_app_tokens=frozenset(
                settings.feishu_knowledge_bitable_app_tokens
            ),
            spreadsheet_tokens=frozenset(
                settings.feishu_knowledge_spreadsheet_tokens
            ),
        )


def require_requested_roots(
    *,
    connector_name: ConnectorKind,
    configured: frozenset[str],
    requested: tuple[str, ...],
) -> None:
    if not set(requested).issubset(configured):
        raise connector_failure_error(
            connector_name,
            ConnectorFailureCode.FORBIDDEN,
        )


def require_source_root(
    *,
    connector_name: ConnectorKind,
    configured: frozenset[str],
    external_id: str,
    source_locator: str,
) -> None:
    root_id = external_id
    if connector_name is ConnectorKind.FEISHU_WIKI:
        root_id = external_id.partition(":")[0]
    if root_id not in configured:
        raise connector_failure_error(
            connector_name,
            ConnectorFailureCode.FORBIDDEN,
            source_locator,
        )


def require_discovered_source(
    source: DiscoveredSource,
    approved_roots: FeishuApprovedRoots,
) -> None:
    configured_by_connector = {
        ConnectorKind.FEISHU_WIKI: approved_roots.wiki_space_ids,
        ConnectorKind.FEISHU_DOCX: approved_roots.docx_ids,
        ConnectorKind.FEISHU_BITABLE: approved_roots.bitable_app_tokens,
        ConnectorKind.FEISHU_SHEETS: approved_roots.spreadsheet_tokens,
    }
    configured = configured_by_connector.get(source.connector_name)
    if configured is None:
        raise connector_failure_error(
            source.connector_name,
            ConnectorFailureCode.FORBIDDEN,
            source.source_locator,
        )
    require_source_root(
        connector_name=source.connector_name,
        configured=configured,
        external_id=source.external_id,
        source_locator=source.source_locator,
    )

    if source.connector_name is ConnectorKind.FEISHU_WIKI:
        space_id, separator, node_token = source.external_id.partition(":")
        expected_resource = f"wiki:{space_id}:{node_token}"
        expected_root = f"wiki-space:{space_id}"
        lineage_valid = bool(separator and space_id and node_token)
    else:
        prefix_by_connector = {
            ConnectorKind.FEISHU_DOCX: "docx",
            ConnectorKind.FEISHU_BITABLE: "bitable",
            ConnectorKind.FEISHU_SHEETS: "sheets",
        }
        prefix = prefix_by_connector[source.connector_name]
        expected_resource = f"{prefix}:{source.external_id}"
        expected_root = None
        lineage_valid = True
    if (
        not lineage_valid
        or source.resource_external_id != expected_resource
        or source.root_external_id != expected_root
    ):
        raise connector_failure_error(
            source.connector_name,
            ConnectorFailureCode.FORBIDDEN,
            source.source_locator,
        )

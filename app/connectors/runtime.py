from collections.abc import Mapping
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.contracts import SourceConnector
from app.connectors.feishu.allowlist import (
    FeishuApprovedRoots,
    FeishuKnowledgeSettings,
)
from app.connectors.feishu.permissions import (
    FeishuCurrentUserPermissionChecker,
    PostgresPermissionRateLimiter,
)
from app.connectors.feishu.transport import FeishuReadTransport
from app.connectors.registry import ConnectorRegistry, _build_feishu_connector_registry
from app.connectors.sync import DatabaseSourceReconciler, DatabaseSourceSyncService
from app.evidence.repository import EvidenceRepository
from app.identity.access_snapshot import DatabaseRetrievalAccessSnapshotService
from app.identity.acl_invalidation import DatabaseACLInvalidator
from app.normalization.pipeline import normalize_artifact


@dataclass(frozen=True)
class FeishuKnowledgeRuntime:
    registry: ConnectorRegistry
    identities: EvidenceRepository
    access_snapshots: DatabaseRetrievalAccessSnapshotService
    acl_invalidator: DatabaseACLInvalidator
    sync: DatabaseSourceSyncService
    reconciler: DatabaseSourceReconciler


def build_feishu_knowledge_runtime(
    *,
    settings: FeishuKnowledgeSettings,
    transport: FeishuReadTransport,
    session_factory: async_sessionmaker[AsyncSession],
    social_connectors: Mapping[object, SourceConnector] | None = None,
) -> FeishuKnowledgeRuntime:
    approved_roots = FeishuApprovedRoots.from_settings(settings)
    identities = EvidenceRepository(
        session_factory,
        approved_roots=approved_roots,
    )
    registry = _build_feishu_connector_registry(
        transport,
        approved_roots,
        identities,
        social_connectors=social_connectors,
    )
    access_snapshots = DatabaseRetrievalAccessSnapshotService(
        session_factory,
        permission_checker=FeishuCurrentUserPermissionChecker(
            transport,
            rate_limiter=PostgresPermissionRateLimiter(session_factory),
        ),
        max_concurrency=5,
    )
    sync = DatabaseSourceSyncService(
        session_factory,
        normalizer=normalize_artifact,
    )
    return FeishuKnowledgeRuntime(
        registry=registry,
        identities=identities,
        access_snapshots=access_snapshots,
        acl_invalidator=DatabaseACLInvalidator(session_factory),
        sync=sync,
        reconciler=DatabaseSourceReconciler(
            session_factory,
            registry=registry,
            sync_service=sync,
            max_concurrency=4,
        ),
    )

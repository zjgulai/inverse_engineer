"""R6 report access: one linearizable authorization and artifact read use case."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Any
from uuid import UUID, uuid4

import httpx
from fastapi import FastAPI, Request
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.api.report_routes import AccessContextBridge, create_report_router
from app.audit.service import AuditService
from app.db.session import create_session_factory
from app.identity.contracts import AccessContext
from app.identity.report_tokens import DatabaseReportAccessService
from app.reports.access import DatabaseReportReadService
from app.reports.service import DatabaseReportService
from app.reports.storage import ArtifactStore, InMemoryArtifactStore
from app.validation.staleness import (
    DatabaseStalenessService,
    StalenessCause,
)
from tests.integration.validation.test_report_staleness import (
    StalenessSeed,
    _bundle,
    _contract,
    _dossier,
    _insert_dossier_version,
    _request,
    _run_scenario,
    _seed_for_publish,
    _seed_invalidation_event,
    _seed_scenario,
)

STATEMENT = "Observed growth in week 2"
CSP = (
    "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; "
    "form-action 'none'; frame-ancestors 'none'"
)
EXPECTED_SECURITY_HEADERS = {
    "cache-control": "private, no-store",
    "content-security-policy": CSP,
    "referrer-policy": "no-referrer",
    "x-content-type-options": "nosniff",
    "cross-origin-resource-policy": "same-origin",
}


def _assert_security_headers(response: httpx.Response, label: str) -> None:
    for name, value in EXPECTED_SECURITY_HEADERS.items():
        assert response.headers.get(name) == value, f"{label}: {name}"


class StaticBridge:
    def __init__(self, access: AccessContext | None) -> None:
        self._access = access

    async def authenticate(self, request: Request) -> AccessContext | None:
        del request
        return self._access


class CorruptibleArtifactStore(InMemoryArtifactStore):
    async def corrupt_one_byte(self, tenant_key: str, content_hash: str) -> None:
        key = f"{tenant_key}/sha256/{content_hash}"
        async with self._lock:
            stored = self._objects[key]
            mutated = bytes([stored.body[0] ^ 0xFF]) + stored.body[1:]
            self._objects[key] = stored.model_copy(update={"body": mutated})


async def _scalar(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> Any:
    async with engine.connect() as connection:
        return await connection.scalar(text(sql), params)


async def _seed_report_access(
    engine: AsyncEngine,
    seed: StalenessSeed,
) -> tuple[AccessContext, AccessContext, AccessContext]:
    """Content/metadata grants for the seed principal plus wrong-user/tenant contexts."""

    principal_id = await _scalar(
        engine,
        "SELECT principal_id FROM principals WHERE tenant_key = :t",
        {"t": seed.tenant_key},
    )
    tenant_id = await _scalar(
        engine,
        "SELECT tenant_id FROM tenants WHERE tenant_key = :t",
        {"t": seed.tenant_key},
    )
    wrong_user_id = uuid4()
    other_tenant_key = f"r6-other-{uuid4()}"
    wrong_tenant_user = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO principals (tenant_key, principal_id, kind, external_key) "
                "VALUES (:t, :p, 'user', :e)"
            ),
            {"t": seed.tenant_key, "p": wrong_user_id, "e": f"user-{wrong_user_id}"},
        )
        await connection.execute(
            text(
                "INSERT INTO principal_acl_epochs (tenant_key, principal_id) VALUES (:t, :p)"
            ),
            {"t": seed.tenant_key, "p": wrong_user_id},
        )
        await connection.execute(
            text("INSERT INTO tenants (tenant_key, display_name) VALUES (:t, :t)"),
            {"t": other_tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals (tenant_key, principal_id, kind, external_key) "
                "VALUES (:t, :p, 'user', :e)"
            ),
            {
                "t": other_tenant_key,
                "p": wrong_tenant_user,
                "e": f"user-{wrong_tenant_user}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO principal_acl_epochs (tenant_key, principal_id) VALUES (:t, :p)"
            ),
            {"t": other_tenant_key, "p": wrong_tenant_user},
        )
        for scope in ("content", "metadata"):
            await connection.execute(
                text(
                    "INSERT INTO report_grants (tenant_key, grant_id, report_id, "
                    "principal_id, scope, acl_epoch_at_issue) "
                    "VALUES (:t, :g, :r, :p, :scope, 0)"
                ),
                {
                    "t": seed.tenant_key,
                    "g": uuid4(),
                    "r": seed.report_id,
                    "p": principal_id,
                    "scope": scope,
                },
            )
    access = AccessContext(
        tenant_key=seed.tenant_key,
        tenant_id=tenant_id,
        user_id=principal_id,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=0,
    )
    wrong_user = access.model_copy(update={"user_id": wrong_user_id})
    other_tenant_id = await _scalar(
        engine,
        "SELECT tenant_id FROM tenants WHERE tenant_key = :t",
        {"t": other_tenant_key},
    )
    wrong_tenant = AccessContext(
        tenant_key=other_tenant_key,
        tenant_id=other_tenant_id,
        user_id=wrong_tenant_user,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=0,
    )
    return access, wrong_user, wrong_tenant


def _make_services(
    engine: AsyncEngine,
    store: InMemoryArtifactStore,
) -> tuple[DatabaseReportAccessService, AuditService, DatabaseReportReadService]:
    session_factory = create_session_factory(engine)
    access_service = DatabaseReportAccessService(
        session_factory,
        active_key_id="r6-key",
        peppers={"r6-key": SecretStr("r6-pepper-with-at-least-thirty-two-bytes!")},
    )
    audit_service = AuditService(session_factory)
    read_service = DatabaseReportReadService(
        session_factory=session_factory,
        access_service=access_service,
        artifact_store=store,
        audit_service=audit_service,
    )
    return access_service, audit_service, read_service


def _app(
    read_service: DatabaseReportReadService,
    audit_service: AuditService,
    bridge: AccessContextBridge | None,
) -> FastAPI:
    application = FastAPI()
    application.include_router(create_report_router(read_service, audit_service, bridge))
    return application


async def _publish_version(
    engine: AsyncEngine,
    store: ArtifactStore,
    seed: StalenessSeed,
    *,
    idempotency_key: str = "r6-v1",
) -> None:
    """Publish v1 through the real service so lineage rows share this store."""

    session_factory = create_session_factory(engine)
    service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=store,
        audit_service=AuditService(session_factory),
    )
    await service.publish(
        bundle=_seed_for_publish(engine, seed),
        expected_report_row_version=1,
        idempotency_key=idempotency_key,
    )


async def _get(
    application: FastAPI,
    path: str,
    token: str | None,
) -> httpx.Response:
    headers = {"Authorization": f"Bearer {token}"} if token is not None else {}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=application),
        base_url="http://test",
    ) as client:
        return await client.get(path, headers=headers)


async def _audit_outcomes(
    engine: AsyncEngine,
    tenant_key: str,
    action: str,
) -> list[str]:
    async with engine.connect() as connection:
        return list(
            (
                await connection.execute(
                    text(
                        "SELECT outcome FROM audit_events "
                        "WHERE tenant_key = :t AND action = :a ORDER BY tenant_sequence"
                    ),
                    {"t": tenant_key, "a": action},
                )
            ).scalars()
        )


async def _scenario_content_and_metadata_reads_serve_versions(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-read-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        content_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        metadata_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))

        content = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert content.status_code == 200
        assert STATEMENT in content.text
        assert content.headers["content-type"].startswith("text/html")
        _assert_security_headers(content, "content read")

        metadata = await _get(
            application,
            f"/reports/{seed.report_id}/versions/1/metadata",
            metadata_token,
        )
        assert metadata.status_code == 200
        assert metadata.json() == {
            "report_id": str(seed.report_id),
            "report_version": 1,
            "status": "ready",
        }
        _assert_security_headers(metadata, "metadata read")

        assert await _audit_outcomes(engine, seed.tenant_key, "report.content.read") == [
            "allow"
        ]
        assert await _audit_outcomes(engine, seed.tenant_key, "report.metadata.read") == [
            "allow"
        ]
    finally:
        await engine.dispose()


async def _scenario_authentication_and_coordinate_mismatches(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-deny-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, wrong_user, wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        content_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        metadata_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        content_path = f"/reports/{seed.report_id}/versions/1"
        metadata_path = f"{content_path}/metadata"

        unauthenticated = _app(read_service, audit_service, StaticBridge(None))
        unauth_content = await _get(unauthenticated, content_path, content_token)
        assert unauth_content.status_code == 401
        _assert_security_headers(unauth_content, "unauthenticated content")
        unauth_metadata = await _get(unauthenticated, metadata_path, content_token)
        assert unauth_metadata.status_code == 401
        _assert_security_headers(unauth_metadata, "unauthenticated metadata")

        no_bridge_app = _app(read_service, audit_service, None)
        no_bridge = await _get(no_bridge_app, content_path, content_token)
        assert no_bridge.status_code == 404
        mounted_paths = {getattr(route, "path", "") for route in no_bridge_app.routes}
        assert "/reports/{report_id}/versions/{report_version}" not in mounted_paths
        no_bridge_metadata = await _get(no_bridge_app, metadata_path, content_token)
        assert no_bridge_metadata.status_code == 404
        assert no_bridge_metadata.json() == {"detail": "Not found."}
        _assert_security_headers(no_bridge_metadata, "no bridge metadata")

        application = _app(read_service, audit_service, StaticBridge(access))
        denied_responses = [
            await _get(application, f"/reports/{uuid4()}/versions/1", content_token),
            await _get(application, f"/reports/{seed.report_id}/versions/999", content_token),
            await _get(application, content_path, metadata_token),
            await _get(application, metadata_path, content_token),
            await _get(
                _app(read_service, audit_service, StaticBridge(wrong_user)),
                content_path,
                content_token,
            ),
            await _get(
                _app(read_service, audit_service, StaticBridge(wrong_tenant)),
                content_path,
                content_token,
            ),
            await _get(application, content_path, f"{content_token[:-1]}x"),
            await _get(application, content_path, None),
        ]
        for index, response in enumerate(denied_responses):
            assert response.status_code == 404, f"denial {index}"
            assert response.json() == {"detail": "Not found."}
            _assert_security_headers(response, f"denial {index}")

        assert await _audit_outcomes(engine, seed.tenant_key, "report.content.read") == [
            "deny"
        ] * 6
        assert await _audit_outcomes(engine, seed.tenant_key, "report.metadata.read") == [
            "deny"
        ]
        assert await _audit_outcomes(
            engine, wrong_tenant.tenant_key, "report.content.read"
        ) == ["deny"]
    finally:
        await engine.dispose()


async def _scenario_expired_token_and_changed_epoch_are_404(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-expire-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))
        allowed = await _get(application, f"/reports/{seed.report_id}/versions/1", token)
        assert allowed.status_code == 200

        _expired_service, expired_audit, expired_read = _make_services_after(
            engine, store, ttl_offset_seconds=400
        )
        expired_app = _app(expired_read, expired_audit, StaticBridge(access))
        expired = await _get(expired_app, f"/reports/{seed.report_id}/versions/1", token)
        assert expired.status_code == 404
        assert expired.json() == {"detail": "Not found."}
        _assert_security_headers(expired, "expired token")

        refreshed_access = access.model_copy(update={"acl_epoch": 1})
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = 1 "
                    "WHERE tenant_key = :t AND principal_id = :p"
                ),
                {"t": seed.tenant_key, "p": access.user_id},
            )
        epoch_denied_stale_context = await _get(
            application, f"/reports/{seed.report_id}/versions/1", token
        )
        assert epoch_denied_stale_context.status_code == 404
        epoch_denied_stale_token = await _get(
            _app(read_service, audit_service, StaticBridge(refreshed_access)),
            f"/reports/{seed.report_id}/versions/1",
            token,
        )
        assert epoch_denied_stale_token.status_code == 404
        _assert_security_headers(epoch_denied_stale_token, "changed epoch")

        denies = await _audit_outcomes(engine, seed.tenant_key, "report.content.read")
        assert denies.count("deny") == 3
        assert denies.count("allow") == 1
    finally:
        await engine.dispose()


def _make_services_after(
    engine: AsyncEngine,
    store: InMemoryArtifactStore,
    *,
    ttl_offset_seconds: int,
) -> tuple[DatabaseReportAccessService, AuditService, DatabaseReportReadService]:
    shifted = DatabaseReportAccessService(
        create_session_factory(engine),
        active_key_id="r6-key",
        peppers={"r6-key": SecretStr("r6-pepper-with-at-least-thirty-two-bytes!")},
        clock=lambda: datetime.now(UTC) + timedelta(seconds=ttl_offset_seconds),
    )
    session_factory = create_session_factory(engine)
    audit_service = AuditService(session_factory)
    read_service = DatabaseReportReadService(
        session_factory=session_factory,
        access_service=shifted,
        artifact_store=store,
        audit_service=audit_service,
    )
    return shifted, audit_service, read_service


async def _scenario_revoked_token_keeps_metadata_grant_alive(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-revoke-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        content_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        metadata_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))
        allowed = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert allowed.status_code == 200

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET expires_at = "
                    "statement_timestamp() - interval '1 second' "
                    "WHERE tenant_key = :t AND principal_id = :p AND scope = 'content'"
                ),
                {"t": seed.tenant_key, "p": access.user_id},
            )
        expired_grant = await _get(
            application, f"/reports/{seed.report_id}/versions/1", content_token
        )
        assert expired_grant.status_code == 404
        _assert_security_headers(expired_grant, "expired grant")

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET expires_at = NULL "
                    "WHERE tenant_key = :t AND principal_id = :p AND scope = 'content'"
                ),
                {"t": seed.tenant_key, "p": access.user_id},
            )
        restored = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert restored.status_code == 200

        await access_service.revoke(token=content_token, access=access)
        revoked = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert revoked.status_code == 404
        assert revoked.json() == {"detail": "Not found."}
        _assert_security_headers(revoked, "revoked token")

        metadata_still_allowed = await _get(
            application,
            f"/reports/{seed.report_id}/versions/1/metadata",
            metadata_token,
        )
        assert metadata_still_allowed.status_code == 200

        await access_service.revoke(token=metadata_token, access=access)
        metadata_revoked = await _get(
            application,
            f"/reports/{seed.report_id}/versions/1/metadata",
            metadata_token,
        )
        assert metadata_revoked.status_code == 404
    finally:
        await engine.dispose()


async def _scenario_revoked_underlying_resource_is_404(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-resource-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        principal_id = access.user_id
        resource_id = uuid4()
        extra_claim_id = uuid4()
        extra_evidence_id = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO resources (tenant_key, resource_id, connector_name, "
                    "external_id, resource_type) "
                    "VALUES (:t, :r, 'web', :e, 'web_page')"
                ),
                {"t": seed.tenant_key, "r": resource_id, "e": f"web-{resource_id}"},
            )
            await connection.execute(
                text(
                    "INSERT INTO resource_acl (tenant_key, resource_id, principal_id, "
                    "permission) VALUES (:t, :r, :p, 'read')"
                ),
                {"t": seed.tenant_key, "r": resource_id, "p": principal_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                    "confidence_level, validation_state, created_by_worker, model_run_id) "
                    "VALUES (:t, :c, :task, 'fact', 'Resource bound claim', 'high', "
                    "'supported', 'qa', :run)"
                ),
                {
                    "t": seed.tenant_key,
                    "c": extra_claim_id,
                    "task": seed.task_id,
                    "run": seed.model_run_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                    "chunk_id, relation, root_source_id, entailment_verified, evidence_valid) "
                    "VALUES (:t, :ce, :c, :chunk, 'supports', :source, true, true)"
                ),
                {
                    "t": seed.tenant_key,
                    "ce": extra_evidence_id,
                    "c": extra_claim_id,
                    "chunk": seed.chunk_id,
                    "source": seed.source_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO report_version_claims (tenant_key, report_id, report_version, "
                    "claim_id, section, claim_order, is_executive) "
                    "VALUES (:t, :r, 1, :c, 'evidence_map', 0, false)"
                ),
                {"t": seed.tenant_key, "r": seed.report_id, "c": extra_claim_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO report_version_evidence (tenant_key, report_id, "
                    "report_version, claim_evidence_id, claim_id, chunk_id, source_id, "
                    "source_revision_id, resource_id, root_source_id) "
                    "VALUES (:t, :r, 1, :ce, :c, :chunk, :source, :revision, :resource, :source)"
                ),
                {
                    "t": seed.tenant_key,
                    "r": seed.report_id,
                    "ce": extra_evidence_id,
                    "c": extra_claim_id,
                    "chunk": seed.chunk_id,
                    "source": seed.source_id,
                    "revision": seed.source_revision_id,
                    "resource": resource_id,
                },
            )

        access_service, audit_service, read_service = _make_services(engine, store)
        content_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))
        allowed = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert allowed.status_code == 200

        await connection_revoked_resource_acl(engine, seed.tenant_key, resource_id, principal_id)
        revoked = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert revoked.status_code == 404
        assert revoked.json() == {"detail": "Not found."}
        _assert_security_headers(revoked, "revoked resource")

        metadata_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        metadata_denied = await _get(
            application,
            f"/reports/{seed.report_id}/versions/1/metadata",
            metadata_token,
        )
        assert metadata_denied.status_code == 404

        denies = await _audit_outcomes(engine, seed.tenant_key, "report.content.read")
        assert denies.count("allow") == 1
        assert denies.count("deny") == 1
    finally:
        await engine.dispose()


async def connection_revoked_resource_acl(
    engine: AsyncEngine,
    tenant_key: str,
    resource_id: UUID,
    principal_id: UUID,
) -> None:
    """Revoke only the ACL entry, without bumping the principal epoch."""

    async with engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE resource_acl SET revoked_at = statement_timestamp() "
                "WHERE tenant_key = :t AND resource_id = :r AND principal_id = :p"
            ),
            {"t": tenant_key, "r": resource_id, "p": principal_id},
        )


async def _scenario_stale_content_is_served_labeled_stale(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-stale-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        content_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        metadata_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        outbox_event_id, correlation_id = await _seed_invalidation_event(
            engine, seed, reason="content_changed"
        )
        staleness = DatabaseStalenessService(
            session_factory=create_session_factory(engine),
            audit_service=AuditService(create_session_factory(engine)),
        )
        await staleness.propagate_from_source(
            _request(
                seed,
                cause=StalenessCause.CONTENT_CHANGED,
                outbox_event_id=outbox_event_id,
                correlation_id=correlation_id,
            )
        )

        application = _app(read_service, audit_service, StaticBridge(access))
        content = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert content.status_code == 200
        assert STATEMENT in content.text
        _assert_security_headers(content, "stale content read")

        metadata = await _get(
            application,
            f"/reports/{seed.report_id}/versions/1/metadata",
            metadata_token,
        )
        assert metadata.status_code == 200
        assert metadata.json() == {
            "report_id": str(seed.report_id),
            "report_version": 1,
            "status": "stale",
        }
    finally:
        await engine.dispose()


async def _scenario_superseded_version_is_served_labeled_superseded(
    database_url: str,
) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-supersede-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        token_v1 = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))

        first_event, first_correlation = await _seed_invalidation_event(
            engine, seed, reason="content_changed"
        )
        staleness = DatabaseStalenessService(
            session_factory=create_session_factory(engine),
            audit_service=AuditService(create_session_factory(engine)),
        )
        await staleness.propagate_from_source(
            _request(
                seed,
                cause=StalenessCause.CONTENT_CHANGED,
                outbox_event_id=first_event,
                correlation_id=first_correlation,
            )
        )
        first = await _get(
            application, f"/reports/{seed.report_id}/versions/1/metadata", token_v1
        )
        assert first.json() == {
            "report_id": str(seed.report_id),
            "report_version": 1,
            "status": "stale",
        }

        revised_statement = "Revised growth after source update"
        revised_claim_id = uuid4()
        revised_evidence_id = uuid4()
        revised_dossier = _dossier(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            dossier_id=seed.dossier_id,
            revision=2,
            claim_id=revised_claim_id,
            statement=revised_statement,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                    "confidence_level, validation_state, created_by_worker, model_run_id) "
                    "VALUES (:t, :c, :task, 'fact', :statement, 'high', 'supported', "
                    "'qa', :run)"
                ),
                {
                    "t": seed.tenant_key,
                    "c": revised_claim_id,
                    "task": seed.task_id,
                    "statement": revised_statement,
                    "run": seed.model_run_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                    "chunk_id, relation, root_source_id, entailment_verified, evidence_valid) "
                    "VALUES (:t, :ce, :c, :chunk, 'supports', :source, true, true)"
                ),
                {
                    "t": seed.tenant_key,
                    "ce": revised_evidence_id,
                    "c": revised_claim_id,
                    "chunk": seed.chunk_id,
                    "source": seed.source_id,
                },
            )
            await _insert_dossier_version(
                connection,
                revised_dossier,
                task_id=seed.task_id,
                contract_id=seed.contract_id,
            )
        report_service = DatabaseReportService(
            session_factory=create_session_factory(engine),
            artifact_store=store,
            audit_service=AuditService(create_session_factory(engine)),
        )
        published = await report_service.publish(
            bundle=_bundle(
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
                report_id=seed.report_id,
                contract=_contract(seed.task_id),
                dossier=revised_dossier,
                claim_id=revised_claim_id,
                statement=revised_statement,
                seed=replace(seed, claim_evidence_id=revised_evidence_id),
            ),
            expected_report_row_version=3,
            idempotency_key="r6-supersede-v2",
        )
        assert published.report_version == 2

        token_v2 = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=2,
            scope="metadata",
            ttl_seconds=300,
        )

        second_event, second_correlation = await _seed_invalidation_event(
            engine, seed, reason="locator_changed"
        )
        await staleness.propagate_from_source(
            _request(
                seed,
                cause=StalenessCause.LOCATOR_CHANGED,
                outbox_event_id=second_event,
                correlation_id=second_correlation,
            )
        )

        superseded = await _get(
            application, f"/reports/{seed.report_id}/versions/1/metadata", token_v1
        )
        assert superseded.status_code == 200
        assert superseded.json() == {
            "report_id": str(seed.report_id),
            "report_version": 1,
            "status": "superseded",
        }
        successor = await _get(
            application, f"/reports/{seed.report_id}/versions/2/metadata", token_v2
        )
        assert successor.status_code == 200
        assert successor.json()["status"] == "stale"
    finally:
        await engine.dispose()


async def _scenario_mutated_artifact_fails_closed(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = CorruptibleArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-corrupt-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        access_service, audit_service, read_service = _make_services(engine, store)
        content_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))
        allowed = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert allowed.status_code == 200
        assert STATEMENT in allowed.text

        content_hash = await _scalar(
            engine,
            "SELECT content_hash FROM report_versions "
            "WHERE tenant_key = :t AND report_id = :r AND version = 1",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        await store.corrupt_one_byte(seed.tenant_key, str(content_hash))

        corrupted = await _get(application, f"/reports/{seed.report_id}/versions/1", content_token)
        assert corrupted.status_code == 404
        assert corrupted.json() == {"detail": "Not found."}
        _assert_security_headers(corrupted, "corrupted artifact")

        outcomes = await _audit_outcomes(engine, seed.tenant_key, "report.content.read")
        assert outcomes == ["allow", "deny"]
    finally:
        await engine.dispose()


async def _scenario_missing_manifest_fails_closed(database_url: str) -> None:
    engine = create_async_engine(database_url)
    store = InMemoryArtifactStore()
    try:
        seed = await _seed_scenario(engine, tenant_key=f"r6-legacy-{uuid4()}")
        await _publish_version(engine, store, seed)
        access, _wrong_user, _wrong_tenant = await _seed_report_access(engine, seed)
        legacy_hash = sha256(b"legacy-html").hexdigest()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO report_versions (tenant_key, report_id, version, "
                    "content_hash, artifact_key, media_type, status, summary) "
                    "VALUES (:t, :r, 2, :hash, :key, 'text/html', 'ready', 'legacy text')"
                ),
                {
                    "t": seed.tenant_key,
                    "r": seed.report_id,
                    "hash": legacy_hash,
                    "key": f"{seed.tenant_key}/sha256/{legacy_hash}",
                },
            )
        access_service, audit_service, read_service = _make_services(engine, store)
        legacy_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=2,
            scope="content",
            ttl_seconds=300,
        )
        legacy_metadata_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=2,
            scope="metadata",
            ttl_seconds=300,
        )
        revalidated_token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        application = _app(read_service, audit_service, StaticBridge(access))

        legacy = await _get(application, f"/reports/{seed.report_id}/versions/2", legacy_token)
        assert legacy.status_code == 404
        assert legacy.json() == {"detail": "Not found."}
        _assert_security_headers(legacy, "legacy content")

        legacy_metadata = await _get(
            application,
            f"/reports/{seed.report_id}/versions/2/metadata",
            legacy_metadata_token,
        )
        assert legacy_metadata.status_code == 200
        assert legacy_metadata.json() == {
            "report_id": str(seed.report_id),
            "report_version": 2,
            "status": "ready",
        }

        revalidated = await _get(
            application, f"/reports/{seed.report_id}/versions/1", revalidated_token
        )
        assert revalidated.status_code == 200
    finally:
        await engine.dispose()


def test_content_and_metadata_reads_serve_versions_with_security_headers() -> None:
    _run_scenario(_scenario_content_and_metadata_reads_serve_versions)


def test_unauthenticated_gets_401_and_every_coordinate_mismatch_stays_404() -> None:
    _run_scenario(_scenario_authentication_and_coordinate_mismatches)


def test_expired_token_and_changed_acl_epoch_are_404() -> None:
    _run_scenario(_scenario_expired_token_and_changed_epoch_are_404)


def test_revoked_token_and_revoked_grant_are_404() -> None:
    _run_scenario(_scenario_revoked_token_keeps_metadata_grant_alive)


def test_revoked_underlying_resource_is_404() -> None:
    _run_scenario(_scenario_revoked_underlying_resource_is_404)


def test_stale_content_is_served_labeled_stale() -> None:
    _run_scenario(_scenario_stale_content_is_served_labeled_stale)


def test_superseded_version_is_served_labeled_superseded() -> None:
    _run_scenario(_scenario_superseded_version_is_served_labeled_superseded)


def test_mutated_artifact_fails_closed() -> None:
    _run_scenario(_scenario_mutated_artifact_fails_closed)


def test_missing_manifest_fails_closed_for_content_reads() -> None:
    _run_scenario(_scenario_missing_manifest_fails_closed)

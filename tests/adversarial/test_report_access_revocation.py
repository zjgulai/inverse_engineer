"""Adversarial read/revoke linearization probes for the R6 report access use case."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
from uuid import uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.core.errors import AccessDenied, DomainError
from app.db.session import create_session_factory
from app.identity.contracts import AccessContext
from app.identity.report_tokens import DatabaseReportAccessService
from app.reports.access import DatabaseReportReadService
from app.reports.service import DatabaseReportService
from app.reports.storage import InMemoryArtifactStore
from tests.integration.validation.test_report_staleness import (
    StalenessSeed,
    _run_scenario,
    _scalar,
    _seed_for_publish,
    _seed_scenario,
)

RACE_ROUNDS = 3
STATEMENT = "Observed growth in week 2"
PEPPER = "r6a-pepper-with-at-least-thirty-two-bytes"


class CorruptibleArtifactStore(InMemoryArtifactStore):
    async def corrupt_one_byte(self, tenant_key: str, content_hash: str) -> None:
        key = f"{tenant_key}/sha256/{content_hash}"
        async with self._lock:
            stored = self._objects[key]
            mutated = bytes([stored.body[0] ^ 0xFF]) + stored.body[1:]
            self._objects[key] = stored.model_copy(update={"body": mutated})


def _make_services(
    engine: AsyncEngine,
    store: InMemoryArtifactStore,
) -> tuple[DatabaseReportAccessService, DatabaseReportReadService]:
    session_factory = create_session_factory(engine)
    access_service = DatabaseReportAccessService(
        session_factory,
        active_key_id="r6a-key",
        peppers={"r6a-key": SecretStr(PEPPER)},
    )
    read_service = DatabaseReportReadService(
        session_factory=session_factory,
        access_service=access_service,
        artifact_store=store,
        audit_service=AuditService(session_factory),
    )
    return access_service, read_service


async def _seed_fully_authorized(
    engine: AsyncEngine,
    label: str,
) -> tuple[
    StalenessSeed,
    AccessContext,
    DatabaseReportAccessService,
    DatabaseReportReadService,
    InMemoryArtifactStore,
]:
    store = CorruptibleArtifactStore()
    seed = await _seed_scenario(engine, tenant_key=f"r6a-{label}-{uuid4()}")
    session_factory = create_session_factory(engine)
    report_service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=store,
        audit_service=AuditService(session_factory),
    )
    await report_service.publish(
        bundle=_seed_for_publish(engine, seed),
        expected_report_row_version=1,
        idempotency_key="r6a-v1",
    )
    async with engine.begin() as connection:
        principal_id = (
            await connection.execute(
                text("SELECT principal_id FROM principals WHERE tenant_key = :t"),
                {"t": seed.tenant_key},
            )
        ).scalar_one()
        tenant_id = (
            await connection.execute(
                text("SELECT tenant_id FROM tenants WHERE tenant_key = :t"),
                {"t": seed.tenant_key},
            )
        ).scalar_one()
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
    access_service, read_service = _make_services(engine, store)
    return seed, access, access_service, read_service, store


async def _read_content(
    read_service: DatabaseReportReadService,
    access: AccessContext,
    seed: StalenessSeed,
    token: str,
) -> str:
    view = await read_service.read(
        token=SecretStr(token),
        access=access,
        report_id=seed.report_id,
        report_version=1,
        scope="content",
    )
    assert view.effective_state == "ready"
    assert view.html is not None
    assert STATEMENT in view.html
    assert view.html
    return view.html


async def _scenario_read_never_returns_content_after_revoke_commits(
    database_url: str,
) -> None:
    engine = create_async_engine(database_url)
    try:
        seed, access, access_service, read_service, _store = await _seed_fully_authorized(
            engine, "revoke-race"
        )
        for _round_index in range(RACE_ROUNDS):
            # Deterministic order: revoke commits first, then the read must deny.
            revoked_first = await access_service.issue(
                access=access,
                report_id=seed.report_id,
                report_version=1,
                scope="content",
                ttl_seconds=300,
            )
            await access_service.revoke(token=revoked_first, access=access)
            with pytest.raises(AccessDenied):
                await _read_content(read_service, access, seed, revoked_first)

            # Deterministic order: read completes, then the revoke commits; the
            # next read must deny.
            consumed = await access_service.issue(
                access=access,
                report_id=seed.report_id,
                report_version=1,
                scope="content",
                ttl_seconds=300,
            )
            await _read_content(read_service, access, seed, consumed)
            await access_service.revoke(token=consumed, access=access)
            with pytest.raises(AccessDenied):
                await _read_content(read_service, access, seed, consumed)

            # True race: the read may only win by linearizing before the revoke.
            racing = await access_service.issue(
                access=access,
                report_id=seed.report_id,
                report_version=1,
                scope="content",
                ttl_seconds=300,
            )

            async def racing_read(token: str) -> str:
                try:
                    return await _read_content(read_service, access, seed, token)
                except AccessDenied:
                    return "denied"

            read_outcome, _ = await asyncio.gather(
                racing_read(racing),
                access_service.revoke(token=racing, access=access),
            )
            if read_outcome != "denied":
                assert STATEMENT in read_outcome
            with pytest.raises(AccessDenied):
                await _read_content(read_service, access, seed, racing)
    finally:
        await engine.dispose()


async def _scenario_in_flight_read_serializes_behind_token_row_lock(
    database_url: str,
) -> None:
    engine = create_async_engine(database_url)
    lock_engine = create_async_engine(database_url)
    try:
        seed, access, access_service, read_service, _store = await _seed_fully_authorized(
            engine, "lock-serialization"
        )
        token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        async with lock_engine.connect() as connection:
            transaction = await connection.begin()
            await connection.execute(
                text(
                    "SELECT token_digest FROM report_access_tokens "
                    "WHERE tenant_key = :t FOR UPDATE"
                ),
                {"t": seed.tenant_key},
            )
            read_task = asyncio.create_task(
                _read_content(read_service, access, seed, token)
            )
            await asyncio.sleep(0.5)
            assert not read_task.done(), (
                "read must serialize behind the locked token row, not read past it"
            )
            await transaction.rollback()
        assert STATEMENT in await read_task

        await access_service.revoke(token=token, access=access)
        with pytest.raises(AccessDenied):
            await _read_content(read_service, access, seed, token)
    finally:
        await lock_engine.dispose()
        await engine.dispose()


async def _scenario_single_mutated_artifact_byte_fails_closed(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        seed, access, access_service, read_service, store = await _seed_fully_authorized(
            engine, "artifact-mutation"
        )
        token = await access_service.issue(
            access=access,
            report_id=seed.report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        assert STATEMENT in await _read_content(read_service, access, seed, token)

        content_hash = await _scalar(
            engine,
            "SELECT content_hash FROM report_versions "
            "WHERE tenant_key = :t AND report_id = :r AND version = 1",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        await store.corrupt_one_byte(seed.tenant_key, str(content_hash))

        with pytest.raises(DomainError) as error:
            await _read_content(read_service, access, seed, token)
        assert error.value.code == "REPORT_ARTIFACT_MISMATCH"

        allows = await _scalar(
            engine,
            "SELECT count(*) FROM audit_events WHERE tenant_key = :t "
            "AND action = 'report.content.read' AND outcome = 'allow'",
            {"t": seed.tenant_key},
        )
        assert allows == 1, "failed read must not leave an allow audit fact"
    finally:
        await engine.dispose()


async def _scenario_raw_tokens_are_never_stored_verbatim(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        seed, access, access_service, _read_service, _store = await _seed_fully_authorized(
            engine, "token-at-rest"
        )
        raw_tokens = [
            await access_service.issue(
                access=access,
                report_id=seed.report_id,
                report_version=version,
                scope=scope,
                ttl_seconds=300,
            )
            for version, scope in ((1, "content"), (1, "metadata"))
        ]
        async with engine.connect() as connection:
            stored_rows = (
                await connection.execute(
                    text(
                        "SELECT token_digest, pepper_key_id FROM report_access_tokens "
                        "WHERE tenant_key = :t"
                    ),
                    {"t": seed.tenant_key},
                )
            ).all()
        assert len(stored_rows) == len(raw_tokens)
        assert {row.pepper_key_id for row in stored_rows} == {"r6a-key"}
        expected_digests = {
            hmac.new(
                PEPPER.encode("utf-8"),
                raw_token.encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            for raw_token in raw_tokens
        }
        stored_digests = {row.token_digest for row in stored_rows}
        assert stored_digests == expected_digests
        for raw_token in raw_tokens:
            assert raw_token not in stored_digests
    finally:
        await engine.dispose()


def test_read_never_returns_content_after_revoke_commits() -> None:
    _run_scenario(_scenario_read_never_returns_content_after_revoke_commits)


def test_in_flight_read_serializes_behind_token_row_lock() -> None:
    _run_scenario(_scenario_in_flight_read_serializes_behind_token_row_lock)


def test_single_mutated_artifact_byte_fails_closed() -> None:
    _run_scenario(_scenario_single_mutated_artifact_byte_fails_closed)


def test_raw_tokens_are_never_stored_verbatim() -> None:
    _run_scenario(_scenario_raw_tokens_are_never_stored_verbatim)

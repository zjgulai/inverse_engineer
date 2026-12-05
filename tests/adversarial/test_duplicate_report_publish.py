"""Adversarial publish races and orphan-safety for the report publish path."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.core.errors import ResourceNotFound
from app.db.session import create_isolated_database_engine, create_session_factory
from app.reports.service import DatabaseReportService
from tests.integration.reports.test_report_versioning import (
    CountingArtifactStore,
    PublishSeed,
    _make_service,
    _provisioned_database,
    _scalar,
    _seed_publish_scenario,
)

RACE_ROUNDS = 5


async def _publish(
    service: DatabaseReportService,
    seed: PublishSeed,
    *,
    idempotency_key: str,
) -> Any:
    return await service.publish(
        bundle=seed.bundle,
        expected_report_row_version=1,
        idempotency_key=idempotency_key,
    )


async def _logical_fact_counts(
    engine: AsyncEngine, seed: PublishSeed
) -> tuple[int, int, int, int]:
    versions = await _scalar(
        engine,
        "SELECT count(*) FROM report_versions WHERE tenant_key = :t AND report_id = :r",
        {"t": seed.tenant_key, "r": seed.report_id},
    )
    manifests = await _scalar(
        engine,
        "SELECT count(*) FROM report_version_manifests WHERE tenant_key = :t "
        "AND report_id = :r",
        {"t": seed.tenant_key, "r": seed.report_id},
    )
    intents = await _scalar(
        engine,
        "SELECT count(*) FROM outbox_events WHERE tenant_key = :t "
        "AND event_type = 'report.publish.completed'",
        {"t": seed.tenant_key},
    )
    audits = await _scalar(
        engine,
        "SELECT count(*) FROM audit_events WHERE tenant_key = :t AND action = 'report.publish'",
        {"t": seed.tenant_key},
    )
    return versions, manifests, intents, audits


async def _scenario_concurrent_double_publish(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    try:
        for round_index in range(RACE_ROUNDS):
            seed = await _seed_publish_scenario(
                owner_engine, tenant_key=f"r4-race-{round_index}-{uuid4()}"
            )
            store = CountingArtifactStore()
            service, app_engine = _make_service(database_url, store)
            try:
                results = await asyncio.gather(
                    _publish(service, seed, idempotency_key=f"race-a-{round_index}"),
                    _publish(service, seed, idempotency_key=f"race-b-{round_index}"),
                )

                assert results[0].report_version == 1
                assert results[1].report_version == 1
                assert results[0].content_hash == results[1].content_hash
                assert results[0].artifact_key == results[1].artifact_key
                assert store.put_calls == 1

                versions, manifests, intents, audits = await _logical_fact_counts(
                    owner_engine, seed
                )
                assert versions == 1, f"round {round_index}: one version row"
                assert manifests == 1, f"round {round_index}: one manifest row"
                assert intents == 1, f"round {round_index}: one completion intent"
                assert audits == 1, f"round {round_index}: one publish audit event"
            finally:
                await app_engine.dispose()
    finally:
        await owner_engine.dispose()


async def _scenario_concurrent_publish_same_uuid_across_tenants(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    shared_report_id = uuid4()
    seed_a = await _seed_publish_scenario(
        owner_engine,
        tenant_key=f"r4-race-tenant-a-{uuid4()}",
        report_id=shared_report_id,
        statement="Race tenant A",
    )
    seed_b = await _seed_publish_scenario(
        owner_engine,
        tenant_key=f"r4-race-tenant-b-{uuid4()}",
        report_id=shared_report_id,
        statement="Race tenant B",
    )
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        results = await asyncio.gather(
            _publish(service, seed_a, idempotency_key="race-tenant-a"),
            _publish(service, seed_b, idempotency_key="race-tenant-b"),
        )

        assert results[0].report_version == 1
        assert results[1].report_version == 1
        assert results[0].artifact_key != results[1].artifact_key
        assert store.put_calls == 2

        versions, manifests, intents, _audits = await _logical_fact_counts(owner_engine, seed_a)
        assert versions == 1
        assert manifests == 1
        assert intents == 1
        b_versions, b_manifests, b_intents, _b_audits = await _logical_fact_counts(
            owner_engine, seed_b
        )
        assert b_versions == 1
        assert b_manifests == 1
        assert b_intents == 1
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


class _ExplodingArtifactStore(CountingArtifactStore):
    async def put_once(self, **kwargs: Any) -> Any:
        self.put_calls += 1
        raise RuntimeError("artifact store unavailable")


async def _scenario_artifact_failure_writes_no_lineage(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(
        owner_engine, tenant_key=f"r4-store-fail-{uuid4()}"
    )
    store = _ExplodingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        try:
            await _publish(service, seed, idempotency_key="store-failure")
        except RuntimeError as error:
            assert "artifact store unavailable" in str(error)
        else:
            raise AssertionError("artifact store failure must surface")

        versions, manifests, intents, audits = await _logical_fact_counts(owner_engine, seed)
        assert versions == 0
        assert manifests == 0
        assert intents == 0
        assert audits == 0
        assert store.stored_objects == 0
        row_version = await _scalar(
            owner_engine,
            "SELECT row_version FROM reports WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert row_version == 1
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


class _FailingCommitTransaction:
    def __init__(self, transaction: Any) -> None:
        self._transaction = transaction

    async def __aenter__(self) -> _FailingCommitTransaction:
        await self._transaction.__aenter__()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        if exc_type is None:
            raise RuntimeError("simulated commit failure")
        return await self._transaction.__aexit__(exc_type, exc, tb)


class _FailingCommitSession:
    def __init__(self, session: Any) -> None:
        self._session = session

    async def __aenter__(self) -> _FailingCommitSession:
        await self._session.__aenter__()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        return await self._session.__aexit__(exc_type, exc, tb)

    def begin(self) -> _FailingCommitTransaction:
        return _FailingCommitTransaction(self._session.begin())

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)


class _CommitOnceFailingSessionFactory:
    def __init__(self, inner: Callable[[], Any]) -> None:
        self._inner = inner
        self.armed = True

    def __call__(self) -> Any:
        session = self._inner()
        if self.armed:
            self.armed = False
            return _FailingCommitSession(session)
        return session


async def _scenario_commit_failure_orphan_is_invisible_and_safe(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(
        owner_engine, tenant_key=f"r4-orphan-{uuid4()}"
    )
    store = CountingArtifactStore()
    app_engine = create_isolated_database_engine(database_url)
    session_factory = create_session_factory(app_engine)
    audit_service = AuditService(session_factory)
    service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=store,
        audit_service=audit_service,
    )
    failing_service = DatabaseReportService(
        session_factory=_CommitOnceFailingSessionFactory(session_factory),
        artifact_store=store,
        audit_service=audit_service,
    )
    try:
        try:
            await _publish(failing_service, seed, idempotency_key="orphan-first-attempt")
        except RuntimeError as error:
            assert "simulated commit failure" in str(error)
        else:
            raise AssertionError("commit failure must surface")

        versions, manifests, intents, audits = await _logical_fact_counts(owner_engine, seed)
        assert (versions, manifests, intents, audits) == (0, 0, 0, 0)
        assert store.stored_objects == 1
        assert store.put_calls == 1

        try:
            await service.get_version(
                tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
            )
        except ResourceNotFound:
            pass
        else:
            raise AssertionError("orphan artifact must not be reachable as a version")

        recovered = await _publish(service, seed, idempotency_key="orphan-retry")
        assert recovered.report_version == 1
        assert store.put_calls == 2
        assert store.stored_objects == 1

        versions, manifests, intents, audits = await _logical_fact_counts(owner_engine, seed)
        assert (versions, manifests, intents, audits) == (1, 1, 1, 1)

        view = await service.get_version(
            tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
        )
        assert view.artifact_key == recovered.artifact_key
        assert "Observed growth in week 2" in view.html
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


def test_concurrent_double_publish_yields_one_logical_version() -> None:
    with _provisioned_database() as database_url:
        asyncio.run(_scenario_concurrent_double_publish(database_url))


def test_concurrent_publish_same_uuid_across_tenants_stays_isolated() -> None:
    with _provisioned_database() as database_url:
        asyncio.run(_scenario_concurrent_publish_same_uuid_across_tenants(database_url))


def test_artifact_failure_writes_no_lineage() -> None:
    with _provisioned_database() as database_url:
        asyncio.run(_scenario_artifact_failure_writes_no_lineage(database_url))


def test_commit_failure_orphan_is_invisible_and_safe_to_reuse() -> None:
    with _provisioned_database() as database_url:
        asyncio.run(_scenario_commit_failure_orphan_is_invisible_and_safe(database_url))

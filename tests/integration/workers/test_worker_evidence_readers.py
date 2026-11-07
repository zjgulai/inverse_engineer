from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from alembic import command
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.evidence import ledger as ledger_module
from app.workers import dependencies as dependency_module
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_bundle_member,
    _seed_bundle,
)
from tests.integration.research.test_dossier_builder import _seed_dossier_scenario


async def _insert_exact_bundle_member(
    database_url: str,
    seed: object,
    *,
    bypass_snapshot_guard: bool = False,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            if bypass_snapshot_guard:
                await connection.execute(
                    text(
                        "ALTER TABLE research_evidence_bundle_members DISABLE TRIGGER "
                        "research_evidence_bundle_members_exact_snapshot"
                    )
                )
            await _insert_bundle_member(connection, seed)
            if bypass_snapshot_guard:
                await connection.execute(
                    text(
                        "ALTER TABLE research_evidence_bundle_members ENABLE TRIGGER "
                        "research_evidence_bundle_members_exact_snapshot"
                    )
                )
    finally:
        await engine.dispose()


def _reader_types() -> tuple[type[object], type[Exception], type[object], type[Exception]]:
    evidence_reader = getattr(dependency_module, "DatabaseWorkerEvidenceReader", None)
    evidence_error = getattr(dependency_module, "WorkerEvidenceReadError", None)
    prior_reader = getattr(dependency_module, "DatabasePriorClaimReader", None)
    prior_error = getattr(dependency_module, "PriorClaimReadError", None)
    assert evidence_reader is not None
    assert isinstance(evidence_error, type) and issubclass(evidence_error, Exception)
    assert prior_reader is not None
    assert isinstance(prior_error, type) and issubclass(prior_error, Exception)
    return evidence_reader, evidence_error, prior_reader, prior_error


def test_database_evidence_reader_loads_exact_member_and_empty_is_empty() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))
        asyncio.run(_insert_exact_bundle_member(database_url, seed))
        reader_type, error_type, _, _ = _reader_types()

        async def verify() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                reader = reader_type(factory)
                materials = await reader.load(
                    tenant_key=seed.tenant_key,
                    task_id=seed.task_id,
                    evidence_bundle_version=1,
                    allowed_source_ids=frozenset({seed.source_id}),
                )
                assert len(materials) == 1
                material = materials[0]
                assert material.source_id == seed.source_id
                assert material.chunk_id == seed.chunk_id
                assert material.source_revision_id == seed.source_revision_id
                assert material.content_text
                assert await reader.load(
                    tenant_key=seed.tenant_key,
                    task_id=seed.task_id,
                    evidence_bundle_version=1,
                    allowed_source_ids=frozenset(),
                ) == ()
                with pytest.raises(error_type):
                    await reader.load(
                        tenant_key=seed.tenant_key,
                        task_id=seed.task_id,
                        evidence_bundle_version=1,
                        allowed_source_ids=frozenset({uuid4()}),
                    )
            finally:
                await engine.dispose()

        asyncio.run(verify())


@pytest.mark.parametrize(
    "attack",
    ("missing-member", "cross-task", "stale-chunk", "locator-drift"),
)
def test_database_evidence_reader_rejects_nonexact_or_noncurrent_material(
    attack: str,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))
        if attack != "missing-member":
            asyncio.run(_insert_exact_bundle_member(database_url, seed))

        async def mutate_and_verify() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                if attack in {"stale-chunk", "locator-drift"}:
                    async with engine.begin() as connection:
                        if attack == "stale-chunk":
                            await connection.execute(
                                text(
                                    "UPDATE chunks SET status = 'stale' "
                                    "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id"
                                ),
                                {
                                    "tenant_key": seed.tenant_key,
                                    "chunk_id": seed.chunk_id,
                                },
                            )
                        else:
                            await connection.execute(
                                text(
                                    "UPDATE sources SET source_locator = "
                                    "'https://evidence.invalid/drifted' "
                                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                                ),
                                {
                                    "tenant_key": seed.tenant_key,
                                    "source_id": seed.source_id,
                                },
                            )
                reader_type, error_type, _, _ = _reader_types()
                reader = reader_type(factory)
                with pytest.raises(error_type):
                    await reader.load(
                        tenant_key=seed.tenant_key,
                        task_id=(
                            uuid4() if attack == "cross-task" else seed.task_id
                        ),
                        evidence_bundle_version=1,
                        allowed_source_ids=frozenset({seed.source_id}),
                    )
            finally:
                await engine.dispose()

        asyncio.run(mutate_and_verify())


@pytest.mark.parametrize("acl_mode", ("resource-null", "missing-entry", "denied"))
def test_database_evidence_reader_rejects_nonallowed_bundle_snapshot(
    acl_mode: str,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url, acl_mode=acl_mode))
        asyncio.run(
            _insert_exact_bundle_member(
                database_url,
                seed,
                bypass_snapshot_guard=True,
            )
        )
        reader_type, error_type, _, _ = _reader_types()

        async def verify() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                reader = reader_type(factory)
                with pytest.raises(error_type):
                    await reader.load(
                        tenant_key=seed.tenant_key,
                        task_id=seed.task_id,
                        evidence_bundle_version=1,
                        allowed_source_ids=frozenset({seed.source_id}),
                    )
            finally:
                await engine.dispose()

        asyncio.run(verify())


@pytest.mark.parametrize("schema_version", ("v1", "v2"))
def test_database_prior_claim_reader_accepts_verified_v1_and_v2_membership(
    schema_version: str,
) -> None:
    starting_revision = (
        "0017_m1a_dossier_integrity"
        if schema_version == "v1"
        else "0018_m1a_worker_execution"
    )
    with _database_at(starting_revision) as (database_url, config):
        membership_schema = (
            ledger_module.MEMBERSHIP_SCHEMA_VERSION
            if schema_version == "v1"
            else ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
        )
        scenario = asyncio.run(
            _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=membership_schema,
            )
        )
        if schema_version == "v1":
            command.upgrade(config, "0018_m1a_worker_execution")
        _, _, reader_type, _ = _reader_types()

        async def verify() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                reader = reader_type(factory)
                claim_id = scenario.claim_ids["high"]
                claims = await reader.load_validated(
                    tenant_key=scenario.seed.tenant_key,
                    task_id=scenario.seed.task_id,
                    evidence_bundle_version=1,
                    claim_ids=(claim_id,),
                )
                assert tuple(claim.claim_id for claim in claims) == (claim_id,)
                assert claims[0].validation_state.value == "supported"
            finally:
                await engine.dispose()

        asyncio.run(verify())


@pytest.mark.parametrize(
    ("validity", "accepted"),
    (
        ("expired", False),
        ("equal-db-time", False),
        ("future", True),
        ("null", True),
    ),
)
def test_database_prior_claim_reader_enforces_database_time_expiry(
    validity: str,
    accepted: bool,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        scenario = asyncio.run(
            _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )
        )
        _, _, reader_type, error_type = _reader_types()

        async def set_expiry_and_verify() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            claim_id = scenario.claim_ids["high"]
            assignments = {
                "expired": "statement_timestamp() - interval '1 second'",
                "equal-db-time": "statement_timestamp()",
                "future": "statement_timestamp() + interval '1 day'",
                "null": "NULL",
            }
            try:
                async with engine.begin() as connection:
                    row = (
                        await connection.execute(
                            text(
                                "UPDATE claims SET valid_until = "
                                f"{assignments[validity]} "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id AND claim_id = :claim_id "
                                "RETURNING valid_until, statement_timestamp() AS db_now"
                            ),
                            {
                                "tenant_key": scenario.seed.tenant_key,
                                "task_id": scenario.seed.task_id,
                                "claim_id": claim_id,
                            },
                        )
                    ).one()
                    if validity == "equal-db-time":
                        assert row.valid_until == row.db_now

                reader = reader_type(factory)
                request = {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "evidence_bundle_version": 1,
                    "claim_ids": (claim_id,),
                }
                if accepted:
                    claims = await reader.load_validated(**request)
                    assert tuple(claim.claim_id for claim in claims) == (claim_id,)
                else:
                    with pytest.raises(error_type):
                        await reader.load_validated(**request)
            finally:
                await engine.dispose()

        asyncio.run(set_expiry_and_verify())


@pytest.mark.parametrize("attack", ("missing", "non-member", "wrong-bundle"))
def test_database_prior_claim_reader_fails_closed_on_unverified_coordinates(
    attack: str,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        scenario = asyncio.run(
            _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2,
            )
        )
        _, _, reader_type, error_type = _reader_types()

        async def attack_and_verify() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                requested_id = uuid4()
                if attack == "non-member":
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "INSERT INTO claims "
                                "(tenant_key, claim_id, task_id, claim_type, statement, "
                                "confidence_level, validation_state, created_by_worker, "
                                "model_run_id) VALUES (:tenant_key, :claim_id, :task_id, "
                                "'inference', 'Uncommitted Claim', 'medium', 'supported', "
                                "'channel_radar', :model_run_id)"
                            ),
                            {
                                "tenant_key": scenario.seed.tenant_key,
                                "claim_id": requested_id,
                                "task_id": scenario.seed.task_id,
                                "model_run_id": scenario.seed.model_run_id,
                            },
                        )
                reader = reader_type(factory)
                with pytest.raises(error_type):
                    await reader.load_validated(
                        tenant_key=scenario.seed.tenant_key,
                        task_id=scenario.seed.task_id,
                        evidence_bundle_version=(2 if attack == "wrong-bundle" else 1),
                        claim_ids=(requested_id,),
                    )
            finally:
                await engine.dispose()

        asyncio.run(attack_and_verify())

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.evidence.ledger import (
    MEMBERSHIP_SCHEMA_VERSION_V2,
    _compute_membership_manifest_hash,
)
from app.reports.builder import PostgresReportBundleBuilder, ReportBuildError
from app.reports.publication import validate_report_bundle
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.research.dossier import PostgresDossierBuilder
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    HASH_A,
    HASH_B,
    SeededEvidence,
    _database_at,
    _seed_evidence,
)

ClaimSpec = tuple[str, str, str, str]

FULL_CLAIM_SPECS: tuple[ClaimSpec, ...] = (
    ("high", "fact", "high", "supported"),
    ("medium", "fact", "medium", "supported"),
    ("low", "fact", "low", "supported"),
    ("contested_a", "fact", "medium", "contested"),
    ("contested_b", "fact", "low", "contested"),
    ("rec", "recommendation", "medium", "supported"),
)
MINIMAL_CLAIM_SPECS: tuple[ClaimSpec, ...] = (
    ("high", "fact", "high", "supported"),
)
CONTESTED_NAMES = frozenset({"contested_a", "contested_b"})


@dataclass(frozen=True)
class ReportScenario:
    seed: SeededEvidence
    contract_id: UUID
    report_id: UUID
    newer_revision_id: UUID
    claim_ids: dict[str, UUID]
    support_evidence_ids: dict[str, UUID]
    counter_evidence_ids: dict[str, UUID]


def _contract_payload(
    *,
    contract_id: UUID,
    task_id: UUID,
    subquestion_id: UUID,
    approver_user_id: UUID,
) -> ResearchContract:
    return ResearchContract.create(
        contract_id=contract_id,
        task_id=task_id,
        revision=1,
        objective="Build report bundle from exact dossier facts",
        decision_context="m1a-r3-integration",
        markets=[
            MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")
        ],
        time_range=TimeRange(
            start_at=datetime(2026, 7, 1, tzinfo=UTC),
            end_at=datetime(2026, 7, 31, tzinfo=UTC),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=subquestion_id,
                question="What is supported by exact evidence?",
            )
        ],
        included_sources={ConnectorKind.WEB_PAGE},
        excluded_sources=set(),
        estimated_minutes_low=5,
        estimated_minutes_high=20,
        max_cost_usd=Decimal("5.00"),
        max_wall_minutes=30,
        source_budget=30,
        max_expansion_rounds=2,
        stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
        access_limitations=[],
        approver_user_ids={approver_user_id},
        approval_expires_at=datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC),
    )


async def _seed_report_scenario(
    database_url: str,
    *,
    full_claim_set: bool,
) -> ReportScenario:
    seed = await _seed_evidence(database_url)
    claim_specs = FULL_CLAIM_SPECS if full_claim_set else MINIMAL_CLAIM_SPECS
    contract_id = uuid4()
    report_id = uuid4()
    newer_revision_id = uuid4()
    claim_ids = {name: uuid4() for name, *_ in claim_specs}
    claim_ids["high"] = seed.claim_id
    support_evidence_ids = {
        name: uuid4() for name, _, _, state in claim_specs if state != "excluded"
    }
    counter_evidence_ids = {
        name: uuid4() for name, _, _, _ in claim_specs if name in CONTESTED_NAMES
    }
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET CONSTRAINTS ALL DEFERRED"))
            principal_id = await connection.scalar(
                text(
                    "SELECT session.user_id FROM research_tasks AS task "
                    "JOIN sessions AS session "
                    "ON session.tenant_key = task.tenant_key "
                    "AND session.session_id = task.session_id "
                    "WHERE task.tenant_key = :tenant_key AND task.task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
            assert isinstance(principal_id, UUID)
            contract = _contract_payload(
                contract_id=contract_id,
                task_id=seed.task_id,
                subquestion_id=seed.subquestion_id,
                approver_user_id=principal_id,
            )
            await connection.execute(
                text(
                    "INSERT INTO source_sync_state "
                    "(tenant_key, source_id, current_source_revision_id, sync_status, "
                    "last_attempt_at, last_succeeded_at) VALUES "
                    "(:tenant_key, :source_id, :source_revision_id, 'succeeded', "
                    "'2026-08-12T09:00:00Z', '2026-08-12T09:00:00Z')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "source_id": seed.source_id,
                    "source_revision_id": seed.source_revision_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contracts "
                    "(tenant_key, contract_id, task_id, current_revision) "
                    "VALUES (:tenant_key, :contract_id, :task_id, 1)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "contract_id": contract_id,
                    "task_id": seed.task_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contract_revisions "
                    "(tenant_key, contract_revision_id, task_id, contract_id, revision, "
                    "contract_hash, contract_payload) VALUES "
                    "(:tenant_key, :contract_revision_id, :task_id, :contract_id, 1, "
                    ":contract_hash, CAST(:contract_payload AS jsonb))"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "contract_revision_id": uuid4(),
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                    "contract_hash": contract.contract_hash,
                    "contract_payload": json.dumps(contract.model_dump(mode="json")),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contract_approvals "
                    "(tenant_key, approval_id, task_id, contract_id, revision, "
                    "approver_user_id, action_token_hash) VALUES "
                    "(:tenant_key, :approval_id, :task_id, :contract_id, 1, "
                    ":approver_user_id, :action_token_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "approval_id": uuid4(),
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                    "approver_user_id": principal_id,
                    "action_token_hash": HASH_B,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_budgets "
                    "(tenant_key, task_id, contract_id, contract_revision, "
                    "max_cost_usd, source_limit) VALUES "
                    "(:tenant_key, :task_id, :contract_id, 1, 10, 10)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                },
            )
            bundle_resource_id = uuid4()
            await connection.execute(
                text(
                    "INSERT INTO resources "
                    "(tenant_key, resource_id, connector_name, external_id, "
                    "resource_type, status) VALUES "
                    "(:tenant_key, :resource_id, 'web', :external_id, "
                    "'document', 'active')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "resource_id": bundle_resource_id,
                    "external_id": f"report-bundle-{bundle_resource_id}",
                },
            )
            await connection.execute(
                text(
                    "UPDATE sources SET resource_id = :resource_id "
                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "resource_id": bundle_resource_id,
                    "source_id": seed.source_id,
                },
            )
            bundle_acl_snapshot_id = uuid4()
            await connection.execute(
                text(
                    "INSERT INTO acl_check_runs "
                    "(tenant_key, acl_check_run_id, user_id, credential_id, "
                    "acl_epoch, status) VALUES "
                    "(:tenant_key, :acl_snapshot_id, :principal_id, :credential_id, "
                    "0, 'running')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "acl_snapshot_id": bundle_acl_snapshot_id,
                    "principal_id": principal_id,
                    "credential_id": uuid4(),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO acl_check_entries "
                    "(tenant_key, acl_check_run_id, resource_id, allowed, "
                    "decision_code) VALUES "
                    "(:tenant_key, :acl_snapshot_id, :resource_id, true, 'allowed')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "acl_snapshot_id": bundle_acl_snapshot_id,
                    "resource_id": bundle_resource_id,
                },
            )
            await connection.execute(
                text(
                    "UPDATE acl_check_runs SET status = 'succeeded', "
                    "fingerprint = acl_allowed_set_fingerprint("
                    ":tenant_key, :acl_snapshot_id), "
                    "completed_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key "
                    "AND acl_check_run_id = :acl_snapshot_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "acl_snapshot_id": bundle_acl_snapshot_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO source_revisions "
                    "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                    "source_hash, captured_at, status, media_type) VALUES "
                    "(:tenant_key, :newer_revision_id, :source_id, :fingerprint, "
                    ":source_hash, statement_timestamp(), 'active', 'text/html')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "newer_revision_id": newer_revision_id,
                    "source_id": seed.source_id,
                    "fingerprint": HASH_B,
                    "source_hash": HASH_A,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_evidence_bundle_versions "
                    "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
                    "acl_snapshot_id, index_generation) VALUES "
                    "(:tenant_key, :task_id, 1, :bundle_hash, :acl_snapshot_id, "
                    "COALESCE((SELECT generation FROM knowledge_index_state "
                    "WHERE tenant_key = :index_tenant_key), 0))"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "index_tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "bundle_hash": HASH_A,
                    "acl_snapshot_id": bundle_acl_snapshot_id,
                },
            )
            for name, claim_type, confidence, state in claim_specs:
                claim_id = claim_ids[name]
                worker_name = (
                    "opportunity_scoring" if name == "rec" else "channel_radar"
                )
                if name == "high":
                    await connection.execute(
                        text(
                            "UPDATE claims SET statement = :statement, "
                            "confidence_level = :confidence, validation_state = :state "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND claim_id = :claim_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "claim_id": claim_id,
                            "statement": name,
                            "confidence": confidence,
                            "state": state,
                        },
                    )
                else:
                    await connection.execute(
                        text(
                            "INSERT INTO claims "
                            "(tenant_key, claim_id, task_id, claim_type, statement, "
                            "confidence_level, validation_state, created_by_worker, "
                            "model_run_id) VALUES "
                            "(:tenant_key, :claim_id, :task_id, :claim_type, :statement, "
                            ":confidence, :state, :worker_name, :model_run_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "claim_id": claim_id,
                            "task_id": seed.task_id,
                            "claim_type": claim_type,
                            "statement": name,
                            "confidence": confidence,
                            "state": state,
                            "worker_name": worker_name,
                            "model_run_id": seed.model_run_id,
                        },
                    )
                await connection.execute(
                    text(
                        "INSERT INTO claim_evidence "
                        "(tenant_key, claim_evidence_id, claim_id, chunk_id, relation, "
                        "root_source_id, entailment_verified, evidence_valid) VALUES "
                        "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                        "'supports', :root_source_id, true, true)"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "claim_evidence_id": support_evidence_ids[name],
                        "claim_id": claim_id,
                        "chunk_id": seed.chunk_id,
                        "root_source_id": seed.source_id,
                    },
                )
                if name in CONTESTED_NAMES:
                    await connection.execute(
                        text(
                            "INSERT INTO claim_evidence "
                            "(tenant_key, claim_evidence_id, claim_id, chunk_id, relation, "
                            "root_source_id, entailment_verified, evidence_valid) VALUES "
                            "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                            "'contradicts', :root_source_id, true, true)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "claim_evidence_id": counter_evidence_ids[name],
                            "claim_id": claim_id,
                            "chunk_id": seed.chunk_id,
                            "root_source_id": seed.source_id,
                        },
                    )
            contradiction_id = uuid4()
            if full_claim_set:
                await connection.execute(
                    text(
                        "INSERT INTO claim_contradictions "
                        "(tenant_key, task_id, contradiction_id, worker_run_id, "
                        "subquestion_id, claim_id_a, claim_id_b, dimension, detail) VALUES "
                        "(:tenant_key, :task_id, :contradiction_id, :worker_run_id, "
                        ":subquestion_id, :claim_id_a, :claim_id_b, 'direction', "
                        "'both positions remain supported')"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "contradiction_id": contradiction_id,
                        "worker_run_id": seed.worker_run_id,
                        "subquestion_id": seed.subquestion_id,
                        "claim_id_a": claim_ids["contested_a"],
                        "claim_id_b": claim_ids["contested_b"],
                    },
                )
            membership_payload: dict[str, list[str]] = {
                "observation_ids": [],
                "claim_ids": sorted(str(value) for value in claim_ids.values()),
                "claim_evidence_ids": sorted(
                    str(value)
                    for value in (*support_evidence_ids.values(), *counter_evidence_ids.values())
                ),
                "metric_request_ids": [],
                "metric_operand_keys": [],
                "gap_ids": [],
                "contradiction_ids": (
                    [str(contradiction_id)] if full_claim_set else []
                ),
                "counterevidence_review_ids": [],
                "counterreview_attestation_ids": [],
            }
            await connection.execute(
                text(
                    "INSERT INTO worker_output_commit_manifests_v2 "
                    "(tenant_key, task_id, worker_run_id, schema_version, "
                    "membership_payload, manifest_hash) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :schema_version, "
                    "CAST(:membership_payload AS jsonb), :manifest_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": seed.worker_run_id,
                    "schema_version": MEMBERSHIP_SCHEMA_VERSION_V2,
                    "membership_payload": json.dumps(membership_payload),
                    "manifest_hash": _compute_membership_manifest_hash(
                        tenant_key=seed.tenant_key,
                        task_id=seed.task_id,
                        worker_run_id=seed.worker_run_id,
                        output_hash=HASH_B,
                        model_run_id=seed.model_run_id,
                        evidence_bundle_version=1,
                        membership_payload=membership_payload,
                        schema_version=MEMBERSHIP_SCHEMA_VERSION_V2,
                    ),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO worker_output_commits "
                    "(tenant_key, task_id, worker_run_id, output_hash, model_run_id, "
                    "evidence_bundle_version) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
                    ":model_run_id, 1)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": seed.worker_run_id,
                    "output_hash": HASH_B,
                    "model_run_id": seed.model_run_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO reports "
                    "(tenant_key, report_id, task_id, title) VALUES "
                    "(:tenant_key, :report_id, :task_id, 'm1a r3 bundle binding')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "report_id": report_id,
                    "task_id": seed.task_id,
                },
            )
        return ReportScenario(
            seed=seed,
            contract_id=contract_id,
            report_id=report_id,
            newer_revision_id=newer_revision_id,
            claim_ids=claim_ids,
            support_evidence_ids=support_evidence_ids,
            counter_evidence_ids=counter_evidence_ids,
        )
    finally:
        await engine.dispose()


async def _build_dossier(database_url: str, scenario: ReportScenario):
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    builder = PostgresDossierBuilder(factory)
    try:
        return await builder.build(
            tenant_key=scenario.seed.tenant_key,
            task_id=scenario.seed.task_id,
            expected_contract_revision=1,
            expected_evidence_bundle_version=1,
        )
    finally:
        await engine.dispose()


async def _build_report_bundle(
    database_url: str,
    scenario: ReportScenario,
    dossier,
    **overrides: object,
):
    tenant_key = overrides.pop("tenant_key", scenario.seed.tenant_key)
    task_id = overrides.pop("task_id", scenario.seed.task_id)
    report_id = overrides.pop("report_id", scenario.report_id)
    dossier_id = overrides.pop("dossier_id", dossier.dossier_id)
    dossier_revision = overrides.pop("dossier_revision", dossier.dossier_revision)
    assert isinstance(tenant_key, str)
    assert isinstance(task_id, UUID)
    assert isinstance(report_id, UUID)
    assert isinstance(dossier_id, UUID)
    assert isinstance(dossier_revision, int)
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    builder = PostgresReportBundleBuilder(factory)
    try:
        return await builder.build(
            tenant_key=tenant_key,
            task_id=task_id,
            report_id=report_id,
            dossier_id=dossier_id,
            dossier_revision=dossier_revision,
        )
    finally:
        await engine.dispose()


async def _execute(database_url: str, statement: str, **params: object) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text(statement), params)
    finally:
        await engine.dispose()


def _run(coro):  # type: ignore[no-untyped-def]
    return asyncio.run(coro)


def test_postgresql_bundle_builds_exact_facts_and_passes_publication_policy() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=True))
        dossier = _run(_build_dossier(database_url, scenario))
        bundle = _run(_build_report_bundle(database_url, scenario, dossier))

        assert bundle.tenant_key == scenario.seed.tenant_key
        assert bundle.task_id == scenario.seed.task_id
        assert bundle.report_id == scenario.report_id
        assert bundle.research_contract.revision == 1
        assert set(bundle.executive_claim_ids) == {
            scenario.claim_ids[name] for name in ("high", "medium", "rec")
        }
        assert {item.claim.claim_id for item in bundle.claims} == set(
            scenario.claim_ids.values()
        )
        statements = {item.claim.claim_id: item.claim.statement for item in bundle.claims}
        assert statements == {
            scenario.claim_ids[name]: name for name, *_ in FULL_CLAIM_SPECS
        }
        validate_report_bundle(bundle)


def test_postgresql_bundle_evidence_binds_exact_database_rows() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=True))
        dossier = _run(_build_dossier(database_url, scenario))
        bundle = _run(_build_report_bundle(database_url, scenario, dossier))

        mapped_ids = {mapped.claim_evidence_id for mapped in bundle.evidence_map}
        expected_ids = {
            *scenario.support_evidence_ids.values(),
            *scenario.counter_evidence_ids.values(),
        }
        assert mapped_ids == expected_ids
        for mapped in bundle.evidence_map:
            assert mapped.source_id == scenario.seed.source_id
            assert mapped.source_revision_id == scenario.seed.source_revision_id
            assert mapped.root_source_id == scenario.seed.source_id
            assert mapped.source_locator.startswith("https://example.invalid/")
            assert mapped.locator_span == '[{"end":1,"start":1}]'
            assert mapped.quote == "evidence"
        contested = next(
            item
            for item in bundle.claims
            if item.claim.claim_id == scenario.claim_ids["contested_a"]
        )
        assert len(contested.evidence) == 1
        assert len(contested.counter_evidence) == 1
        recommendation = next(
            item
            for item in bundle.claims
            if item.claim.claim_id == scenario.claim_ids["rec"]
        )
        assert recommendation.claim.claim_type == "recommendation"
        assert bundle.recommendations == ()
        validate_report_bundle(bundle)


def test_postgresql_report_scope_mismatch_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))

        for overrides in (
            {"tenant_key": f"other-{uuid4()}"},
            {"report_id": uuid4()},
            {"task_id": uuid4()},
        ):
            try:
                _run(_build_report_bundle(database_url, scenario, dossier, **overrides))
            except ReportBuildError as error:
                assert error.code == "REPORT_SCOPE_MISMATCH"
            else:
                raise AssertionError("bundle build must fail closed on scope mismatch")


def test_postgresql_dossier_coordinate_mismatch_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))

        for overrides in (
            {"dossier_revision": dossier.dossier_revision + 1},
            {"dossier_id": uuid4()},
        ):
            try:
                _run(_build_report_bundle(database_url, scenario, dossier, **overrides))
            except ReportBuildError as error:
                assert error.code == "DOSSIER_SCOPE_MISMATCH"
            else:
                raise AssertionError("bundle build must fail closed on dossier mismatch")


def test_postgresql_claim_drift_from_dossier_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "UPDATE claims SET statement = 'mutated after dossier' "
                "WHERE tenant_key = :tenant_key AND claim_id = :claim_id",
                tenant_key=scenario.seed.tenant_key,
                claim_id=scenario.claim_ids["high"],
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "CLAIM_DOSSIER_MISMATCH"
        else:
            raise AssertionError("bundle build must fail closed on claim drift")

        _run(
            _execute(
                database_url,
                "UPDATE claims SET validation_state = 'stale' "
                "WHERE tenant_key = :tenant_key AND claim_id = :claim_id",
                tenant_key=scenario.seed.tenant_key,
                claim_id=scenario.claim_ids["high"],
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "CLAIM_DOSSIER_MISMATCH"
        else:
            raise AssertionError("bundle build must fail closed on claim drift")


def test_postgresql_non_current_chunk_or_revision_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "UPDATE chunks SET status = 'stale' "
                "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id",
                tenant_key=scenario.seed.tenant_key,
                chunk_id=scenario.seed.chunk_id,
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "EVIDENCE_NOT_CURRENT"
        else:
            raise AssertionError("bundle build must fail closed on stale chunk")

    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "UPDATE source_revisions SET status = 'stale' "
                "WHERE tenant_key = :tenant_key AND source_revision_id = :revision_id",
                tenant_key=scenario.seed.tenant_key,
                revision_id=scenario.seed.source_revision_id,
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "EVIDENCE_NOT_CURRENT"
        else:
            raise AssertionError("bundle build must fail closed on stale revision")

    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "UPDATE source_sync_state SET current_source_revision_id = :revision_id "
                "WHERE tenant_key = :tenant_key AND source_id = :source_id",
                tenant_key=scenario.seed.tenant_key,
                revision_id=scenario.newer_revision_id,
                source_id=scenario.seed.source_id,
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "EVIDENCE_NOT_CURRENT"
        else:
            raise AssertionError(
                "bundle build must fail closed on non-current revision pointer"
            )


def test_postgresql_revoked_or_invalid_evidence_fact_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "UPDATE claim_evidence SET entailment_verified = false "
                "WHERE tenant_key = :tenant_key AND claim_evidence_id = :evidence_id",
                tenant_key=scenario.seed.tenant_key,
                evidence_id=scenario.support_evidence_ids["high"],
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "EVIDENCE_NOT_CURRENT"
        else:
            raise AssertionError("bundle build must fail closed on invalid fact")

    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "DELETE FROM claim_evidence "
                "WHERE tenant_key = :tenant_key AND claim_evidence_id = :evidence_id",
                tenant_key=scenario.seed.tenant_key,
                evidence_id=scenario.support_evidence_ids["high"],
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "EVIDENCE_SUPPORT_MISSING"
        else:
            raise AssertionError("bundle build must fail closed on revoked evidence")


def test_postgresql_contested_claim_missing_one_side_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=True))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "DELETE FROM claim_evidence "
                "WHERE tenant_key = :tenant_key AND claim_evidence_id = :evidence_id",
                tenant_key=scenario.seed.tenant_key,
                evidence_id=scenario.counter_evidence_ids["contested_a"],
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "EVIDENCE_SIDE_MISSING"
        else:
            raise AssertionError("bundle build must fail closed on contested one side")


def test_postgresql_contract_revision_advance_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "INSERT INTO research_contract_revisions "
                "(tenant_key, contract_revision_id, task_id, contract_id, revision, "
                "contract_hash, contract_payload) VALUES "
                "(:tenant_key, :contract_revision_id, :task_id, :contract_id, 2, "
                ":contract_hash, '{}'::jsonb)",
                tenant_key=scenario.seed.tenant_key,
                contract_revision_id=uuid4(),
                task_id=scenario.seed.task_id,
                contract_id=scenario.contract_id,
                contract_hash=HASH_A,
            )
        )
        _run(
            _execute(
                database_url,
                "UPDATE research_contracts SET current_revision = 2 "
                "WHERE tenant_key = :tenant_key AND contract_id = :contract_id",
                tenant_key=scenario.seed.tenant_key,
                contract_id=scenario.contract_id,
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "CONTRACT_REVISION_MISMATCH"
        else:
            raise AssertionError("bundle build must fail closed on contract advance")


def test_postgresql_acl_epoch_advance_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        newer_acl_run_id = uuid4()
        _run(
            _execute(
                database_url,
                "INSERT INTO acl_check_runs "
                "(tenant_key, acl_check_run_id, user_id, credential_id, acl_epoch, "
                "status) "
                "SELECT tenant_key, :new_run_id, user_id, credential_id, acl_epoch + 1, "
                "'running' FROM acl_check_runs WHERE tenant_key = :tenant_key "
                "AND acl_check_run_id = (SELECT acl_snapshot_id "
                "FROM research_evidence_bundle_versions WHERE tenant_key = :tenant_key "
                "AND task_id = :task_id AND evidence_bundle_version = 1)",
                tenant_key=scenario.seed.tenant_key,
                task_id=scenario.seed.task_id,
                new_run_id=newer_acl_run_id,
            )
        )
        _run(
            _execute(
                database_url,
                "INSERT INTO acl_check_entries "
                "(tenant_key, acl_check_run_id, resource_id, allowed, decision_code) "
                "SELECT CAST(:entry_tenant AS varchar), :new_run_id, resource_id, true, "
                "'allowed' FROM acl_check_entries WHERE tenant_key = :tenant_key "
                "AND acl_check_run_id = (SELECT acl_snapshot_id "
                "FROM research_evidence_bundle_versions WHERE tenant_key = :tenant_key "
                "AND task_id = :task_id AND evidence_bundle_version = 1) "
                "LIMIT 1",
                tenant_key=scenario.seed.tenant_key,
                entry_tenant=scenario.seed.tenant_key,
                task_id=scenario.seed.task_id,
                new_run_id=newer_acl_run_id,
            )
        )
        _run(
            _execute(
                database_url,
                "UPDATE acl_check_runs SET status = 'succeeded', "
                "fingerprint = acl_allowed_set_fingerprint(:tenant_key, :new_run_id), "
                "completed_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key AND acl_check_run_id = :new_run_id",
                tenant_key=scenario.seed.tenant_key,
                new_run_id=newer_acl_run_id,
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "ACL_EPOCH_ADVANCED"
        else:
            raise AssertionError("bundle build must fail closed on ACL epoch advance")


def test_postgresql_index_generation_advance_fails_closed() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "UPDATE knowledge_index_state SET generation = generation + 7 "
                "WHERE tenant_key = :tenant_key",
                tenant_key=scenario.seed.tenant_key,
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "INDEX_GENERATION_MISMATCH"
        else:
            raise AssertionError("bundle build must fail closed on index generation")

    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        _run(
            _execute(
                database_url,
                "INSERT INTO resources "
                "(tenant_key, resource_id, connector_name, external_id, "
                "resource_type, status) VALUES "
                "(:tenant_key, :resource_id, 'web', :external_id, "
                "'document', 'active')",
                tenant_key=scenario.seed.tenant_key,
                resource_id=uuid4(),
                external_id=f"post-dossier-{uuid4()}",
            )
        )
        try:
            _run(_build_report_bundle(database_url, scenario, dossier))
        except ReportBuildError as error:
            assert error.code == "INDEX_GENERATION_MISMATCH"
        else:
            raise AssertionError(
                "bundle build must fail closed on retrieval inventory advance"
            )


def test_postgresql_bundle_output_reflects_database_rows_not_cached_text() -> None:
    with _database_at("head") as (database_url, _config):
        scenario = _run(_seed_report_scenario(database_url, full_claim_set=False))
        dossier = _run(_build_dossier(database_url, scenario))
        first = _run(_build_report_bundle(database_url, scenario, dossier))
        assert first.claims[0].claim.statement == "high"
        assert first.evidence_map[0].quote == "evidence"
        original_locator = first.evidence_map[0].source_locator

        moved_locator = f"{original_locator}#moved"
        _run(
            _execute(
                database_url,
                "UPDATE sources SET source_locator = :locator "
                "WHERE tenant_key = :tenant_key AND source_id = :source_id",
                tenant_key=scenario.seed.tenant_key,
                source_id=scenario.seed.source_id,
                locator=moved_locator,
            )
        )
        # The locator UPDATE advances the retrieval-generation trigger; restore
        # the dossier's recorded generation to isolate the locator echo.
        _run(
            _execute(
                database_url,
                "UPDATE knowledge_index_state SET generation = ( "
                "SELECT index_generation FROM research_evidence_bundle_versions "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND evidence_bundle_version = 1) "
                "WHERE tenant_key = :tenant_key",
                tenant_key=scenario.seed.tenant_key,
                task_id=scenario.seed.task_id,
            )
        )
        row_count = _run(
            _execute_scalar(
                database_url,
                "SELECT count(*) FROM research_dossier_versions "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                tenant_key=scenario.seed.tenant_key,
                task_id=scenario.seed.task_id,
            )
        )
        assert row_count == 1
        second = _run(_build_report_bundle(database_url, scenario, dossier))
        assert second.evidence_map[0].source_locator == moved_locator
        assert second.claims[0].claim.statement == "high"
        validate_report_bundle(second)


async def _execute_scalar(database_url: str, statement: str, **params: object):
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            return await connection.scalar(text(statement), params)
    finally:
        await engine.dispose()

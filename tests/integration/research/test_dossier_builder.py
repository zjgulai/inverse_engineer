from __future__ import annotations

import asyncio
import inspect
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.reports.contracts as report_contracts
import app.research.contracts as research_contracts
import app.research.dossier as dossier_module
from app.evidence import ledger as ledger_module
from app.evidence.ledger import (
    LedgerWriteStatus,
    PostgresEvidenceLedger,
    _build_write_plan,
)
from app.validation.metrics import PostgresMetricDispatcher
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    HASH_A,
    HASH_B,
    SeededEvidence,
    _database_at,
    _seed_evidence,
)
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_r6_red_team_v2_commit,
)
from tests.integration.validation.test_research_adjudication import (
    _prepare_ledger_fixture,
)

EXPECTED_DOSSIER_FIELDS = (
    "tenant_key",
    "dossier_id",
    "dossier_revision",
    "task_id",
    "research_contract_revision",
    "evidence_bundle_version",
    "task_status",
    "executive_summary_claim_ids",
    "body_claim_ids",
    "excluded_claim_ids",
    "claim_summaries",
    "missing_sources",
    "gaps",
    "unresolved_contradictions",
    "budget",
    "stop_reason",
    "data_cutoff_at",
)


def test_dossier_contract_has_only_canonical_t6_fields() -> None:
    assert tuple(dossier_module.ResearchDossier.model_fields) == EXPECTED_DOSSIER_FIELDS


def test_builder_requires_exact_tenant_task_contract_and_bundle_coordinates() -> None:
    signature = inspect.signature(dossier_module.PostgresDossierBuilder.build)

    assert tuple(signature.parameters) == (
        "self",
        "tenant_key",
        "task_id",
        "expected_contract_revision",
        "expected_evidence_bundle_version",
    )
    for name in tuple(signature.parameters)[1:]:
        assert signature.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY


def test_zero_publishable_claims_is_an_error_not_a_failed_dossier() -> None:
    error_type = getattr(dossier_module, "DossierBuildError", None)

    assert error_type is not None
    assert issubclass(error_type, ValueError)
    assert not hasattr(dossier_module.PostgresDossierBuilder, "_failed_final")
    assert "failed_final" not in {status.value for status in dossier_module.DossierStatus}


def test_source_failure_contract_is_canonical_in_research_and_reexported() -> None:
    canonical_failure = getattr(research_contracts, "SourceFailure", None)
    canonical_code = getattr(research_contracts, "SourceFailureCode", None)

    assert canonical_failure is not None
    assert canonical_code is not None
    assert report_contracts.SourceFailure is canonical_failure
    assert report_contracts.SourceFailureCode is canonical_code


@dataclass(frozen=True)
class DossierScenario:
    seed: SeededEvidence
    contract_id: UUID
    claim_ids: dict[str, UUID]
    evidence_cutoff_at: datetime


CLAIM_FACTS = {
    "high": ("high", "supported"),
    "medium": ("medium", "supported"),
    "low": ("low", "supported"),
    "contested_a": ("medium", "contested"),
    "contested_b": ("low", "contested"),
    "draft": ("low", "draft"),
    "rejected": ("insufficient", "rejected"),
    "stale": ("medium", "stale"),
    "insufficient": ("insufficient", "draft"),
}


async def _seed_dossier_scenario(
    database_url: str,
    *,
    full_claim_set: bool = True,
    membership_schema_version: str = ledger_module.MEMBERSHIP_SCHEMA_VERSION,
) -> DossierScenario:
    seed = await _seed_evidence(database_url)
    contract_id = uuid4()
    selected_claim_facts = CLAIM_FACTS if full_claim_set else {"high": CLAIM_FACTS["high"]}
    claim_ids = {name: uuid4() for name in selected_claim_facts}
    claim_ids["high"] = seed.claim_id
    claim_evidence_ids: list[UUID] = []
    contradiction_ids: list[UUID] = []
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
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
            assert principal_id is not None
            await connection.execute(text("SET CONSTRAINTS ALL DEFERRED"))
            evidence_cutoff_at = await connection.scalar(
                text(
                    "SELECT GREATEST(event_time, captured_at) FROM source_revisions "
                    "WHERE tenant_key = :tenant_key "
                    "AND source_revision_id = :source_revision_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "source_revision_id": seed.source_revision_id,
                },
            )
            assert isinstance(evidence_cutoff_at, datetime)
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
                    ":contract_hash, '{}'::jsonb)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "contract_revision_id": uuid4(),
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                    "contract_hash": HASH_A,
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
            bundle_acl_snapshot_id = uuid4()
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
                    "external_id": f"dossier-bundle-{bundle_resource_id}",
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
                    "INSERT INTO research_evidence_bundle_versions "
                    "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
                    "acl_snapshot_id, index_generation) VALUES "
                    "(:tenant_key, :task_id, 1, :bundle_hash, :acl_snapshot_id, 0)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "bundle_hash": HASH_A,
                    "acl_snapshot_id": bundle_acl_snapshot_id,
                },
            )
            for name, (confidence, state) in selected_claim_facts.items():
                claim_id = claim_ids[name]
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
                            "(:tenant_key, :claim_id, :task_id, 'fact', :statement, "
                            ":confidence, :state, 'channel_radar', :model_run_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "claim_id": claim_id,
                            "task_id": seed.task_id,
                            "statement": name,
                            "confidence": confidence,
                            "state": state,
                            "model_run_id": seed.model_run_id,
                        },
                    )
                if name not in {"rejected", "stale", "insufficient"}:
                    claim_evidence_id = uuid4()
                    claim_evidence_ids.append(claim_evidence_id)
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
                            "claim_evidence_id": claim_evidence_id,
                            "claim_id": claim_id,
                            "chunk_id": seed.chunk_id,
                            "root_source_id": seed.source_id,
                        },
                    )
            if full_claim_set:
                contradiction_id = uuid4()
                contradiction_ids.append(contradiction_id)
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
            membership_payload: dict[str, list[object]] = {
                "observation_ids": [],
                "claim_ids": sorted(str(value) for value in claim_ids.values()),
                "claim_evidence_ids": sorted(
                    str(value) for value in claim_evidence_ids
                ),
                "metric_request_ids": [],
                "metric_operand_keys": [],
                "gap_ids": [],
                "contradiction_ids": sorted(
                    str(value) for value in contradiction_ids
                ),
            }
            if (
                membership_schema_version
                == ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
            ):
                membership_payload["counterevidence_review_ids"] = []
                membership_payload["counterreview_attestation_ids"] = []
            elif membership_schema_version != ledger_module.MEMBERSHIP_SCHEMA_VERSION:
                raise AssertionError("unsupported membership schema fixture")
            manifest_table = (
                "worker_output_commit_manifests_v2"
                if membership_schema_version
                == ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                else "worker_output_commit_manifests"
            )
            await connection.execute(
                text(
                    f"INSERT INTO {manifest_table} "
                    "(tenant_key, task_id, worker_run_id, schema_version, "
                    "membership_payload, manifest_hash) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :schema_version, "
                    "CAST(:membership_payload AS jsonb), :manifest_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": seed.worker_run_id,
                    "schema_version": membership_schema_version,
                    "membership_payload": json.dumps(membership_payload),
                    "manifest_hash": ledger_module._compute_membership_manifest_hash(
                        tenant_key=seed.tenant_key,
                        task_id=seed.task_id,
                        worker_run_id=seed.worker_run_id,
                        output_hash=HASH_B,
                        model_run_id=seed.model_run_id,
                        evidence_bundle_version=1,
                        membership_payload=membership_payload,
                        schema_version=membership_schema_version,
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
        return DossierScenario(
            seed=seed,
            contract_id=contract_id,
            claim_ids=claim_ids,
            evidence_cutoff_at=evidence_cutoff_at,
        )
    finally:
        await engine.dispose()


async def _build(database_url: str, scenario: DossierScenario, **overrides: object):
    tenant_key = overrides.pop("tenant_key", scenario.seed.tenant_key)
    task_id = overrides.pop("task_id", scenario.seed.task_id)
    assert isinstance(tenant_key, str)
    assert isinstance(task_id, UUID)
    return await _build_coordinates(
        database_url,
        tenant_key=tenant_key,
        task_id=task_id,
        **overrides,
    )


async def _build_coordinates(
    database_url: str,
    *,
    tenant_key: str,
    task_id: UUID,
    **overrides: object,
):
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    builder = dossier_module.PostgresDossierBuilder(factory)
    arguments: dict[str, object] = {
        "tenant_key": tenant_key,
        "task_id": task_id,
        "expected_contract_revision": 1,
        "expected_evidence_bundle_version": 1,
    }
    arguments.update(overrides)
    try:
        return await builder.build(**arguments)
    finally:
        await engine.dispose()


async def _append_committed_fact(
    database_url: str,
    scenario: DossierScenario,
    *,
    fact_kind: str,
    model_status: str | None = "succeeded",
    membership_schema_version: str = ledger_module.MEMBERSHIP_SCHEMA_VERSION,
) -> UUID:
    work_item_id = uuid4()
    worker_run_id = uuid4()
    model_run_id = uuid4()
    fact_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET CONSTRAINTS ALL DEFERRED"))
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, work_kind, state, "
                    "payload_hash, attempt, max_attempts) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, :work_item_key, 'worker', "
                    "'pending', :payload_hash, 1, 3)"
                ),
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": scenario.seed.task_id,
                    "work_item_key": f"dossier-{fact_kind}-{worker_run_id}",
                    "payload_hash": HASH_A,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'running', "
                    "lease_owner = 'channel_radar', lease_generation = :generation, "
                    "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                    "last_heartbeat_at = statement_timestamp(), "
                    "started_at = statement_timestamp(), dispatch_ready_at = NULL, "
                    "updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "work_item_id": work_item_id,
                    "generation": uuid4(),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                    "attempt, status, input_hash) "
                    "VALUES (:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                    "'channel_radar', 1, 'running', :input_hash)"
                ),
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "worker_run_id": worker_run_id,
                    "task_id": scenario.seed.task_id,
                    "work_item_id": work_item_id,
                    "input_hash": HASH_A,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'succeeded', "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, finished_at = statement_timestamp(), "
                    "result_hash = :result_hash, updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "work_item_id": work_item_id,
                    "result_hash": HASH_B,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'succeeded', "
                    "output_hash = :output_hash, finished_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": HASH_B,
                },
            )
            if model_status is not None:
                await connection.execute(
                    text(
                        "INSERT INTO model_runs "
                        "(tenant_key, model_run_id, request_id, task_id, provider, "
                        "model_name, model_revision, status, "
                        "prompt_template_version, input_source_ids, input_hash, "
                        "output_hash, latency_ms, structured_output_valid, "
                        "safe_error_code, started_at, finished_at) VALUES "
                        "(:tenant_key, :model_run_id, :worker_run_id, :task_id, "
                        "'test', 'test-model', :model_revision, :model_status, "
                        "'m1a-v1', ARRAY[:source_id]::uuid[], :input_hash, "
                        ":output_hash, 1, :structured_output_valid, "
                        ":safe_error_code, statement_timestamp(), "
                        "statement_timestamp())"
                    ),
                    {
                        "tenant_key": scenario.seed.tenant_key,
                        "model_run_id": model_run_id,
                        "worker_run_id": worker_run_id,
                        "task_id": scenario.seed.task_id,
                        "source_id": scenario.seed.source_id,
                        "input_hash": HASH_A,
                        "model_revision": (
                            "test-revision" if model_status == "succeeded" else None
                        ),
                        "model_status": model_status,
                        "output_hash": HASH_A if model_status == "succeeded" else None,
                        "structured_output_valid": model_status == "succeeded",
                        "safe_error_code": (
                            None
                            if model_status == "succeeded"
                            else "MODEL_PROVIDER_FAILED"
                        ),
                    },
                )
            if fact_kind == "gap":
                await connection.execute(
                    text(
                        "INSERT INTO evidence_gaps "
                        "(tenant_key, task_id, gap_id, worker_run_id, subquestion_id, "
                        "description, caused_by, impact) VALUES "
                        "(:tenant_key, :task_id, :fact_id, :worker_run_id, "
                        ":subquestion_id, 'deadline prevented final source', "
                        "'DEADLINE_REACHED', 'material')"
                    ),
                    {
                        "tenant_key": scenario.seed.tenant_key,
                        "task_id": scenario.seed.task_id,
                        "fact_id": fact_id,
                        "worker_run_id": worker_run_id,
                        "subquestion_id": scenario.seed.subquestion_id,
                    },
                )
            elif fact_kind == "contradiction":
                await connection.execute(
                    text(
                        "INSERT INTO claim_contradictions "
                        "(tenant_key, task_id, contradiction_id, worker_run_id, "
                        "subquestion_id, claim_id_a, claim_id_b, dimension, detail) "
                        "VALUES (:tenant_key, :task_id, :fact_id, :worker_run_id, "
                        ":subquestion_id, :claim_id_a, :claim_id_b, 'time_horizon', "
                        "'the two supported positions diverge on timing')"
                    ),
                    {
                        "tenant_key": scenario.seed.tenant_key,
                        "task_id": scenario.seed.task_id,
                        "fact_id": fact_id,
                        "worker_run_id": worker_run_id,
                        "subquestion_id": scenario.seed.subquestion_id,
                        "claim_id_a": scenario.claim_ids["contested_a"],
                        "claim_id_b": scenario.claim_ids["contested_b"],
                    },
                )
            else:
                raise AssertionError(f"unsupported committed fact: {fact_kind}")

            membership_payload: dict[str, list[object]] = {
                "observation_ids": [],
                "claim_ids": [],
                "claim_evidence_ids": [],
                "metric_request_ids": [],
                "metric_operand_keys": [],
                "gap_ids": [str(fact_id)] if fact_kind == "gap" else [],
                "contradiction_ids": (
                    [str(fact_id)] if fact_kind == "contradiction" else []
                ),
            }
            if (
                membership_schema_version
                == ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
            ):
                membership_payload["counterevidence_review_ids"] = []
                membership_payload["counterreview_attestation_ids"] = []
                manifest_table = "worker_output_commit_manifests_v2"
            elif (
                membership_schema_version
                == ledger_module.MEMBERSHIP_SCHEMA_VERSION
            ):
                manifest_table = "worker_output_commit_manifests"
            else:
                raise AssertionError("unsupported membership schema fixture")
            await connection.execute(
                text(
                    f"INSERT INTO {manifest_table} "
                    "(tenant_key, task_id, worker_run_id, schema_version, "
                    "membership_payload, manifest_hash) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :schema_version, "
                    "CAST(:membership_payload AS jsonb), :manifest_hash)"
                ),
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "worker_run_id": worker_run_id,
                    "schema_version": membership_schema_version,
                    "membership_payload": json.dumps(membership_payload),
                    "manifest_hash": ledger_module._compute_membership_manifest_hash(
                        tenant_key=scenario.seed.tenant_key,
                        task_id=scenario.seed.task_id,
                        worker_run_id=worker_run_id,
                        output_hash=HASH_B,
                        model_run_id=(
                            model_run_id if model_status is not None else None
                        ),
                        evidence_bundle_version=1,
                        membership_payload=membership_payload,
                        schema_version=membership_schema_version,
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
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": HASH_B,
                    "model_run_id": (
                        model_run_id if model_status is not None else None
                    ),
                },
            )
        return fact_id
    finally:
        await engine.dispose()


@dataclass(frozen=True)
class CalculationDossierScenario:
    tenant_key: str
    task_id: UUID
    contract_id: UUID
    claim_id: UUID
    metric_request_id: UUID
    metric_definition_id: UUID


async def _seed_calculation_dossier_scenario(
    database_url: str,
) -> CalculationDossierScenario:
    fixture = await _prepare_ledger_fixture(database_url)
    try:
        factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
        ledger = PostgresEvidenceLedger(factory)
        write_result = await ledger.write_worker_output(fixture.entry)
        assert write_result.status is LedgerWriteStatus.COMMITTED
        request = fixture.entry.output.metric_requests[0]
        dispatched = await PostgresMetricDispatcher(factory).dispatch(
            tenant_key=fixture.entry.tenant_key,
            task_id=fixture.entry.task_id,
            requests=(request,),
        )
        assert len(dispatched) == 1
        # The scenario mutates and replays the CALCULATION claim, which is the
        # claim the metric request binds to — a plan-level binding, not a
        # positional slot in the commit result's canonical claim order.
        request_claim_ids = dict(_build_write_plan(fixture.entry).request_claim_ids)
        claim_id = request_claim_ids[request.metric_request_id]
        async with fixture.engine.begin() as connection:
            existing_contract = (
                await connection.execute(
                    text(
                        "SELECT contract_id FROM research_contracts "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": fixture.entry.tenant_key,
                        "task_id": fixture.entry.task_id,
                    },
                )
            ).scalar()
            if existing_contract is not None:
                # _prepare_ledger_fixture already seeded the approved Root-B
                # budget contract for this task; reuse it instead of colliding.
                contract_id = UUID(str(existing_contract))
            else:
                principal_id = await connection.scalar(
                    text(
                        "SELECT session.user_id FROM research_tasks AS task "
                        "JOIN sessions AS session "
                        "ON session.tenant_key = task.tenant_key "
                        "AND session.session_id = task.session_id "
                        "WHERE task.tenant_key = :tenant_key AND task.task_id = :task_id"
                    ),
                    {
                        "tenant_key": fixture.entry.tenant_key,
                        "task_id": fixture.entry.task_id,
                    },
                )
                assert principal_id is not None
                contract_id = uuid4()
                await connection.execute(
                    text(
                        "INSERT INTO research_contracts "
                        "(tenant_key, contract_id, task_id, current_revision) "
                        "VALUES (:tenant_key, :contract_id, :task_id, 1)"
                    ),
                    {
                        "tenant_key": fixture.entry.tenant_key,
                        "contract_id": contract_id,
                        "task_id": fixture.entry.task_id,
                    },
                )
                await connection.execute(
                    text(
                        "INSERT INTO research_contract_revisions "
                        "(tenant_key, contract_revision_id, task_id, contract_id, revision, "
                        "contract_hash, contract_payload) VALUES "
                        "(:tenant_key, :contract_revision_id, :task_id, :contract_id, 1, "
                        ":contract_hash, '{}'::jsonb)"
                    ),
                    {
                        "tenant_key": fixture.entry.tenant_key,
                        "contract_revision_id": uuid4(),
                        "task_id": fixture.entry.task_id,
                        "contract_id": contract_id,
                        "contract_hash": HASH_A,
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
                        "tenant_key": fixture.entry.tenant_key,
                        "approval_id": uuid4(),
                        "task_id": fixture.entry.task_id,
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
                        "tenant_key": fixture.entry.tenant_key,
                        "task_id": fixture.entry.task_id,
                        "contract_id": contract_id,
                    },
                )
            await connection.execute(
                text(
                    "UPDATE claims SET confidence_level = 'high', "
                    "validation_state = 'supported' "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND claim_id = :claim_id"
                ),
                {
                    "tenant_key": fixture.entry.tenant_key,
                    "task_id": fixture.entry.task_id,
                    "claim_id": claim_id,
                },
            )
            await connection.execute(
                text(
                    "UPDATE claim_evidence SET entailment_verified = true, "
                    "evidence_valid = true, numeric_reproduced = true "
                    "WHERE tenant_key = :tenant_key AND claim_id = :claim_id"
                ),
                {"tenant_key": fixture.entry.tenant_key, "claim_id": claim_id},
            )
        return CalculationDossierScenario(
            tenant_key=fixture.entry.tenant_key,
            task_id=fixture.entry.task_id,
            contract_id=contract_id,
            claim_id=claim_id,
            metric_request_id=request.metric_request_id,
            metric_definition_id=request.metric_definition_id,
        )
    finally:
        await fixture.engine.dispose()


def test_postgresql_classifies_supported_contested_and_excluded_claims() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(_seed_dossier_scenario(database_url))
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        dossier = asyncio.run(_build(database_url, scenario))

        assert dossier.task_status is dossier_module.DossierStatus.PARTIAL
        assert dossier.executive_summary_claim_ids == tuple(
            sorted(scenario.claim_ids[name] for name in ("high", "medium"))
        )
        assert set(dossier.body_claim_ids) == {
            scenario.claim_ids["low"],
            scenario.claim_ids["contested_a"],
            scenario.claim_ids["contested_b"],
        }
        assert set(dossier.excluded_claim_ids) == {
            scenario.claim_ids["draft"],
            scenario.claim_ids["rejected"],
            scenario.claim_ids["stale"],
            scenario.claim_ids["insufficient"],
        }
        assert len(dossier.unresolved_contradictions) == 1
        assert dossier.data_cutoff_at == scenario.evidence_cutoff_at
        assert dossier.budget.remaining_cost_usd == Decimal("10")


@pytest.mark.parametrize(
    "model_status",
    (None, "failed"),
    ids=("no-model", "failed-model"),
)
def test_postgresql_gap_only_commit_is_verified_and_makes_dossier_partial(
    model_status: str | None,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def scenario() -> None:
            seeded = await _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )
            gap_id = await _append_committed_fact(
                database_url,
                seeded,
                fact_kind="gap",
                model_status=model_status,
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                async with factory() as session:
                    worker_run_id = await session.scalar(
                        text(
                            "SELECT worker_run_id FROM evidence_gaps "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND gap_id = :gap_id"
                        ),
                        {
                            "tenant_key": seeded.seed.tenant_key,
                            "task_id": seeded.seed.task_id,
                            "gap_id": gap_id,
                        },
                    )
                    assert isinstance(worker_run_id, UUID)
                    verified = (
                        await ledger_module.verify_worker_output_commit_membership(
                            session,
                            tenant_key=seeded.seed.tenant_key,
                            task_id=seeded.seed.task_id,
                            worker_run_id=worker_run_id,
                            expected_evidence_bundle_version=1,
                        )
                    )
                    assert verified.claim_ids == ()
                    assert verified.gap_ids == (gap_id,)
                    assert (verified.model_run_id is not None) is (
                        model_status is not None
                    )
            finally:
                await engine.dispose()

            dossier = await _build(database_url, seeded)
            assert dossier.task_status is dossier_module.DossierStatus.PARTIAL
            assert {gap.gap_id for gap in dossier.gaps} == {gap_id}
            assert dossier.executive_summary_claim_ids == (
                seeded.claim_ids["high"],
            )

        asyncio.run(scenario())


def test_postgresql_gap_only_without_publishable_claim_writes_no_dossier() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def scenario() -> None:
            seeded = await _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )
            await _execute(
                database_url,
                "UPDATE claims SET confidence_level = 'insufficient', "
                "validation_state = 'rejected' WHERE tenant_key = :tenant_key "
                "AND task_id = :task_id AND claim_id = :claim_id",
                {
                    "tenant_key": seeded.seed.tenant_key,
                    "task_id": seeded.seed.task_id,
                    "claim_id": seeded.claim_ids["high"],
                },
            )
            await _append_committed_fact(
                database_url,
                seeded,
                fact_kind="gap",
                model_status=None,
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )

            with pytest.raises(dossier_module.DossierBuildError) as raised:
                await _build(database_url, seeded)
            assert raised.value.code == "ZERO_PUBLISHABLE_CLAIMS"
            assert await _dossier_row_count(database_url, seeded) == 0

        asyncio.run(scenario())


async def _execute(
    database_url: str,
    statement: str,
    parameters: dict[str, object],
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text(statement), parameters)
    finally:
        await engine.dispose()


async def _dossier_row_count(database_url: str, scenario: DossierScenario) -> int:
    return await _dossier_row_count_coordinates(
        database_url,
        tenant_key=scenario.seed.tenant_key,
        task_id=scenario.seed.task_id,
    )


async def _dossier_row_count_coordinates(
    database_url: str,
    *,
    tenant_key: str,
    task_id: UUID,
) -> int:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            return int(
                await connection.scalar(
                    text(
                        "SELECT count(*) FROM research_dossier_versions "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "task_id": task_id,
                    },
                )
                or 0
            )
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    ("trigger_name", "mutation_sql"),
    (
        (
            "metric_computations_append_only",
            "UPDATE metric_computations SET result = result + 1 "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id",
        ),
        (
            "metric_computations_append_only",
            "UPDATE metric_computations SET output_hash = repeat('f', 64) "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id",
        ),
        (
            "metric_computations_append_only",
            "UPDATE metric_computations SET formula_version = 'corrupted-v2' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id",
        ),
        (
            "metric_computations_append_only",
            "UPDATE metric_computations SET rounding_policy = 'corrupted-rounding' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id",
        ),
        (
            "metric_computations_append_only",
            "UPDATE metric_computations SET operands = "
            "jsonb_set(operands, '{0,value}', '\"2.000000000000\"'::jsonb) "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id",
        ),
        (
            "metric_request_operands_append_only",
            "UPDATE metric_request_operands SET value = 2 "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id",
        ),
        (
            None,
            "UPDATE metric_definitions SET unit = 'corrupted-count' "
            "WHERE tenant_key = :tenant_key "
            "AND metric_definition_id = :metric_definition_id",
        ),
        (
            None,
            "UPDATE claim_evidence SET numeric_reproduced = false "
            "WHERE tenant_key = :tenant_key AND claim_id = :claim_id",
        ),
    ),
    ids=(
        "result",
        "output-hash",
        "formula-version",
        "rounding-policy",
        "computation-operands",
        "request-operands",
        "metric-definition",
        "numeric-reproduced",
    ),
)
def test_postgresql_calculation_requires_complete_exact_replay(
    trigger_name: str | None,
    mutation_sql: str,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def scenario() -> None:
            seeded = await _seed_calculation_dossier_scenario(database_url)
            first = await _build_coordinates(
                database_url,
                tenant_key=seeded.tenant_key,
                task_id=seeded.task_id,
            )
            assert seeded.claim_id in first.executive_summary_claim_ids
            engine = create_async_engine(database_url)
            try:
                if trigger_name is not None:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                f"ALTER TABLE {trigger_name.removesuffix('_append_only')} "
                                f"DISABLE TRIGGER {trigger_name}"
                            )
                        )
                try:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(mutation_sql),
                            {
                                "tenant_key": seeded.tenant_key,
                                "task_id": seeded.task_id,
                                "claim_id": seeded.claim_id,
                                "metric_request_id": seeded.metric_request_id,
                                "metric_definition_id": seeded.metric_definition_id,
                            },
                        )
                finally:
                    if trigger_name is not None:
                        async with engine.begin() as connection:
                            await connection.execute(
                                text(
                                    f"ALTER TABLE {trigger_name.removesuffix('_append_only')} "
                                f"ENABLE TRIGGER {trigger_name}"
                            )
                        )
            finally:
                await engine.dispose()

            with pytest.raises(dossier_module.DossierBuildError) as raised:
                await _build_coordinates(
                    database_url,
                    tenant_key=seeded.tenant_key,
                    task_id=seeded.task_id,
                )
            assert raised.value.code == "ZERO_PUBLISHABLE_CLAIMS"
            assert (
                await _dossier_row_count_coordinates(
                    database_url,
                    tenant_key=seeded.tenant_key,
                    task_id=seeded.task_id,
                )
                == 1
            )

        asyncio.run(scenario())


@pytest.mark.parametrize(
    "mutation_sql",
    [
        "dossier_payload = jsonb_set(dossier_payload, '{tenant_key}', "
        "to_jsonb('wrong-tenant'::text))",
        "dossier_payload = jsonb_set(dossier_payload, '{task_id}', "
        "to_jsonb(CAST(:wrong_task_id AS text)))",
        "dossier_payload = jsonb_set(dossier_payload, "
        "'{research_contract_revision}', '2'::jsonb)",
        "dossier_payload = jsonb_set(dossier_payload, "
        "'{evidence_bundle_version}', '2'::jsonb)",
        "dossier_payload = jsonb_set(dossier_payload, "
        "'{dossier_revision}', '2'::jsonb)",
        "dossier_payload = jsonb_set(dossier_payload, "
        "'{dossier_revision}', 'true'::jsonb)",
        "dossier_payload = jsonb_set(dossier_payload, "
        "'{dossier_revision}', '1.0'::jsonb)",
        "dossier_payload = jsonb_set(jsonb_set(dossier_payload, "
        "'{body_claim_ids}', dossier_payload->'executive_summary_claim_ids'), "
        "'{executive_summary_claim_ids}', '[]'::jsonb)",
        "dossier_payload = jsonb_set(dossier_payload, "
        "'{budget,remaining_cost_usd}', to_jsonb('9'::text))",
        "dossier_payload = jsonb_set(dossier_payload, '{stop_reason}', "
        "to_jsonb('corrupted_replay'::text))",
        "task_status = 'PARTIAL'",
        "version = 99, dossier_payload = jsonb_set(dossier_payload, "
        "'{dossier_revision}', '99'::jsonb)",
        "dossier_id = :wrong_dossier_id",
        "dossier_hash = repeat('f', 64)",
    ],
    ids=(
        "payload-tenant",
        "payload-task",
        "payload-contract",
        "payload-bundle",
        "payload-revision",
        "payload-revision-boolean",
        "payload-revision-float",
        "payload-claims",
        "payload-budget",
        "payload-semantic-hash",
        "row-status",
        "row-noncontiguous-version",
        "row-dossier-id",
        "row-dossier-hash",
    ),
)
def test_postgresql_corrupted_same_hash_replay_fails_closed(
    mutation_sql: str,
) -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        first = asyncio.run(_build(database_url, scenario))

        async def corrupt_persisted_replay() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "ALTER TABLE research_dossier_versions DISABLE TRIGGER "
                            "research_dossier_versions_append_only"
                        )
                    )
                    await connection.execute(
                        text(
                            "UPDATE research_dossier_versions SET "
                            f"{mutation_sql} "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND version = 1"
                        ),
                        {
                            "tenant_key": scenario.seed.tenant_key,
                            "task_id": scenario.seed.task_id,
                            "wrong_task_id": str(uuid4()),
                            "wrong_dossier_id": uuid4(),
                        },
                    )
                    await connection.execute(
                        text(
                            "ALTER TABLE research_dossier_versions ENABLE TRIGGER "
                            "research_dossier_versions_append_only"
                        )
                    )
            finally:
                await engine.dispose()

        asyncio.run(corrupt_persisted_replay())
        with pytest.raises(dossier_module.DossierBuildError) as raised:
            asyncio.run(_build(database_url, scenario))
        assert raised.value.code == "DOSSIER_REPLAY_CONFLICT"
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 1
        assert first.dossier_revision == 1


@pytest.mark.parametrize(
    "attack",
    (
        "missing-manifest",
        "corrupt-manifest-hash",
        "wrong-metric-operand-key",
        "appended-claim",
        "appended-claim-evidence",
        "appended-gap",
        "appended-contradiction",
    ),
)
def test_postgresql_output_membership_attack_fails_closed(attack: str) -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(_seed_dossier_scenario(database_url))
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")

        async def apply_attack() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    parameters = {
                        "tenant_key": scenario.seed.tenant_key,
                        "task_id": scenario.seed.task_id,
                        "worker_run_id": scenario.seed.worker_run_id,
                        "model_run_id": scenario.seed.model_run_id,
                    }
                    if attack in {
                        "missing-manifest",
                        "corrupt-manifest-hash",
                        "wrong-metric-operand-key",
                    }:
                        await connection.execute(
                            text(
                                "ALTER TABLE worker_output_commit_manifests "
                                "DISABLE TRIGGER "
                                "worker_output_commit_manifests_append_only"
                            )
                        )
                        if attack == "missing-manifest":
                            await connection.execute(
                                text(
                                    "DELETE FROM worker_output_commit_manifests "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND task_id = :task_id "
                                    "AND worker_run_id = :worker_run_id"
                                ),
                                parameters,
                            )
                        elif attack == "corrupt-manifest-hash":
                            await connection.execute(
                                text(
                                    "UPDATE worker_output_commit_manifests "
                                    "SET manifest_hash = repeat('f', 64) "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND task_id = :task_id "
                                    "AND worker_run_id = :worker_run_id"
                                ),
                                parameters,
                            )
                        else:
                            row = (
                                await connection.execute(
                                    text(
                                        "SELECT manifest.membership_payload, "
                                        "output.output_hash, output.model_run_id, "
                                        "output.evidence_bundle_version "
                                        "FROM worker_output_commit_manifests AS manifest "
                                        "JOIN worker_output_commits AS output "
                                        "USING (tenant_key, task_id, worker_run_id) "
                                        "WHERE manifest.tenant_key = :tenant_key "
                                        "AND manifest.task_id = :task_id "
                                        "AND manifest.worker_run_id = :worker_run_id"
                                    ),
                                    parameters,
                                )
                            ).one()
                            membership_payload = dict(row.membership_payload)
                            membership_payload["metric_operand_keys"] = [
                                {
                                    "metric_request_id": str(uuid4()),
                                    "operand_id": str(uuid4()),
                                }
                            ]
                            manifest_hash = (
                                ledger_module._compute_membership_manifest_hash(
                                    tenant_key=scenario.seed.tenant_key,
                                    task_id=scenario.seed.task_id,
                                    worker_run_id=scenario.seed.worker_run_id,
                                    output_hash=row.output_hash,
                                    model_run_id=row.model_run_id,
                                    evidence_bundle_version=(
                                        row.evidence_bundle_version
                                    ),
                                    membership_payload=membership_payload,
                                )
                            )
                            await connection.execute(
                                text(
                                    "UPDATE worker_output_commit_manifests SET "
                                    "membership_payload = "
                                    "CAST(:membership_payload AS jsonb), "
                                    "manifest_hash = :manifest_hash "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND task_id = :task_id "
                                    "AND worker_run_id = :worker_run_id"
                                ),
                                {
                                    **parameters,
                                    "membership_payload": json.dumps(
                                        membership_payload
                                    ),
                                    "manifest_hash": manifest_hash,
                                },
                            )
                        await connection.execute(
                            text(
                                "ALTER TABLE worker_output_commit_manifests "
                                "ENABLE TRIGGER "
                                "worker_output_commit_manifests_append_only"
                            )
                        )
                        return

                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    if attack == "appended-claim":
                        await connection.execute(
                            text(
                                "INSERT INTO claims "
                                "(tenant_key, claim_id, task_id, claim_type, "
                                "statement, confidence_level, validation_state, "
                                "created_by_worker, model_run_id) VALUES "
                                "(:tenant_key, :claim_id, :task_id, 'fact', "
                                "'injected claim', 'low', 'draft', "
                                "'channel_radar', :model_run_id)"
                            ),
                            {**parameters, "claim_id": uuid4()},
                        )
                    elif attack == "appended-claim-evidence":
                        await connection.execute(
                            text(
                                "INSERT INTO claim_evidence "
                                "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                                "relation, root_source_id, entailment_verified, "
                                "evidence_valid) VALUES "
                                "(:tenant_key, :claim_evidence_id, :claim_id, "
                                ":chunk_id, 'contradicts', :root_source_id, true, true)"
                            ),
                            {
                                **parameters,
                                "claim_evidence_id": uuid4(),
                                "claim_id": scenario.claim_ids["high"],
                                "chunk_id": scenario.seed.chunk_id,
                                "root_source_id": scenario.seed.source_id,
                            },
                        )
                    elif attack == "appended-gap":
                        await connection.execute(
                            text(
                                "INSERT INTO evidence_gaps "
                                "(tenant_key, task_id, gap_id, worker_run_id, "
                                "subquestion_id, description, caused_by) VALUES "
                                "(:tenant_key, :task_id, :gap_id, :worker_run_id, "
                                ":subquestion_id, 'injected gap', 'attack')"
                            ),
                            {
                                **parameters,
                                "gap_id": uuid4(),
                                "subquestion_id": scenario.seed.subquestion_id,
                            },
                        )
                    else:
                        await connection.execute(
                            text(
                                "INSERT INTO claim_contradictions "
                                "(tenant_key, task_id, contradiction_id, "
                                "worker_run_id, subquestion_id, claim_id_a, "
                                "claim_id_b, dimension, detail) VALUES "
                                "(:tenant_key, :task_id, :contradiction_id, "
                                ":worker_run_id, :subquestion_id, :claim_id_a, "
                                ":claim_id_b, 'injected', 'injected contradiction')"
                            ),
                            {
                                **parameters,
                                "contradiction_id": uuid4(),
                                "subquestion_id": scenario.seed.subquestion_id,
                                "claim_id_a": scenario.claim_ids["high"],
                                "claim_id_b": scenario.claim_ids["low"],
                            },
                        )
            finally:
                await engine.dispose()

        asyncio.run(apply_attack())
        with pytest.raises(dossier_module.DossierBuildError) as raised:
            asyncio.run(_build(database_url, scenario))
        assert raised.value.code == "DOSSIER_OUTPUT_MEMBERSHIP_CONFLICT"
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 0


def test_postgresql_scope_contract_and_bundle_mismatches_fail_closed() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        cases = (
            ({"tenant_key": "wrong-tenant"}, "DOSSIER_SCOPE_MISMATCH"),
            ({"task_id": uuid4()}, "DOSSIER_SCOPE_MISMATCH"),
            (
                {"expected_contract_revision": 2},
                "CONTRACT_REVISION_MISMATCH",
            ),
            (
                {"expected_evidence_bundle_version": 2},
                "EVIDENCE_BUNDLE_VERSION_MISMATCH",
            ),
        )
        error_type = dossier_module.DossierBuildError
        for overrides, expected_code in cases:
            try:
                asyncio.run(_build(database_url, scenario, **overrides))
            except error_type as error:
                assert error.code == expected_code
            else:
                raise AssertionError(f"expected {expected_code}")
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 0


@pytest.mark.parametrize(
    "membership_schema_version",
    (
        ledger_module.MEMBERSHIP_SCHEMA_VERSION,
        ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2,
    ),
    ids=("legacy-v1", "counterreview-v2"),
)
def test_postgresql_dossier_consumes_dual_membership_without_publishing_review(
    membership_schema_version: str,
) -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=ledger_module.MEMBERSHIP_SCHEMA_VERSION,
            )
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        if membership_schema_version == ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2:
            asyncio.run(_insert_r6_red_team_v2_commit(database_url, scenario.seed))
        dossier = asyncio.run(_build(database_url, scenario))

        async def persisted_payload_and_review() -> tuple[dict[str, object], object]:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    dossier_payload = await connection.scalar(
                        text(
                            "SELECT dossier_payload FROM research_dossier_versions "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                        ),
                        {
                            "tenant_key": scenario.seed.tenant_key,
                            "task_id": scenario.seed.task_id,
                        },
                    )
                    review = (
                        await connection.execute(
                            text(
                                "SELECT counterevidence_review_id, result_payload "
                                "FROM counterevidence_reviews "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                            ),
                            {
                                "tenant_key": scenario.seed.tenant_key,
                                "task_id": scenario.seed.task_id,
                            },
                        )
                    ).one_or_none()
                    assert isinstance(dossier_payload, dict)
                    return dossier_payload, review
            finally:
                await engine.dispose()

        persisted_payload, review = asyncio.run(persisted_payload_and_review())
        assert scenario.seed.claim_id in dossier.executive_summary_claim_ids
        published = json.dumps(
            {
                "returned": dossier.model_dump(mode="json"),
                "persisted": persisted_payload,
            },
            sort_keys=True,
        )
        if membership_schema_version == ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2:
            assert review is not None
            assert str(review.counterevidence_review_id) not in published
            assert review.result_payload["description"] not in published
        else:
            assert review is None


def test_postgresql_dossier_rejects_counterreview_reassigned_to_another_commit() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(
                database_url,
                full_claim_set=False,
                membership_schema_version=ledger_module.MEMBERSHIP_SCHEMA_VERSION,
            )
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        asyncio.run(_insert_r6_red_team_v2_commit(database_url, scenario.seed))

        async def corrupt_commit_owner() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text("ALTER TABLE counterevidence_reviews DISABLE TRIGGER ALL")
                    )
                    await connection.execute(
                        text(
                            "UPDATE counterevidence_reviews "
                            "SET worker_run_id = :other_worker_run_id "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                        ),
                        {
                            "other_worker_run_id": uuid4(),
                            "tenant_key": scenario.seed.tenant_key,
                            "task_id": scenario.seed.task_id,
                        },
                    )
            finally:
                await engine.dispose()

        asyncio.run(corrupt_commit_owner())
        with pytest.raises(dossier_module.DossierBuildError) as raised:
            asyncio.run(_build(database_url, scenario))
        assert raised.value.code == "DOSSIER_OUTPUT_MEMBERSHIP_CONFLICT"
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 0


def test_postgresql_zero_publishable_claims_writes_no_dossier_or_task_terminal() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        asyncio.run(
            _execute(
                database_url,
                "UPDATE claims SET confidence_level = 'insufficient', "
                "validation_state = 'rejected' "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                },
            )
        )

        try:
            asyncio.run(_build(database_url, scenario))
        except dossier_module.DossierBuildError as error:
            assert error.code == "ZERO_PUBLISHABLE_CLAIMS"
            assert str(error) == "ZERO_PUBLISHABLE_CLAIMS"
        else:
            raise AssertionError("zero publishable claims must fail closed")

        async def assert_unchanged() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text(
                            "SELECT state FROM research_tasks "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                        ),
                        {
                            "tenant_key": scenario.seed.tenant_key,
                            "task_id": scenario.seed.task_id,
                        },
                    ) == "RUNNING"
            finally:
                await engine.dispose()

        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 0
        asyncio.run(assert_unchanged())


def test_postgresql_expired_claim_is_not_publishable() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        asyncio.run(
            _execute(
                database_url,
                "UPDATE claims SET valid_until = statement_timestamp() - interval '1 second' "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND claim_id = :claim_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "claim_id": scenario.seed.claim_id,
                },
            )
        )

        with pytest.raises(
            dossier_module.DossierBuildError,
            match="ZERO_PUBLISHABLE_CLAIMS",
        ):
            asyncio.run(_build(database_url, scenario))
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 0


@pytest.mark.parametrize(
    ("mutation_name", "assignment"),
    (
        ("subject-entity-ids", "subject_entity_ids = ARRAY[gen_random_uuid()]::uuid[]"),
        (
            "event-time-start",
            "event_time_start = TIMESTAMPTZ '2026-08-11T01:00:00Z'",
        ),
        (
            "event-time-end",
            "event_time_end = TIMESTAMPTZ '2026-08-11T02:00:00Z'",
        ),
        (
            "valid-until",
            "valid_until = statement_timestamp() + interval '1 day'",
        ),
        ("created-by-worker", "created_by_worker = 'fact_checker'"),
    ),
)
def test_postgresql_claim_snapshot_mutation_creates_next_revision(
    mutation_name: str,
    assignment: str,
) -> None:
    del mutation_name
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        first = asyncio.run(_build(database_url, scenario))
        first_summary = first.claim_summaries[0]
        asyncio.run(
            _execute(
                database_url,
                f"UPDATE claims SET {assignment} "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND claim_id = :claim_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "claim_id": scenario.seed.claim_id,
                },
            )
        )

        changed = asyncio.run(_build(database_url, scenario))
        changed_summary = changed.claim_summaries[0]
        assert changed.dossier_revision == first.dossier_revision + 1
        assert changed_summary.validation_facts_hash != first_summary.validation_facts_hash


def test_postgresql_claim_model_run_mutation_fails_membership_closed() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        asyncio.run(_build(database_url, scenario))
        replacement_model_run_id = uuid4()
        asyncio.run(
            _execute(
                database_url,
                "INSERT INTO model_runs "
                "(tenant_key, model_run_id, request_id, task_id, provider, model_name, "
                "model_revision, status, prompt_template_version, input_source_ids, "
                "input_hash, output_hash, latency_ms, structured_output_valid, "
                "started_at, finished_at) VALUES "
                "(:tenant_key, :model_run_id, :request_id, :task_id, 'test', "
                "'replacement-model', 'test-revision', 'succeeded', 'm1a-v1', "
                "ARRAY[:source_id]::uuid[], :input_hash, :output_hash, 1, true, "
                "statement_timestamp(), statement_timestamp())",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "model_run_id": replacement_model_run_id,
                    "request_id": uuid4(),
                    "task_id": scenario.seed.task_id,
                    "source_id": scenario.seed.source_id,
                    "input_hash": HASH_A,
                    "output_hash": HASH_B,
                },
            )
        )
        asyncio.run(
            _execute(
                database_url,
                "UPDATE claims SET model_run_id = :model_run_id "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND claim_id = :claim_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "claim_id": scenario.seed.claim_id,
                    "model_run_id": replacement_model_run_id,
                },
            )
        )

        with pytest.raises(
            dossier_module.DossierBuildError,
            match="DOSSIER_OUTPUT_MEMBERSHIP_CONFLICT",
        ):
            asyncio.run(_build(database_url, scenario))
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 1


def test_postgresql_budget_deadline_gap_and_source_failure_drive_partial() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        first = asyncio.run(_build(database_url, scenario))
        assert first.task_status is dossier_module.DossierStatus.COMPLETED
        assert first.dossier_revision == 1

        asyncio.run(
            _execute(
                database_url,
                "UPDATE research_budgets SET spent_cost_usd = max_cost_usd "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                },
            )
        )
        budget_limited = asyncio.run(_build(database_url, scenario))
        assert budget_limited.task_status is dossier_module.DossierStatus.PARTIAL
        assert budget_limited.dossier_revision == 2
        assert budget_limited.stop_reason == "budget_exhausted"

        asyncio.run(
            _append_committed_fact(
                database_url,
                scenario,
                fact_kind="gap",
                model_status=None,
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )
        )
        deadline_limited = asyncio.run(_build(database_url, scenario))
        assert deadline_limited.dossier_revision == 3
        assert deadline_limited.stop_reason == "deadline_reached"
        assert len(deadline_limited.gaps) == 1

        failure_at = scenario.evidence_cutoff_at + timedelta(days=1)
        failure_source_id = uuid4()
        asyncio.run(
            _execute(
                database_url,
                "INSERT INTO sources "
                "(tenant_key, source_id, connector_name, external_id, source_locator, "
                "source_tier, status) VALUES "
                "(:tenant_key, :source_id, 'web_page', :external_id, "
                "'https://source.invalid/missing', 'T4', 'active')",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "source_id": failure_source_id,
                    "external_id": f"missing-{failure_source_id}",
                },
            )
        )
        asyncio.run(
            _execute(
                database_url,
                "INSERT INTO research_source_failures "
                "(tenant_key, source_failure_id, task_id, evidence_bundle_version, "
                "source_id, source_locator, connector_name, code, detail, failed_at) "
                "VALUES (:tenant_key, :source_failure_id, :task_id, 1, :source_id, "
                "'https://source.invalid/missing', 'web_page', 'NETWORK', "
                "'safe timeout', :failed_at)",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "source_failure_id": uuid4(),
                    "task_id": scenario.seed.task_id,
                    "source_id": failure_source_id,
                    "failed_at": failure_at,
                },
            )
        )
        source_limited = asyncio.run(_build(database_url, scenario))
        assert source_limited.dossier_revision == 4
        assert len(source_limited.missing_sources) == 1
        assert source_limited.missing_sources[0].code.value == "NETWORK"
        assert source_limited.data_cutoff_at == failure_at


def test_postgresql_replay_changed_facts_and_concurrent_build_are_deterministic() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")

        async def concurrent_build():
            return await asyncio.gather(
                _build(database_url, scenario),
                _build(database_url, scenario),
            )

        first, duplicate = asyncio.run(concurrent_build())
        assert first == duplicate
        assert first.dossier_revision == 1
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 1

        replay = asyncio.run(_build(database_url, scenario))
        assert replay == first
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 1

        asyncio.run(
            _execute(
                database_url,
                "UPDATE claims SET confidence_level = 'medium' "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND claim_id = :claim_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "claim_id": scenario.claim_ids["high"],
                },
            )
        )
        changed = asyncio.run(_build(database_url, scenario))
        assert changed.dossier_revision == 2
        assert changed.dossier_id == first.dossier_id
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 2

        async def assert_old_payload_immutable() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    rows = (
                        await connection.execute(
                            text(
                                "SELECT version, dossier_payload FROM "
                                "research_dossier_versions "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "ORDER BY version"
                            ),
                            {
                                "tenant_key": scenario.seed.tenant_key,
                                "task_id": scenario.seed.task_id,
                            },
                        )
                    ).all()
                    assert rows[0].dossier_payload["dossier_revision"] == 1
                    assert rows[1].dossier_payload["dossier_revision"] == 2
                    assert rows[0].dossier_payload != rows[1].dossier_payload
            finally:
                await engine.dispose()

        asyncio.run(assert_old_payload_immutable())


def test_postgresql_build_uses_one_coherent_fact_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        seeded = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            builder = dossier_module.PostgresDossierBuilder(factory)
            evidence_query_entered = asyncio.Event()
            release_evidence_query = asyncio.Event()
            original_load = builder._load_evidence_facts

            async def load_after_writer(*args: object, **kwargs: object):
                evidence_query_entered.set()
                await release_evidence_query.wait()
                return await original_load(*args, **kwargs)

            monkeypatch.setattr(builder, "_load_evidence_facts", load_after_writer)
            build_task = asyncio.create_task(
                builder.build(
                    tenant_key=seeded.seed.tenant_key,
                    task_id=seeded.seed.task_id,
                    expected_contract_revision=1,
                    expected_evidence_bundle_version=1,
                )
            )
            await evidence_query_entered.wait()
            replacement_revision_id = uuid4()
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO source_revisions "
                        "(tenant_key, source_revision_id, source_id, "
                        "revision_fingerprint, source_hash, captured_at, status, "
                        "media_type) VALUES "
                        "(:tenant_key, :revision_id, :source_id, :fingerprint, "
                        ":source_hash, statement_timestamp(), 'active', 'text/html')"
                    ),
                    {
                        "tenant_key": seeded.seed.tenant_key,
                        "revision_id": replacement_revision_id,
                        "source_id": seeded.seed.source_id,
                        "fingerprint": "7" * 64,
                        "source_hash": "8" * 64,
                    },
                )
                await connection.execute(
                    text(
                        "UPDATE source_sync_state SET "
                        "current_source_revision_id = :revision_id, "
                        "row_version = row_version + 1, "
                        "updated_at = statement_timestamp() "
                        "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                    ),
                    {
                        "tenant_key": seeded.seed.tenant_key,
                        "source_id": seeded.seed.source_id,
                        "revision_id": replacement_revision_id,
                    },
                )
                await connection.execute(
                    text(
                        "UPDATE claim_evidence SET evidence_valid = false "
                        "WHERE tenant_key = :tenant_key AND claim_id = :claim_id"
                    ),
                    {
                        "tenant_key": seeded.seed.tenant_key,
                        "claim_id": seeded.claim_ids["high"],
                    },
                )
                await connection.execute(
                    text(
                        "UPDATE research_budgets SET spent_cost_usd = max_cost_usd "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": seeded.seed.tenant_key,
                        "task_id": seeded.seed.task_id,
                    },
                )
            release_evidence_query.set()
            try:
                first = await build_task
                assert first.task_status is dossier_module.DossierStatus.COMPLETED
                assert first.budget.remaining_cost_usd == Decimal("10")
                assert first.executive_summary_claim_ids == (
                    seeded.claim_ids["high"],
                )
            finally:
                if not build_task.done():
                    build_task.cancel()
                await engine.dispose()

            with pytest.raises(dossier_module.DossierBuildError) as raised:
                await _build(database_url, seeded)
            assert raised.value.code == "ZERO_PUBLISHABLE_CLAIMS"

        asyncio.run(scenario())


def test_postgresql_contract_revision_change_creates_next_dossier_revision() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        first = asyncio.run(_build(database_url, scenario))

        asyncio.run(
            _execute(
                database_url,
                "INSERT INTO research_contract_revisions "
                "(tenant_key, contract_revision_id, task_id, contract_id, revision, "
                "contract_hash, contract_payload) VALUES "
                "(:tenant_key, :contract_revision_id, :task_id, :contract_id, 2, "
                ":contract_hash, CAST(:contract_payload AS jsonb))",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "contract_revision_id": uuid4(),
                    "task_id": scenario.seed.task_id,
                    "contract_id": scenario.contract_id,
                    "contract_hash": "c" * 64,
                    "contract_payload": '{"revision":2}',
                },
            )
        )
        asyncio.run(
            _execute(
                database_url,
                "INSERT INTO research_contract_approvals "
                "(tenant_key, approval_id, task_id, contract_id, revision, "
                "approver_user_id, action_token_hash) "
                "SELECT tenant_key, :approval_id, task_id, contract_id, 2, "
                "approver_user_id, :token_hash FROM research_contract_approvals "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND contract_id = :contract_id AND revision = 1",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "approval_id": uuid4(),
                    "task_id": scenario.seed.task_id,
                    "contract_id": scenario.contract_id,
                    "token_hash": "d" * 64,
                },
            )
        )
        asyncio.run(
            _execute(
                database_url,
                "UPDATE research_budgets SET contract_revision = 2 "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                },
            )
        )
        asyncio.run(
            _execute(
                database_url,
                "UPDATE research_contracts SET current_revision = 2 "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                },
            )
        )

        with pytest.raises(
            dossier_module.DossierBuildError,
            match="CONTRACT_REVISION_MISMATCH",
        ):
            asyncio.run(_build(database_url, scenario))
        changed = asyncio.run(
            _build(database_url, scenario, expected_contract_revision=2)
        )
        assert changed.dossier_revision == first.dossier_revision + 1
        assert changed.dossier_id == first.dossier_id
        assert changed.research_contract_revision == 2


def test_postgresql_latest_bundle_change_rejects_stale_build_coordinates() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        first = asyncio.run(_build(database_url, scenario))
        asyncio.run(
            _execute(
                database_url,
                "INSERT INTO research_evidence_bundle_versions "
                "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
                "acl_snapshot_id, index_generation) VALUES "
                "(:tenant_key, :task_id, 2, :bundle_hash, :acl_snapshot_id, 0)",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                    "bundle_hash": "e" * 64,
                    "acl_snapshot_id": scenario.seed.acl_snapshot_id,
                },
            )
        )

        with pytest.raises(
            dossier_module.DossierBuildError,
            match="EVIDENCE_BUNDLE_VERSION_MISMATCH",
        ):
            asyncio.run(_build(database_url, scenario))
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 1
        assert first.evidence_bundle_version == 1


def test_postgresql_new_contradiction_creates_next_dossier_revision() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(_seed_dossier_scenario(database_url))
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        first = asyncio.run(_build(database_url, scenario))
        asyncio.run(
            _append_committed_fact(
                database_url,
                scenario,
                fact_kind="contradiction",
                membership_schema_version=(
                    ledger_module.MEMBERSHIP_SCHEMA_VERSION_V2
                ),
            )
        )

        changed = asyncio.run(_build(database_url, scenario))
        assert changed.dossier_revision == first.dossier_revision + 1
        assert changed.dossier_id == first.dossier_id
        assert len(changed.unresolved_contradictions) == 2


def test_postgresql_cancelled_task_creates_no_dossier() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        scenario = asyncio.run(
            _seed_dossier_scenario(database_url, full_claim_set=False)
        )
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")
        asyncio.run(
            _execute(
                database_url,
                "UPDATE research_tasks SET state = 'CANCELLED', "
                "cancel_requested_at = statement_timestamp(), "
                "row_version = row_version + 1 "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                {
                    "tenant_key": scenario.seed.tenant_key,
                    "task_id": scenario.seed.task_id,
                },
            )
        )

        with pytest.raises(
            dossier_module.DossierBuildError,
            match="TASK_NOT_DOSSIER_ELIGIBLE",
        ):
            asyncio.run(_build(database_url, scenario))
        assert asyncio.run(_dossier_row_count(database_url, scenario)) == 0

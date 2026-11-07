"""T5 tenant/task and canonical-writer adjudication boundaries."""

from __future__ import annotations

import inspect
from uuid import UUID

from app.audit.service import AuditService
from app.validation.adjudicator import AdjudicationConfidence, PostgresClaimAdjudicator


def test_adjudicator_requires_audit_service_dependency() -> None:
    signature = inspect.signature(PostgresClaimAdjudicator)

    assert tuple(signature.parameters) == ("session_factory", "audit_service")
    assert signature.parameters["audit_service"].annotation in {
        AuditService,
        "AuditService",
    }


def test_adjudicator_source_uses_one_transaction_for_claim_and_audit() -> None:
    source = inspect.getsource(PostgresClaimAdjudicator)

    assert "session.begin()" in source
    assert ".with_for_update()" in source
    assert "append_in_session" in source
    assert "tenant_key == tenant_key" in source
    assert "task_id == task_id" in source


def test_exact_evidence_query_binds_claim_task_scope() -> None:
    source = inspect.getsource(PostgresClaimAdjudicator._load_exact_evidence)

    assert "Claim.tenant_key == ClaimEvidence.tenant_key" in source
    assert "Claim.claim_id == ClaimEvidence.claim_id" in source
    assert "Claim.task_id == task_id" in source


def test_canonical_writer_locks_exact_evidence_and_lineage_until_commit() -> None:
    source = inspect.getsource(PostgresClaimAdjudicator._load_exact_evidence)

    assert ".with_for_update(" in source
    assert "read=True" in source
    for model_name in (
        "ClaimEvidence",
        "Chunk",
        "SourceRevision",
        "material_source",
        "SourceSyncState",
        "root_source",
    ):
        assert model_name in source.split("of=(", 1)[1]


def test_ineligible_root_evidence_remains_low_confidence_fact() -> None:
    claim_id = UUID("00000000-0000-4000-8000-000000000001")
    claim = type("ClaimFixture", (), {"claim_type": "fact"})()

    result = PostgresClaimAdjudicator._classify(
        claim_id,
        claim,
        [("supports", None, "T4")],
    )

    assert result.confidence is AdjudicationConfidence.LOW
    assert result.total_evidence == 1
    assert result.independent_roots == 0


def test_numeric_reproduction_requires_supporting_evidence() -> None:
    assert not PostgresClaimAdjudicator._all_numeric_evidence_reproduced(
        [{"relation": "contradicts", "numeric_reproduced": True}]
    )
    assert not PostgresClaimAdjudicator._all_numeric_evidence_reproduced(
        [{"relation": "supports", "numeric_reproduced": False}]
    )
    assert PostgresClaimAdjudicator._all_numeric_evidence_reproduced(
        [{"relation": "supports", "numeric_reproduced": True}]
    )


def test_audit_binding_includes_material_and_exact_fact_identities() -> None:
    evidence_id = UUID("00000000-0000-4000-8000-000000000010")
    material_source_id = UUID("00000000-0000-4000-8000-000000000011")
    contradiction_id = UUID("00000000-0000-4000-8000-000000000012")
    rows = [
        {
            "claim_evidence_id": evidence_id,
            "material_source_id": material_source_id,
            "material_root_source_id": None,
            "recorded_root_source_id": material_source_id,
            "relation": "supports",
            "root_source_id": None,
            "source_tier": "T4",
            "evidence_valid": True,
            "entailment_verified": True,
            "numeric_reproduced": None,
        }
    ]

    assert PostgresClaimAdjudicator._audit_input_source_ids(rows) == (
        material_source_id,
    )
    baseline = PostgresClaimAdjudicator._audit_parameters_hash(rows, ())
    with_contradiction = PostgresClaimAdjudicator._audit_parameters_hash(
        rows,
        (contradiction_id,),
    )

    assert baseline != with_contradiction

    evidence_mutations = (
        {"relation": "contradicts"},
        {"material_source_id": UUID("00000000-0000-4000-8000-000000000013")},
        {"material_root_source_id": contradiction_id},
        {"recorded_root_source_id": contradiction_id},
        {"root_source_id": contradiction_id},
        {"source_tier": "T0"},
        {"evidence_valid": False},
        {"entailment_verified": False},
        {"numeric_reproduced": True},
    )
    for mutation in evidence_mutations:
        mutated = [{**rows[0], **mutation}]
        assert PostgresClaimAdjudicator._audit_parameters_hash(mutated, ()) != baseline

    metric_replay = {
        "metric_request_id": UUID("00000000-0000-4000-8000-000000000014"),
        "metric_computation_id": UUID("00000000-0000-4000-8000-000000000015"),
        "input_hash": "1" * 64,
        "output_hash": "2" * 64,
        "formula_version": "m1a-metric-v1",
        "rounding_policy": "ROUND_HALF_EVEN:scale=12",
    }
    with_metric = PostgresClaimAdjudicator._audit_parameters_hash(
        rows,
        (),
        metric_replay,
    )
    assert with_metric != baseline
    for key, value in metric_replay.items():
        replacement = "3" * 64 if key.endswith("hash") else f"changed-{value}"
        if key.endswith("_id"):
            replacement = UUID("00000000-0000-4000-8000-000000000016")
        assert PostgresClaimAdjudicator._audit_parameters_hash(
            rows,
            (),
            {**metric_replay, key: replacement},
        ) != with_metric

from __future__ import annotations

import inspect
import json
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import app.evidence.contracts as evidence_contracts
import app.evidence.ledger as evidence_ledger
import app.workers.channel_radar as channel_radar
import app.workers.competitor_research as competitor_research
import app.workers.content_analysis as content_analysis
import app.workers.contracts as worker_contracts
import app.workers.dependencies as worker_dependencies
import app.workers.voc_jtbd as voc_jtbd
from app.workers.contracts import WorkerOutput, WorkerRunContext
from app.workers.dependencies import PriorClaimReader


def test_canonical_counterevidence_record_is_importable_from_evidence_contracts() -> None:
    assert hasattr(evidence_contracts, "CounterevidenceRecord")


def test_worker_output_and_context_expose_counterreview_and_exact_claim_coordinates() -> None:
    assert "counterevidence_reviews" in WorkerOutput.model_fields
    assert "prior_claim_ids" in WorkerRunContext.model_fields
    assert "high_impact_claim_ids" in WorkerRunContext.model_fields


def test_prior_claim_reader_binds_exact_evidence_bundle_version() -> None:
    signature = inspect.signature(PriorClaimReader.load_validated)

    assert "evidence_bundle_version" in signature.parameters


def _execution_spec_payload() -> dict[str, object]:
    task_id = uuid4()
    subquestion_id = uuid4()
    policy_id = uuid4()
    return {
        "schema_version": "m1a-worker-execution-spec-v1",
        "task_id": task_id,
        "work_item_id": uuid4(),
        "work_kind": "opportunity_scoring",
        "approved_subquestion_id": subquestion_id,
        "worker_model_policy_id": policy_id,
        "worker_model_policy_hash": "a" * 64,
        "worker_input": {
            "task_id": task_id,
            "subquestion_id": subquestion_id,
            "objective": "Score the exact approved subquestion.",
            "allowed_source_ids": (),
            "source_budget": 0,
            "model_budget": {
                "max_input_tokens": 100,
                "max_output_tokens": 100,
                "max_cost_usd": "1",
                "max_wall_seconds": 30,
            },
            "required_output_claim_types": ("inference", "recommendation"),
        },
        "context_seed": {
            "market_country": "US",
            "market_locale": "en-US",
            "market_currency": "USD",
            "market_timezone": "UTC",
            "time_start": "2026-01-01T00:00:00+00:00",
            "time_end": "2026-02-01T00:00:00+00:00",
            "allowed_connectors": ("web",),
            "evidence_bundle_version": 1,
            "deadline": None,
            "prior_claim_ids": (uuid4(), uuid4()),
            "high_impact_claim_ids": (),
        },
    }


def test_worker_model_policy_hash_is_canonical_and_spec_binds_policy() -> None:
    policy_type = getattr(worker_contracts, "WorkerModelPolicy")  # noqa: B009
    hash_policy = getattr(  # noqa: B009
        worker_contracts, "canonical_worker_model_policy_hash"
    )
    policy_id = uuid4()
    policy = policy_type(
        schema_version="m1a-worker-model-policy-v1",
        policy_id=policy_id,
        work_kind="opportunity_scoring",
        max_input_tokens=4096,
        max_output_tokens=1024,
        single_call_cost_cap_usd=Decimal("1.250000000000"),
        wall_time_cap_seconds=90,
    )
    equivalent = policy.model_copy(
        update={"single_call_cost_cap_usd": Decimal("1.25")}
    )

    assert hash_policy(policy) == hash_policy(equivalent)
    canonical_payload = json.loads(
        worker_contracts.canonical_worker_model_policy_json(policy)
    )
    assert canonical_payload["single_call_cost_cap_usd"] == "1.25"
    assert canonical_payload["wall_time_cap_seconds"] == 90
    assert "max_cost_usd" not in canonical_payload
    assert "max_wall_seconds" not in canonical_payload

    payload = _execution_spec_payload()
    spec = worker_contracts.WorkerExecutionSpec.model_validate(payload)
    assert spec.worker_model_policy_id == payload["worker_model_policy_id"]
    assert spec.worker_model_policy_hash == payload["worker_model_policy_hash"]

    changed = spec.model_copy(update={"worker_model_policy_hash": "b" * 64})
    assert (
        worker_contracts.canonical_worker_execution_spec_hash(spec)
        != worker_contracts.canonical_worker_execution_spec_hash(changed)
    )


def test_worker_execution_spec_hash_is_canonical_and_context_bound() -> None:
    spec_type = getattr(worker_contracts, "WorkerExecutionSpec")  # noqa: B009
    hash_spec = getattr(  # noqa: B009
        worker_contracts, "canonical_worker_execution_spec_hash"
    )
    payload = _execution_spec_payload()
    spec = spec_type.model_validate(payload)

    reordered_payload = _execution_spec_payload()
    reordered_payload.update(
        {
            "task_id": payload["task_id"],
            "work_item_id": payload["work_item_id"],
            "approved_subquestion_id": payload["approved_subquestion_id"],
            "worker_model_policy_id": payload["worker_model_policy_id"],
            "worker_model_policy_hash": payload["worker_model_policy_hash"],
            "worker_input": payload["worker_input"],
            "context_seed": {
                **payload["context_seed"],  # type: ignore[dict-item]
                "prior_claim_ids": tuple(
                    reversed(payload["context_seed"]["prior_claim_ids"])  # type: ignore[index]
                ),
            },
        }
    )
    reordered = spec_type.model_validate(reordered_payload)
    assert hash_spec(spec) == hash_spec(reordered)

    changed_payload = dict(payload)
    changed_subquestion_id = uuid4()
    changed_payload["approved_subquestion_id"] = changed_subquestion_id
    changed_payload["worker_input"] = {
        **payload["worker_input"],  # type: ignore[dict-item]
        "subquestion_id": changed_subquestion_id,
    }
    changed = spec_type.model_validate(changed_payload)
    assert hash_spec(spec) != hash_spec(changed)


def test_domain_claim_drafts_require_discriminated_semantics() -> None:
    for module, class_name in (
        (channel_radar, "ChannelRadarDraftClaim"),
        (voc_jtbd, "VocJtbdDraftClaim"),
        (competitor_research, "CompetitorResearchDraftClaim"),
        (content_analysis, "ContentAnalysisDraftClaim"),
    ):
        claim_type = getattr(module, class_name)
        semantics_field = claim_type.model_fields["semantics"]
        assert semantics_field.is_required()
        assert semantics_field.discriminator == "kind"


def test_verified_membership_reader_name_and_scope_are_explicit() -> None:
    reader = getattr(  # noqa: B009
        worker_dependencies, "VerifiedMembershipClaimReader"
    )
    database_reader = getattr(  # noqa: B009
        worker_dependencies,
        "DatabaseVerifiedMembershipClaimReader",
    )
    signature = inspect.signature(reader.load_verified_membership)

    assert database_reader is not None
    assert {
        "tenant_key",
        "task_id",
        "approved_subquestion_id",
        "evidence_bundle_version",
        "claim_ids",
    } <= set(signature.parameters)


def test_counterreview_attestation_is_worker_output_and_v2_membership() -> None:
    attestation_type = getattr(  # noqa: B009
        worker_contracts, "CounterreviewAttestation"
    )
    assert {
        "execution_spec_hash",
        "expected_target_claim_ids",
        "reviewed_target_claim_ids",
        "counter_search_completed",
        "categories_checked",
    } <= set(attestation_type.model_fields)
    assert "counterreview_attestation" in WorkerOutput.model_fields

    attestation_id = uuid4()
    plan = SimpleNamespace(
        observation_ids=(),
        claim_ids=(),
        claim_evidence_ids=(),
        metric_request_ids=(),
        metric_operand_keys=(),
        gap_ids=(),
        contradiction_ids=(),
        counterevidence_review_ids=(),
        counterreview_attestation_ids=(attestation_id,),
    )
    payload = evidence_ledger._membership_payload_v2(plan)
    assert payload["counterreview_attestation_ids"] == [str(attestation_id)]


def test_ledger_finalizer_reloads_exact_persisted_dependency_authority() -> None:
    source = inspect.getsource(
        evidence_ledger.PostgresEvidenceLedger._validate_worker_output_projection
    )

    assert "_authoritative_predecessor_worker_runs" in source
    assert "verified_claim_ids != set(prior_claim_ids)" in source
    helper_source = inspect.getsource(
        evidence_ledger.PostgresEvidenceLedger._authoritative_predecessor_worker_runs
    )
    assert "research_work_item_dependencies" in helper_source
    assert "Worker dependency authority is invalid" in helper_source


def test_ledger_finalizer_recomputes_high_impact_claim_authority() -> None:
    source = inspect.getsource(
        evidence_ledger.PostgresEvidenceLedger._validate_worker_output_projection
    )

    assert "authoritative_high_impact_claim_ids" in source
    assert "spec.context_seed.high_impact_claim_ids" in source
    assert "high-impact Claim dependency authority is invalid" in source


def test_ledger_finalizer_locks_verified_prior_claims_until_commit() -> None:
    source = inspect.getsource(
        evidence_ledger.PostgresEvidenceLedger._validate_worker_output_projection
    )

    assert ".with_for_update(read=True, of=Claim)" in source


def test_ledger_finalizer_locks_bundle_material_before_prior_claims() -> None:
    source = inspect.getsource(
        evidence_ledger.PostgresEvidenceLedger._validate_database_bindings
    )

    assert source.index("_validate_exact_bundle_membership") < source.index(
        "_validate_worker_output_projection"
    )


def test_ledger_predecessor_result_hash_binds_verified_commit_hash() -> None:
    source = inspect.getsource(
        evidence_ledger.PostgresEvidenceLedger._authoritative_predecessor_worker_runs
    )
    compact = "".join(source.split())

    assert ".join(\n                        worker_output_commits" in source
    assert "commit_output_hash" in source
    assert (
        'row["result_hash"]==row["output_hash"]==row["commit_output_hash"]'
        in compact
    )

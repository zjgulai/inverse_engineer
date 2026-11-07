"""M1-A T3 adversarial contract for exact, replayable Ledger writes."""

from __future__ import annotations

import inspect
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from app.evidence import ledger as ledger_module
from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    Contradiction,
    CounterevidenceCategory,
    CounterevidenceRecord,
    EvidenceGap,
    EvidenceRelation,
    Observation,
)
from app.evidence.ledger import (
    WorkerOutputLedgerEntry,
    _build_write_plan,
    _compute_payload_hash,
)
from app.workers.contracts import (
    CounterreviewAttestation,
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    ProposedEvidenceRef,
    WorkerOutput,
)

NOW = datetime(2026, 8, 11, 12, tzinfo=UTC)
TENANT = "tenant-a"


def _gap_only_output(*, worker_run_id: object, task_id: object) -> WorkerOutput:
    subquestion_id = uuid4()
    return WorkerOutput(
        worker_run_id=worker_run_id,
        task_id=task_id,
        subquestion_id=subquestion_id,
        observations=(),
        metric_requests=(),
        proposed_claims=(),
        missing_evidence=(
            EvidenceGap(
                gap_id=uuid4(),
                tenant_key="tenant-a",
                task_id=task_id,
                subquestion_id=subquestion_id,
                description="No exact evidence was available.",
                caused_by="fixture",
            ),
        ),
        contradictions=(),
        stop_reason="no_data",
    )


def test_ledger_entry_binds_bundle_and_never_accepts_caller_model_run() -> None:
    """ModelRun authority is database-resolved, never caller supplied."""
    task_id = uuid4()
    worker_run_id = uuid4()
    output = _gap_only_output(worker_run_id=worker_run_id, task_id=task_id)

    entry = WorkerOutputLedgerEntry(
        tenant_key="tenant-a",
        task_id=task_id,
        worker_run_id=worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=frozenset(),
    )

    assert entry.evidence_bundle_version == 1
    assert "model_run_id" not in WorkerOutputLedgerEntry.model_fields

    with pytest.raises(ValidationError, match=r"model_run_id|Extra inputs"):
        WorkerOutputLedgerEntry(
            **{
                **entry.model_dump(),
                "model_run_id": uuid4(),
            }
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("worker_run_id", uuid4()),
        ("task_id", uuid4()),
        ("evidence_bundle_version", 0),
    ],
)
def test_ledger_entry_rejects_mismatched_runtime_identity(
    field: str,
    value: object,
) -> None:
    """Entry identity must match the canonical WorkerOutput before any DB call."""
    task_id = uuid4()
    worker_run_id = uuid4()
    output = _gap_only_output(worker_run_id=worker_run_id, task_id=task_id)
    values = {
        "tenant_key": "tenant-a",
        "task_id": task_id,
        "worker_run_id": worker_run_id,
        "evidence_bundle_version": 1,
        "output": output,
        "allowed_source_ids": frozenset(),
    }
    values[field] = value

    with pytest.raises(ValidationError, match=r"task_id|worker_run_id|greater than"):
        WorkerOutputLedgerEntry(**values)


def _complete_entry(*, request_claim_id: UUID | None = None) -> WorkerOutputLedgerEntry:
    task_id = uuid4()
    worker_run_id = uuid4()
    subquestion_id = uuid4()
    source_a, source_b = uuid4(), uuid4()
    chunk_a, chunk_b = uuid4(), uuid4()
    revision_a, revision_b = uuid4(), uuid4()
    metric_request_id = uuid4()
    metric_definition_id = uuid4()
    observation_a = Observation(
        observation_id=uuid4(),
        tenant_key=TENANT,
        task_id=task_id,
        source_id=source_a,
        chunk_id=chunk_a,
        source_revision_id=revision_a,
        source_locator="fixture://a",
        statement="A exact observation.",
        event_time=None,
        captured_at=NOW,
    )
    observation_b = Observation(
        observation_id=uuid4(),
        tenant_key=TENANT,
        task_id=task_id,
        source_id=source_b,
        chunk_id=chunk_b,
        source_revision_id=revision_b,
        source_locator="fixture://b",
        statement="A second exact observation.",
        event_time=None,
        captured_at=NOW,
    )
    operand = MetricOperand(
        operand_id=uuid4(),
        value=Decimal("1.0"),
        distinct_key=None,
        role=MetricOperandRole.VALUE,
        entity_id=None,
        source_id=source_a,
        chunk_id=chunk_a,
        unit="count",
        grain="daily",
        window="2026-08-11",
        timezone="UTC",
    )
    request = MetricRequest(
        metric_request_id=metric_request_id,
        metric_definition_id=metric_definition_id,
        task_id=task_id,
        subquestion_id=subquestion_id,
        operation=MetricOperation.SUM,
        operands=(operand,),
        result_unit="count",
        result_grain="daily",
        result_window="2026-08-11",
        timezone="UTC",
        top_k=None,
        claim_id=request_claim_id,
    )
    calculation = ProposedClaim(
        claim_type=ClaimType.CALCULATION,
        statement="The deterministic sum is one.",
        subject_entity_ids=[],
        metric_request_id=metric_request_id,
        event_time_start=None,
        event_time_end=None,
        confidence_level=ConfidenceLevel.HIGH,
        evidence_refs=(
            ProposedEvidenceRef(chunk_id=chunk_a, relation=EvidenceRelation.SUPPORTS),
            ProposedEvidenceRef(chunk_id=chunk_b, relation=EvidenceRelation.SUPPORTS),
        ),
        window="2026-08-11",
        grain="daily",
        timezone="UTC",
    )
    fact = ProposedClaim(
        claim_type=ClaimType.FACT,
        statement="The source reports one event.",
        subject_entity_ids=[],
        metric_request_id=None,
        event_time_start=None,
        event_time_end=None,
        confidence_level=ConfidenceLevel.MEDIUM,
        evidence_refs=(
            ProposedEvidenceRef(chunk_id=chunk_a, relation=EvidenceRelation.SUPPORTS),
        ),
        window="2026-08-11",
        grain="daily",
        timezone="UTC",
    )
    external_claim_a, external_claim_b = uuid4(), uuid4()
    output = WorkerOutput(
        worker_run_id=worker_run_id,
        task_id=task_id,
        subquestion_id=subquestion_id,
        observations=(observation_a, observation_b),
        metric_requests=(request,),
        proposed_claims=(calculation, fact),
        missing_evidence=(
            EvidenceGap(
                gap_id=uuid4(),
                tenant_key=TENANT,
                task_id=task_id,
                subquestion_id=subquestion_id,
                description="One channel remains unavailable.",
                caused_by="fixture",
            ),
        ),
        contradictions=(
            Contradiction(
                contradiction_id=uuid4(),
                tenant_key=TENANT,
                task_id=task_id,
                subquestion_id=subquestion_id,
                claim_id_a=external_claim_a,
                claim_id_b=external_claim_b,
                dimension="value",
                detail="The sources disagree.",
            ),
        ),
        stop_reason="evidence_sufficient",
    )
    return WorkerOutputLedgerEntry(
        tenant_key=TENANT,
        task_id=task_id,
        worker_run_id=worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=frozenset({source_a, source_b}),
    )


def test_write_plan_derives_stable_ids_and_exact_request_claim_binding() -> None:
    """Every generated identity is replay-stable and requests bind derived Claims."""
    entry = _complete_entry()

    first = _build_write_plan(entry)
    replay = _build_write_plan(entry)

    assert first == replay
    assert len(first.claim_ids) == 2
    assert len(first.claim_evidence_ids) == 3
    assert first.observation_ids == tuple(
        observation.observation_id for observation in entry.output.observations
    )
    assert first.metric_request_ids == tuple(
        request.metric_request_id for request in entry.output.metric_requests
    )
    assert first.gap_ids != tuple(gap.gap_id for gap in entry.output.missing_evidence)
    assert first.contradiction_ids != tuple(
        item.contradiction_id for item in entry.output.contradictions
    )
    assert first.request_claim_ids == (
        (entry.output.metric_requests[0].metric_request_id, first.claim_ids[0]),
    )
    assert first.metric_operand_keys == (
        (
            entry.output.metric_requests[0].metric_request_id,
            entry.output.metric_requests[0].operands[0].operand_id,
        ),
    )


def test_manifest_payload_and_hash_bind_exact_output_membership() -> None:
    entry = _complete_entry()
    plan = _build_write_plan(entry)
    payload = ledger_module._membership_payload(plan)

    assert set(payload) == {
        "observation_ids",
        "claim_ids",
        "claim_evidence_ids",
        "metric_request_ids",
        "metric_operand_keys",
        "gap_ids",
        "contradiction_ids",
    }
    for key in payload:
        assert payload[key] == sorted(
            payload[key],
            key=lambda item: json.dumps(item, sort_keys=True),
        )
        assert len(payload[key]) == len(
            {json.dumps(item, sort_keys=True) for item in payload[key]}
        )
    assert payload["metric_operand_keys"] == [
        {
            "metric_request_id": str(entry.output.metric_requests[0].metric_request_id),
            "operand_id": str(entry.output.metric_requests[0].operands[0].operand_id),
        }
    ]

    coordinates = {
        "tenant_key": entry.tenant_key,
        "task_id": entry.task_id,
        "worker_run_id": entry.worker_run_id,
        "output_hash": plan.payload_hash,
        "model_run_id": uuid4(),
        "evidence_bundle_version": entry.evidence_bundle_version,
        "membership_payload": payload,
    }
    first_hash = ledger_module._compute_membership_manifest_hash(**coordinates)
    assert len(first_hash) == 64
    assert first_hash != ledger_module._compute_membership_manifest_hash(
        **{**coordinates, "output_hash": "f" * 64}
    )


def test_v2_write_plan_and_manifest_bind_exact_counterreviews() -> None:
    entry = _complete_entry()
    review = CounterevidenceRecord(
        counterevidence_id=uuid4(),
        task_id=entry.task_id,
        target_claim_id=uuid4(),
        category="causal_leap",
        description="The high-impact Claim lacks an independent source.",
        severity="high",
        evidence_reference=json.dumps(
            {
                "case_id": "ledger-review-target",
                "finding_code": "causal_overreach",
                "disposition": "contested",
                "reason_code": "COUNTER_SEARCH_CAUSAL_OVERREACH",
                "epistemic_limitation": "Causality remains unverified.",
                "required_fields": {"support_count": "1"},
            },
            sort_keys=True,
        ),
        evidence_chunk_ids=(),
    )
    attestation = CounterreviewAttestation(
        attestation_id=uuid4(),
        execution_spec_hash="e" * 64,
        expected_target_claim_ids=(review.target_claim_id,),
        reviewed_target_claim_ids=(review.target_claim_id,),
        counter_search_completed=True,
        categories_checked=tuple(CounterevidenceCategory),
    )
    output = entry.output.model_copy(
        update={
            "counterevidence_reviews": (review,),
            "counterreview_attestation": attestation,
        }
    )
    reviewed_entry = entry.model_copy(update={"output": output})

    plan = _build_write_plan(reviewed_entry)
    assert plan.counterevidence_review_ids == (review.counterevidence_id,)
    payload = ledger_module._membership_payload_v2(plan)
    assert set(payload) == {
        "observation_ids",
        "claim_ids",
        "claim_evidence_ids",
        "metric_request_ids",
        "metric_operand_keys",
        "gap_ids",
        "contradiction_ids",
        "counterevidence_review_ids",
        "counterreview_attestation_ids",
    }
    assert payload["counterevidence_review_ids"] == [str(review.counterevidence_id)]
    assert payload["counterreview_attestation_ids"] == [str(attestation.attestation_id)]

    parsed = ledger_module._parse_membership_payload(
        schema_version="worker-output-membership-v2",
        membership_payload=payload,
    )
    assert parsed["counterevidence_review_ids"] == (review.counterevidence_id,)
    assert parsed["counterreview_attestation_ids"] == (attestation.attestation_id,)

    legacy_payload = ledger_module._membership_payload(plan)
    legacy = ledger_module._parse_membership_payload(
        schema_version="worker-output-membership-v1",
        membership_payload=legacy_payload,
    )
    assert legacy["counterevidence_review_ids"] == ()
    assert legacy["counterreview_attestation_ids"] == ()

    coordinates = {
        "tenant_key": reviewed_entry.tenant_key,
        "task_id": reviewed_entry.task_id,
        "worker_run_id": reviewed_entry.worker_run_id,
        "output_hash": plan.payload_hash,
        "model_run_id": uuid4(),
        "evidence_bundle_version": reviewed_entry.evidence_bundle_version,
    }
    assert ledger_module._compute_membership_manifest_hash(
        **coordinates,
        membership_payload=payload,
        schema_version="worker-output-membership-v2",
    ) != ledger_module._compute_membership_manifest_hash(
        **coordinates,
        membership_payload=legacy_payload,
        schema_version="worker-output-membership-v1",
    )


def test_public_membership_verifier_uses_caller_session_contract() -> None:
    signature = inspect.signature(
        ledger_module.verify_worker_output_commit_membership
    )
    assert tuple(signature.parameters) == (
        "session",
        "tenant_key",
        "task_id",
        "worker_run_id",
        "expected_evidence_bundle_version",
    )


def test_write_plan_rejects_caller_claim_id_not_equal_to_derived_claim() -> None:
    """Caller UUIDs cannot redirect a request away from its same-output Claim."""
    entry = _complete_entry(request_claim_id=uuid4())

    with pytest.raises(ValueError, match=r"claim_id|deterministic"):
        _build_write_plan(entry)


def test_payload_hash_normalizes_equivalent_decimal_spellings() -> None:
    """Storage-equivalent Decimal spellings cannot split idempotency identity."""
    entry = _complete_entry()
    request = entry.output.metric_requests[0]
    operand = request.operands[0]
    equivalent_operand = MetricOperand(
        **{
            **operand.model_dump(),
            "value": Decimal("1.000000000000"),
        }
    )
    equivalent_request = MetricRequest(
        **{
            **request.model_dump(),
            "operands": (equivalent_operand,),
        }
    )
    equivalent_output = WorkerOutput(
        **{
            **entry.output.model_dump(),
            "metric_requests": (equivalent_request,),
        }
    )

    assert _compute_payload_hash(entry.output) == _compute_payload_hash(equivalent_output)


def test_ledger_source_never_generates_random_ids_or_writes_model_run() -> None:
    """The Ledger may resolve ModelRun, but cannot create or mutate it as a marker."""
    source = (Path(__file__).parents[2] / "app/evidence/ledger.py").read_text(
        encoding="utf-8"
    )

    assert "uuid4" not in source
    assert "ModelRun(" not in source
    assert ".output_hash =" not in source
    assert "insert(metric_computations)" not in source

    orchestration = source[
        source.index("async def write_worker_output(") : source.index(
            "async def _lock_and_validate_runtime("
        )
    ]
    commit_position = orchestration.index("await self._insert_output_commit(")
    manifest_position = orchestration.index("await self._insert_output_manifest(")
    assert manifest_position < commit_position
    for insert_group in (
        "_insert_observations",
        "_insert_claims",
        "_insert_claim_evidence",
        "_insert_metric_requests",
        "_insert_metric_operands",
        "_insert_gaps",
        "_insert_contradictions",
    ):
        assert orchestration.index(f"await self.{insert_group}(") < commit_position

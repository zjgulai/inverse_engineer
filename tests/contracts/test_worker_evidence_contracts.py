"""M1-A T1: exact Worker Evidence and Decimal metric wire contracts."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from app.evidence.contracts import ClaimType, ConfidenceLevel, EvidenceRelation, Observation
from app.evidence.ledger import (
    WorkerOutputLedgerEntry,
    _build_write_plan,
    _derive_output_id,
)
from app.models.contracts import ModelBudget, canonical_typed_model_output
from app.workers.channel_radar import ChannelRadarDraft
from app.workers.contracts import (
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    ProposedEvidenceRef,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
)
from app.workers.dependencies import (
    WorkerEvidenceMaterial,
    canonical_worker_contract_hash,
    canonical_worker_contract_json,
)
from app.workers.projector import WorkerDraftError, WorkerOutputProjector


def _context(**overrides: object) -> WorkerRunContext:
    now = datetime(2026, 8, 10, 12, tzinfo=UTC)
    values: dict[str, object] = {
        "tenant_key": "tenant-a",
        "worker_run_id": uuid4(),
        "market_country": "US",
        "market_locale": "en-US",
        "market_currency": "USD",
        "market_timezone": "UTC",
        "time_start": now - timedelta(days=1),
        "time_end": now,
        "allowed_connectors": ("fixture",),
        "evidence_bundle_version": 1,
        "deadline": now + timedelta(hours=1),
    }
    values.update(overrides)
    return WorkerRunContext(**values)


def _observation(*, task_id: UUID, source_id: UUID, chunk_id: UUID) -> Observation:
    return Observation(
        observation_id=uuid4(),
        tenant_key="tenant-a",
        task_id=task_id,
        source_id=source_id,
        chunk_id=chunk_id,
        source_revision_id=uuid4(),
        source_locator="fixture://source/chunk",
        statement="The exact evidence supports this claim.",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )


def _claim(*, evidence_refs: tuple[ProposedEvidenceRef, ...]) -> ProposedClaim:
    return ProposedClaim(
        claim_type=ClaimType.FACT,
        statement="The contract requires exact evidence.",
        subject_entity_ids=[],
        metric_request_id=None,
        event_time_start=None,
        event_time_end=None,
        confidence_level=ConfidenceLevel.MEDIUM,
        evidence_refs=evidence_refs,
        window="2026-Q3",
        grain="quarterly",
        timezone="UTC",
    )


def _operand(
    *,
    role: MetricOperandRole = MetricOperandRole.VALUE,
    source_id: UUID | None = None,
    chunk_id: UUID | None = None,
    value: Decimal = Decimal("1.25"),
    unit: str = "count",
    grain: str = "daily",
    window: str = "2026-08-01/2026-08-10",
    timezone: str = "UTC",
) -> MetricOperand:
    return MetricOperand(
        operand_id=uuid4(),
        value=value,
        distinct_key=None,
        role=role,
        entity_id=None,
        source_id=source_id or uuid4(),
        chunk_id=chunk_id or uuid4(),
        unit=unit,
        grain=grain,
        window=window,
        timezone=timezone,
    )


def _request(
    *,
    operation: MetricOperation = MetricOperation.SUM,
    operands: tuple[MetricOperand, ...] | None = None,
    top_k: int | None = None,
) -> MetricRequest:
    operands = operands or (_operand(),)
    first = operands[0]
    return MetricRequest(
        metric_request_id=uuid4(),
        metric_definition_id=uuid4(),
        task_id=uuid4(),
        subquestion_id=uuid4(),
        operation=operation,
        operands=operands,
        result_unit=first.unit,
        result_grain=first.grain,
        result_window=first.window,
        timezone=first.timezone,
        top_k=top_k,
        claim_id=None,
    )


def test_worker_context_rejects_missing_tenant_key() -> None:
    """Removing the tenant binding must reject before a worker can run."""
    values = _context().model_dump()
    values.pop("tenant_key")

    with pytest.raises(ValidationError, match=r"tenant_key"):
        WorkerRunContext(**values)


def test_proposed_claim_rejects_source_only_binding() -> None:
    """Replacing exact chunks with caller supplied source IDs must fail closed."""
    with pytest.raises(ValidationError, match=r"evidence_refs|Extra inputs"):
        ProposedClaim(
            claim_type=ClaimType.FACT,
            statement="Source-only input is not authoritative.",
            subject_entity_ids=[],
            metric_request_id=None,
            event_time_start=None,
            event_time_end=None,
            confidence_level=ConfidenceLevel.MEDIUM,
            source_ids=[uuid4()],
            window="2026-Q3",
            grain="quarterly",
            timezone="UTC",
        )


def test_worker_output_rejects_unknown_exact_chunk_reference() -> None:
    """A claim cannot cite a chunk not carried by the exact output material."""
    task_id, source_id, observed_chunk_id = uuid4(), uuid4(), uuid4()
    output = {
        "worker_run_id": uuid4(),
        "task_id": task_id,
        "subquestion_id": uuid4(),
        "observations": (
            _observation(task_id=task_id, source_id=source_id, chunk_id=observed_chunk_id),
        ),
        "metric_requests": (),
        "proposed_claims": (
            _claim(
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                )
            ),
        ),
        "missing_evidence": (),
        "contradictions": (),
        "stop_reason": "evidence_sufficient",
    }

    with pytest.raises(ValidationError, match=r"unknown evidence chunk"):
        WorkerOutput(**output)


def test_worker_output_rejects_duplicate_exact_chunk_reference() -> None:
    """A claim may not inflate support by repeating the same exact chunk."""
    task_id, source_id, chunk_id = uuid4(), uuid4(), uuid4()
    output = {
        "worker_run_id": uuid4(),
        "task_id": task_id,
        "subquestion_id": uuid4(),
        "observations": (_observation(task_id=task_id, source_id=source_id, chunk_id=chunk_id),),
        "metric_requests": (),
        "proposed_claims": (
            _claim(
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=chunk_id, relation=EvidenceRelation.SUPPORTS),
                    ProposedEvidenceRef(chunk_id=chunk_id, relation=EvidenceRelation.SUPPORTS),
                )
            ),
        ),
        "missing_evidence": (),
        "contradictions": (),
        "stop_reason": "evidence_sufficient",
    }

    with pytest.raises(ValidationError, match=r"duplicate evidence chunk"):
        WorkerOutput(**output)


@pytest.mark.parametrize("value", [Decimal("NaN"), Decimal("1.0000000000001")])
def test_metric_operand_rejects_nonfinite_or_nonexact_decimal(value: Decimal) -> None:
    """Any metric Decimal that NUMERIC(38,12) cannot preserve must reject."""
    with pytest.raises(ValidationError, match=r"finite|NUMERIC\(38,12\)"):
        _operand(value=value)


@pytest.mark.parametrize(
    ("operation", "operands", "top_k", "message"),
    [
        (MetricOperation.RATIO, (_operand(), _operand()), None, "numerator and denominator"),
        (
            MetricOperation.PERCENT_CHANGE,
            (_operand(role=MetricOperandRole.BASELINE),),
            None,
            "baseline and current",
        ),
        (MetricOperation.TOP_K_SHARE, (_operand(),), 0, "positive top_k"),
    ],
)
def test_metric_request_rejects_invalid_roles_or_cardinality(
    operation: MetricOperation,
    operands: tuple[MetricOperand, ...],
    top_k: int | None,
    message: str,
) -> None:
    """Changing operation role rules must not accept an ambiguous calculation."""
    with pytest.raises(ValidationError, match=message):
        _request(operation=operation, operands=operands, top_k=top_k)


def test_metric_request_rejects_result_scope_mismatch() -> None:
    """A result cannot silently relabel an operand with a different scope."""
    request = _request()
    with pytest.raises(ValidationError, match=r"result scope"):
        MetricRequest(**{**request.model_dump(), "result_window": "2026-Q4"})


def test_high_claim_requires_two_distinct_exact_evidence_refs() -> None:
    """HIGH confidence cannot be created from a single exact chunk."""
    with pytest.raises(
        ValidationError, match=r"HIGH confidence requires at least two exact evidence"
    ):
        ProposedClaim(
            **{
                **_claim(
                    evidence_refs=(
                        ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                    )
                ).model_dump(),
                "confidence_level": ConfidenceLevel.HIGH,
            }
        )


def test_calculation_claim_must_reference_one_same_output_metric_request() -> None:
    """A calculation claim cannot point to an unrelated metric request ID."""
    task_id, source_id, chunk_id = uuid4(), uuid4(), uuid4()
    request = _request_for_output(
        task_id=task_id,
        subquestion_id=uuid4(),
        operand=_operand(source_id=source_id, chunk_id=chunk_id),
    )
    calculation = ProposedClaim(
        **{
            **_claim(
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=chunk_id, relation=EvidenceRelation.SUPPORTS),
                )
            ).model_dump(),
            "claim_type": ClaimType.CALCULATION,
            "metric_request_id": uuid4(),
        }
    )
    with pytest.raises(ValidationError, match=r"same output metric_request"):
        WorkerOutput(
            worker_run_id=uuid4(),
            task_id=task_id,
            subquestion_id=request.subquestion_id,
            observations=(_observation(task_id=task_id, source_id=source_id, chunk_id=chunk_id),),
            metric_requests=(request,),
            proposed_claims=(calculation,),
            missing_evidence=(),
            contradictions=(),
            stop_reason="evidence_sufficient",
        )


def test_non_calculation_claim_cannot_bind_metric_request() -> None:
    """Only a calculation Claim may own a canonical metric request edge."""
    request = _request()
    evidence_ref = ProposedEvidenceRef(
        chunk_id=request.operands[0].chunk_id,
        relation=EvidenceRelation.SUPPORTS,
    )

    with pytest.raises(ValidationError, match=r"only calculation|metric_request_id"):
        ProposedClaim(
            **{
                **_claim(evidence_refs=(evidence_ref,)).model_dump(),
                "claim_type": ClaimType.FACT,
                "metric_request_id": request.metric_request_id,
            }
        )


def test_logical_material_and_request_have_order_independent_canonical_json_and_hash() -> None:
    """Permuting semantically unordered materials and operands cannot alter replay identity."""
    source_a, source_b, chunk_a, chunk_b = uuid4(), uuid4(), uuid4(), uuid4()
    material_a = WorkerEvidenceMaterial(
        source_id=source_a,
        root_source_id=uuid4(),
        source_revision_id=uuid4(),
        chunk_id=chunk_a,
        resource_id=None,
        source_locator="fixture://a",
        content_text="A",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )
    material_b = WorkerEvidenceMaterial(
        source_id=source_b,
        root_source_id=uuid4(),
        source_revision_id=uuid4(),
        chunk_id=chunk_b,
        resource_id=None,
        source_locator="fixture://b",
        content_text="B",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )
    operands = (
        _operand(source_id=source_a, chunk_id=chunk_a),
        _operand(source_id=source_b, chunk_id=chunk_b),
    )
    request_a = _request(operands=operands)
    request_b = MetricRequest(**{**request_a.model_dump(), "operands": tuple(reversed(operands))})

    assert canonical_worker_contract_json(
        (material_a, material_b), request_a
    ) == canonical_worker_contract_json((material_b, material_a), request_b)
    assert canonical_worker_contract_hash(
        (material_a, material_b), request_a
    ) == canonical_worker_contract_hash((material_b, material_a), request_b)


def _request_for_output(
    *, task_id: UUID, subquestion_id: UUID, operand: MetricOperand
) -> MetricRequest:
    return MetricRequest(
        **{
            **_request(operands=(operand,)).model_dump(),
            "task_id": task_id,
            "subquestion_id": subquestion_id,
        }
    )


def test_worker_output_rejects_metric_operand_without_authoritative_observation_pair() -> None:
    """Changing metric provenance must reject before a batch can be accepted."""
    task_id, subquestion_id = uuid4(), uuid4()
    observation = _observation(task_id=task_id, source_id=uuid4(), chunk_id=uuid4())
    request = _request_for_output(
        task_id=task_id,
        subquestion_id=subquestion_id,
        operand=_operand(),
    )

    with pytest.raises(ValidationError, match=r"metric operand source/chunk"):
        WorkerOutput(
            worker_run_id=uuid4(),
            task_id=task_id,
            subquestion_id=subquestion_id,
            observations=(observation,),
            metric_requests=(request,),
            proposed_claims=(),
            missing_evidence=(),
            contradictions=(),
            stop_reason="evidence_sufficient",
        )


def test_worker_output_rejects_metric_operand_with_conflicting_source_for_known_chunk() -> None:
    """A known chunk ID cannot be rebound to another source ID in a metric."""
    task_id, subquestion_id, chunk_id = uuid4(), uuid4(), uuid4()
    observation = _observation(task_id=task_id, source_id=uuid4(), chunk_id=chunk_id)
    request = _request_for_output(
        task_id=task_id,
        subquestion_id=subquestion_id,
        operand=_operand(source_id=uuid4(), chunk_id=chunk_id),
    )

    with pytest.raises(ValidationError, match=r"metric operand source/chunk"):
        WorkerOutput(
            worker_run_id=uuid4(),
            task_id=task_id,
            subquestion_id=subquestion_id,
            observations=(observation,),
            metric_requests=(request,),
            proposed_claims=(),
            missing_evidence=(),
            contradictions=(),
            stop_reason="evidence_sufficient",
        )


def test_canonical_helper_rejects_operand_without_supplied_material() -> None:
    """A canonical hash cannot be calculated for unbound metric provenance."""
    request = _request()

    with pytest.raises(ValueError, match=r"metric operand source/chunk"):
        canonical_worker_contract_json((), request)


def test_metric_operand_accepts_full_numeric_38_12_range_without_ambient_precision() -> None:
    """The NUMERIC(38,12) maximum must not depend on Decimal's ambient precision."""
    operand = _operand(value=Decimal("99999999999999999999999999.123456789012"))

    assert operand.value == Decimal("99999999999999999999999999.123456789012")


@pytest.mark.parametrize(
    "value",
    [
        Decimal("999999999999999999999999999.123456789012"),
        Decimal("1.0000000000001"),
        Decimal("Infinity"),
    ],
)
def test_metric_operand_rejects_values_outside_numeric_38_12(value: Decimal) -> None:
    """Precision, scale, and finite checks are all part of the metric boundary."""
    with pytest.raises(ValidationError, match=r"NUMERIC\(38,12\)|finite"):
        _operand(value=value)


def test_repeated_value_operand_pair_is_allowed_only_with_distinct_operand_ids() -> None:
    """Repeated VALUE semantics allow provenance reuse but never duplicate operand identity."""
    source_id, chunk_id = uuid4(), uuid4()
    first = _operand(source_id=source_id, chunk_id=chunk_id)
    repeated = _operand(source_id=source_id, chunk_id=chunk_id)

    assert _request(operands=(first, repeated)).operands == (first, repeated)

    duplicate_id = MetricOperand(**{**repeated.model_dump(), "operand_id": first.operand_id})
    with pytest.raises(ValidationError, match=r"operand_id"):
        _request(operands=(first, duplicate_id))


def test_worker_output_rejects_duplicate_metric_request_id_without_calculation_claim() -> None:
    """Duplicate request IDs are invalid even if no claim exposes the ambiguity yet."""
    task_id, subquestion_id, source_id, chunk_id = uuid4(), uuid4(), uuid4(), uuid4()
    observation = _observation(task_id=task_id, source_id=source_id, chunk_id=chunk_id)
    request = _request_for_output(
        task_id=task_id,
        subquestion_id=subquestion_id,
        operand=_operand(source_id=source_id, chunk_id=chunk_id),
    )
    duplicate = MetricRequest(**request.model_dump())

    with pytest.raises(ValidationError, match=r"duplicate metric_request_id"):
        WorkerOutput(
            worker_run_id=uuid4(),
            task_id=task_id,
            subquestion_id=subquestion_id,
            observations=(observation,),
            metric_requests=(request, duplicate),
            proposed_claims=(),
            missing_evidence=(),
            contradictions=(),
            stop_reason="evidence_sufficient",
        )


def test_valid_calculation_claim_references_one_bound_metric_request() -> None:
    """An exact observation, operand, and calculation claim form one valid output."""
    task_id, subquestion_id, source_id, chunk_id = uuid4(), uuid4(), uuid4(), uuid4()
    observation = _observation(task_id=task_id, source_id=source_id, chunk_id=chunk_id)
    request = _request_for_output(
        task_id=task_id,
        subquestion_id=subquestion_id,
        operand=_operand(source_id=source_id, chunk_id=chunk_id),
    )
    calculation = ProposedClaim(
        **{
            **_claim(
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=chunk_id, relation=EvidenceRelation.SUPPORTS),
                )
            ).model_dump(),
            "claim_type": ClaimType.CALCULATION,
            "metric_request_id": request.metric_request_id,
        }
    )

    output = WorkerOutput(
        worker_run_id=uuid4(),
        task_id=task_id,
        subquestion_id=subquestion_id,
        observations=(observation,),
        metric_requests=(request,),
        proposed_claims=(calculation,),
        missing_evidence=(),
        contradictions=(),
        stop_reason="evidence_sufficient",
    )

    assert output.proposed_claims == (calculation,)


def test_worker_output_rejects_two_calculation_claims_sharing_one_request() -> None:
    """One request may bind exactly one deterministic calculation Claim."""
    task_id, subquestion_id, source_id, chunk_id = uuid4(), uuid4(), uuid4(), uuid4()
    observation = _observation(task_id=task_id, source_id=source_id, chunk_id=chunk_id)
    request = _request_for_output(
        task_id=task_id,
        subquestion_id=subquestion_id,
        operand=_operand(source_id=source_id, chunk_id=chunk_id),
    )
    claim = ProposedClaim(
        **{
            **_claim(
                evidence_refs=(
                    ProposedEvidenceRef(
                        chunk_id=chunk_id,
                        relation=EvidenceRelation.SUPPORTS,
                    ),
                )
            ).model_dump(),
            "claim_type": ClaimType.CALCULATION,
            "metric_request_id": request.metric_request_id,
        }
    )
    duplicate = ProposedClaim(
        **{
            **claim.model_dump(),
            "statement": "A second calculation cannot claim the same request.",
        }
    )

    with pytest.raises(ValidationError, match=r"one calculation Claim|shared metric request"):
        WorkerOutput(
            worker_run_id=uuid4(),
            task_id=task_id,
            subquestion_id=subquestion_id,
            observations=(observation,),
            metric_requests=(request,),
            proposed_claims=(claim, duplicate),
            missing_evidence=(),
            contradictions=(),
            stop_reason="evidence_sufficient",
        )


def test_canonical_hash_normalizes_decimal_and_rejects_duplicate_material_identity() -> None:
    """Equivalent Decimal spellings hash alike and ambiguous material identity fails closed."""
    source_id, chunk_id = uuid4(), uuid4()
    material = WorkerEvidenceMaterial(
        source_id=source_id,
        root_source_id=uuid4(),
        source_revision_id=uuid4(),
        chunk_id=chunk_id,
        resource_id=None,
        source_locator="fixture://a",
        content_text="A",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )
    one = _request(operands=(_operand(source_id=source_id, chunk_id=chunk_id, value=Decimal("1")),))
    one_point_zero = MetricRequest(
        **{
            **one.model_dump(),
            "operands": (
                MetricOperand(**{**one.operands[0].model_dump(), "value": Decimal("1.0")}),
            ),
        }
    )

    assert canonical_worker_contract_hash((material,), one) == canonical_worker_contract_hash(
        (material,), one_point_zero
    )

    conflicting = WorkerEvidenceMaterial(
        **{**material.model_dump(), "content_text": "conflicting payload"}
    )
    for materials in ((material, conflicting), (conflicting, material)):
        with pytest.raises(ValueError, match=r"duplicate material source/chunk"):
            canonical_worker_contract_json(materials, one)


def test_metric_operand_accepts_trailing_zero_scale_and_rejects_27_integer_digits() -> None:
    """Storage precision is based on normalized Decimal significance, not input spelling."""
    trailing_zero_value = Decimal("1.2300000000000")
    maximum_value = Decimal("99999999999999999999999999.123456789012")

    assert _operand(value=trailing_zero_value).value == trailing_zero_value
    assert _operand(value=maximum_value).value == maximum_value

    with pytest.raises(ValidationError, match=r"NUMERIC\(38,12\)"):
        _operand(value=Decimal("999999999999999999999999999"))


def test_worker_output_rejects_same_chunk_id_bound_to_multiple_sources() -> None:
    """A batch cannot assign one exact chunk UUID to two distinct sources."""
    task_id, subquestion_id, chunk_id = uuid4(), uuid4(), uuid4()
    observations = (
        _observation(task_id=task_id, source_id=uuid4(), chunk_id=chunk_id),
        _observation(task_id=task_id, source_id=uuid4(), chunk_id=chunk_id),
    )

    with pytest.raises(ValidationError, match=r"duplicate observation chunk_id"):
        WorkerOutput(
            worker_run_id=uuid4(),
            task_id=task_id,
            subquestion_id=subquestion_id,
            observations=observations,
            metric_requests=(),
            proposed_claims=(),
            missing_evidence=(),
            contradictions=(),
            stop_reason="evidence_sufficient",
        )


def test_canonical_helper_rejects_same_chunk_id_bound_to_multiple_sources() -> None:
    """Material ordering cannot conceal conflicting source binding for one chunk UUID."""
    chunk_id = uuid4()
    first = WorkerEvidenceMaterial(
        source_id=uuid4(),
        root_source_id=uuid4(),
        source_revision_id=uuid4(),
        chunk_id=chunk_id,
        resource_id=None,
        source_locator="fixture://first",
        content_text="first",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )
    second = WorkerEvidenceMaterial(
        source_id=uuid4(),
        root_source_id=uuid4(),
        source_revision_id=uuid4(),
        chunk_id=chunk_id,
        resource_id=None,
        source_locator="fixture://second",
        content_text="second",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )
    request = _request(operands=(_operand(source_id=first.source_id, chunk_id=chunk_id),))

    with pytest.raises(ValueError, match=r"duplicate material chunk_id"):
        canonical_worker_contract_json((first, second), request)


# ---------------------------------------------------------------------------
# T7 canonical world: drafts carry metric-request and contradiction coordinates
# ---------------------------------------------------------------------------


def _project_material(*, source_id: UUID, chunk_id: UUID) -> WorkerEvidenceMaterial:
    return WorkerEvidenceMaterial(
        source_id=source_id,
        root_source_id=source_id,
        source_revision_id=uuid4(),
        chunk_id=chunk_id,
        resource_id=uuid4(),
        source_locator="fixture://project/material",
        content_text="Exact projection material.",
        event_time=None,
        captured_at=datetime(2026, 8, 10, 12, tzinfo=UTC),
    )


def _projection_case() -> tuple[
    WorkerInput,
    WorkerRunContext,
    tuple[WorkerEvidenceMaterial, ...],
    UUID,
    dict[str, object],
]:
    context = _context()
    material_a = _project_material(source_id=uuid4(), chunk_id=uuid4())
    material_b = _project_material(source_id=uuid4(), chunk_id=uuid4())
    definition_id = uuid4()
    external_claim_id = uuid4()
    window = f"{context.time_start.date()}/{context.time_end.date()}"
    input_ = WorkerInput(
        task_id=uuid4(),
        subquestion_id=uuid4(),
        objective="Project the exact channel radar metric draft.",
        allowed_source_ids=(material_a.source_id, material_b.source_id),
        source_budget=2,
        model_budget=ModelBudget(
            max_input_tokens=512,
            max_output_tokens=256,
            max_cost_usd=Decimal("0.25"),
            max_wall_seconds=30,
        ),
        required_output_claim_types=("calculation", "fact"),
    )
    draft_payload: dict[str, object] = {
        "channel_signal_kind": "rhythm",
        "observations": [
            {"chunk_id": str(material_a.chunk_id), "statement": "Primary exact fact."},
            {"chunk_id": str(material_b.chunk_id), "statement": "Corroborating exact fact."},
        ],
        "proposed_claims": [
            {
                "claim_type": "calculation",
                "statement": "The exact deterministic total is one.",
                "confidence_level": "high",
                "evidence_chunk_ids": [str(material_a.chunk_id), str(material_b.chunk_id)],
                "referenced_prior_claim_ids": [],
                "worker_note": "Exact metric coordinates.",
                "semantics": {"kind": "rhythm", "window": "2026-Q2"},
            },
            {
                "claim_type": "fact",
                "statement": "The primary source contains one exact event.",
                "confidence_level": "medium",
                "evidence_chunk_ids": [str(material_a.chunk_id)],
                "referenced_prior_claim_ids": [],
                "worker_note": "Exact fact coordinates.",
                "semantics": {"kind": "rhythm", "window": "2026-Q2"},
            },
        ],
        "metric_requests": [
            {
                "metric_definition_id": str(definition_id),
                "operation": "sum",
                "operands": [
                    {
                        "chunk_id": str(material_a.chunk_id),
                        "source_id": str(material_a.source_id),
                        "value": "1.000000000000",
                        "role": "value",
                    }
                ],
                "result_unit": "USD",
                "result_grain": "en-US",
                "result_window": window,
                "timezone": "UTC",
                "calculation_claim_ordinal": 0,
            }
        ],
        "contradictions": [
            {
                "dimension": "order_count",
                "detail": "The older Claim records a conflicting count.",
                "claim_a_ordinal": 1,
                "claim_b_id": str(external_claim_id),
            }
        ],
        "missing_evidence": [
            {
                "description": "A third independent source is unavailable.",
                "caused_by": "fixture_source_unavailable",
            }
        ],
    }
    return input_, context, (material_a, material_b), external_claim_id, draft_payload


def _channel_radar_metric_draft(
    overrides: dict[str, object] | None = None,
) -> dict[str, object]:
    _, _, _, _, payload = _projection_case()
    if overrides is None:
        return payload
    mutated = json.loads(json.dumps(payload))
    for key, value in overrides.items():
        mutated[key] = value
    return mutated


def test_channel_radar_draft_projector_produces_canonical_metric_request_and_contradiction() -> (
    None
):
    """Draft metric/contradiction coordinates project into canonical output members."""
    input_, context, materials, external_claim_id, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(payload)
    projector = WorkerOutputProjector.for_work_kind("channel_radar")

    output = projector.project(
        worker_input=input_,
        context=context,
        materials=materials,
        prior_claims=(),
        draft=draft,
    )
    assert output == projector.project(
        worker_input=input_,
        context=context,
        materials=materials,
        prior_claims=(),
        draft=draft,
    )

    window = f"{context.time_start.date()}/{context.time_end.date()}"
    request = output.metric_requests[0]
    definition_id = UUID(str(payload["metric_requests"][0]["metric_definition_id"]))
    assert request.metric_definition_id == definition_id
    assert request.task_id == input_.task_id
    assert request.subquestion_id == input_.subquestion_id
    assert request.operation is MetricOperation.SUM
    assert request.top_k is None
    assert (
        request.result_unit,
        request.result_grain,
        request.result_window,
        request.timezone,
    ) == (context.market_currency, context.market_locale, window, context.market_timezone)
    operand = request.operands[0]
    material_a = materials[0]
    assert (operand.source_id, operand.chunk_id) == (material_a.source_id, material_a.chunk_id)
    assert operand.value == Decimal("1.000000000000")
    assert operand.role is MetricOperandRole.VALUE
    assert (
        operand.unit,
        operand.grain,
        operand.window,
        operand.timezone,
    ) == (context.market_currency, context.market_locale, window, context.market_timezone)

    calculation_claim_id = _derive_output_id(
        context.worker_run_id,
        output_class="claim",
        ordinal=0,
        logical_value=output.proposed_claims[0].model_dump(mode="python"),
    )
    assert output.proposed_claims[0].claim_type is ClaimType.CALCULATION
    assert output.proposed_claims[0].metric_request_id == request.metric_request_id
    assert request.claim_id == calculation_claim_id
    assert output.proposed_claims[1].metric_request_id is None

    contradiction = output.contradictions[0]
    fact_claim_id = _derive_output_id(
        context.worker_run_id,
        output_class="claim",
        ordinal=1,
        logical_value=output.proposed_claims[1].model_dump(mode="python"),
    )
    assert contradiction.tenant_key == context.tenant_key
    assert contradiction.task_id == input_.task_id
    assert contradiction.subquestion_id == input_.subquestion_id
    assert contradiction.claim_id_a == fact_claim_id
    assert contradiction.claim_id_b == external_claim_id
    assert contradiction.dimension == "order_count"
    assert contradiction.detail == "The older Claim records a conflicting count."

    entry = WorkerOutputLedgerEntry(
        tenant_key=context.tenant_key,
        task_id=input_.task_id,
        worker_run_id=context.worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=frozenset({material.source_id for material in materials}),
    )
    plan = _build_write_plan(entry)
    assert dict(plan.request_claim_ids)[request.metric_request_id] == plan.claim_ids[0]
    assert contradiction.claim_id_a == plan.claim_ids[1]


def test_metric_coordinate_draft_round_trips_canonical_typed_json() -> None:
    """The typed draft JSON with metric coordinates is byte-exact across re-canonicalization."""
    payload = _projection_case()[4]
    draft = ChannelRadarDraft.model_validate(payload)

    typed = canonical_typed_model_output(
        draft,
        schema_version="m1a-channel-radar-draft-v1",
    )
    reparsed = ChannelRadarDraft.model_validate_json(json.dumps(typed.output_payload))

    assert (
        canonical_typed_model_output(
            reparsed,
            schema_version="m1a-channel-radar-draft-v1",
        )
        == typed
    )


def test_projection_rejects_metric_operand_chunk_outside_observations() -> None:
    """A metric operand must cite a chunk the draft actually observed."""
    input_, context, materials, _, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "metric_requests": [
                    {
                        **payload["metric_requests"][0],  # type: ignore[index]
                        "operands": [
                            {
                                "chunk_id": str(uuid4()),
                                "source_id": str(materials[0].source_id),
                                "value": "1.000000000000",
                                "role": "value",
                            }
                        ],
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_metric_operand_source_conflicting_with_observation() -> None:
    """A known chunk cannot be rebound to an unobserved source in a metric operand."""
    input_, context, materials, _, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "metric_requests": [
                    {
                        **payload["metric_requests"][0],  # type: ignore[index]
                        "operands": [
                            {
                                "chunk_id": str(materials[0].chunk_id),
                                "source_id": str(uuid4()),
                                "value": "1.000000000000",
                                "role": "value",
                            }
                        ],
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_request_scope_inconsistent_with_context() -> None:
    """The draft cannot relabel the trusted execution context scope."""
    input_, context, materials, _, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "metric_requests": [
                    {
                        **payload["metric_requests"][0],  # type: ignore[index]
                        "result_window": "P30D",
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_non_exact_operand_decimal() -> None:
    """Operands that NUMERIC(38,12) cannot represent must reject at projection."""
    input_, context, materials, _, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "metric_requests": [
                    {
                        **payload["metric_requests"][0],  # type: ignore[index]
                        "operands": [
                            {
                                "chunk_id": str(materials[0].chunk_id),
                                "source_id": str(materials[0].source_id),
                                "value": "1.0000000000001",
                                "role": "value",
                            }
                        ],
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_operand_roles_invalid_for_operation() -> None:
    """Role/cardinality semantics stay canonical: ratio needs numerator and denominator."""
    input_, context, materials, _, payload = _projection_case()
    base_request = payload["metric_requests"][0]  # type: ignore[index]
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "metric_requests": [
                    {
                        **base_request,
                        "operation": "ratio",
                        "operands": [
                            {
                                "chunk_id": str(materials[0].chunk_id),
                                "source_id": str(materials[0].source_id),
                                "value": "1.000000000000",
                                "role": "value",
                            },
                            {
                                "chunk_id": str(materials[1].chunk_id),
                                "source_id": str(materials[1].source_id),
                                "value": "2.000000000000",
                                "role": "value",
                            },
                        ],
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_contradiction_ordinal_out_of_range() -> None:
    """A contradiction cannot reference a draft claim ordinal that does not exist."""
    input_, context, materials, external_claim_id, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "contradictions": [
                    {
                        **payload["contradictions"][0],  # type: ignore[index]
                        "claim_a_ordinal": 5,
                    }
                ]
            }
        )
    )
    del external_claim_id

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_contradiction_referencing_same_claim_twice() -> None:
    """Both sides of one contradiction must resolve to distinct claims."""
    input_, context, materials, _, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "contradictions": [
                    {
                        **payload["contradictions"][0],  # type: ignore[index]
                        "claim_a_ordinal": 0,
                        "claim_b_ordinal": 0,
                        "claim_b_id": None,
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_draft_contradiction_rejects_empty_detail() -> None:
    """The draft contract requires an explicit non-empty contradiction detail."""
    payload = _channel_radar_metric_draft(
        {
            "contradictions": [
                {
                    "dimension": "order_count",
                    "detail": "",
                    "claim_a_ordinal": 1,
                    "claim_b_id": str(uuid4()),
                }
            ]
        }
    )

    with pytest.raises(ValidationError, match=r"detail\n\s+String should have at least"):
        ChannelRadarDraft.model_validate(payload)


def test_draft_contradiction_rejects_unknown_dimension() -> None:
    """An empty or whitespace dimension is not a contradiction coordinate."""
    payload = _channel_radar_metric_draft(
        {
            "contradictions": [
                {
                    "dimension": "   ",
                    "detail": "The prior Claim conflicts.",
                    "claim_a_ordinal": 1,
                    "claim_b_id": str(uuid4()),
                }
            ]
        }
    )

    with pytest.raises(ValidationError, match=r"dimension\n\s+String should have at least"):
        ChannelRadarDraft.model_validate(payload)


def test_projection_rejects_metric_request_bound_to_non_calculation_claim() -> None:
    """A non-null metric link must resolve to exactly one calculation Claim."""
    input_, context, materials, _, payload = _projection_case()
    draft = ChannelRadarDraft.model_validate(
        _channel_radar_metric_draft(
            {
                "metric_requests": [
                    {
                        **payload["metric_requests"][0],  # type: ignore[index]
                        "calculation_claim_ordinal": 1,
                    }
                ]
            }
        )
    )

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )


def test_projection_rejects_calculation_claim_without_metric_request() -> None:
    """A calculation draft claim needs a metric request to bind its derived link."""
    input_, context, materials, _, _ = _projection_case()
    draft = ChannelRadarDraft.model_validate(_channel_radar_metric_draft({"metric_requests": []}))

    with pytest.raises(WorkerDraftError):
        WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=input_,
            context=context,
            materials=materials,
            prior_claims=(),
            draft=draft,
        )

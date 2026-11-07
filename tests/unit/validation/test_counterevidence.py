from __future__ import annotations

import json
from typing import Protocol
from uuid import UUID, uuid4

import pytest

import app.validation.counterevidence as counterevidence_module
from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
    CounterevidenceCategory,
    CounterevidenceRecord,
    ValidationState,
)
from app.validation.counterevidence import (
    CounterevidenceDisposition,
    CounterevidenceFindingCode,
    CounterevidenceValidator,
    validate_counterevidence,
)
from app.validation.numeric_tokens import (
    NumericGroundingResult,
    verify_numeric_grounding,
)


def _claim(*, claim_id: UUID | None = None) -> ClaimRecord:
    return ClaimRecord(
        claim_id=claim_id or uuid4(),
        task_id=uuid4(),
        claim_type=ClaimType.FACT,
        statement="A persisted claim under validation.",
        subject_entity_ids=[uuid4()],
        metric_definition_id=None,
        event_time_start=None,
        event_time_end=None,
        valid_until=None,
        confidence_level=ConfidenceLevel.MEDIUM,
        validation_state=ValidationState.DRAFT,
        created_by_worker="unit-test",
        model_run_id=uuid4(),
    )


def _payload(
    *,
    case_id: str,
    finding_code: CounterevidenceFindingCode,
    required_fields: dict[str, str],
) -> str:
    return json.dumps(
        {
            "case_id": case_id,
            "finding_code": finding_code.value,
            "disposition": "contested",
            "reason_code": f"{case_id}_reason",
            "epistemic_limitation": f"{case_id}_limitation",
            "required_fields": required_fields,
        }
    )


def _record(
    *,
    claim: ClaimRecord,
    evidence_reference: str,
    target_claim_id: UUID | None = None,
    validate_contract: bool = True,
) -> CounterevidenceRecord:
    values = {
        "counterevidence_id": uuid4(),
        "task_id": claim.task_id,
        "target_claim_id": target_claim_id or claim.claim_id,
        "category": CounterevidenceCategory.ALTERNATIVE_EXPLANATION,
        "description": "Typed counterevidence observation.",
        "severity": "high",
        "evidence_reference": evidence_reference,
        "evidence_chunk_ids": (),
    }
    if validate_contract:
        return CounterevidenceRecord(**values)
    return CounterevidenceRecord.model_construct(**values)


def test_counterevidence_validator_is_a_protocol() -> None:
    assert Protocol in CounterevidenceValidator.__mro__


def test_observation_must_target_exact_persisted_claim() -> None:
    claim = _claim()
    observation = _record(
        claim=claim,
        target_claim_id=uuid4(),
        evidence_reference=_payload(
            case_id="target-mismatch",
            finding_code=CounterevidenceFindingCode.COVERAGE_GAP,
            required_fields={"covered_count": "193", "total_count": "364"},
        ),
        validate_contract=False,
    )

    with pytest.raises(ValueError, match="does not target the claim"):
        validate_counterevidence(target_claim=claim, observations=(observation,))


def test_required_fields_fail_closed_before_disposition() -> None:
    claim = _claim()
    observation = _record(
        claim=claim,
        evidence_reference=_payload(
            case_id="missing-numeric-evidence",
            finding_code=CounterevidenceFindingCode.NUMERIC_CONFLICT,
            required_fields={"claim_numeric_text": "381 posts in the 2026 window"},
        ),
        validate_contract=False,
    )

    with pytest.raises(ValueError, match="missing required counterevidence fields"):
        validate_counterevidence(target_claim=claim, observations=(observation,))


def test_three_value_window_conflict_uses_canonical_numeric_grounding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim = _claim()
    claim_numeric_text = "The 2026 reporting window contains 381 posts."
    evidence_numeric_quotes = (
        "The official 2026 reporting window contains 245 posts.",
        "A separate 2025 reporting window contains 261 posts.",
    )
    calls: list[tuple[str, tuple[str, ...]]] = []

    def canonical_spy(
        sentence: str,
        evidence_quotes: tuple[str, ...],
    ) -> NumericGroundingResult:
        calls.append((sentence, evidence_quotes))
        return verify_numeric_grounding(sentence, evidence_quotes)

    monkeypatch.setattr(
        counterevidence_module,
        "verify_numeric_grounding",
        canonical_spy,
        raising=False,
    )
    observation = _record(
        claim=claim,
        evidence_reference=_payload(
            case_id="numeric-three-value-window",
            finding_code=CounterevidenceFindingCode.NUMERIC_CONFLICT,
            required_fields={
                "claim_numeric_text": claim_numeric_text,
                "evidence_numeric_quotes": json.dumps(evidence_numeric_quotes),
            },
        ),
    )

    findings = validate_counterevidence(target_claim=claim, observations=(observation,))

    assert findings[0].finding_code is CounterevidenceFindingCode.NUMERIC_CONFLICT
    assert findings[0].disposition is CounterevidenceDisposition.CONTESTED
    assert findings[0].reason_code == "numeric_window_conflict"
    assert calls
    assert all(call == (claim_numeric_text, evidence_numeric_quotes) for call in calls)


@pytest.mark.parametrize(
    ("case_id", "finding_code", "required_fields", "disposition", "reason_code"),
    [
        (
            "coverage-gap",
            CounterevidenceFindingCode.COVERAGE_GAP,
            {"covered_count": "193", "total_count": "364"},
            CounterevidenceDisposition.CONTESTED,
            "coverage_gap",
        ),
        (
            "metric-semantic-drift",
            CounterevidenceFindingCode.METRIC_SEMANTIC_DRIFT,
            {"metric_from_claim": "deduplicated_reach", "metric_from_evidence": "follower_sum"},
            CounterevidenceDisposition.REJECTED,
            "metric_semantic_drift",
        ),
        (
            "missing-attribution",
            CounterevidenceFindingCode.MISSING_ATTRIBUTION,
            {"parent_scope": "parent_brand", "claim_scope": "sub_brand"},
            CounterevidenceDisposition.CONTESTED,
            "missing_attribution",
        ),
        (
            "outcome-gap",
            CounterevidenceFindingCode.OUTCOME_GAP,
            {"missing_metrics": "conversion,CAC,incremental_revenue,LTV"},
            CounterevidenceDisposition.INSUFFICIENT,
            "missing_outcomes",
        ),
    ],
)
def test_functional_counterevidence_paths_emit_typed_findings(
    case_id: str,
    finding_code: CounterevidenceFindingCode,
    required_fields: dict[str, str],
    disposition: CounterevidenceDisposition,
    reason_code: str,
) -> None:
    claim = _claim()
    observation = _record(
        claim=claim,
        evidence_reference=_payload(
            case_id=case_id,
            finding_code=finding_code,
            required_fields=required_fields,
        ),
    )

    findings = validate_counterevidence(target_claim=claim, observations=(observation,))

    assert [finding.case_id for finding in findings] == [case_id]
    assert findings[0].claim_id == claim.claim_id
    assert findings[0].finding_code is finding_code
    assert findings[0].disposition is disposition
    assert findings[0].reason_code == reason_code


def test_supporting_evidence_absence_flags_causal_overreach() -> None:
    claim = _claim()
    observation = _record(
        claim=claim,
        evidence_reference=_payload(
            case_id="causal-support-absent",
            finding_code=CounterevidenceFindingCode.CAUSAL_OVERREACH,
            required_fields={"supporting_evidence_count": "0"},
        ),
    )

    findings = validate_counterevidence(target_claim=claim, observations=(observation,))

    assert findings[0].finding_code is CounterevidenceFindingCode.CAUSAL_OVERREACH
    assert findings[0].disposition is CounterevidenceDisposition.LOW
    assert findings[0].reason_code == "unsupported_causal_conclusion"


@pytest.mark.parametrize(
    ("finding_code", "required_fields"),
    [
        (
            CounterevidenceFindingCode.NUMERIC_CONFLICT,
            {"reported_count": "381", "evidence_count": "245"},
        ),
        (
            CounterevidenceFindingCode.CAUSAL_OVERREACH,
            {"support_count": "1"},
        ),
    ],
)
def test_legacy_worker_payload_fields_remain_compatible(
    finding_code: CounterevidenceFindingCode,
    required_fields: dict[str, str],
) -> None:
    claim = _claim()
    observation = _record(
        claim=claim,
        evidence_reference=_payload(
            case_id=f"legacy-{finding_code.value}",
            finding_code=finding_code,
            required_fields=required_fields,
        ),
    )

    findings = validate_counterevidence(target_claim=claim, observations=(observation,))

    assert findings[0].finding_code is finding_code

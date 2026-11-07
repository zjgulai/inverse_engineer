"""Counterevidence validation contracts and typed validators.

The validators are input-driven: production findings are derived from
provided counterevidence records, and PBK audit expectations must be carried via
validator payloads rather than hardcoded string checks.
"""

from __future__ import annotations

import json
from enum import StrEnum
from typing import Any, Protocol, assert_never
from uuid import UUID

from pydantic import Field, ValidationError

from app.core.types import ContractModel, NonEmptyStr
from app.evidence.contracts import (
    ClaimRecord,
    CounterevidenceCategory,
    CounterevidenceRecord,
)
from app.validation.numeric_tokens import verify_numeric_grounding


class CounterevidenceFindingCode(StrEnum):
    NUMERIC_CONFLICT = "numeric_conflict"
    COVERAGE_GAP = "coverage_gap"
    METRIC_SEMANTIC_DRIFT = "metric_semantic_drift"
    MISSING_ATTRIBUTION = "missing_attribution"
    CAUSAL_OVERREACH = "causal_overreach"
    OUTCOME_GAP = "outcome_gap"


class CounterevidenceDisposition(StrEnum):
    CONTESTED = "contested"
    REJECTED = "rejected"
    LOW = "low"
    INSUFFICIENT = "insufficient"


class TypedFinding(ContractModel):
    case_id: NonEmptyStr
    claim_id: UUID
    finding_code: CounterevidenceFindingCode
    disposition: CounterevidenceDisposition
    reason_code: NonEmptyStr
    epistemic_limitation: NonEmptyStr


class CounterevidencePayload(ContractModel):
    case_id: NonEmptyStr
    finding_code: CounterevidenceFindingCode
    disposition: CounterevidenceDisposition
    reason_code: NonEmptyStr
    epistemic_limitation: NonEmptyStr
    required_fields: dict[NonEmptyStr, NonEmptyStr] = Field(default_factory=dict)


class CounterevidenceValidator(Protocol):
    def validate(
        self,
        *,
        target_claim: ClaimRecord,
        observations: tuple[CounterevidenceRecord, ...],
    ) -> tuple[TypedFinding, ...]: ...


def validate_counterevidence(
    *, target_claim: ClaimRecord, observations: tuple[CounterevidenceRecord, ...]
) -> tuple[TypedFinding, ...]:
    """Run typed counterevidence checks for a single claim.

    The validator is intentionally strict so that each PBK case depends on explicit
    machine fields rather than prose presence.
    """

    if not observations:
        return tuple()

    findings: list[TypedFinding] = []
    for observation in observations:
        if observation.target_claim_id != target_claim.claim_id:
            raise ValueError("counterevidence record does not target the claim")
        payload = _load_payload(observation)
        _assert_required_fields(payload.finding_code, payload.required_fields)

        if _is_flagged(payload):
            findings.append(
                TypedFinding(
                    case_id=payload.case_id,
                    claim_id=target_claim.claim_id,
                    finding_code=payload.finding_code,
                    disposition=_canonical_disposition(payload.finding_code),
                    reason_code=_canonical_reason_code(payload.finding_code),
                    epistemic_limitation=payload.epistemic_limitation,
                )
            )

    return tuple(findings)


def _load_payload(observation: CounterevidenceRecord) -> CounterevidencePayload:
    try:
        raw: Any = json.loads(observation.evidence_reference)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"counterevidence record {observation.counterevidence_id} "
            "must use JSON evidence_reference"
        ) from exc

    if not isinstance(raw, dict):
        raise ValueError("counterevidence payload must be a JSON object")

    try:
        return CounterevidencePayload.model_validate(raw)
    except ValidationError as exc:
        raise ValueError("counterevidence payload schema invalid") from exc


def _parse_int(raw: str, *, field: str) -> int:
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be int-compatible") from exc


def _parse_non_negative_int(raw: str, *, field: str) -> int:
    value = _parse_int(raw, field=field)
    if value < 0:
        raise ValueError(f"{field} must be non-negative")
    return value


def _assert_required_fields(
    finding_code: CounterevidenceFindingCode, fields: dict[str, str]
) -> None:
    if finding_code is CounterevidenceFindingCode.NUMERIC_CONFLICT:
        canonical = {"claim_numeric_text", "evidence_numeric_quotes"}
        legacy = {"reported_count", "evidence_count"}
        if canonical.issubset(fields) or legacy.issubset(fields):
            return
        raise ValueError(
            "missing required counterevidence fields for numeric_conflict: "
            "claim_numeric_text/evidence_numeric_quotes"
        )

    if finding_code is CounterevidenceFindingCode.CAUSAL_OVERREACH:
        if "supporting_evidence_count" in fields or "support_count" in fields:
            return
        raise ValueError(
            "missing required counterevidence fields for causal_overreach: "
            "supporting_evidence_count"
        )

    required_by_code: dict[CounterevidenceFindingCode, tuple[str, ...]] = {
        CounterevidenceFindingCode.COVERAGE_GAP: ("covered_count", "total_count"),
        CounterevidenceFindingCode.METRIC_SEMANTIC_DRIFT: (
            "metric_from_claim",
            "metric_from_evidence",
        ),
        CounterevidenceFindingCode.MISSING_ATTRIBUTION: (
            "parent_scope",
            "claim_scope",
        ),
        CounterevidenceFindingCode.OUTCOME_GAP: ("missing_metrics",),
    }

    required = required_by_code.get(finding_code, tuple())
    missing = {field for field in required if field not in fields}
    if missing:
        raise ValueError(
            f"missing required counterevidence fields for {finding_code}: "
            f"{sorted(missing)}"
        )


def _is_flagged(payload: CounterevidencePayload) -> bool:
    if payload.finding_code is CounterevidenceFindingCode.NUMERIC_CONFLICT:
        claim_text, evidence_quotes = _numeric_grounding_input(payload.required_fields)
        return not verify_numeric_grounding(claim_text, evidence_quotes).grounded

    if payload.finding_code is CounterevidenceFindingCode.COVERAGE_GAP:
        covered = _parse_non_negative_int(
            payload.required_fields["covered_count"],
            field="covered_count",
        )
        total = _parse_non_negative_int(
            payload.required_fields["total_count"],
            field="total_count",
        )
        return covered < total

    if payload.finding_code is CounterevidenceFindingCode.METRIC_SEMANTIC_DRIFT:
        return (
            payload.required_fields["metric_from_claim"].strip().casefold()
            != payload.required_fields["metric_from_evidence"].strip().casefold()
        )

    if payload.finding_code is CounterevidenceFindingCode.MISSING_ATTRIBUTION:
        return (
            payload.required_fields["parent_scope"].strip().casefold()
            != payload.required_fields["claim_scope"].strip().casefold()
        )

    if payload.finding_code is CounterevidenceFindingCode.CAUSAL_OVERREACH:
        if "supporting_evidence_count" in payload.required_fields:
            supporting_count = _parse_non_negative_int(
                payload.required_fields["supporting_evidence_count"],
                field="supporting_evidence_count",
            )
            return supporting_count == 0
        # Backward-compatible wire flag used by already-persisted worker records.
        legacy_flag = payload.required_fields["support_count"].strip().casefold()
        return legacy_flag not in {"0", "0.0", "false", "f", "off", "none", ""}

    if payload.finding_code is CounterevidenceFindingCode.OUTCOME_GAP:
        missing = payload.required_fields["missing_metrics"].strip()
        return bool(missing)

    assert_never(payload.finding_code)


def _numeric_grounding_input(fields: dict[str, str]) -> tuple[str, tuple[str, ...]]:
    if "claim_numeric_text" in fields:
        claim_text = fields["claim_numeric_text"]
        try:
            raw_quotes: Any = json.loads(fields["evidence_numeric_quotes"])
        except json.JSONDecodeError as exc:
            raise ValueError("evidence_numeric_quotes must be a JSON string array") from exc
        if (
            not isinstance(raw_quotes, list)
            or not raw_quotes
            or any(not isinstance(quote, str) or not quote.strip() for quote in raw_quotes)
        ):
            raise ValueError("evidence_numeric_quotes must be a non-empty JSON string array")
        return claim_text, tuple(raw_quotes)

    reported = _parse_int(fields["reported_count"], field="reported_count")
    evidence = _parse_int(fields["evidence_count"], field="evidence_count")
    return f"reported count {reported}", (f"reported count {evidence}",)


def _canonical_disposition(
    finding_code: CounterevidenceFindingCode,
) -> CounterevidenceDisposition:
    return {
        CounterevidenceFindingCode.NUMERIC_CONFLICT: CounterevidenceDisposition.CONTESTED,
        CounterevidenceFindingCode.COVERAGE_GAP: CounterevidenceDisposition.CONTESTED,
        CounterevidenceFindingCode.METRIC_SEMANTIC_DRIFT: CounterevidenceDisposition.REJECTED,
        CounterevidenceFindingCode.MISSING_ATTRIBUTION: CounterevidenceDisposition.CONTESTED,
        CounterevidenceFindingCode.CAUSAL_OVERREACH: CounterevidenceDisposition.LOW,
        CounterevidenceFindingCode.OUTCOME_GAP: CounterevidenceDisposition.INSUFFICIENT,
    }[finding_code]


def _canonical_reason_code(finding_code: CounterevidenceFindingCode) -> str:
    return {
        CounterevidenceFindingCode.NUMERIC_CONFLICT: "numeric_window_conflict",
        CounterevidenceFindingCode.COVERAGE_GAP: "coverage_gap",
        CounterevidenceFindingCode.METRIC_SEMANTIC_DRIFT: "metric_semantic_drift",
        CounterevidenceFindingCode.MISSING_ATTRIBUTION: "missing_attribution",
        CounterevidenceFindingCode.CAUSAL_OVERREACH: "unsupported_causal_conclusion",
        CounterevidenceFindingCode.OUTCOME_GAP: "missing_outcomes",
    }[finding_code]


__all__ = [
    "CounterevidenceCategory",
    "CounterevidenceDisposition",
    "CounterevidenceFindingCode",
    "CounterevidencePayload",
    "CounterevidenceValidator",
    "TypedFinding",
    "validate_counterevidence",
]

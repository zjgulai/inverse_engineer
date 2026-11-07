from __future__ import annotations

from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID, uuid4

import pytest

from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
    ValidationState,
)
from app.validation.temporality import (
    TemporalityObservation,
    TemporalityStatus,
    TemporalityValidator,
    validate_temporality,
)


def _utc(year: int, month: int = 1, day: int = 1) -> datetime:
    return datetime(year, month, day, tzinfo=UTC)


def _claim(
    *,
    claim_id: UUID | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
) -> ClaimRecord:
    return ClaimRecord(
        claim_id=claim_id or uuid4(),
        task_id=uuid4(),
        claim_type=ClaimType.FACT,
        statement="A persisted claim with an explicit observation window.",
        subject_entity_ids=[uuid4()],
        metric_definition_id=None,
        event_time_start=window_start,
        event_time_end=window_end,
        valid_until=None,
        confidence_level=ConfidenceLevel.MEDIUM,
        validation_state=ValidationState.DRAFT,
        created_by_worker="unit-test",
        model_run_id=uuid4(),
    )


def _observation(
    *,
    claim: ClaimRecord,
    claim_window_start: datetime,
    claim_window_end: datetime,
    evidence_window_start: datetime,
    evidence_window_end: datetime,
    claim_id: UUID | None = None,
) -> TemporalityObservation:
    return TemporalityObservation(
        claim_id=claim_id or claim.claim_id,
        claim_window_start=claim_window_start,
        claim_window_end=claim_window_end,
        evidence_window_start=evidence_window_start,
        evidence_window_end=evidence_window_end,
    )


def test_temporality_validator_is_a_protocol() -> None:
    assert Protocol in TemporalityValidator.__mro__


def test_aligned_persisted_claim_and_evidence_windows() -> None:
    start = _utc(2026, 1, 1)
    end = _utc(2026, 12, 31)
    claim = _claim(window_start=start, window_end=end)
    observation = _observation(
        claim=claim,
        claim_window_start=start,
        claim_window_end=end,
        evidence_window_start=start,
        evidence_window_end=end,
    )

    finding = validate_temporality(target_claim=claim, observation=observation)

    assert finding.status is TemporalityStatus.ALIGNED
    assert finding.reason_code == "claim_and_evidence_windows_aligned"


def test_observation_must_target_exact_persisted_claim() -> None:
    start = _utc(2026, 1, 1)
    end = _utc(2026, 12, 31)
    claim = _claim(window_start=start, window_end=end)
    observation = _observation(
        claim=claim,
        claim_id=uuid4(),
        claim_window_start=start,
        claim_window_end=end,
        evidence_window_start=start,
        evidence_window_end=end,
    )

    with pytest.raises(ValueError, match="does not target the claim"):
        validate_temporality(target_claim=claim, observation=observation)


def test_missing_persisted_target_window_is_not_evaluated() -> None:
    claim = _claim(window_start=None, window_end=None)
    observation = _observation(
        claim=claim,
        claim_window_start=_utc(2018),
        claim_window_end=_utc(2023, 12, 31),
        evidence_window_start=_utc(2018),
        evidence_window_end=_utc(2023, 12, 31),
    )

    finding = validate_temporality(target_claim=claim, observation=observation)

    assert finding.status is TemporalityStatus.NOT_EVALUATED
    assert finding.reason_code == "target_claim_window_not_available"


def test_observation_claim_window_must_match_persisted_target_window() -> None:
    claim = _claim(window_start=_utc(2026), window_end=_utc(2026, 12, 31))
    observation = _observation(
        claim=claim,
        claim_window_start=_utc(2018),
        claim_window_end=_utc(2023, 12, 31),
        evidence_window_start=_utc(2018),
        evidence_window_end=_utc(2023, 12, 31),
    )

    finding = validate_temporality(target_claim=claim, observation=observation)

    assert finding.status is TemporalityStatus.MISMATCH
    assert finding.reason_code == "target_and_observation_claim_window_mismatch"


def test_evidence_window_mismatch_is_reported() -> None:
    claim_start = _utc(2026)
    claim_end = _utc(2026, 12, 31)
    claim = _claim(window_start=claim_start, window_end=claim_end)
    observation = _observation(
        claim=claim,
        claim_window_start=claim_start,
        claim_window_end=claim_end,
        evidence_window_start=_utc(2018),
        evidence_window_end=_utc(2023, 12, 31),
    )

    finding = validate_temporality(target_claim=claim, observation=observation)

    assert finding.status is TemporalityStatus.MISMATCH
    assert finding.reason_code == "claim_and_evidence_temporality_mismatch"


@pytest.mark.parametrize(
    ("claim_start", "claim_end", "evidence_start", "evidence_end"),
    [
        (_utc(2026, 2, 1), _utc(2026, 1, 1), _utc(2026), _utc(2026, 12, 31)),
        (_utc(2026), _utc(2026, 12, 31), _utc(2026, 2, 1), _utc(2026, 1, 1)),
    ],
)
def test_invalid_observation_window_bounds_fail_closed(
    claim_start: datetime,
    claim_end: datetime,
    evidence_start: datetime,
    evidence_end: datetime,
) -> None:
    persisted_start = _utc(2026)
    persisted_end = _utc(2026, 12, 31)
    claim = _claim(window_start=persisted_start, window_end=persisted_end)
    observation = _observation(
        claim=claim,
        claim_window_start=claim_start,
        claim_window_end=claim_end,
        evidence_window_start=evidence_start,
        evidence_window_end=evidence_end,
    )

    with pytest.raises(ValueError, match="bounds must be nondecreasing"):
        validate_temporality(target_claim=claim, observation=observation)


def test_invalid_persisted_window_bounds_fail_closed() -> None:
    claim = _claim(window_start=_utc(2026), window_end=_utc(2026, 12, 31))
    invalid_claim = claim.model_copy(
        update={
            "event_time_start": _utc(2026, 2, 1),
            "event_time_end": _utc(2026, 1, 1),
        }
    )
    observation = _observation(
        claim=invalid_claim,
        claim_window_start=_utc(2026),
        claim_window_end=_utc(2026, 12, 31),
        evidence_window_start=_utc(2026),
        evidence_window_end=_utc(2026, 12, 31),
    )

    with pytest.raises(ValueError, match="bounds must be nondecreasing"):
        validate_temporality(target_claim=invalid_claim, observation=observation)

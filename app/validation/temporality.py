"""Temporality validator for claim-versus-evidence time-window mismatch."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr
from app.evidence.contracts import ClaimRecord


class TemporalityStatus(StrEnum):
    ALIGNED = "aligned"
    MISMATCH = "mismatch"
    NOT_EVALUATED = "not_evaluated"


class TemporalityObservation(ContractModel):
    claim_id: UUID
    claim_window_start: AwareUTCDateTime
    claim_window_end: AwareUTCDateTime
    evidence_window_start: AwareUTCDateTime
    evidence_window_end: AwareUTCDateTime


class TemporalityFinding(ContractModel):
    claim_id: UUID
    status: TemporalityStatus
    reason_code: NonEmptyStr


class TemporalityValidator(Protocol):
    def validate(
        self,
        *, target_claim: ClaimRecord, observation: TemporalityObservation
    ) -> TemporalityFinding: ...


def validate_temporality(
    *,
    target_claim: ClaimRecord,
    observation: TemporalityObservation,
) -> TemporalityFinding:
    if observation.claim_id != target_claim.claim_id:
        raise ValueError("temporality observation does not target the claim")

    claim_start = target_claim.event_time_start
    claim_end = target_claim.event_time_end
    if claim_start is None or claim_end is None:
        return TemporalityFinding(
            claim_id=target_claim.claim_id,
            status=TemporalityStatus.NOT_EVALUATED,
            reason_code="target_claim_window_not_available",
        )

    if (
        claim_start > claim_end
        or observation.claim_window_start > observation.claim_window_end
        or observation.evidence_window_start > observation.evidence_window_end
    ):
        raise ValueError("time-window bounds must be nondecreasing")

    if (
        claim_start == observation.claim_window_start
        and claim_end == observation.claim_window_end
        and claim_start == observation.evidence_window_start
        and claim_end == observation.evidence_window_end
    ):
        return TemporalityFinding(
            claim_id=target_claim.claim_id,
            status=TemporalityStatus.ALIGNED,
            reason_code="claim_and_evidence_windows_aligned",
        )

    if (
        claim_start != observation.claim_window_start
        or claim_end != observation.claim_window_end
    ):
        return TemporalityFinding(
            claim_id=target_claim.claim_id,
            status=TemporalityStatus.MISMATCH,
            reason_code="target_and_observation_claim_window_mismatch",
        )

    return TemporalityFinding(
        claim_id=target_claim.claim_id,
        status=TemporalityStatus.MISMATCH,
        reason_code="claim_and_evidence_temporality_mismatch",
    )

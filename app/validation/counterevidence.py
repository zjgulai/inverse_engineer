"""Counterevidence validation — 5 typed finding categories for structured counter-search.

Five typed findings covering common root, alternative explanation, causal leap, time/metric mismatch, regulatory risk.
"""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from app.core.types import ContractModel, NonEmptyStr


class CounterevidenceCategory(StrEnum):
    COMMON_ROOT = "common_root"
    ALTERNATIVE_EXPLANATION = "alternative_explanation"
    CAUSAL_LEAP = "causal_leap"
    TIME_METRIC_MISMATCH = "time_metric_mismatch"
    REGULATORY_RISK = "regulatory_risk"


class CounterevidenceRecord(ContractModel):
    counterevidence_id: UUID
    task_id: UUID
    target_claim_id: UUID | None
    category: CounterevidenceCategory
    description: NonEmptyStr
    severity: NonEmptyStr
    evidence_reference: NonEmptyStr

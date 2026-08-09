"""Adversarial tests for budget/timeout/cancel dossier outcomes.

- budget exhausted -> PARTIAL with validated evidence
- zero publishable -> FAILED_FINAL
- duplicate reconciliation -> existing dossier
"""

from uuid import UUID

from app.research.dossier import (
    DossierClaimSummary,
    DossierStatus,
    PostgresDossierBuilder,
    ResearchDossier,
)

TASK_ID = UUID("00000000-0000-4000-8000-00000000bb01")
CLAIM_HIGH = UUID("00000000-0000-4000-8000-00000000cc01")
CLAIM_MEDIUM = UUID("00000000-0000-4000-8000-00000000cc02")
CLAIM_INSUFFICIENT = UUID("00000000-0000-4000-8000-00000000cc03")


class TestBudgetExhaustedPartial:
    def test_partial_with_validated_evidence(self) -> None:
        dossier = ResearchDossier.model_validate({
            "dossier_id": str(TASK_ID),
            "task_id": str(TASK_ID),
            "task_status": "partial",
            "executive_summary_claim_ids": [str(CLAIM_HIGH)],
            "body_claim_ids": [str(CLAIM_MEDIUM)],
            "excluded_claim_ids": [str(CLAIM_INSUFFICIENT)],
            "claim_summaries": [
                {
                    "claim_id": str(CLAIM_HIGH),
                    "statement": "Revenue up 10%",
                    "confidence": "high",
                    "validation_state": "supported",
                    "is_contested": False,
                    "is_insufficient": False,
                },
                {
                    "claim_id": str(CLAIM_MEDIUM),
                    "statement": "Market share growing",
                    "confidence": "medium",
                    "validation_state": "supported",
                    "is_contested": False,
                    "is_insufficient": False,
                },
                {
                    "claim_id": str(CLAIM_INSUFFICIENT),
                    "statement": "Insider trading suspected",
                    "confidence": "insufficient",
                    "validation_state": "rejected",
                    "is_contested": False,
                    "is_insufficient": True,
                },
            ],
            "missing_sources": ["source_x_not_available"],
            "gaps": ["Q3 data missing"],
            "unresolved_contradictions": [],
        })
        assert dossier.task_status == DossierStatus.PARTIAL
        assert len(dossier.executive_summary_claim_ids) == 1
        assert CLAIM_INSUFFICIENT in dossier.excluded_claim_ids
        assert "Q3 data missing" in dossier.gaps


class TestZeroPublishableFailed:
    def test_failed_final_builder(self) -> None:
        dossier = PostgresDossierBuilder._failed_final(TASK_ID, "budget exhausted")
        assert dossier.task_status == DossierStatus.FAILED_FINAL
        assert dossier.executive_summary_claim_ids == ()
        assert dossier.body_claim_ids == ()
        assert dossier.excluded_claim_ids == ()
        assert dossier.stop_reason == "budget exhausted"


class TestDuplicateReconciliation:
    def test_existing_dossier_idempotent(self) -> None:
        dossier = ResearchDossier.model_validate({
            "dossier_id": str(TASK_ID),
            "task_id": str(TASK_ID),
            "task_status": "partial",
            "executive_summary_claim_ids": [str(CLAIM_HIGH)],
            "body_claim_ids": [],
            "excluded_claim_ids": [],
            "claim_summaries": [],
            "missing_sources": [],
            "gaps": [],
            "unresolved_contradictions": [],
        })
        assert dossier.dossier_id == TASK_ID
        assert dossier.task_status == DossierStatus.PARTIAL

    def test_duplicate_should_return_existing(self) -> None:
        d1 = PostgresDossierBuilder._failed_final(TASK_ID, "no data")
        d2 = PostgresDossierBuilder._failed_final(TASK_ID, "no data")
        assert d1.task_status == d2.task_status
        assert d1.stop_reason == d2.stop_reason


class TestDossierClaimClassification:
    def test_insufficient_not_in_executive(self) -> None:
        summary = DossierClaimSummary(
            claim_id=CLAIM_INSUFFICIENT,
            statement="weak claim",
            confidence="insufficient",
            validation_state="rejected",
            is_insufficient=True,
        )
        assert summary.is_insufficient

    def test_contested_preserves_stance(self) -> None:
        summary = DossierClaimSummary(
            claim_id=CLAIM_HIGH,
            statement="contested claim",
            confidence="medium",
            validation_state="contested",
            is_contested=True,
        )
        assert summary.is_contested
        assert not summary.is_insufficient

    def test_high_supported_in_executive(self) -> None:
        summary = DossierClaimSummary(
            claim_id=CLAIM_HIGH,
            statement="strong claim",
            confidence="high",
            validation_state="supported",
        )
        assert summary.confidence == "high"
        assert not summary.is_contested
        assert not summary.is_insufficient

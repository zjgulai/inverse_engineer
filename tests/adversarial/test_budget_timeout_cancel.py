"""Adversarial contract checks for bounded dossier outcomes."""

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest

from app.evidence.contracts import EvidenceGap
from app.research.budget import BudgetSnapshot
from app.research.contracts import ConnectorKind, SourceFailure, SourceFailureCode
from app.research.dossier import (
    DossierBuildError,
    DossierClaimSummary,
    DossierStatus,
    ResearchDossier,
)

TENANT_KEY = "tenant-a"
TASK_ID = UUID("00000000-0000-4000-8000-00000000bb01")
DOSSIER_ID = UUID("00000000-0000-4000-8000-00000000dd01")
CLAIM_HIGH = UUID("00000000-0000-4000-8000-00000000cc01")
CLAIM_INSUFFICIENT = UUID("00000000-0000-4000-8000-00000000cc03")
SOURCE_ID = UUID("00000000-0000-4000-8000-00000000ee01")
GAP_ID = UUID("00000000-0000-4000-8000-00000000aa01")
SUBQUESTION_ID = UUID("00000000-0000-4000-8000-00000000aa02")
CUTOFF = datetime(2026, 8, 13, 10, tzinfo=UTC)


def _budget(*, remaining: Decimal = Decimal("0")) -> BudgetSnapshot:
    spent = Decimal("5") - remaining
    return BudgetSnapshot(
        task_id=TASK_ID,
        max_cost_usd=Decimal("5"),
        reserved_cost_usd=Decimal("0"),
        spent_cost_usd=spent,
        remaining_cost_usd=remaining,
        source_limit=30,
        reserved_source_slots=0,
        consumed_source_slots=10,
        remaining_source_slots=20,
    )


def test_budget_exhausted_with_publishable_evidence_is_partial() -> None:
    dossier = ResearchDossier(
        tenant_key=TENANT_KEY,
        dossier_id=DOSSIER_ID,
        dossier_revision=1,
        task_id=TASK_ID,
        research_contract_revision=1,
        evidence_bundle_version=1,
        task_status=DossierStatus.PARTIAL,
        executive_summary_claim_ids=(CLAIM_HIGH,),
        body_claim_ids=(),
        excluded_claim_ids=(CLAIM_INSUFFICIENT,),
        claim_summaries=(
            DossierClaimSummary(
                claim_id=CLAIM_HIGH,
                statement="Revenue increased",
                confidence="high",
                validation_state="supported",
            ),
            DossierClaimSummary(
                claim_id=CLAIM_INSUFFICIENT,
                statement="Weak inference",
                confidence="insufficient",
                validation_state="rejected",
                is_insufficient=True,
            ),
        ),
        missing_sources=(
            SourceFailure(
                source_id=SOURCE_ID,
                source_locator="https://source.invalid/item",
                connector_name=ConnectorKind.WEB_PAGE,
                code=SourceFailureCode.NETWORK,
                detail="safe timeout",
                failed_at=CUTOFF,
            ),
        ),
        gaps=(
            EvidenceGap(
                gap_id=GAP_ID,
                tenant_key=TENANT_KEY,
                task_id=TASK_ID,
                subquestion_id=SUBQUESTION_ID,
                description="deadline prevented final source",
                caused_by="DEADLINE_REACHED",
            ),
        ),
        unresolved_contradictions=(),
        budget=_budget(),
        stop_reason="deadline_reached",
        data_cutoff_at=CUTOFF,
    )

    assert dossier.task_status is DossierStatus.PARTIAL
    assert dossier.budget.remaining_cost_usd == 0
    assert dossier.data_cutoff_at == dossier.missing_sources[0].failed_at


def test_zero_publishable_claims_is_a_stable_error_not_a_dossier() -> None:
    error = DossierBuildError("ZERO_PUBLISHABLE_CLAIMS")

    assert str(error) == "ZERO_PUBLISHABLE_CLAIMS"
    assert error.code == "ZERO_PUBLISHABLE_CLAIMS"
    assert "failed_final" not in {status.value.casefold() for status in DossierStatus}


def test_dossier_classifications_must_be_disjoint() -> None:
    with pytest.raises(ValueError, match="disjoint"):
        ResearchDossier(
            tenant_key=TENANT_KEY,
            dossier_id=DOSSIER_ID,
            dossier_revision=1,
            task_id=TASK_ID,
            research_contract_revision=1,
            evidence_bundle_version=1,
            task_status=DossierStatus.PARTIAL,
            executive_summary_claim_ids=(CLAIM_HIGH,),
            body_claim_ids=(CLAIM_HIGH,),
            excluded_claim_ids=(),
            claim_summaries=(
                DossierClaimSummary(
                    claim_id=CLAIM_HIGH,
                    statement="Revenue increased",
                    confidence="high",
                    validation_state="supported",
                ),
            ),
            missing_sources=(),
            gaps=(),
            unresolved_contradictions=(),
            budget=_budget(remaining=Decimal("1")),
            stop_reason="evidence_limitations",
            data_cutoff_at=CUTOFF,
        )

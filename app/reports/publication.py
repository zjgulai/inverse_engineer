from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    ValidationState,
)
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportSection,
    UnpublishableReportError,
    ValidationSummary,
)

_LIMITATION_SECTIONS = {
    ReportSection.ADVERSARIAL_AUDIT,
    ReportSection.METHODS_APPENDIX,
}


class PublicationPolicyError(ValueError):
    """The report bundle is structurally invalid or contains unsafe body material."""

    def __init__(self, issues: tuple[str, ...]) -> None:
        if not issues:
            raise ValueError("issues must be non-empty")
        self.issues = issues
        super().__init__("; ".join(issues))


@dataclass(frozen=True, slots=True)
class PublicationLabel:
    text: str
    css_class: str


def validate_report_bundle(bundle: ReportBundle) -> None:
    """Fail closed before any report value reaches a Jinja template."""

    structural_issues = _structural_issues(bundle)
    if structural_issues:
        raise PublicationPolicyError(tuple(structural_issues))

    invalid_executive_ids = tuple(
        claim.claim.claim_id
        for claim in _executive_claims(bundle)
        if not _executive_allowed(claim)
    )
    if invalid_executive_ids:
        raise UnpublishableReportError(invalid_executive_ids)

    publication_issues = _body_publication_issues(bundle)
    if publication_issues:
        raise PublicationPolicyError(tuple(publication_issues))


def publication_label(claim: ReportClaim) -> PublicationLabel | None:
    state = claim.claim.validation_state
    confidence = claim.claim.confidence_level
    if state in {ValidationState.REJECTED, ValidationState.STALE} or (
        confidence is ConfidenceLevel.INSUFFICIENT
        and state is not ValidationState.REJECTED
    ):
        return PublicationLabel(
            text="Non-conclusive limitation",
            css_class="claim-limitation",
        )
    if state is ValidationState.CONTESTED:
        return PublicationLabel(text="Contested", css_class="claim-contested")
    if confidence is ConfidenceLevel.LOW:
        return PublicationLabel(
            text="Low confidence",
            css_class="claim-low-confidence",
        )
    return None


def _structural_issues(bundle: ReportBundle) -> list[str]:
    issues: list[str] = []
    if bundle.research_contract.task_id != bundle.task_id:
        issues.append("research_contract task_id does not match report task_id")

    claim_ids = [claim.claim.claim_id for claim in bundle.claims]
    _append_duplicate_issue(issues, "Claim IDs", claim_ids)
    _append_duplicate_issue(
        issues,
        "Executive Claim IDs",
        list(bundle.executive_claim_ids),
    )
    claim_index = {claim.claim.claim_id: claim for claim in bundle.claims}

    for claim in bundle.claims:
        if claim.claim.task_id != bundle.task_id:
            issues.append(f"Claim {claim.claim.claim_id} task_id does not match bundle")

    dangling_executive = sorted(
        set(bundle.executive_claim_ids) - set(claim_index),
        key=str,
    )
    if dangling_executive:
        issues.append(f"Executive Claim IDs are dangling: {_render_ids(dangling_executive)}")

    record_index: dict[UUID, ClaimEvidenceRecord] = {}
    exact_coordinates: list[tuple[UUID, UUID, EvidenceRelation]] = []
    for claim in bundle.claims:
        records = (
            (claim.evidence, EvidenceRelation.SUPPORTS, "supporting"),
            (claim.counter_evidence, EvidenceRelation.CONTRADICTS, "counter"),
        )
        for evidence_records, expected_relation, label in records:
            for record in evidence_records:
                if record.claim_evidence_id in record_index:
                    issues.append(
                        f"duplicate Claim Evidence ID: {record.claim_evidence_id}"
                    )
                record_index[record.claim_evidence_id] = record
                exact_coordinates.append(
                    (record.claim_id, record.chunk_id, record.relation)
                )
                if record.tenant_key != bundle.tenant_key:
                    issues.append(
                        f"Evidence {record.claim_evidence_id} tenant does not match bundle"
                    )
                if record.claim_id != claim.claim.claim_id:
                    issues.append(
                        f"Evidence {record.claim_evidence_id} belongs to another Claim"
                    )
                if record.relation is not expected_relation:
                    issues.append(
                        f"{label} Evidence {record.claim_evidence_id} has wrong relation"
                    )
    _append_duplicate_issue(issues, "Claim Evidence coordinates", exact_coordinates)

    mapped_ids = [evidence.claim_evidence_id for evidence in bundle.evidence_map]
    _append_duplicate_issue(issues, "Report Evidence IDs", mapped_ids)
    for mapped in bundle.evidence_map:
        mapped_record = record_index.get(mapped.claim_evidence_id)
        if mapped_record is None:
            issues.append(
                f"Report Evidence {mapped.claim_evidence_id} is dangling"
            )
            continue
        if (
            mapped.claim_id != mapped_record.claim_id
            or mapped.chunk_id != mapped_record.chunk_id
            or mapped.root_source_id != mapped_record.root_source_id
        ):
            issues.append(
                f"Report Evidence {mapped.claim_evidence_id} does not match exact Claim Evidence"
            )

    missing_mappings = sorted(set(record_index) - set(mapped_ids), key=str)
    if missing_mappings:
        issues.append(
            f"Claim Evidence is missing Report Evidence mapping: {_render_ids(missing_mappings)}"
        )

    recommendation_ids = [item.recommendation_id for item in bundle.recommendations]
    _append_duplicate_issue(issues, "Recommendation IDs", recommendation_ids)
    for recommendation in bundle.recommendations:
        recommendation_claim = claim_index.get(recommendation.claim_id)
        if recommendation_claim is None:
            issues.append(
                f"Recommendation {recommendation.recommendation_id} has dangling Claim"
            )
        elif (
            recommendation_claim.claim.claim_type is not ClaimType.RECOMMENDATION
            or recommendation_claim.claim.task_id != bundle.task_id
        ):
            issues.append(
                f"Recommendation {recommendation.recommendation_id} must reference "
                "a same-task recommendation Claim"
            )

    expected_summary = _derive_validation_summary(bundle)
    if bundle.validation_summary != expected_summary:
        issues.append(
            "validation_summary does not match exact bundle counts: "
            f"expected {expected_summary.model_dump(mode='json')}"
        )
    return issues


def _body_publication_issues(bundle: ReportBundle) -> list[str]:
    issues: list[str] = []
    for claim in bundle.claims:
        state = claim.claim.validation_state
        confidence = claim.claim.confidence_level
        claim_id = claim.claim.claim_id

        if state is ValidationState.DRAFT:
            location = (
                "a limitation section"
                if claim.section in _LIMITATION_SECTIONS
                else "a substantive section"
            )
            issues.append(f"draft Claim {claim_id} cannot appear in {location}")
            continue

        if state is ValidationState.CONTESTED and not _has_both_sides(claim):
            issues.append(
                f"contested Claim {claim_id} requires both supporting and counter Evidence"
            )

        if claim.section not in _LIMITATION_SECTIONS and (
            state in {ValidationState.REJECTED, ValidationState.STALE}
            or confidence is ConfidenceLevel.INSUFFICIENT
        ):
            issues.append(
                f"non-publishable Claim {claim_id} cannot appear in a substantive section"
            )
    return issues


def _executive_claims(bundle: ReportBundle) -> tuple[ReportClaim, ...]:
    selected = set(bundle.executive_claim_ids)
    return tuple(
        sorted(
            (claim for claim in bundle.claims if claim.claim.claim_id in selected),
            key=_claim_sort_key,
        )
    )


def _executive_allowed(claim: ReportClaim) -> bool:
    state = claim.claim.validation_state
    confidence = claim.claim.confidence_level
    if state is ValidationState.SUPPORTED:
        return confidence in {ConfidenceLevel.HIGH, ConfidenceLevel.MEDIUM}
    return state is ValidationState.CONTESTED and _has_both_sides(claim)


def _has_both_sides(claim: ReportClaim) -> bool:
    return bool(claim.evidence) and bool(claim.counter_evidence)


def _derive_validation_summary(bundle: ReportBundle) -> ValidationSummary:
    counts: Counter[str] = Counter()
    for report_claim in bundle.claims:
        claim = report_claim.claim
        if claim.validation_state is ValidationState.SUPPORTED:
            counts["supported"] += 1
        elif claim.validation_state is ValidationState.REJECTED:
            counts["rejected"] += 1
        elif claim.validation_state is ValidationState.STALE:
            counts["stale"] += 1
        elif claim.confidence_level is ConfidenceLevel.INSUFFICIENT:
            counts["insufficient"] += 1
        elif claim.validation_state is ValidationState.CONTESTED:
            counts["contested"] += 1

    return ValidationSummary(
        publishable_claims=counts["supported"] + counts["contested"],
        supported_claims=counts["supported"],
        contested_claims=counts["contested"],
        insufficient_claims=counts["insufficient"],
        rejected_claims=counts["rejected"],
        stale_claims=counts["stale"],
        missing_sources=len(bundle.missing_sources),
    )


def _append_duplicate_issue(
    issues: list[str],
    label: str,
    values: Sequence[object],
) -> None:
    duplicates = sorted(
        (str(value) for value, count in Counter(values).items() if count > 1)
    )
    if duplicates:
        issues.append(f"duplicate {label}: {', '.join(duplicates)}")


def _claim_sort_key(claim: ReportClaim) -> tuple[int, int, str]:
    section_order = tuple(ReportSection).index(claim.section)
    return (section_order, claim.order, str(claim.claim.claim_id))


def _render_ids(identifiers: list[UUID]) -> str:
    return ", ".join(str(identifier) for identifier in identifiers)


__all__ = [
    "PublicationLabel",
    "PublicationPolicyError",
    "publication_label",
    "validate_report_bundle",
]

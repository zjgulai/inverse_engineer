from __future__ import annotations

from collections import defaultdict
from hashlib import sha256
from pathlib import Path
from typing import Any

from jinja2 import Environment, FileSystemLoader, StrictUndefined, select_autoescape

from app.evidence.contracts import ValidationState
from app.reports.contracts import (
    RenderedReport,
    ReportBundle,
    ReportClaim,
    ReportEvidence,
    ReportRecommendation,
    ReportSection,
)
from app.reports.publication import publication_label, validate_report_bundle

_TEMPLATE_VERSION = "report-template-v1"


class ReportRenderer:
    def __init__(
        self,
        *,
        templates_dir: str | Path | None = None,
        static_dir: str | Path | None = None,
    ) -> None:
        template_root = Path(
            templates_dir
            if templates_dir is not None
            else Path(__file__).resolve().parent / "templates"
        )
        static_root = Path(
            static_dir
            if static_dir is not None
            else Path(__file__).resolve().parent / "static"
        )
        self._environment = Environment(
            loader=FileSystemLoader(str(template_root)),
            autoescape=select_autoescape(enabled_extensions=("html", "xml", "j2")),
            undefined=StrictUndefined,
            auto_reload=False,
            trim_blocks=True,
            lstrip_blocks=True,
        )
        self._template = self._environment.get_template("report.html.j2")
        self._inline_css = _read_report_css(static_root / "report.css")

    def render(self, bundle: ReportBundle) -> RenderedReport:
        validate_report_bundle(bundle)
        ordered_claims = tuple(sorted(bundle.claims, key=_claim_sort_key))
        executive_claims = _select_executive_claims(bundle)
        claims_by_section = _group_by_section(ordered_claims)
        claims_map = {claim.claim.claim_id: claim for claim in bundle.claims}
        evidence_map = tuple(sorted(bundle.evidence_map, key=_evidence_sort_key))
        recommendations = tuple(
            sorted(bundle.recommendations, key=_recommendation_sort_key)
        )
        publication_labels = {
            claim.claim.claim_id: label
            for claim in ordered_claims
            if (label := publication_label(claim)) is not None
        }

        manifest = _build_manifest(
            bundle=bundle,
            claims_by_section=claims_by_section,
            executive_claims=executive_claims,
            ordered_claims=ordered_claims,
            evidence_map=evidence_map,
            recommendations=recommendations,
        )
        html = self._template.render(
            bundle=bundle,
            report_sections=tuple(ReportSection),
            claims_by_section=claims_by_section,
            executive_claims=executive_claims,
            all_claim_ids={str(claim.claim.claim_id) for claim in bundle.claims},
            claims_map=claims_map,
            evidence_map=evidence_map,
            recommendations=recommendations,
            publication_labels=publication_labels,
            inline_css=self._inline_css,
            validation_state_labels={state.value: state.value for state in ValidationState},
        )
        content_bytes = html.encode("utf-8")
        return RenderedReport(
            html=html,
            content_sha256=sha256(content_bytes).hexdigest(),
            manifest=manifest,
        )


def _select_executive_claims(bundle: ReportBundle) -> tuple[ReportClaim, ...]:
    selected = set(bundle.executive_claim_ids)
    return tuple(
        sorted(
            (claim for claim in bundle.claims if claim.claim.claim_id in selected),
            key=_claim_sort_key,
        )
    )


def _group_by_section(
    claims: tuple[ReportClaim, ...],
) -> dict[ReportSection, list[ReportClaim]]:
    grouped: dict[ReportSection, list[ReportClaim]] = defaultdict(list)
    for claim in claims:
        grouped[claim.section].append(claim)

    for items in grouped.values():
        items.sort(key=lambda item: (item.order, str(item.claim.claim_id), item.claim.statement))

    for section in ReportSection:
        grouped.setdefault(section, [])
    return grouped


def _build_manifest(
    *,
    bundle: ReportBundle,
    claims_by_section: dict[ReportSection, list[ReportClaim]],
    executive_claims: tuple[ReportClaim, ...],
    ordered_claims: tuple[ReportClaim, ...],
    evidence_map: tuple[ReportEvidence, ...],
    recommendations: tuple[ReportRecommendation, ...],
) -> dict[str, Any]:
    return {
        "template": {
            "name": "report.html.j2",
            "version": _TEMPLATE_VERSION,
        },
        "report_id": str(bundle.report_id),
        "report_version": bundle.report_version,
        "task_id": str(bundle.task_id),
        "audit_id": str(bundle.audit_id),
        "tenant_key": bundle.tenant_key,
        "executive_claim_ids": [
            str(claim.claim.claim_id) for claim in executive_claims
        ],
        "claim_ids": [str(claim.claim.claim_id) for claim in ordered_claims],
        "claim_evidence_ids": [
            str(evidence.claim_evidence_id) for evidence in evidence_map
        ],
        "recommendation_ids": [
            str(recommendation.recommendation_id)
            for recommendation in recommendations
        ],
        "claim_counts": {
            section.value: len(claims_by_section[section])
            for section in ReportSection
        },
        "generated_at": bundle.generated_at.isoformat().replace("+00:00", "Z"),
        "data_cutoff_at": (
            bundle.data_cutoff_at.isoformat().replace("+00:00", "Z")
            if bundle.data_cutoff_at is not None
            else None
        ),
        "validation_summary": bundle.validation_summary.model_dump(mode="json"),
        "missing_source_count": len(bundle.missing_sources),
    }


def _read_report_css(css_path: Path) -> str:
    with css_path.open("r", encoding="utf-8") as handle:
        return handle.read()


def _claim_sort_key(claim: ReportClaim) -> tuple[int, int, str]:
    return (
        tuple(ReportSection).index(claim.section),
        claim.order,
        str(claim.claim.claim_id),
    )


def _evidence_sort_key(evidence: ReportEvidence) -> tuple[str, str, str]:
    return (
        str(evidence.claim_id),
        str(evidence.chunk_id),
        str(evidence.claim_evidence_id),
    )


def _recommendation_sort_key(
    recommendation: ReportRecommendation,
) -> tuple[str, str]:
    return (str(recommendation.claim_id), str(recommendation.recommendation_id))


__all__ = ["ReportRenderer"]

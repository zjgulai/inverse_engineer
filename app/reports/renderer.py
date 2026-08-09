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
    ReportSection,
    UnpublishableReportError,
)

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
        executive_claims = _select_executive_claims(bundle)
        _validate_executive_claims(executive_claims)

        claims_by_section = _group_by_section(bundle.claims)
        claims_map = {claim.claim.claim_id: claim for claim in bundle.claims}

        manifest = _build_manifest(bundle=bundle, claims_by_section=claims_by_section)
        html = self._template.render(
            bundle=bundle,
            report_sections=tuple(ReportSection),
            claims_by_section=claims_by_section,
            executive_claims=executive_claims,
            all_claim_ids={str(claim.claim.claim_id) for claim in bundle.claims},
            claims_map=claims_map,
            inline_css=self._inline_css,
            validation_state_labels={state.value: state.value for state in ValidationState},
        )
        content_bytes = html.encode("utf-8")
        return RenderedReport(
            html=html,
            content_sha256=sha256(content_bytes).hexdigest(),
            manifest=manifest,
        )


def _select_executive_claims(bundle: ReportBundle):
    claim_index = {claim.claim.claim_id: claim for claim in bundle.claims}
    selected = []
    seen: set[str] = set()

    for claim_id in bundle.executive_claim_ids:
        claim = claim_index.get(claim_id)
        if claim is None:
            raise ValueError(f"executive claim id not found in claims: {claim_id}")
        claim_key = str(claim_id)
        if claim_key in seen:
            continue
        seen.add(claim_key)
        selected.append(claim)

    return tuple(selected)


def _validate_executive_claims(executive_claims: tuple[Any, ...]) -> None:
    unsupported = tuple(
        claim.claim.claim_id
        for claim in executive_claims
        if claim.claim.validation_state not in {
            ValidationState.SUPPORTED,
            ValidationState.CONTESTED,
        }
    )
    if unsupported:
        raise UnpublishableReportError(unsupported)


def _group_by_section(claims: tuple[Any, ...]):
    grouped: dict[ReportSection, list[Any]] = defaultdict(list)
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
    claims_by_section: dict[ReportSection, list[Any]],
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
            str(claim_id) for claim_id in bundle.executive_claim_ids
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


__all__ = ["ReportRenderer"]

"""B3 RED/GREEN: PBK report parser must cover every golden span (RG2 input)."""

from __future__ import annotations

import hashlib
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.artifact.intake import build_artifact_snapshot
from tests.golden.pbk_fixture_adapter import extract_case_spans, load_manifest

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[1]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = ROOT / "fixtures" / "pbk_audit_expectations.json"


@pytest.fixture(scope="module")
def parsed_report():
    return PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"),
        path=PBK_HTML_PATH.name,
    )


def test_pbk_report_parser_covers_every_golden_span(parsed_report) -> None:
    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    missing: list[str] = []
    for case in manifest.cases:
        for span in extract_case_spans(case, html):
            node = parsed_report.find_containing(span.text)
            if node is None:
                missing.append(f"{case.case_id}:{span.span_id}")
    assert missing == [], (
        f"parser missed {len(missing)} golden spans; first: {missing[:4]}"
    )


def test_parser_records_identity_lines_and_determinism(parsed_report) -> None:
    assert parsed_report.parser.parser_name == "pbk_html_parser"
    assert parsed_report.parser.parser_version
    assert parsed_report.nodes, "parser produced no nodes"
    for node in parsed_report.nodes:
        assert node.line_start >= 1
        assert node.line_end >= node.line_start
        assert node.raw_html
    reparsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"),
        path=PBK_HTML_PATH.name,
    )
    assert reparsed.model_dump() == parsed_report.model_dump()


def test_parser_exposes_unparsed_noncontent_regions(parsed_report) -> None:
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    lowered = html.casefold()
    has_style = "<style" in lowered
    has_script = "<script" in lowered
    if not (has_style or has_script):
        pytest.skip("fixture carries no style/script regions")
    kinds = {region.region_kind for region in parsed_report.unparsed_regions}
    assert kinds, "parser must report non-content regions for RG2 visibility"


def test_intake_builds_snapshot_with_exact_hash() -> None:
    content = PBK_HTML_PATH.read_bytes()
    snapshot = build_artifact_snapshot(
        content,
        tenant_key="case-tenant",
        case_id=uuid.uuid4(),
        source_locator=f"file://{PBK_HTML_PATH.name}",
        native_revision="r1",
        captured_at="2026-12-05T00:00:00+00:00",
        object_storage_key="snapshots/pbk/r1",
        license_classification="private_case",
    )
    expected_digest = hashlib.sha256(content).hexdigest()
    assert snapshot.content_sha256 == expected_digest
    assert snapshot.size_bytes == len(content)
    assert snapshot.artifact_format == "html"
    assert snapshot.trust_level == "untrusted"
    assert snapshot.untrusted_content is True
    assert snapshot.parser_identity.parser_name == "pbk_html_parser"
    assert snapshot.captured_at == datetime(2026, 12, 5, tzinfo=UTC)


def test_intake_rejects_empty_content() -> None:
    with pytest.raises(ValueError, match="empty"):
        build_artifact_snapshot(
            b"",
            tenant_key="case-tenant",
            case_id=uuid.uuid4(),
            source_locator="file://x.html",
            native_revision="r1",
            captured_at="2026-12-05T00:00:00+00:00",
            object_storage_key="snapshots/x",
            license_classification="private_case",
        )

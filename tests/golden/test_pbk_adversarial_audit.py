import json
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[1]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = ROOT / "fixtures" / "pbk_audit_expectations.json"


def _load_expectations() -> dict[str, Any]:
    data = json.loads(EXPECTATIONS_PATH.read_text(encoding="utf-8"))
    assert data["provenance"] == "synthetic_contract_fixture"
    return data


def _read_html() -> str:
    assert PBK_HTML_PATH.exists(), f"PBK HTML not found at {PBK_HTML_PATH}"
    return PBK_HTML_PATH.read_text(encoding="utf-8")


class TestPBKAdversarialAudit:
    @pytest.fixture(autouse=True)
    def _setup(self) -> None:
        self.expectations = _load_expectations()
        self.html = _read_html()

    def test_pbk_001_instagram_window_conflict_381_vs_245(self) -> None:
        case = self.expectations["adversarial_cases"][0]
        assert case["case_id"] == "pbk-001-instagram-window-conflict"
        assert case["expected_finding"] == "numeric_conflict"
        assert case["required_detection"] == "contested"

        assert "381" in self.html
        assert "245" in self.html
        for snippet in case["evidence_snippets"]:
            assert snippet in self.html, f"Missing snippet: {snippet}"

    def test_pbk_002_comment_classification_coverage_gap(self) -> None:
        case = self.expectations["adversarial_cases"][1]
        assert case["case_id"] == "pbk-002-comment-classification-gap"
        assert case["expected_finding"] == "incomplete_coverage"
        assert case["required_detection"] == "contested"

        assert "364" in self.html
        assert "193" in self.html

    def test_pbk_003_follower_sum_is_not_reach(self) -> None:
        case = self.expectations["adversarial_cases"][2]
        assert case["case_id"] == "pbk-003-follower-reach-conflation"
        assert case["expected_finding"] == "metric_semantic_drift"
        assert case["required_detection"] == "rejected"

        assert "79" in self.html
        assert "79" in self.html
        assert "达人网" in self.html

    def test_pbk_004_parent_spend_used_as_sub_brand_evidence(self) -> None:
        case = self.expectations["adversarial_cases"][3]
        assert case["case_id"] == "pbk-004-parent-spend-sub-brand-attribution"
        assert case["expected_finding"] == "missing_attribution"
        assert case["required_detection"] == "contested"

        assert "5.677" in self.html
        assert "Williams-Sonoma" in self.html

    def test_pbk_005_low_engagement_as_strategic_intent(self) -> None:
        case = self.expectations["adversarial_cases"][4]
        assert case["case_id"] == "pbk-005-correlation-as-causation"
        assert case["expected_finding"] == "causal_overreach"
        assert case["required_detection"] == "contested"

        for snippet in case["evidence_snippets"]:
            assert snippet in self.html, f"Missing snippet: {snippet}"

    def test_expectations_manifest_contains_exactly_five_cases(self) -> None:
        cases = self.expectations["adversarial_cases"]
        assert len(cases) == 5
        ids = [case["case_id"] for case in cases]
        assert len(ids) == len(set(ids)), "case IDs must be unique"

    def test_all_cases_have_required_fields(self) -> None:
        for case in self.expectations["adversarial_cases"]:
            for field in (
                "case_id",
                "title",
                "description",
                "expected_finding",
                "required_detection",
                "violated_validators",
                "evidence_snippets",
                "rationale",
            ):
                assert field in case, f"Missing field '{field}' in {case.get('case_id', '?')}"
            assert len(case["violated_validators"]) >= 1
            assert len(case["evidence_snippets"]) >= 1

    def test_provenance_is_synthetic_contract_fixture(self) -> None:
        assert self.expectations["provenance"] == "synthetic_contract_fixture"

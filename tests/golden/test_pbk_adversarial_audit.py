from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from tests.golden.pbk_fixture_adapter import (
    PBKCase,
    extract_case_spans,
    load_manifest,
    result_as_json,
    run_validator,
    with_mutation,
)

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[1]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = ROOT / "fixtures" / "pbk_audit_expectations.json"

EXPECTED_CASE_IDS = (
    "pbk-001-instagram-window-conflict",
    "pbk-002-comment-classification-gap",
    "pbk-003-follower-sum-not-deduplicated-reach",
    "pbk-004-parent-spend-sub-brand-attribution",
    "pbk-005-historical-trends-vs-2026-health",
    "pbk-006-keyword-presence-not-conversion",
    "pbk-007-public-profiles-not-complete-org",
    "pbk-008-outcomes-remain-evidence-gaps",
)


@pytest.fixture(scope="module")
def manifest():
    return load_manifest(EXPECTATIONS_PATH)


@pytest.fixture(scope="module")
def html() -> str:
    return PBK_HTML_PATH.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def cases_by_id(manifest) -> dict[str, PBKCase]:
    return {case.case_id: case for case in manifest.cases}


def _assert_expected(actual: Any, expected: dict[str, Any]) -> None:
    assert isinstance(actual, dict)
    assert {key: actual[key] for key in expected} == expected


def _single_result(value: Any) -> dict[str, Any]:
    serialized = result_as_json(value)
    if isinstance(serialized, list):
        assert len(serialized) == 1
        return serialized[0]
    return serialized


def test_manifest_is_typed_and_keyed_by_exactly_eight_case_ids(manifest) -> None:
    assert manifest.provenance == "synthetic_contract_fixture"
    assert manifest.dataset_version == "pbk-adversarial-v2"
    assert tuple(case.case_id for case in manifest.cases) == EXPECTED_CASE_IDS


@pytest.mark.parametrize("case_id", EXPECTED_CASE_IDS)
def test_exact_manifest_spans_are_hash_bound(
    case_id: str, cases_by_id: dict[str, PBKCase], html: str
) -> None:
    case = cases_by_id[case_id]
    spans = extract_case_spans(case, html)
    assert len(spans) == len(case.source_spans)
    for extracted, declared in zip(spans, case.source_spans, strict=True):
        assert extracted.span_id == declared.span_id
        assert extracted.sha256 == declared.sha256

    first = spans[0]
    replacement = "X" if first.text[0] != "X" else "Y"
    mutated_html = html[: first.start] + replacement + html[first.start + 1 :]
    with pytest.raises(ValueError):
        extract_case_spans(case, mutated_html)


@pytest.mark.parametrize("case_id", EXPECTED_CASE_IDS)
def test_canonical_validators_replay_each_case(
    case_id: str, cases_by_id: dict[str, PBKCase], html: str
) -> None:
    case = cases_by_id[case_id]
    extract_case_spans(case, html)
    for declaration in case.validators:
        actual = _single_result(run_validator(case, declaration))
        _assert_expected(actual, declaration.expected)
        if declaration.kind == "counterevidence":
            assert declaration.input["payload"]["disposition"] != actual["disposition"]


@pytest.mark.parametrize("case_id", EXPECTED_CASE_IDS)
def test_validator_field_mutations_fail_the_oracle(
    case_id: str, cases_by_id: dict[str, PBKCase]
) -> None:
    case = cases_by_id[case_id]
    for declaration in case.validators:
        for mutation in declaration.mutations:
            mutated = with_mutation(declaration, mutation)
            try:
                actual = _single_result(run_validator(case, mutated))
            except (KeyError, TypeError, ValueError, ValidationError):
                continue
            with pytest.raises(AssertionError):
                _assert_expected(actual, declaration.expected)


def test_adapter_contains_no_pbk_or_disposition_decision_constants() -> None:
    adapter_source = (ROOT / "pbk_fixture_adapter.py").read_text(encoding="utf-8")
    for forbidden in ("381", "245", "261", "364", "193", "2,279", "$5.677"):
        assert forbidden not in adapter_source
    assert "_canonical_disposition" not in adapter_source
    assert "_is_flagged" not in adapter_source

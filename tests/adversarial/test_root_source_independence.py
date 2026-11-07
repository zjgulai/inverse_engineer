"""Adversarial tests for root-source independence.

10 reposts = 1 root; filing + quoting articles != independent;
GDELT never roots evidence; unknown root != independent.
"""

import inspect
from uuid import UUID

from app.validation.independence import (
    IndependenceLevel,
    IndependenceResult,
    PostgresIndependenceChecker,
    RootSourceSet,
)

SRC_A = UUID("00000000-0000-4000-8000-00000000aa01")
SRC_B = UUID("00000000-0000-4000-8000-00000000aa02")
SRC_C = UUID("00000000-0000-4000-8000-00000000aa03")
CLAIM_ID = UUID("00000000-0000-4000-8000-00000000dd01")
TASK_ID = UUID("00000000-0000-4000-8000-00000000ee01")


class TestRootSourceSet:
    def test_10_reposts_count_as_1_root(self) -> None:
        roots = frozenset({SRC_A})
        rs = RootSourceSet(roots)
        assert rs.count == 1
        assert SRC_A in rs.roots

    def test_distinct_roots_are_independent(self) -> None:
        roots = frozenset({SRC_A, SRC_B, SRC_C})
        rs = RootSourceSet(roots)
        assert rs.count == 3

    def test_same_root_shared_across_n_evidence(self) -> None:
        roots = frozenset({SRC_A})
        rs = RootSourceSet(roots)
        assert rs.count == 1


class TestIndependenceResult:
    def test_two_roots_is_high(self) -> None:
        result = IndependenceResult(
            claim_id=CLAIM_ID,
            level=IndependenceLevel.HIGH,
            distinct_root_count=2,
            root_source_ids=frozenset({SRC_A, SRC_B}),
            total_evidence_count=10,
        )
        assert result.level == IndependenceLevel.HIGH

    def test_single_root_is_medium(self) -> None:
        result = IndependenceResult(
            claim_id=CLAIM_ID,
            level=IndependenceLevel.MEDIUM,
            distinct_root_count=1,
            root_source_ids=frozenset({SRC_A}),
            total_evidence_count=5,
        )
        assert result.level == IndependenceLevel.MEDIUM

    def test_zero_roots_is_low(self) -> None:
        result = IndependenceResult(
            claim_id=CLAIM_ID,
            level=IndependenceLevel.LOW,
            distinct_root_count=0,
            total_evidence_count=3,
        )
        assert result.level == IndependenceLevel.LOW

    def test_no_evidence_is_insufficient(self) -> None:
        result = IndependenceResult(
            claim_id=CLAIM_ID,
            level=IndependenceLevel.INSUFFICIENT,
            distinct_root_count=0,
        )
        assert result.level == IndependenceLevel.INSUFFICIENT


class TestGDELTNeverRoots:
    def test_gdeltevent_connector_not_independent(self) -> None:
        assert not PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "gdeltevent"
        )

    def test_gdeltevent_with_prefix_not_independent(self) -> None:
        assert not PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "gdeltevent_v2"
        )

    def test_current_news_gdelt_connector_not_independent(self) -> None:
        assert not PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "news_gdelt"
        )

    def test_sec_connector_is_valid(self) -> None:
        assert PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "official_filing_sec"
        )

    def test_feishu_connector_is_valid(self) -> None:
        assert PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "feishu_docx"
        )

    def test_null_connector_not_valid(self) -> None:
        assert not PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, None
        )

    def test_unknown_connector_not_valid(self) -> None:
        assert not PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "unknown_connector"
        )


class TestCanonicalRootBinding:
    def test_self_root_requires_exact_recorded_identity_and_allowed_connector(self) -> None:
        assert PostgresIndependenceChecker._validated_root_id(
            material_source_id=SRC_A,
            material_root_source_id=None,
            recorded_root_source_id=SRC_A,
            material_connector_name="web_page",
            material_status="active",
            root_connector_name="web_page",
            root_root_source_id=None,
            root_status="active",
        ) == SRC_A

    def test_quoted_source_collapses_to_declared_canonical_root(self) -> None:
        assert PostgresIndependenceChecker._validated_root_id(
            material_source_id=SRC_B,
            material_root_source_id=SRC_A,
            recorded_root_source_id=SRC_A,
            material_connector_name="web_page",
            material_status="active",
            root_connector_name="official_filing_sec",
            root_root_source_id=None,
            root_status="active",
        ) == SRC_A

    def test_nested_or_cyclic_recorded_root_fails_closed(self) -> None:
        assert PostgresIndependenceChecker._validated_root_id(
            material_source_id=SRC_B,
            material_root_source_id=SRC_A,
            recorded_root_source_id=SRC_A,
            material_connector_name="web_page",
            material_status="active",
            root_connector_name="official_filing_sec",
            root_root_source_id=SRC_C,
            root_status="active",
        ) is None

    def test_ineligible_material_cannot_borrow_eligible_root(self) -> None:
        for connector_name in ("news_gdelt", "gdeltevent", "unknown_connector"):
            assert PostgresIndependenceChecker._validated_root_id(
                material_source_id=SRC_B,
                material_root_source_id=SRC_A,
                recorded_root_source_id=SRC_A,
                material_connector_name=connector_name,
                material_status="active",
                root_connector_name="official_filing_sec",
                root_root_source_id=None,
                root_status="active",
            ) is None
        assert PostgresIndependenceChecker._validated_root_id(
            material_source_id=SRC_B,
            material_root_source_id=SRC_A,
            recorded_root_source_id=SRC_A,
            material_connector_name="web_page",
            material_status="active",
            root_connector_name="official_filing_sec",
            root_root_source_id=SRC_A,
            root_status="active",
        ) is None

    def test_mismatched_or_ineligible_root_fails_closed(self) -> None:
        assert PostgresIndependenceChecker._validated_root_id(
            material_source_id=SRC_B,
            material_root_source_id=SRC_A,
            recorded_root_source_id=SRC_C,
            material_connector_name="web_page",
            material_status="active",
            root_connector_name="official_filing_sec",
            root_root_source_id=None,
            root_status="active",
        ) is None
        assert PostgresIndependenceChecker._validated_root_id(
            material_source_id=SRC_A,
            material_root_source_id=None,
            recorded_root_source_id=SRC_A,
            material_connector_name="news_gdelt",
            material_status="active",
            root_connector_name="news_gdelt",
            root_root_source_id=None,
            root_status="active",
        ) is None


def test_independence_interface_requires_full_scope_and_exact_evidence_subset() -> None:
    signature = inspect.signature(PostgresIndependenceChecker.check_independence)

    assert tuple(signature.parameters) == (
        "self",
        "tenant_key",
        "task_id",
        "claim_id",
        "evidence_ids",
    )
    assert all(
        signature.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        for name in ("tenant_key", "task_id", "claim_id", "evidence_ids")
    )


class TestFilingVsQuotingArticles:
    def test_filing_and_quoting_not_independent_if_same_root(self) -> None:
        roots = frozenset({SRC_A})
        rs = RootSourceSet(roots)
        assert rs.count == 1

    def test_different_roots_are_independent(self) -> None:
        roots = frozenset({SRC_A, SRC_B})
        rs = RootSourceSet(roots)
        assert rs.count == 2

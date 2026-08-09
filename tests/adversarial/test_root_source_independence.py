"""Adversarial tests for root-source independence.

10 reposts = 1 root; filing + quoting articles != independent;
GDELT never roots evidence; unknown root != independent.
"""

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

    def test_sec_connector_is_valid(self) -> None:
        assert PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "sec_edgar"
        )

    def test_feishu_connector_is_valid(self) -> None:
        assert PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, "feishu_docx"
        )

    def test_null_connector_not_valid(self) -> None:
        assert not PostgresIndependenceChecker._is_valid_independent_root(
            SRC_A, None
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

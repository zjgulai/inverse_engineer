"""Adversarial tests for numeric trap detection.

Blockers:
- follower-sum-as-reach (SUM on follower fields)
- 381/245/261 window conflict
- denominator=0
- duplicate source
- unknown operation
"""

from uuid import UUID, uuid4

from app.validation.metrics import (
    MetricBlockReason,
    _detect_denominator_zero,
    _detect_duplicate_source,
    _detect_follower_sum_as_reach,
    _detect_window_conflict,
)
from app.workers.contracts import MetricOperation, MetricRequest

TASK_ID = UUID("00000000-0000-4000-8000-000000001001")
SUBQ_ID = UUID("00000000-0000-4000-8000-000000001004")
SRC_A = UUID("00000000-0000-4000-8000-0000000000a1")
SRC_B = UUID("00000000-0000-4000-8000-0000000000b1")


def _req(**overrides: object) -> MetricRequest:
    kwargs = {
        "metric_request_id": uuid4(),
        "task_id": TASK_ID,
        "subquestion_id": SUBQ_ID,
        "operation": MetricOperation.SUM,
        "label": "test_metric",
        "unit": "count",
        "grain": "daily",
        "window": "2026-Q1",
        "timezone": "UTC",
        "entity_ids": (),
        "source_ids": (SRC_A, SRC_B),
        "claim_id": None,
    }
    kwargs.update(overrides)
    return MetricRequest(**kwargs)


class TestFollowerSumAsReach:
    def test_sum_on_follower_count_blocked(self) -> None:
        req = _req(label="total follower_count")
        reason = _detect_follower_sum_as_reach(req)
        assert reason == MetricBlockReason.FOLLOWER_SUM_AS_REACH

    def test_sum_on_followers_blocked(self) -> None:
        req = _req(label="sum of followers")
        reason = _detect_follower_sum_as_reach(req)
        assert reason == MetricBlockReason.FOLLOWER_SUM_AS_REACH

    def test_sum_on_follower_total_blocked(self) -> None:
        req = _req(label="follower_total")
        reason = _detect_follower_sum_as_reach(req)
        assert reason == MetricBlockReason.FOLLOWER_SUM_AS_REACH

    def test_sum_on_fans_blocked(self) -> None:
        req = _req(label="total fans")
        reason = _detect_follower_sum_as_reach(req)
        assert reason == MetricBlockReason.FOLLOWER_SUM_AS_REACH

    def test_sum_on_fan_count_blocked(self) -> None:
        req = _req(label="fan_count_sum")
        reason = _detect_follower_sum_as_reach(req)
        assert reason == MetricBlockReason.FOLLOWER_SUM_AS_REACH

    def test_sum_on_revenue_not_blocked(self) -> None:
        req = _req(label="total revenue")
        reason = _detect_follower_sum_as_reach(req)
        assert reason is None

    def test_count_on_followers_not_blocked(self) -> None:
        req = _req(label="follower count", operation=MetricOperation.COUNT)
        reason = _detect_follower_sum_as_reach(req)
        assert reason is None


class TestWindowConflict:
    def test_window_381_conflict_triggers(self) -> None:
        req = _req(window="381")
        reason = _detect_window_conflict(req)
        assert reason == MetricBlockReason.WINDOW_CONFLICT

    def test_window_245_conflict_triggers(self) -> None:
        req = _req(window="245")
        reason = _detect_window_conflict(req)
        assert reason == MetricBlockReason.WINDOW_CONFLICT

    def test_window_261_conflict_triggers(self) -> None:
        req = _req(window="261")
        reason = _detect_window_conflict(req)
        assert reason == MetricBlockReason.WINDOW_CONFLICT

    def test_window_2026_q1_does_not_trigger(self) -> None:
        req = _req(window="2026-Q1")
        reason = _detect_window_conflict(req)
        assert reason is None


class TestDenominatorZero:
    def test_ratio_operation(self) -> None:
        req = _req(operation=MetricOperation.RATIO, entity_ids=(SRC_A, SRC_B))
        reason = _detect_denominator_zero(req)
        assert reason is None

    def test_count_operation_not_checked(self) -> None:
        req = _req(operation=MetricOperation.COUNT)
        reason = _detect_denominator_zero(req)
        assert reason is None


class TestDuplicateSource:
    def test_duplicate_source_blocked(self) -> None:
        req = _req(source_ids=(SRC_A, SRC_A, SRC_B))
        reason = _detect_duplicate_source(req)
        assert reason == MetricBlockReason.DUPLICATE_SOURCE

    def test_all_distinct_passes(self) -> None:
        req = _req(source_ids=(SRC_A, SRC_B))
        reason = _detect_duplicate_source(req)
        assert reason is None

    def test_single_source_passes(self) -> None:
        req = _req(source_ids=(SRC_A,))
        reason = _detect_duplicate_source(req)
        assert reason is None

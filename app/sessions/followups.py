from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr
from app.sessions.contracts import SessionKey


class FollowUpIntent(StrEnum):
    """使用者追问意图分类。

    REUSE_BUNDLE: 纯解释/重组已有证据, 沿用同一 report version.
    REVISE_BUNDLE: 需要新来源/时间范围/指标, 产生新 report revision.
    SUPERSEDE: 新证据推翻旧 Claim, 旧版本保留但标记 superseded.
    """

    REUSE_BUNDLE = "reuse_bundle"
    REVISE_BUNDLE = "revise_bundle"
    SUPERSEDE = "supersede"


class ClassifyRequest(ContractModel):
    session_key: SessionKey
    original_thread_key: NonEmptyStr
    original_session_id: UUID
    followup_question: NonEmptyStr
    existing_claim_ids: tuple[UUID, ...] = ()
    new_source_count: int = Field(ge=0, default=0)
    new_time_range: bool = False
    new_metric: bool = False
    contradicts_prior: bool = False


class ClassifyResult(ContractModel):
    intent: FollowUpIntent
    reason: NonEmptyStr


class FollowUpClassifier(Protocol):
    """对追问意图分类的抽象。"""

    async def classify(self, request: ClassifyRequest) -> ClassifyResult: ...


class RuleBasedFollowUpClassifier:
    """基于规则的追问分类器。

    规则优先级:
    1. 不同 thread → 不回分类, 由调用方保证 ThreadIsolation.
    2. 新证据推翻旧 Claim → SUPERSEDE。
    3. 新来源/新时间范围/新指标 → REVISE_BUNDLE。
    4. 否则 → REUSE_BUNDLE。
    """

    async def classify(self, request: ClassifyRequest) -> ClassifyResult:
        if request.session_key.thread_key != request.original_thread_key:
            return ClassifyResult(
                intent=FollowUpIntent.REUSE_BUNDLE,
                reason="cross-thread followup: delegate to ThreadIsolation before classifying",
            )
        if request.contradicts_prior:
            return ClassifyResult(
                intent=FollowUpIntent.SUPERSEDE,
                reason="new evidence contradicts prior claims",
            )
        if request.new_source_count > 0 or request.new_time_range or request.new_metric:
            return ClassifyResult(
                intent=FollowUpIntent.REVISE_BUNDLE,
                reason="new sources, time range, or metrics required",
            )
        return ClassifyResult(
            intent=FollowUpIntent.REUSE_BUNDLE,
            reason="interpretation or reorganisation of existing evidence",
        )


class ThreadIsolation:
    """验证不同 thread 之间不共享 Working Context。"""

    @staticmethod
    def same_thread(key_a: SessionKey, key_b: SessionKey) -> bool:
        return (
            key_a.tenant_key == key_b.tenant_key
            and key_a.thread_key == key_b.thread_key
        )

    @staticmethod
    def allowed_to_share(
        key_a: SessionKey,
        key_b: SessionKey,
    ) -> bool:
        """只有同一 thread 才能共享 session 状态。"""
        return ThreadIsolation.same_thread(key_a, key_b)

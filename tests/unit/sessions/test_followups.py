from uuid import uuid4

import pytest

from app.sessions.contracts import SessionKey
from app.sessions.followups import (
    ClassifyRequest,
    FollowUpIntent,
    RuleBasedFollowUpClassifier,
    ThreadIsolation,
)


def _session_key(thread: str = "thread-alpha") -> SessionKey:
    return SessionKey(
        tenant_key="tenant-x",
        chat_id="chat-1",
        thread_key=thread,
        user_id=uuid4(),
        agent_profile="gtm",
    )


@pytest.mark.asyncio
async def test_pure_interpretation_classifies_as_reuse_bundle() -> None:
    classifier = RuleBasedFollowUpClassifier()
    key = _session_key()
    request = ClassifyRequest(
        session_key=key,
        original_thread_key=key.thread_key,
        original_session_id=uuid4(),
        followup_question="Can you explain the ROAS calculation in more detail?",
    )
    result = await classifier.classify(request)
    assert result.intent is FollowUpIntent.REUSE_BUNDLE


@pytest.mark.asyncio
async def test_new_source_classifies_as_revise_bundle() -> None:
    classifier = RuleBasedFollowUpClassifier()
    key = _session_key()
    request = ClassifyRequest(
        session_key=key,
        original_thread_key=key.thread_key,
        original_session_id=uuid4(),
        followup_question="Add the Q4 sales data to the report",
        new_source_count=3,
    )
    result = await classifier.classify(request)
    assert result.intent is FollowUpIntent.REVISE_BUNDLE


@pytest.mark.asyncio
async def test_new_time_range_classifies_as_revise_bundle() -> None:
    classifier = RuleBasedFollowUpClassifier()
    key = _session_key()
    request = ClassifyRequest(
        session_key=key,
        original_thread_key=key.thread_key,
        original_session_id=uuid4(),
        followup_question="Re-run for last 90 days instead of last 30",
        new_time_range=True,
    )
    result = await classifier.classify(request)
    assert result.intent is FollowUpIntent.REVISE_BUNDLE


@pytest.mark.asyncio
async def test_new_metric_classifies_as_revise_bundle() -> None:
    classifier = RuleBasedFollowUpClassifier()
    key = _session_key()
    request = ClassifyRequest(
        session_key=key,
        original_thread_key=key.thread_key,
        original_session_id=uuid4(),
        followup_question="Add LTV and churn to the analysis",
        new_metric=True,
    )
    result = await classifier.classify(request)
    assert result.intent is FollowUpIntent.REVISE_BUNDLE


@pytest.mark.asyncio
async def test_contradicts_prior_classifies_as_supersede() -> None:
    classifier = RuleBasedFollowUpClassifier()
    key = _session_key()
    request = ClassifyRequest(
        session_key=key,
        original_thread_key=key.thread_key,
        original_session_id=uuid4(),
        followup_question="The actual ROAS was 4.2, not 3.1 — the previous report is wrong",
        contradicts_prior=True,
    )
    result = await classifier.classify(request)
    assert result.intent is FollowUpIntent.SUPERSEDE


def test_same_thread_allows_sharing() -> None:
    key = _session_key("thread-a")
    assert ThreadIsolation.same_thread(key, key)
    assert ThreadIsolation.allowed_to_share(key, key)


def test_different_thread_blocks_sharing() -> None:
    key_a = _session_key("thread-a")
    key_b = _session_key("thread-b")
    assert not ThreadIsolation.same_thread(key_a, key_b)
    assert not ThreadIsolation.allowed_to_share(key_a, key_b)


def test_different_thread_key_never_shares() -> None:
    key_a = _session_key("root-a")
    key_b = _session_key("root-b")
    assert not ThreadIsolation.allowed_to_share(key_a, key_b)


@pytest.mark.asyncio
async def test_cross_thread_followup_still_classifies_as_reuse() -> None:
    classifier = RuleBasedFollowUpClassifier()
    key_current = _session_key("thread-beta")
    request = ClassifyRequest(
        session_key=key_current,
        original_thread_key="thread-alpha",
        original_session_id=uuid4(),
        followup_question="Give me the same report but for my context",
    )
    result = await classifier.classify(request)
    assert "cross-thread" in result.reason
    assert result.intent is FollowUpIntent.REUSE_BUNDLE

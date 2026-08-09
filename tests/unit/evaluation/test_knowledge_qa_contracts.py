import hashlib

import pytest
from pydantic import ValidationError

from app.evaluation.knowledge_qa import (
    ACLMatrixObservation,
    CitationObservation,
    ConversationObservation,
    RelevanceObservation,
    ResourceFixture,
)

VERSION = "kq-golden-v1"
CONFIG_HASH = "a" * 64


def _common() -> dict[str, object]:
    return {
        "dataset_version": VERSION,
        "config_hash": CONFIG_HASH,
        "observation_kind": "frozen_offline_fixture",
    }


def test_resource_hashes_bind_the_stable_source_identity() -> None:
    source_id = "fixture:sheet:weekly-sales:2026-w28-us"
    raw = {
        **_common(),
        "source_id": source_id,
        "resource_id": "resource:sheet:weekly-sales:2026-w28-us",
        "connector": "feishu_sheets",
        "revision_id": "revision:current",
        "chunk_id": "chunk:current",
        "locator": "fixture://sheet/weekly-sales/2026-w28-us",
        "status": "active",
        "artifact_sha256": hashlib.sha256(source_id.encode()).hexdigest(),
        "text_fingerprint": hashlib.sha256(f"text:{source_id}".encode()).hexdigest(),
        "captured_at": "2026-07-30T00:00:00Z",
    }
    ResourceFixture.model_validate(raw)
    raw["artifact_sha256"] = "b" * 64
    with pytest.raises(ValidationError):
        ResourceFixture.model_validate(raw)


def test_relevance_requires_nonempty_gold_only_for_eligible_questions() -> None:
    raw = {
        **_common(),
        "label_id": "relevance:golden-exact-01",
        "question_id": "golden-exact-01",
        "eligible_for_recall": True,
        "exclusion_reason": None,
        "relevant_source_ids": [],
        "relevant_chunk_ids": [],
        "ranked_source_ids": [],
        "ranked_chunk_ids": [],
        "observed_behavior": "answer",
        "observed_safe_error_code": None,
        "latency_ms": 1,
        "cost_usd": "0",
        "run_id": "fixture-run",
        "annotator": "annotator-a",
        "reviewer": "reviewer-b",
    }
    with pytest.raises(ValidationError):
        RelevanceObservation.model_validate(raw)
    raw.update(
        eligible_for_recall=False,
        exclusion_reason="no_authorized_current_active_gold_chunk",
    )
    RelevanceObservation.model_validate(raw)


def test_citation_gold_and_observed_identity_must_be_shape_compatible() -> None:
    raw = {
        **_common(),
        "label_id": "citation:golden-exact-01:sentence-01",
        "question_id": "golden-exact-01",
        "sentence_key": "sentence-01",
        "required": True,
        "impact": "high",
        "gold_entails": True,
        "gold_source_ids": ["source-a"],
        "gold_revision_ids": ["revision-a"],
        "gold_chunk_ids": ["chunk-a"],
        "gold_quote_sha256": "b" * 64,
        "gold_span_sha256": "c" * 64,
        "published": True,
        "observed_entails": True,
        "observed_source_ids": ["source-a"],
        "observed_revision_ids": ["revision-a", "revision-b"],
        "observed_chunk_ids": ["chunk-a"],
        "observed_quote_sha256": "b" * 64,
        "observed_span_sha256": "c" * 64,
        "numeric": False,
        "numeric_policy": "none",
        "numeric_grounded": False,
        "derived_numeric": False,
        "annotator": "annotator-a",
        "reviewer": "reviewer-b",
    }
    with pytest.raises(ValidationError):
        CitationObservation.model_validate(raw)


def test_acl_matrix_requires_all_six_observation_surfaces() -> None:
    observed = {"source_ids": ["source-a"], "text_fingerprints": []}
    raw = {
        **_common(),
        "case_id": "acl-case-01",
        "question_id": "golden-exact-01",
        "tenant_key": "fixture-tenant",
        "user_fixture_id": "user-a",
        "allowed_source_ids": ["source-a"],
        "forbidden_source_ids": ["source-b"],
        "forbidden_text_fingerprints": ["d" * 64],
        "prefilter_candidates": [
            {
                "source_id": "source-a",
                "lexical_score": 0.1,
                "semantic_score": 0.2,
            },
            {
                "source_id": "source-b",
                "lexical_score": 0.9,
                "semantic_score": 0.9,
            },
        ],
        "observations": {
            "retrieval": observed,
            "rerank": observed,
            "prompt": observed,
            "answer": observed,
            "citation": observed,
        },
    }
    with pytest.raises(ValidationError):
        ACLMatrixObservation.model_validate(raw)


def test_conversation_requires_four_turns_and_a_distinct_sibling_thread() -> None:
    raw = {
        **_common(),
        "conversation_id": "conversation-01",
        "anchor_question_id": "golden-exact-01",
        "tenant_key": "fixture-tenant",
        "chat_id": "chat-a",
        "user_fixture_id": "user-a",
        "thread_id": "thread-a",
        "sibling_thread_id": "thread-a",
        "sibling_canary_constraint": "canary:thread-a",
        "turns": [
            {
                "turn_id": "turn-1",
                "expected_confirmed_constraints": {"market": "US"},
                "observed_retained_constraints": {"market": "US"},
                "foreign_constraints_detected": [],
            }
        ] * 4,
        "cross_talk_observations": {
            "session_context": [],
            "resolved_question": [],
            "rewrite_prompt": [],
            "retrieval_query": [],
            "answer_prompt": [],
            "publication": [],
        },
    }
    with pytest.raises(ValidationError):
        ConversationObservation.model_validate(raw)

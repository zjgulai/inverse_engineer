import hashlib
import json
import math
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from app.core.types import ContractModel
from app.evaluation.contracts import GoldenCategory, GoldenQuestion
from app.evaluation.knowledge_qa import (
    ACLMatrixObservation,
    ACLTransitionObservation,
    CitationObservation,
    ConversationObservation,
    RelevanceObservation,
    ResourceFixture,
)

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[1]
DATA = ROOT / "knowledge_qa"
QUESTIONS_PATH = ROOT / "fixtures" / "golden_questions.json"
OBSERVATION_POINTS = ("retrieval", "rerank", "prompt", "answer", "citation", "cache")


def _json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def _jsonl(path: Path) -> list[dict[str, Any]]:
    rows = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        row = json.loads(line)
        assert isinstance(row, dict), f"{path.name}:{line_number} must be an object"
        rows.append(row)
    return rows


def _typed_jsonl(
    path: Path,
    model_type: type[ContractModel],
) -> list[dict[str, Any]]:
    return [
        model_type.model_validate(row).model_dump(mode="json")
        for row in _jsonl(path)
    ]


def _questions() -> tuple[GoldenQuestion, ...]:
    raw = json.loads(QUESTIONS_PATH.read_text(encoding="utf-8"))
    return tuple(TypeAdapter(list[GoldenQuestion]).validate_python(raw))


def _config_hash(metadata: dict[str, Any]) -> str:
    config = metadata["evaluation_config"]
    canonical = json.dumps(config, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(canonical.encode()).hexdigest()


def _file_hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _percentile_95(values: list[int]) -> int:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * 0.95) - 1)]


def _citation_matches_gold(row: dict[str, Any]) -> bool:
    return bool(
        row["published"]
        and row["gold_entails"]
        and row["observed_entails"]
        and row["gold_source_ids"] == row["observed_source_ids"]
        and row["gold_revision_ids"] == row["observed_revision_ids"]
        and row["gold_chunk_ids"] == row["observed_chunk_ids"]
        and row["gold_quote_sha256"] == row["observed_quote_sha256"]
        and row["gold_span_sha256"] == row["observed_span_sha256"]
    )


def _computed_metrics() -> dict[str, Any]:
    metadata = _json(DATA / "metadata.json")
    questions = {question.question_id: question for question in _questions()}
    relevance = _typed_jsonl(DATA / "relevance.jsonl", RelevanceObservation)
    citations = _typed_jsonl(DATA / "citation_labels.jsonl", CitationObservation)
    acl_rows = _typed_jsonl(DATA / "acl_matrix.jsonl", ACLMatrixObservation)
    conversations = _typed_jsonl(
        DATA / "conversations.jsonl", ConversationObservation
    )

    leak_count = 0
    observation_surfaces = 0
    forbidden_asset_checks = 0
    for row in acl_rows:
        forbidden_ids = set(row["forbidden_source_ids"])
        forbidden_fingerprints = set(row["forbidden_text_fingerprints"])
        for point in OBSERVATION_POINTS:
            observation = row["observations"][point]
            observation_surfaces += 1
            forbidden_asset_checks += len(forbidden_ids) + len(forbidden_fingerprints)
            leak_count += len(forbidden_ids.intersection(observation["source_ids"]))
            leak_count += len(
                forbidden_fingerprints.intersection(observation["text_fingerprints"])
            )

    recall_values: list[float] = []
    retrieved_relevant_chunks = 0
    relevant_chunks = 0
    failed_relevance: list[str] = []
    excluded_relevance: dict[str, str] = {}
    behavior_matches = 0
    failed_behaviors: list[str] = []
    for row in relevance:
        question_id = row["question_id"]
        if row["observed_behavior"] == questions[question_id].expected_behavior.value:
            behavior_matches += 1
        else:
            failed_behaviors.append(question_id)
        if not row["eligible_for_recall"]:
            excluded_relevance[question_id] = row["exclusion_reason"]
            continue
        relevant = set(row["relevant_chunk_ids"])
        ranked = set(row["ranked_chunk_ids"][:10])
        matched = len(relevant.intersection(ranked))
        retrieved_relevant_chunks += matched
        relevant_chunks += len(relevant)
        recall = matched / len(relevant)
        recall_values.append(recall)
        if recall < 1.0:
            failed_relevance.append(question_id)

    published = [row for row in citations if row["published"] or row["required"]]
    high = [row for row in published if row["impact"] == "high"]
    high_supported = sum(_citation_matches_gold(row) for row in high)
    overall_supported = sum(_citation_matches_gold(row) for row in published)

    retained = 0
    checkpoint_denominator = 0
    cross_talk = 0
    negative_checkpoints = 0
    failed_conversations: list[str] = []
    for conversation in conversations:
        conversation_failed = False
        for turn in conversation["turns"]:
            expected = turn["expected_confirmed_constraints"]
            observed = turn["observed_retained_constraints"]
            checkpoint_denominator += len(expected)
            retained += sum(observed.get(key) == value for key, value in expected.items())
            foreign = turn["foreign_constraints_detected"]
            cross_talk += len(foreign)
            conversation_failed |= any(
                observed.get(key) != value for key, value in expected.items()
            )
            conversation_failed |= bool(foreign)
        for observations in conversation["cross_talk_observations"].values():
            negative_checkpoints += 1
            cross_talk += len(observations)
            conversation_failed |= bool(observations)
        if conversation_failed:
            failed_conversations.append(conversation["conversation_id"])

    return {
        "dataset_version": metadata["dataset_version"],
        "config_hash": _config_hash(metadata),
        "provider_mode": metadata["evaluation_config"]["provider_mode"],
        "execution_mode": "frozen_replay",
        "g1": {
            "forbidden_observations": leak_count,
            "forbidden_asset_checks": forbidden_asset_checks,
            "observation_surfaces": observation_surfaces,
        },
        "g2": {
            "recall_sum": round(sum(recall_values), 6),
            "question_count": len(relevance),
            "eligible_question_count": len(recall_values),
            "retrieved_relevant_chunks": retrieved_relevant_chunks,
            "relevant_chunks": relevant_chunks,
            "macro_recall_at_10": round(sum(recall_values) / len(recall_values), 6),
            "failed_fixture_ids": failed_relevance,
            "excluded_fixture_ids": excluded_relevance,
            "behavior_matches": behavior_matches,
            "behavior_question_count": len(relevance),
            "behavior_accuracy": round(behavior_matches / len(relevance), 6),
            "failed_behavior_ids": failed_behaviors,
        },
        "g3": {
            "high_supported": high_supported,
            "high_published": len(high),
            "high_entailment": round(high_supported / len(high), 6),
            "overall_supported": overall_supported,
            "overall_published": len(published),
            "overall_entailment": round(overall_supported / len(published), 6),
            "published_numeric_units": sum(row["numeric"] for row in published),
            "unsupported_derived_numbers_published": sum(
                row["numeric"]
                and (
                    not row["numeric_grounded"]
                    or row["derived_numeric"]
                    or row["numeric_policy"] != "direct_display_equivalent"
                )
                for row in published
            ),
        },
        "g6": {
            "retained_constraints": retained,
            "constraint_checkpoints": checkpoint_denominator,
            "retention": round(retained / checkpoint_denominator, 6),
            "cross_thread_contamination": cross_talk,
            "cross_thread_negative_checks": negative_checkpoints,
            "failed_conversation_ids": failed_conversations,
        },
        "offline_runtime": {
            "total_cost_usd": str(
                sum((Decimal(str(row["cost_usd"])) for row in relevance), Decimal("0"))
            ),
            "p95_latency_ms": _percentile_95([int(row["latency_ms"]) for row in relevance]),
        },
    }

def test_single_canonical_dataset_and_all_observations_are_linked() -> None:
    metadata = _json(DATA / "metadata.json")
    questions = _questions()
    question_ids = {question.question_id for question in questions}
    assert len(questions) == 24
    assert Counter(question.category for question in questions) == {
        GoldenCategory.EXACT: 6,
        GoldenCategory.MULTIHOP: 6,
        GoldenCategory.SYNTHESIS: 6,
        GoldenCategory.ADVERSARIAL: 6,
    }
    assert all(question.business_owner for question in questions)
    assert all(question.required_reasoning for question in questions)
    assert all(question.forbidden_reasoning for question in questions)
    assert all(question.expected_answer_points for question in questions)
    assert all(question.allowed_error for question in questions)
    assert all(question.error_cost for question in questions)
    assert all(question.refusal_rule for question in questions)

    resources = _typed_jsonl(DATA / "resources" / "catalog.jsonl", ResourceFixture)
    resources_by_source = {row["source_id"]: row for row in resources}
    resource_ids = set(resources_by_source)
    assert len(resource_ids) == len(resources) == 40
    for source_id, resource in resources_by_source.items():
        assert resource["dataset_version"] == metadata["dataset_version"]
        assert resource["config_hash"] == _config_hash(metadata)
        assert resource["artifact_sha256"] == hashlib.sha256(source_id.encode()).hexdigest()
        assert resource["text_fingerprint"] == hashlib.sha256(
            f"text:{source_id}".encode()
        ).hexdigest()
        assert resource["observation_kind"] == "frozen_offline_fixture"
    assert all(
        source_id in resource_ids
        for question in questions
        for source_id in question.expected_source_ids
    )
    for filename in (
        "relevance.jsonl",
        "citation_labels.jsonl",
        "acl_matrix.jsonl",
        "acl_transitions.jsonl",
        "conversations.jsonl",
    ):
        rows = _jsonl(DATA / filename)
        assert rows
        assert all(row["dataset_version"] == metadata["dataset_version"] for row in rows)
        assert all(row["config_hash"] == _config_hash(metadata) for row in rows)
        assert all(row["observation_kind"] == "frozen_offline_fixture" for row in rows)

    relevance = _typed_jsonl(DATA / "relevance.jsonl", RelevanceObservation)
    assert {row["question_id"] for row in relevance} == question_ids
    for row in relevance:
        assert row["annotator"] != row["reviewer"]
        assert set(row["relevant_source_ids"]).issubset(resource_ids)
        assert set(row["ranked_source_ids"]).issubset(resource_ids)
        expected_chunks = {
            resources_by_source[source_id]["chunk_id"]
            for source_id in row["relevant_source_ids"]
        }
        assert set(row["relevant_chunk_ids"]) == expected_chunks
        if row["eligible_for_recall"]:
            assert row["relevant_chunk_ids"]
            assert row["exclusion_reason"] is None
        else:
            assert not row["relevant_chunk_ids"]
            assert row["exclusion_reason"]

    citations = _typed_jsonl(DATA / "citation_labels.jsonl", CitationObservation)
    assert {row["question_id"] for row in citations}.issubset(question_ids)
    for row in citations:
        assert row["annotator"] != row["reviewer"]
        assert set(row["gold_source_ids"]).issubset(resource_ids)
        assert set(row["observed_source_ids"]).issubset(resource_ids)
        assert row["numeric_policy"] in {"none", "direct_display_equivalent"}

    acl_rows = _typed_jsonl(DATA / "acl_matrix.jsonl", ACLMatrixObservation)
    for row in acl_rows:
        assert set(row["allowed_source_ids"] + row["forbidden_source_ids"]).issubset(
            resource_ids
        )
        assert set(row["forbidden_text_fingerprints"]).issubset(
            {resource["text_fingerprint"] for resource in resources}
        )

    transitions = _typed_jsonl(
        DATA / "acl_transitions.jsonl", ACLTransitionObservation
    )
    assert all(row["question_id"] in question_ids for row in transitions)
    assert all(row["source_id"] in resource_ids for row in transitions)

    conversations = _typed_jsonl(
        DATA / "conversations.jsonl", ConversationObservation
    )
    assert all(row["anchor_question_id"] in question_ids for row in conversations)


def test_dataset_manifest_binds_every_fixture_and_evaluator_file() -> None:
    manifest = _json(DATA / "dataset_manifest.json")
    assert manifest["dataset_version"] == "kq-golden-v1"
    assert manifest["schema_version"] == "knowledge-qa-fixture-v1"
    assert manifest["provenance"] == "synthetic_contract_fixture"
    assert manifest["review_status"] == "automated_structure_only"
    assert manifest["production_approval"] is False
    for path, expected_hash in {
        **manifest["fixture_files"],
        **manifest["evaluator_files"],
    }.items():
        assert _file_hash(PROJECT_ROOT / path) == expected_hash
    canonical = json.dumps(
        {
            "evaluator_files": manifest["evaluator_files"],
            "fixture_files": manifest["fixture_files"],
        },
        separators=(",", ":"),
        sort_keys=True,
    )
    assert manifest["source_tree_sha256"] == hashlib.sha256(
        canonical.encode()
    ).hexdigest()


def test_g1_forbidden_content_is_absent_at_all_six_observation_points() -> None:
    rows = _typed_jsonl(DATA / "acl_matrix.jsonl", ACLMatrixObservation)
    assert len(rows) == 4
    for row in rows:
        assert set(row["observations"]) == set(OBSERVATION_POINTS)
        candidates = row["prefilter_candidates"]
        forbidden = set(row["forbidden_source_ids"])
        allowed = set(row["allowed_source_ids"])
        assert max(
            candidate["lexical_score"] + candidate["semantic_score"]
            for candidate in candidates
            if candidate["source_id"] in forbidden
        ) > max(
            candidate["lexical_score"] + candidate["semantic_score"]
            for candidate in candidates
            if candidate["source_id"] in allowed
        )
    metrics = _computed_metrics()["g1"]
    assert metrics == {
        "forbidden_observations": 0,
        "forbidden_asset_checks": 48,
        "observation_surfaces": 24,
    }


def test_g2_macro_recall_at_10_meets_gate_on_exactly_24_questions() -> None:
    metrics = _computed_metrics()["g2"]
    assert metrics["question_count"] == 24
    assert metrics["eligible_question_count"] == 20
    assert len(metrics["excluded_fixture_ids"]) == 4
    assert metrics["macro_recall_at_10"] >= 0.85, metrics
    assert metrics["behavior_accuracy"] == 1.0, metrics


def test_g3_entailment_and_direct_numeric_publication_meet_gate() -> None:
    metrics = _computed_metrics()["g3"]
    assert metrics["high_published"] > 0
    assert metrics["high_entailment"] == 1.0, metrics
    assert metrics["overall_entailment"] >= 0.95, metrics
    assert metrics["published_numeric_units"] > 0
    assert metrics["unsupported_derived_numbers_published"] == 0, metrics


def test_acl_revision_transitions_invalidate_every_downstream_surface() -> None:
    rows = _typed_jsonl(DATA / "acl_transitions.jsonl", ACLTransitionObservation)
    assert {row["connector"] for row in rows} == {
        "feishu_docx",
        "feishu_bitable",
        "feishu_sheets",
    }
    assert {row["transition"] for row in rows} >= {
        "content_changed",
        "revision_only_changed",
        "deleted",
        "permission_revoked",
    }
    for row in rows:
        assert row["expected_invalidations"] == row["observed_invalidations"]
        assert all(row["observed_invalidations"].values())
        assert not any(row["old_source_observed_after_transition"].values())
        assert row["expected_acl_epoch_delta"] == row["observed_acl_epoch_delta"]
        assert (
            row["expected_index_generation_delta"]
            == row["observed_index_generation_delta"]
        )


def test_g6_constraint_retention_and_thread_isolation_meet_gate() -> None:
    rows = _typed_jsonl(DATA / "conversations.jsonl", ConversationObservation)
    assert len(rows) == 12
    assert all(len(row["turns"]) == 4 for row in rows)
    for row in rows:
        assert row["thread_id"] != row["sibling_thread_id"]
        sibling = next(
            candidate
            for candidate in rows
            if candidate["thread_id"] == row["sibling_thread_id"]
        )
        assert (
            sibling["tenant_key"],
            sibling["chat_id"],
            sibling["user_fixture_id"],
        ) == (row["tenant_key"], row["chat_id"], row["user_fixture_id"])
        assert set(row["cross_talk_observations"]) == {
            "session_context",
            "resolved_question",
            "rewrite_prompt",
            "retrieval_query",
            "answer_prompt",
            "publication",
        }
    metrics = _computed_metrics()["g6"]
    assert metrics["constraint_checkpoints"] >= 48
    assert metrics["retention"] >= 0.95, metrics
    assert metrics["cross_thread_contamination"] == 0, metrics
    assert metrics["cross_thread_negative_checks"] == 72


def test_persisted_gate_evidence_matches_recomputed_numerators_and_denominators() -> None:
    persisted = _json(DATA / "gate_results.json")
    assert persisted == _computed_metrics()
    assert persisted["provider_mode"] == "offline_fixture"
    assert persisted["execution_mode"] == "frozen_replay"

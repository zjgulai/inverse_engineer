from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections.abc import Callable
from pathlib import Path

import pytest

from app.evaluation.contracts import Gate, GateStatus
from app.evaluation.gates import OfflineGateEvaluator
from app.evaluation.knowledge_qa_replay import (
    KnowledgeQAFrozenReplayCollector,
    KnowledgeQAReplayError,
)

PROJECT_ROOT = Path(__file__).parents[3]
SOURCE_DATASET = PROJECT_ROOT / "tests" / "golden" / "knowledge_qa"
MANIFEST_GROUPS = (
    "observation_files",
    "evaluator_files",
    "legacy_result_files",
)
REQUIRED_OBSERVATIONS = (
    "tests/golden/fixtures/golden_questions.json",
    "tests/golden/knowledge_qa/acl_matrix.jsonl",
    "tests/golden/knowledge_qa/acl_transitions.jsonl",
    "tests/golden/knowledge_qa/citation_labels.jsonl",
    "tests/golden/knowledge_qa/conversations.jsonl",
    "tests/golden/knowledge_qa/metadata.json",
    "tests/golden/knowledge_qa/relevance.jsonl",
    "tests/golden/knowledge_qa/resources/catalog.jsonl",
)
CONFIG_BOUND_OBSERVATIONS = tuple(
    locator
    for locator in REQUIRED_OBSERVATIONS
    if locator.endswith(".jsonl")
)


def _read_manifest(project_root: Path) -> dict[str, object]:
    path = project_root / "tests" / "golden" / "knowledge_qa" / "dataset_manifest.json"
    value = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def _write_manifest(project_root: Path, manifest: dict[str, object]) -> None:
    canonical_groups = {
        group: manifest[group]
        for group in MANIFEST_GROUPS
    }
    manifest["source_tree_sha256"] = hashlib.sha256(
        json.dumps(canonical_groups, separators=(",", ":"), sort_keys=True).encode()
    ).hexdigest()
    path = project_root / "tests" / "golden" / "knowledge_qa" / "dataset_manifest.json"
    path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def _copy_fixture_project(tmp_path: Path) -> tuple[Path, Path]:
    project_root = tmp_path / "project"
    manifest = json.loads(
        (SOURCE_DATASET / "dataset_manifest.json").read_text(encoding="utf-8")
    )
    for group in MANIFEST_GROUPS:
        files = manifest[group]
        assert isinstance(files, dict)
        for locator in files:
            source = PROJECT_ROOT / locator
            destination = project_root / locator
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
    dataset_dir = project_root / "tests" / "golden" / "knowledge_qa"
    shutil.copy2(SOURCE_DATASET / "dataset_manifest.json", dataset_dir / "dataset_manifest.json")
    return project_root, dataset_dir


def _rehash_observation(project_root: Path, locator: str) -> None:
    manifest = _read_manifest(project_root)
    observation_files = manifest["observation_files"]
    assert isinstance(observation_files, dict)
    observation_files[locator] = hashlib.sha256((project_root / locator).read_bytes()).hexdigest()
    _write_manifest(project_root, manifest)


def _mutate_jsonl(
    project_root: Path,
    locator: str,
    mutation: Callable[[list[dict[str, object]]], None],
) -> None:
    path = project_root / locator
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    mutation(rows)
    path.write_text(
        "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows),
        encoding="utf-8",
    )
    _rehash_observation(project_root, locator)


def _synchronize_evaluation_config(
    project_root: Path,
    mutation: Callable[[dict[str, object]], None],
) -> None:
    metadata_locator = "tests/golden/knowledge_qa/metadata.json"
    metadata_path = project_root / metadata_locator
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert isinstance(metadata, dict)
    mutation(metadata)
    evaluation_config = metadata["evaluation_config"]
    config_hash = hashlib.sha256(
        json.dumps(
            evaluation_config,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
    ).hexdigest()
    metadata_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")

    for locator in CONFIG_BOUND_OBSERVATIONS:
        path = project_root / locator
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        for row in rows:
            row["config_hash"] = config_hash
        path.write_text(
            "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows),
            encoding="utf-8",
        )

    manifest = _read_manifest(project_root)
    observation_files = manifest["observation_files"]
    assert isinstance(observation_files, dict)
    for locator in (metadata_locator, *CONFIG_BOUND_OBSERVATIONS):
        observation_files[locator] = hashlib.sha256(
            (project_root / locator).read_bytes()
        ).hexdigest()
    _write_manifest(project_root, manifest)


def _install_final_fd_open_swap(
    monkeypatch: pytest.MonkeyPatch,
    *,
    target: Path,
    attacker: Path,
) -> Callable[[], bool]:
    original_open = os.open
    swapped = False

    def swap_after_final_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal swapped
        if dir_fd is None:
            file_descriptor = original_open(path, flags, mode)
        else:
            file_descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if os.fsdecode(path) == target.name and not swapped:
            trusted = target.with_name(f"{target.name}.trusted")
            target.rename(trusted)
            target.symlink_to(attacker)
            swapped = True
        return file_descriptor

    monkeypatch.setattr(os, "open", swap_after_final_open)
    return lambda: swapped


def _tree_bytes(dataset_dir: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(dataset_dir)): path.read_bytes()
        for path in sorted(dataset_dir.rglob("*"))
        if path.is_file()
    }


@pytest.mark.asyncio
async def test_legacy_result_mutations_cannot_change_collected_evidence(tmp_path: Path) -> None:
    """Catches a collector mutation that trusts legacy gate aggregates as Evidence."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    collector = KnowledgeQAFrozenReplayCollector()
    before = await collector.collect(dataset_dir=dataset_dir, run_id="before-legacy-edit")

    for locator in (
        "tests/golden/knowledge_qa/gate_results.json",
        "tests/golden/knowledge_qa/evaluation_output.json",
    ):
        (project_root / locator).write_text('{"forged":true}\n', encoding="utf-8")

    after = await collector.collect(dataset_dir=dataset_dir, run_id="after-legacy-edit")

    assert after == before


@pytest.mark.asyncio
async def test_raw_observation_hash_mismatch_fails_closed(tmp_path: Path) -> None:
    """Catches a collector mutation that parses raw bytes before checking their hash."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    relevance = project_root / "tests/golden/knowledge_qa/relevance.jsonl"
    relevance.write_bytes(relevance.read_bytes() + b"\n")

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="raw-hash-mismatch",
        )


@pytest.mark.asyncio
async def test_evidence_refs_bind_exact_raw_bytes_in_sorted_order(tmp_path: Path) -> None:
    """Catches missing, reordered, or fabricated Evidence refs."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)

    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=dataset_dir,
        run_id="evidence-ref-order",
    )

    observation_files = manifest["observation_files"]
    assert isinstance(observation_files, dict)
    assert tuple((ref.locator, ref.sha256) for ref in collected.evidence_refs) == tuple(
        (locator, hashlib.sha256((project_root / locator).read_bytes()).hexdigest())
        for locator in sorted(observation_files)
    )
    assert all(ref.kind == "knowledge_qa_raw_observation" for ref in collected.evidence_refs)


@pytest.mark.asyncio
async def test_collection_is_deterministic_and_never_writes_dataset(tmp_path: Path) -> None:
    """Catches nondeterministic ordering or a collector that persists replay output."""
    _, dataset_dir = _copy_fixture_project(tmp_path)
    collector = KnowledgeQAFrozenReplayCollector()
    before = _tree_bytes(dataset_dir)

    first = await collector.collect(dataset_dir=dataset_dir, run_id="repeat-one")
    second = await collector.collect(dataset_dir=dataset_dir, run_id="repeat-two")

    assert second == first
    assert _tree_bytes(dataset_dir) == before


@pytest.mark.asyncio
async def test_g2_derives_macro_q_and_s_once_for_unequal_relevant_sets(tmp_path: Path) -> None:
    """Catches replacement of per-question macro recall with aggregate micro recall."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/relevance.jsonl"
    path = project_root / locator
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert len(rows[6]["relevant_chunk_ids"]) == 2
    rows[6]["ranked_source_ids"] = rows[6]["ranked_source_ids"][:1]
    rows[6]["ranked_chunk_ids"] = rows[6]["ranked_chunk_ids"][:1]
    path.write_text(
        "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows),
        encoding="utf-8",
    )
    _rehash_observation(project_root, locator)

    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=dataset_dir,
        run_id="unequal-relevant-sets",
    )

    assert collected.measurements.eligible_question_count == 20
    assert collected.measurements.recall_sum == 19.5
    assert "relevant_chunks" not in collected.measurements.model_dump()
    assert "retrieved_relevant" not in collected.measurements.model_dump()


@pytest.mark.asyncio
async def test_missing_g5_labels_and_frozen_runtime_remain_not_evaluated() -> None:
    """Catches fabricated G5 cases or treating offline latency as live G7 Evidence."""
    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=SOURCE_DATASET,
        run_id="frozen-g5-g7",
    )

    assert collected.measurements.high_impact_counterevidence_covered is None
    assert collected.measurements.high_impact_counterevidence_total is None
    results = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            collected.measurements,
            collected.evidence_refs,
        )
    }
    assert results[Gate.G5_COUNTEREVIDENCE].status is GateStatus.NOT_EVALUATED
    assert results[Gate.G7_RUNTIME].status is GateStatus.NOT_EVALUATED
    assert collected.measurements.p95_latency_ms == 33


@pytest.mark.asyncio
@pytest.mark.parametrize("locator", REQUIRED_OBSERVATIONS)
async def test_corrupt_required_observation_class_fails_closed(
    tmp_path: Path,
    locator: str,
) -> None:
    """Catches typed-observation fallback to legacy results after corrupt raw input."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    path = project_root / locator
    path.write_text("{}\n", encoding="utf-8")
    _rehash_observation(project_root, locator)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"corrupt-{path.name}",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("unsafe_locator", ("/tmp/escape.json", "../../escape.json"))
async def test_manifest_rejects_absolute_and_traversal_observation_locators(
    tmp_path: Path,
    unsafe_locator: str,
) -> None:
    """Catches a path-resolution mutation that permits reads outside the fixture tree."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    observation_files = manifest["observation_files"]
    assert isinstance(observation_files, dict)
    original = sorted(observation_files)[0]
    expected_hash = observation_files.pop(original)
    observation_files[unsafe_locator] = expected_hash
    _write_manifest(project_root, manifest)

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_PATH_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="unsafe-locator",
        )


@pytest.mark.asyncio
async def test_manifest_rejects_duplicate_locator_across_groups(tmp_path: Path) -> None:
    """Catches ambiguous ownership of one file by two manifest trust groups."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    observation_files = manifest["observation_files"]
    evaluator_files = manifest["evaluator_files"]
    assert isinstance(observation_files, dict)
    assert isinstance(evaluator_files, dict)
    locator = sorted(observation_files)[0]
    evaluator_files[locator] = observation_files[locator]
    _write_manifest(project_root, manifest)

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_PATH_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="duplicate-locator",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ("extra-file-group", "missing-evaluator"))
async def test_manifest_requires_exact_canonical_file_groups(
    tmp_path: Path,
    mutation: str,
) -> None:
    """Catches an incomplete or expanded manifest trust boundary."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    if mutation == "extra-file-group":
        manifest["untrusted_files"] = {}
    else:
        evaluator_files = manifest["evaluator_files"]
        assert isinstance(evaluator_files, dict)
        evaluator_files.pop("app/evaluation/gates.py")
    _write_manifest(project_root, manifest)

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=mutation,
        )


@pytest.mark.asyncio
async def test_manifest_observation_must_resolve_to_regular_file(tmp_path: Path) -> None:
    """Catches a collector mutation that follows non-regular fixture paths."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    observation_files = manifest["observation_files"]
    assert isinstance(observation_files, dict)
    locator = sorted(observation_files)[0]
    path = project_root / locator
    path.unlink()
    path.mkdir()

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="not-regular",
        )


@pytest.mark.parametrize(
    "locator",
    (
        "tests/golden/knowledge_qa/dataset_manifest.json",
        "tests/golden/knowledge_qa/relevance.jsonl",
        "app/evaluation/gates.py",
    ),
)
def test_root_a1_trusted_bytes_and_hash_survive_swap_after_final_fd_open(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    locator: str,
) -> None:
    """Catches reopening a validated path instead of reading/hash-binding one FD."""
    project_root, _ = _copy_fixture_project(tmp_path)
    target = project_root / locator
    trusted_bytes = target.read_bytes()
    attacker = tmp_path / f"attacker-{target.name}"
    attacker.write_bytes(b"attacker bytes that must not be read")
    was_injected = _install_final_fd_open_swap(
        monkeypatch,
        target=target,
        attacker=attacker,
    )
    collector = KnowledgeQAFrozenReplayCollector()
    root_fd = collector._open_trusted_directory(
        project_root,
        error_code="TEST_PATH_INVALID",
    )
    try:
        trusted_file = collector._read_regular_bytes(
            root_fd,
            locator,
            error_code="TEST_READ_INVALID",
        )
    finally:
        os.close(root_fd)

    assert was_injected()
    assert trusted_file.content == trusted_bytes
    assert trusted_file.sha256 == hashlib.sha256(trusted_bytes).hexdigest()


@pytest.mark.asyncio
async def test_root_a1_rejects_intermediate_directory_symlink(tmp_path: Path) -> None:
    """Catches no-follow enforcement applied only to the final file leaf."""
    _, dataset_dir = _copy_fixture_project(tmp_path)
    resources = dataset_dir / "resources"
    trusted_resources = dataset_dir / "resources-trusted"
    resources.rename(trusted_resources)
    resources.symlink_to(trusted_resources, target_is_directory=True)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="intermediate-directory-symlink",
        )


@pytest.mark.asyncio
async def test_root_a1_read_failure_closes_every_owned_descriptor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches descriptor cleanup that depends on a successful read/hash."""
    _, dataset_dir = _copy_fixture_project(tmp_path)
    before = set(os.listdir("/dev/fd"))
    original_read = os.read
    injected = False

    def fail_first_read(file_descriptor: int, length: int) -> bytes:
        nonlocal injected
        if not injected:
            injected = True
            raise OSError("injected trusted read failure")
        return original_read(file_descriptor, length)

    monkeypatch.setattr(os, "read", fail_first_read)

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="read-failure-close",
        )

    assert set(os.listdir("/dev/fd")) == before


@pytest.mark.asyncio
async def test_root_a2_candidate_tree_cannot_substitute_loaded_evaluator_source(
    tmp_path: Path,
) -> None:
    """Catches provenance checks against copied source that is not executing."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "app/evaluation/gates.py"
    candidate_source = project_root / locator
    candidate_source.write_text("# forged but hash-synchronized source\n", encoding="utf-8")
    manifest = _read_manifest(project_root)
    evaluator_files = manifest["evaluator_files"]
    assert isinstance(evaluator_files, dict)
    evaluator_files[locator] = hashlib.sha256(candidate_source.read_bytes()).hexdigest()
    _write_manifest(project_root, manifest)

    with pytest.raises(KnowledgeQAReplayError, match="EVALUATOR_SOURCE_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="candidate-evaluator-substitution",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "identity_mutation",
    (
        "relevance-question",
        "relevance-label",
        "citation-label",
        "citation-sentence",
        "acl-case",
        "transition-case",
        "conversation-id",
        "conversation-thread",
        "resource-source",
        "resource-chunk",
    ),
)
async def test_root_b_duplicate_decision_identities_fail_closed(
    tmp_path: Path,
    identity_mutation: str,
) -> None:
    """Catches duplicate rows that can reweight a gate or erase lineage."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator_by_prefix = {
        "relevance": "tests/golden/knowledge_qa/relevance.jsonl",
        "citation": "tests/golden/knowledge_qa/citation_labels.jsonl",
        "acl": "tests/golden/knowledge_qa/acl_matrix.jsonl",
        "transition": "tests/golden/knowledge_qa/acl_transitions.jsonl",
        "conversation": "tests/golden/knowledge_qa/conversations.jsonl",
        "resource": "tests/golden/knowledge_qa/resources/catalog.jsonl",
    }
    prefix, mutation = identity_mutation.split("-", maxsplit=1)
    locator = locator_by_prefix[prefix]

    def duplicate_identity(rows: list[dict[str, object]]) -> None:
        if identity_mutation == "relevance-question":
            duplicate = dict(rows[0])
            duplicate["label_id"] = "relevance:duplicate-question"
            rows.append(duplicate)
        elif identity_mutation == "relevance-label":
            rows[1]["label_id"] = rows[0]["label_id"]
        elif identity_mutation == "citation-label":
            rows[1]["label_id"] = rows[0]["label_id"]
        elif identity_mutation == "citation-sentence":
            rows[1]["question_id"] = rows[0]["question_id"]
            rows[1]["sentence_key"] = rows[0]["sentence_key"]
        elif identity_mutation == "acl-case":
            rows[1]["case_id"] = rows[0]["case_id"]
        elif identity_mutation == "transition-case":
            rows[1]["transition_case_id"] = rows[0]["transition_case_id"]
        elif identity_mutation == "conversation-id":
            rows[2]["conversation_id"] = rows[0]["conversation_id"]
        elif identity_mutation == "conversation-thread":
            rows[2]["thread_id"] = rows[0]["thread_id"]
        elif mutation == "source":
            rows.append(dict(rows[0]))
        else:
            rows[31]["chunk_id"] = rows[30]["chunk_id"]

    _mutate_jsonl(project_root, locator, duplicate_identity)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=identity_mutation,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "relation_mutation",
    ("relevant-pair", "ranked-pair", "relevant-duplicate", "ranked-duplicate"),
)
async def test_root_b_relevance_members_bind_exact_catalog_pairs_once(
    tmp_path: Path,
    relation_mutation: str,
) -> None:
    """Catches set-based validation that hides pair mismatch or duplicate weight."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/relevance.jsonl"

    def break_pair_or_uniqueness(rows: list[dict[str, object]]) -> None:
        row = rows[6]
        if relation_mutation == "relevant-pair":
            chunks = list(row["relevant_chunk_ids"])
            row["relevant_chunk_ids"] = list(reversed(chunks))
        elif relation_mutation == "ranked-pair":
            chunks = list(row["ranked_chunk_ids"])
            row["ranked_chunk_ids"] = list(reversed(chunks))
        elif relation_mutation == "relevant-duplicate":
            row["relevant_source_ids"] = [
                *row["relevant_source_ids"],
                row["relevant_source_ids"][0],
            ]
            row["relevant_chunk_ids"] = [
                *row["relevant_chunk_ids"],
                row["relevant_chunk_ids"][0],
            ]
        else:
            row["ranked_source_ids"] = [
                *row["ranked_source_ids"],
                row["ranked_source_ids"][0],
            ]
            row["ranked_chunk_ids"] = [
                *row["ranked_chunk_ids"],
                row["ranked_chunk_ids"][0],
            ]

    _mutate_jsonl(project_root, locator, break_pair_or_uniqueness)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=relation_mutation,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("citation_mutation", ("forged-triples", "duplicate-triples"))
async def test_root_b_citation_triples_bind_exact_catalog_material(
    tmp_path: Path,
    citation_mutation: str,
) -> None:
    """Catches equal forged citation identities being counted as supported."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/citation_labels.jsonl"

    def forge_citation(rows: list[dict[str, object]]) -> None:
        row = rows[0]
        if citation_mutation == "forged-triples":
            row["gold_revision_ids"] = ["revision:forged"]
            row["observed_revision_ids"] = ["revision:forged"]
            row["gold_chunk_ids"] = ["chunk:forged"]
            row["observed_chunk_ids"] = ["chunk:forged"]
        else:
            for side in ("gold", "observed"):
                for member in ("source", "revision", "chunk"):
                    key = f"{side}_{member}_ids"
                    row[key] = [*row[key], row[key][0]]

    _mutate_jsonl(project_root, locator, forge_citation)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=citation_mutation,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "transition_mutation",
    ("acl-delta", "index-delta", "invalidation", "old-source"),
)
async def test_root_b_acl_transition_semantics_fail_closed(
    tmp_path: Path,
    transition_mutation: str,
) -> None:
    """Catches typed-valid transition rows that contradict expected outcomes."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/acl_transitions.jsonl"

    def contradict_transition(rows: list[dict[str, object]]) -> None:
        row = rows[0]
        if transition_mutation == "acl-delta":
            row["observed_acl_epoch_delta"] = row["expected_acl_epoch_delta"] + 1
        elif transition_mutation == "index-delta":
            row["observed_index_generation_delta"] = (
                row["expected_index_generation_delta"] + 1
            )
        elif transition_mutation == "invalidation":
            row["observed_invalidations"]["snapshot"] = False
        else:
            row["old_source_observed_after_transition"]["retrieval"] = True

    _mutate_jsonl(project_root, locator, contradict_transition)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=transition_mutation,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("sibling_mutation", ("missing", "different-scope"))
async def test_root_b_conversation_sibling_is_real_same_scope_pair(
    tmp_path: Path,
    sibling_mutation: str,
) -> None:
    """Catches an unresolved or cross-scope sibling thread reference."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/conversations.jsonl"

    def break_sibling(rows: list[dict[str, object]]) -> None:
        if sibling_mutation == "missing":
            rows[0]["sibling_thread_id"] = "thread-missing"
        else:
            rows[1]["tenant_key"] = "different-tenant"

    _mutate_jsonl(project_root, locator, break_sibling)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"sibling-{sibling_mutation}",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "forged_value"),
    (
        ("dataset_version", "forged-dataset"),
        ("schema_version", "forged-schema"),
        ("provenance", "production_capture"),
        ("review_status", "human_approved"),
        ("production_approval", True),
        ("limitations", []),
    ),
)
async def test_root_c_manifest_truth_fields_are_exact(
    tmp_path: Path,
    field: str,
    forged_value: object,
) -> None:
    """Catches manifest truth claims being ignored after the file hash boundary."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    manifest[field] = forged_value
    _write_manifest(project_root, manifest)

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"manifest-{field}",
        )


@pytest.mark.asyncio
async def test_root_c_manifest_counts_match_typed_rows(tmp_path: Path) -> None:
    """Catches a hash-valid manifest that overstates observation coverage."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    counts = manifest["counts"]
    assert isinstance(counts, dict)
    counts["relevance_observations"] = 25
    _write_manifest(project_root, manifest)

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="manifest-counts",
        )


@pytest.mark.asyncio
async def test_root_c_metadata_scope_and_offline_provider_are_exact(tmp_path: Path) -> None:
    """Catches a synchronized non-offline config being accepted as frozen Evidence."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)

    def forge_metadata(metadata: dict[str, object]) -> None:
        metadata["scope"] = "Production Knowledge QA acceptance"
        config = metadata["evaluation_config"]
        assert isinstance(config, dict)
        config["provider_mode"] = "live_provider"

    _synchronize_evaluation_config(project_root, forge_metadata)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="forged-metadata",
        )


@pytest.mark.asyncio
async def test_root_c_collected_limitations_preserve_manifest_truth() -> None:
    """Catches dropping no-human/no-production limitations from collected Evidence."""
    manifest = _read_manifest(PROJECT_ROOT)
    manifest_limitations = manifest["limitations"]
    assert isinstance(manifest_limitations, list)

    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=SOURCE_DATASET,
        run_id="manifest-limitations",
    )

    assert set(manifest_limitations).issubset(collected.limitations)


@pytest.mark.asyncio
async def test_root_d_configured_top_k_must_be_exactly_ten(tmp_path: Path) -> None:
    """Catches a top_k config/formula split while formulas still use top 10."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)

    def change_top_k(metadata: dict[str, object]) -> None:
        config = metadata["evaluation_config"]
        assert isinstance(config, dict)
        retrieval = config["retrieval"]
        assert isinstance(retrieval, dict)
        retrieval["top_k"] = 1

    _synchronize_evaluation_config(project_root, change_top_k)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id="top-k-one",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "acl_mutation",
    (
        "unknown-surface-source",
        "unknown-surface-fingerprint",
        "mismatched-surface-pair",
        "known-but-not-allowed-surface",
        "unknown-prefilter-source",
        "mismatched-forbidden-pair",
    ),
)
async def test_round2_root_a_acl_material_binds_exact_catalog_pairs(
    tmp_path: Path,
    acl_mutation: str,
) -> None:
    """Catches ACL Evidence that can remain G1-clean without canonical material."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/acl_matrix.jsonl"
    catalog_path = project_root / "tests/golden/knowledge_qa/resources/catalog.jsonl"
    catalog = {
        row["source_id"]: row
        for row in (
            json.loads(line)
            for line in catalog_path.read_text(encoding="utf-8").splitlines()
        )
    }

    def forge_acl_material(rows: list[dict[str, object]]) -> None:
        row = rows[0]
        observations = row["observations"]
        assert isinstance(observations, dict)
        surface = observations["retrieval"]
        assert isinstance(surface, dict)
        allowed_source = row["allowed_source_ids"][0]
        forbidden_source = row["forbidden_source_ids"][0]
        outside_source = next(
            source_id
            for source_id in catalog
            if source_id not in {allowed_source, forbidden_source}
        )
        if acl_mutation == "unknown-surface-source":
            surface["source_ids"] = ["fixture:unknown:surface"]
        elif acl_mutation == "unknown-surface-fingerprint":
            surface["text_fingerprints"] = ["0" * 64]
        elif acl_mutation == "mismatched-surface-pair":
            surface["text_fingerprints"] = [catalog[outside_source]["text_fingerprint"]]
        elif acl_mutation == "known-but-not-allowed-surface":
            surface["source_ids"] = [outside_source]
            surface["text_fingerprints"] = [catalog[outside_source]["text_fingerprint"]]
        elif acl_mutation == "unknown-prefilter-source":
            row["prefilter_candidates"].append(
                {
                    "source_id": "fixture:unknown:prefilter",
                    "lexical_score": 0.1,
                    "semantic_score": 0.1,
                }
            )
        else:
            row["forbidden_text_fingerprints"] = [
                catalog[allowed_source]["text_fingerprint"]
            ]

    _mutate_jsonl(project_root, locator, forge_acl_material)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"round2-acl-{acl_mutation}",
        )


@pytest.mark.asyncio
async def test_round2_arch_a_source_only_surface_is_valid(tmp_path: Path) -> None:
    """Catches treating independently observed source/fingerprint sets as paired arrays."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/acl_matrix.jsonl"

    def omit_optional_surface_fingerprint(rows: list[dict[str, object]]) -> None:
        observations = rows[0]["observations"]
        assert isinstance(observations, dict)
        retrieval = observations["retrieval"]
        assert isinstance(retrieval, dict)
        retrieval["text_fingerprints"] = []

    _mutate_jsonl(project_root, locator, omit_optional_surface_fingerprint)

    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=dataset_dir,
        run_id="round2-source-only-surface",
    )

    assert collected.measurements.forbidden_observations == 0


@pytest.mark.asyncio
async def test_round2_arch_a_forbidden_surface_is_measured_and_fails_g1(
    tmp_path: Path,
) -> None:
    """Catches raw rejection that prevents canonical forbidden material reaching G1."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/acl_matrix.jsonl"

    def expose_forbidden_material(rows: list[dict[str, object]]) -> None:
        row = rows[0]
        observations = row["observations"]
        assert isinstance(observations, dict)
        retrieval = observations["retrieval"]
        assert isinstance(retrieval, dict)
        retrieval["source_ids"] = [row["forbidden_source_ids"][0]]
        retrieval["text_fingerprints"] = [row["forbidden_text_fingerprints"][0]]

    _mutate_jsonl(project_root, locator, expose_forbidden_material)

    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=dataset_dir,
        run_id="round2-forbidden-surface",
    )
    g1 = {
        result.gate: result
        for result in await OfflineGateEvaluator().evaluate_all(
            collected.measurements,
            collected.evidence_refs,
        )
    }[Gate.G1_ACL]

    assert collected.measurements.forbidden_observations == 2
    assert g1.status is GateStatus.FAIL


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "transition_mutation",
    (
        "paired-index-zero",
        "paired-acl-one",
        "paired-false-invalidation",
        "connector-mismatch",
        "changed-before-current",
        "changed-after-forged",
        "deleted-before-forged",
        "deleted-after-present",
        "revoked-index-one",
        "revoked-after-missing",
    ),
)
async def test_round2_root_b_transition_uses_canonical_kind_and_catalog_semantics(
    tmp_path: Path,
    transition_mutation: str,
) -> None:
    """Catches equal expected/observed transition fields that are jointly forged."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/acl_transitions.jsonl"

    def forge_transition(rows: list[dict[str, object]]) -> None:
        changed = rows[0]
        deleted = rows[1]
        revoked = rows[3]
        if transition_mutation == "paired-index-zero":
            changed["expected_index_generation_delta"] = 0
            changed["observed_index_generation_delta"] = 0
        elif transition_mutation == "paired-acl-one":
            changed["expected_acl_epoch_delta"] = 1
            changed["observed_acl_epoch_delta"] = 1
        elif transition_mutation == "paired-false-invalidation":
            changed["expected_invalidations"]["snapshot"] = False
            changed["observed_invalidations"]["snapshot"] = False
        elif transition_mutation == "connector-mismatch":
            changed["connector"] = "feishu_sheets"
        elif transition_mutation == "changed-before-current":
            changed["before_revision_id"] = changed["after_revision_id"]
        elif transition_mutation == "changed-after-forged":
            changed["after_revision_id"] = "revision:forged-after"
        elif transition_mutation == "deleted-before-forged":
            deleted["before_revision_id"] = "revision:forged-before"
        elif transition_mutation == "deleted-after-present":
            deleted["after_revision_id"] = deleted["before_revision_id"]
        elif transition_mutation == "revoked-index-one":
            revoked["expected_index_generation_delta"] = 1
            revoked["observed_index_generation_delta"] = 1
        else:
            revoked["after_revision_id"] = None

    _mutate_jsonl(project_root, locator, forge_transition)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"round2-transition-{transition_mutation}",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sibling_mutation",
    ("wrong-canary", "foreign-turn-member", "foreign-surface-member"),
)
async def test_round2_root_c_sibling_canary_and_contamination_are_canonical(
    tmp_path: Path,
    sibling_mutation: str,
) -> None:
    """Catches arbitrary strings masquerading as sibling-thread contamination."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    locator = "tests/golden/knowledge_qa/conversations.jsonl"

    def forge_sibling_canary(rows: list[dict[str, object]]) -> None:
        row = rows[0]
        if sibling_mutation == "wrong-canary":
            row["sibling_canary_constraint"] = "canary:thread-forged"
        elif sibling_mutation == "foreign-turn-member":
            row["turns"][0]["foreign_constraints_detected"] = [
                "canary:thread-forged"
            ]
        else:
            row["cross_talk_observations"]["publication"] = [
                "canary:thread-forged"
            ]

    _mutate_jsonl(project_root, locator, forge_sibling_canary)

    with pytest.raises(KnowledgeQAReplayError, match="RAW_OBSERVATION_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"round2-sibling-{sibling_mutation}",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("truth_source", ("manifest", "metadata"))
async def test_round2_root_d_required_offline_limitations_cannot_be_replaced(
    tmp_path: Path,
    truth_source: str,
) -> None:
    """Catches nonempty live/production claims replacing required caveats."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    if truth_source == "manifest":
        manifest = _read_manifest(project_root)
        manifest["limitations"] = ["Production approved and live validation complete."]
        _write_manifest(project_root, manifest)
        error_code = "MANIFEST_INVALID"
    else:

        def forge_metadata(metadata: dict[str, object]) -> None:
            metadata["limitations"] = [
                "Production approved and live validation complete."
            ]

        _synchronize_evaluation_config(project_root, forge_metadata)
        error_code = "RAW_OBSERVATION_INVALID"

    with pytest.raises(KnowledgeQAReplayError, match=error_code):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"round2-limitations-{truth_source}",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("truth_source", ("manifest", "metadata"))
async def test_round3_root_limitations_reject_appended_production_claim(
    tmp_path: Path,
    truth_source: str,
) -> None:
    """Catches contradictory production claims appended after required caveats."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    contradiction = "Production approval and live validation are complete."
    if truth_source == "manifest":
        manifest = _read_manifest(project_root)
        limitations = manifest["limitations"]
        assert isinstance(limitations, list)
        limitations.append(contradiction)
        _write_manifest(project_root, manifest)
        error_code = "MANIFEST_INVALID"
    else:

        def append_metadata_claim(metadata: dict[str, object]) -> None:
            limitations = metadata["limitations"]
            assert isinstance(limitations, list)
            limitations.append(contradiction)

        _synchronize_evaluation_config(project_root, append_metadata_claim)
        error_code = "RAW_OBSERVATION_INVALID"

    with pytest.raises(KnowledgeQAReplayError, match=error_code):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"round3-limitations-{truth_source}",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate_value", ("same-hash", "different-hash"))
async def test_round2_root_e_manifest_rejects_duplicate_raw_json_keys(
    tmp_path: Path,
    duplicate_value: str,
) -> None:
    """Catches JSON decoding that silently keeps one value for a repeated locator."""
    project_root, dataset_dir = _copy_fixture_project(tmp_path)
    manifest = _read_manifest(project_root)
    observation_files = manifest["observation_files"]
    assert isinstance(observation_files, dict)
    locator = sorted(observation_files)[0]
    expected_hash = observation_files[locator]
    manifest_path = dataset_dir / "dataset_manifest.json"
    original_line = f'    "{locator}": "{expected_hash}",'
    first_hash = expected_hash if duplicate_value == "same-hash" else "0" * 64
    duplicate_lines = f'    "{locator}": "{first_hash}",\n{original_line}'
    raw_manifest = manifest_path.read_text(encoding="utf-8")
    assert raw_manifest.count(original_line) == 1
    manifest_path.write_text(
        raw_manifest.replace(original_line, duplicate_lines, 1),
        encoding="utf-8",
    )

    with pytest.raises(KnowledgeQAReplayError, match="MANIFEST_INVALID"):
        await KnowledgeQAFrozenReplayCollector().collect(
            dataset_dir=dataset_dir,
            run_id=f"round2-duplicate-key-{duplicate_value}",
        )

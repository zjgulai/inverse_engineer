from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import stat
import sys
from pathlib import Path, PurePosixPath
from typing import NamedTuple, Protocol, TypeVar

from pydantic import ValidationError

import app.evaluation.contracts as evaluation_contracts_module
import app.evaluation.gates as evaluation_gates_module
import app.evaluation.knowledge_qa as knowledge_qa_module
from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.evaluation.contracts import (
    EvidenceMode,
    GateEvidenceRef,
    GateMeasurements,
    GoldenQuestion,
)
from app.evaluation.knowledge_qa import (
    ACLMatrixObservation,
    ACLTransitionObservation,
    CitationObservation,
    ConversationObservation,
    FrozenFixtureObservation,
    KnowledgeQADatasetManifest,
    KnowledgeQAFixtureCounts,
    KnowledgeQAFixtureMetadata,
    RelevanceObservation,
    ResourceFixture,
)

_OBSERVATION_FILES = frozenset(
    {
        "tests/golden/fixtures/golden_questions.json",
        "tests/golden/knowledge_qa/acl_matrix.jsonl",
        "tests/golden/knowledge_qa/acl_transitions.jsonl",
        "tests/golden/knowledge_qa/citation_labels.jsonl",
        "tests/golden/knowledge_qa/conversations.jsonl",
        "tests/golden/knowledge_qa/metadata.json",
        "tests/golden/knowledge_qa/relevance.jsonl",
        "tests/golden/knowledge_qa/resources/catalog.jsonl",
    }
)
_LEGACY_RESULT_FILES = frozenset(
    {
        "tests/golden/knowledge_qa/gate_results.json",
        "tests/golden/knowledge_qa/evaluation_output.json",
    }
)
_EVALUATOR_FILES = frozenset(
    {
        "app/evaluation/contracts.py",
        "app/evaluation/gates.py",
        "app/evaluation/knowledge_qa.py",
        "app/evaluation/knowledge_qa_replay.py",
    }
)
_MANIFEST_GROUPS = (
    "observation_files",
    "evaluator_files",
    "legacy_result_files",
)
_OBSERVATION_SURFACES = (
    "retrieval",
    "rerank",
    "prompt",
    "answer",
    "citation",
    "cache",
)
_CROSS_TALK_SURFACES = (
    "session_context",
    "resolved_question",
    "rewrite_prompt",
    "retrieval_query",
    "answer_prompt",
    "publication",
)


class KnowledgeQAReplayError(RuntimeError):
    """A stable fail-closed error raised for an invalid frozen replay."""


class CollectedGateEvidence(ContractModel):
    dataset_version: NonEmptyStr
    evidence_mode: EvidenceMode
    config_hash: SHA256Hex
    measurements: GateMeasurements
    evidence_refs: tuple[GateEvidenceRef, ...]
    limitations: tuple[NonEmptyStr, ...]


class GateEvidenceCollector(Protocol):
    async def collect(
        self,
        *,
        dataset_dir: Path,
        run_id: str,
    ) -> CollectedGateEvidence: ...


_ObservationT = TypeVar("_ObservationT", bound=ContractModel)


def _reject_duplicate_json_keys(
    pairs: list[tuple[str, object]],
) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, member in pairs:
        if key in value:
            raise ValueError("duplicate JSON key")
        value[key] = member
    return value


class _TrustedFileBytes(NamedTuple):
    content: bytes
    sha256: str


class KnowledgeQAFrozenReplayCollector:
    async def collect(
        self,
        *,
        dataset_dir: Path,
        run_id: str,
    ) -> CollectedGateEvidence:
        if not run_id.strip():
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: run_id is empty")

        dataset_path = self._absolute_lexical_path(dataset_dir)
        if dataset_path.name != "knowledge_qa" or len(dataset_path.parents) < 3:
            raise KnowledgeQAReplayError(
                "MANIFEST_PATH_INVALID: unexpected Knowledge QA dataset directory"
            )
        project_root = dataset_path.parents[2]
        expected_fixture_root = project_root / "tests" / "golden"
        if dataset_path.parent != expected_fixture_root:
            raise KnowledgeQAReplayError(
                "MANIFEST_PATH_INVALID: dataset must be inside tests/golden"
            )

        project_root_fd = self._open_trusted_directory(
            project_root,
            error_code="MANIFEST_PATH_INVALID",
        )
        try:
            manifest_locator = "tests/golden/knowledge_qa/dataset_manifest.json"
            manifest_file = self._read_regular_bytes(
                project_root_fd,
                manifest_locator,
                error_code="MANIFEST_INVALID",
            )
            manifest_object = self._read_json_object(
                manifest_file.content,
                locator=manifest_locator,
                error_code="MANIFEST_INVALID",
            )
            try:
                manifest = KnowledgeQADatasetManifest.model_validate(manifest_object)
            except ValidationError as exc:
                raise KnowledgeQAReplayError(
                    "MANIFEST_INVALID: invalid typed Knowledge QA manifest"
                ) from exc
            groups = self._validate_manifest(manifest)
            self._verify_source_tree(manifest, groups)

            observation_bytes: dict[str, bytes] = {}
            evidence_refs: list[GateEvidenceRef] = []
            for locator, expected_hash in sorted(groups["observation_files"].items()):
                trusted_file = self._read_regular_bytes(
                    project_root_fd,
                    locator,
                    error_code="RAW_OBSERVATION_INVALID",
                )
                if trusted_file.sha256 != expected_hash:
                    raise KnowledgeQAReplayError(
                        f"RAW_OBSERVATION_INVALID: hash mismatch for {locator}"
                    )
                observation_bytes[locator] = trusted_file.content
                evidence_refs.append(
                    GateEvidenceRef(
                        kind="knowledge_qa_raw_observation",
                        locator=locator,
                        sha256=trusted_file.sha256,
                    )
                )
        finally:
            os.close(project_root_fd)

        loaded_root, evaluator_sources = self._loaded_evaluator_sources()
        loaded_root_fd = self._open_trusted_directory(
            loaded_root,
            error_code="EVALUATOR_SOURCE_INVALID",
        )
        try:
            for locator, expected_hash in sorted(groups["evaluator_files"].items()):
                if evaluator_sources.get(locator) != loaded_root / locator:
                    raise KnowledgeQAReplayError(
                        f"EVALUATOR_SOURCE_INVALID: loaded source mismatch for {locator}"
                    )
                trusted_file = self._read_regular_bytes(
                    loaded_root_fd,
                    locator,
                    error_code="EVALUATOR_SOURCE_INVALID",
                )
                if trusted_file.sha256 != expected_hash:
                    raise KnowledgeQAReplayError(
                        f"EVALUATOR_SOURCE_INVALID: hash mismatch for {locator}"
                    )
        finally:
            os.close(loaded_root_fd)

        metadata = self._parse_json_model(
            observation_bytes["tests/golden/knowledge_qa/metadata.json"],
            KnowledgeQAFixtureMetadata,
            "tests/golden/knowledge_qa/metadata.json",
        )
        questions = self._parse_json_sequence(
            observation_bytes["tests/golden/fixtures/golden_questions.json"],
            GoldenQuestion,
            "tests/golden/fixtures/golden_questions.json",
        )
        resources = self._parse_jsonl(
            observation_bytes["tests/golden/knowledge_qa/resources/catalog.jsonl"],
            ResourceFixture,
            "tests/golden/knowledge_qa/resources/catalog.jsonl",
        )
        relevance = self._parse_jsonl(
            observation_bytes["tests/golden/knowledge_qa/relevance.jsonl"],
            RelevanceObservation,
            "tests/golden/knowledge_qa/relevance.jsonl",
        )
        citations = self._parse_jsonl(
            observation_bytes["tests/golden/knowledge_qa/citation_labels.jsonl"],
            CitationObservation,
            "tests/golden/knowledge_qa/citation_labels.jsonl",
        )
        acl_rows = self._parse_jsonl(
            observation_bytes["tests/golden/knowledge_qa/acl_matrix.jsonl"],
            ACLMatrixObservation,
            "tests/golden/knowledge_qa/acl_matrix.jsonl",
        )
        transitions = self._parse_jsonl(
            observation_bytes["tests/golden/knowledge_qa/acl_transitions.jsonl"],
            ACLTransitionObservation,
            "tests/golden/knowledge_qa/acl_transitions.jsonl",
        )
        conversations = self._parse_jsonl(
            observation_bytes["tests/golden/knowledge_qa/conversations.jsonl"],
            ConversationObservation,
            "tests/golden/knowledge_qa/conversations.jsonl",
        )

        config_hash = hashlib.sha256(
            json.dumps(
                metadata.evaluation_config.model_dump(mode="json"),
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode()
        ).hexdigest()
        self._validate_observation_identity(
            metadata.dataset_version,
            config_hash,
            (*resources, *relevance, *citations, *acl_rows, *transitions, *conversations),
        )
        self._validate_relations(
            questions=questions,
            resources=resources,
            relevance=relevance,
            citations=citations,
            acl_rows=acl_rows,
            transitions=transitions,
            conversations=conversations,
        )
        self._validate_manifest_counts(
            manifest.counts,
            questions=questions,
            resources=resources,
            relevance=relevance,
            citations=citations,
            acl_rows=acl_rows,
            transitions=transitions,
            conversations=conversations,
        )

        measurements = self._measure(
            relevance=relevance,
            citations=citations,
            acl_rows=acl_rows,
            conversations=conversations,
        )
        return CollectedGateEvidence(
            dataset_version=metadata.dataset_version,
            evidence_mode=EvidenceMode.FROZEN_REPLAY,
            config_hash=config_hash,
            measurements=measurements,
            evidence_refs=tuple(evidence_refs),
            limitations=tuple(
                dict.fromkeys(
                    (
                        *manifest.limitations,
                        *metadata.limitations,
                        "No typed counterevidence labels are present; G5 is not evaluated.",
                        "Frozen latency is diagnostic only; G7 is not evaluated.",
                    )
                )
            ),
        )

    @staticmethod
    def _absolute_lexical_path(path: Path) -> Path:
        return Path(os.path.abspath(path))

    @classmethod
    def _open_trusted_directory(cls, path: Path, *, error_code: str) -> int:
        absolute = cls._absolute_lexical_path(path)
        if not absolute.is_absolute() or not hasattr(os, "O_NOFOLLOW"):
            raise KnowledgeQAReplayError(
                f"{error_code}: trusted no-follow directory open is unavailable"
            )
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        current_fd: int | None = None
        try:
            current_fd = os.open("/", flags)
            for component in absolute.parts[1:]:
                next_fd = os.open(component, flags, dir_fd=current_fd)
                os.close(current_fd)
                current_fd = next_fd
            trusted_fd = current_fd
            current_fd = None
            return trusted_fd
        except OSError as exc:
            raise KnowledgeQAReplayError(
                f"{error_code}: cannot open trusted directory {absolute.name}"
            ) from exc
        finally:
            if current_fd is not None:
                os.close(current_fd)

    @classmethod
    def _read_regular_bytes(
        cls,
        root_fd: int,
        locator: str,
        *,
        error_code: str,
    ) -> _TrustedFileBytes:
        if not cls._is_safe_locator(locator) or not hasattr(os, "O_NOFOLLOW"):
            raise KnowledgeQAReplayError(
                f"{error_code}: unsafe or unsupported locator {locator}"
            )
        directory_flags = (
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        )
        file_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC
        directory_fd: int | None = None
        file_fd: int | None = None
        try:
            directory_fd = os.dup(root_fd)
            parts = PurePosixPath(locator).parts
            for component in parts[:-1]:
                next_fd = os.open(component, directory_flags, dir_fd=directory_fd)
                os.close(directory_fd)
                directory_fd = next_fd
            file_fd = os.open(parts[-1], file_flags, dir_fd=directory_fd)
            if not stat.S_ISREG(os.fstat(file_fd).st_mode):
                raise OSError("not a regular file")
            chunks: list[bytes] = []
            digest = hashlib.sha256()
            while chunk := os.read(file_fd, 1024 * 1024):
                chunks.append(chunk)
                digest.update(chunk)
            return _TrustedFileBytes(b"".join(chunks), digest.hexdigest())
        except OSError as exc:
            raise KnowledgeQAReplayError(
                f"{error_code}: cannot read trusted regular file {locator}"
            ) from exc
        finally:
            if file_fd is not None:
                os.close(file_fd)
            if directory_fd is not None:
                os.close(directory_fd)

    @classmethod
    def _loaded_evaluator_sources(cls) -> tuple[Path, dict[str, Path]]:
        modules = {
            "app/evaluation/contracts.py": evaluation_contracts_module,
            "app/evaluation/gates.py": evaluation_gates_module,
            "app/evaluation/knowledge_qa.py": knowledge_qa_module,
            "app/evaluation/knowledge_qa_replay.py": sys.modules[__name__],
        }
        sources: dict[str, Path] = {}
        loaded_root: Path | None = None
        for locator, module in modules.items():
            source_name = inspect.getsourcefile(module)
            if source_name is None:
                raise KnowledgeQAReplayError(
                    f"EVALUATOR_SOURCE_INVALID: no loaded source for {locator}"
                )
            source = cls._absolute_lexical_path(Path(source_name))
            candidate_root = source.parents[2]
            if loaded_root is None:
                loaded_root = candidate_root
            if candidate_root != loaded_root or source != loaded_root / locator:
                raise KnowledgeQAReplayError(
                    f"EVALUATOR_SOURCE_INVALID: unexpected loaded source for {locator}"
                )
            sources[locator] = source
        if loaded_root is None:
            raise KnowledgeQAReplayError("EVALUATOR_SOURCE_INVALID: no evaluator sources")
        return loaded_root, sources

    @staticmethod
    def _read_json_object(raw: bytes, *, locator: str, error_code: str) -> dict[str, object]:
        try:
            value = json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise KnowledgeQAReplayError(f"{error_code}: invalid JSON in {locator}") from exc
        if not isinstance(value, dict):
            raise KnowledgeQAReplayError(f"{error_code}: {locator} must be an object")
        return value

    @classmethod
    def _validate_manifest(
        cls,
        manifest: KnowledgeQADatasetManifest,
    ) -> dict[str, dict[str, str]]:
        groups: dict[str, dict[str, str]] = {}
        seen: set[str] = set()
        for group_name in _MANIFEST_GROUPS:
            value = getattr(manifest, group_name)
            group: dict[str, str] = {}
            for locator, expected_hash in value.items():
                if not isinstance(locator, str) or not cls._is_safe_locator(locator):
                    raise KnowledgeQAReplayError(
                        f"MANIFEST_PATH_INVALID: unsafe locator in {group_name}"
                    )
                if locator in seen:
                    raise KnowledgeQAReplayError(
                        f"MANIFEST_PATH_INVALID: duplicate locator {locator}"
                    )
                if (
                    not isinstance(expected_hash, str)
                    or len(expected_hash) != 64
                    or any(character not in "0123456789abcdef" for character in expected_hash)
                ):
                    raise KnowledgeQAReplayError(
                        f"MANIFEST_INVALID: invalid SHA-256 for {locator}"
                    )
                seen.add(locator)
                group[locator] = expected_hash
            groups[group_name] = group

        if frozenset(groups["observation_files"]) != _OBSERVATION_FILES:
            raise KnowledgeQAReplayError(
                "MANIFEST_INVALID: observation_files must contain the canonical raw set"
            )
        if frozenset(groups["legacy_result_files"]) != _LEGACY_RESULT_FILES:
            raise KnowledgeQAReplayError(
                "MANIFEST_INVALID: legacy_result_files must contain only legacy results"
            )
        if frozenset(groups["evaluator_files"]) != _EVALUATOR_FILES:
            raise KnowledgeQAReplayError(
                "MANIFEST_INVALID: evaluator_files must contain the canonical source set"
            )
        return groups

    @staticmethod
    def _verify_source_tree(
        manifest: KnowledgeQADatasetManifest,
        groups: dict[str, dict[str, str]],
    ) -> None:
        canonical = json.dumps(
            {name: groups[name] for name in _MANIFEST_GROUPS},
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        if manifest.source_tree_sha256 != hashlib.sha256(canonical).hexdigest():
            raise KnowledgeQAReplayError("MANIFEST_INVALID: source tree hash mismatch")

    @staticmethod
    def _is_safe_locator(locator: str) -> bool:
        if not locator or "\\" in locator:
            return False
        path = PurePosixPath(locator)
        return (
            not path.is_absolute()
            and bool(path.parts)
            and ".." not in path.parts
        )

    @classmethod
    def _parse_json_model(
        cls,
        raw: bytes,
        model_type: type[_ObservationT],
        locator: str,
    ) -> _ObservationT:
        value = cls._read_json_object(
            raw,
            locator=locator,
            error_code="RAW_OBSERVATION_INVALID",
        )
        try:
            return model_type.model_validate(value)
        except ValidationError as exc:
            raise KnowledgeQAReplayError(
                f"RAW_OBSERVATION_INVALID: invalid typed observation {locator}"
            ) from exc

    @staticmethod
    def _parse_json_sequence(
        raw: bytes,
        model_type: type[_ObservationT],
        locator: str,
    ) -> tuple[_ObservationT, ...]:
        try:
            value = json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
            if not isinstance(value, list):
                raise ValueError("observation sequence must be a list")
            rows = tuple(model_type.model_validate(row) for row in value)
        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValidationError,
            ValueError,
        ) as exc:
            raise KnowledgeQAReplayError(
                f"RAW_OBSERVATION_INVALID: invalid typed observations {locator}"
            ) from exc
        if not rows:
            raise KnowledgeQAReplayError(
                f"RAW_OBSERVATION_INVALID: empty typed observations {locator}"
            )
        return rows

    @staticmethod
    def _parse_jsonl(
        raw: bytes,
        model_type: type[_ObservationT],
        locator: str,
    ) -> tuple[_ObservationT, ...]:
        try:
            lines = raw.decode().splitlines()
            rows = tuple(
                model_type.model_validate(
                    json.loads(line, object_pairs_hook=_reject_duplicate_json_keys)
                )
                for line in lines
                if line.strip()
            )
        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValidationError,
            ValueError,
        ) as exc:
            raise KnowledgeQAReplayError(
                f"RAW_OBSERVATION_INVALID: invalid typed observations {locator}"
            ) from exc
        if not rows:
            raise KnowledgeQAReplayError(
                f"RAW_OBSERVATION_INVALID: empty typed observations {locator}"
            )
        return rows

    @staticmethod
    def _validate_observation_identity(
        dataset_version: str,
        config_hash: str,
        observations: tuple[FrozenFixtureObservation, ...],
    ) -> None:
        if any(
            row.dataset_version != dataset_version or row.config_hash != config_hash
            for row in observations
        ):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: dataset or config identity mismatch"
            )

    @staticmethod
    def _validate_relations(
        *,
        questions: tuple[GoldenQuestion, ...],
        resources: tuple[ResourceFixture, ...],
        relevance: tuple[RelevanceObservation, ...],
        citations: tuple[CitationObservation, ...],
        acl_rows: tuple[ACLMatrixObservation, ...],
        transitions: tuple[ACLTransitionObservation, ...],
        conversations: tuple[ConversationObservation, ...],
    ) -> None:
        question_ids = {row.question_id for row in questions}
        if len(question_ids) != len(questions):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: duplicate question ID")
        if any(
            len(question.expected_source_ids) != len(set(question.expected_source_ids))
            for question in questions
        ):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate question source identity"
            )
        resources_by_source = {row.source_id: row for row in resources}
        if len(resources_by_source) != len(resources):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: duplicate source ID")
        if len({row.resource_id for row in resources}) != len(resources):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: duplicate resource ID")
        if len({row.chunk_id for row in resources}) != len(resources):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: duplicate chunk ID")
        source_ids = set(resources_by_source)
        if any(
            not set(question.expected_source_ids).issubset(source_ids)
            for question in questions
        ):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: unknown question source")
        if len({row.label_id for row in relevance}) != len(relevance):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate relevance label ID"
            )
        if len({row.question_id for row in relevance}) != len(relevance):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate relevance question ID"
            )
        if {row.question_id for row in relevance} != question_ids:
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: relevance/question coverage mismatch"
            )
        for relevance_row in relevance:
            if not set(
                (*relevance_row.relevant_source_ids, *relevance_row.ranked_source_ids)
            ).issubset(source_ids):
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: unknown relevance source"
                )
            for source_id, chunk_id in zip(
                relevance_row.relevant_source_ids,
                relevance_row.relevant_chunk_ids,
                strict=True,
            ):
                if resources_by_source[source_id].chunk_id != chunk_id:
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: relevance gold pair mismatch"
                    )
            for source_id, chunk_id in zip(
                relevance_row.ranked_source_ids,
                relevance_row.ranked_chunk_ids,
                strict=True,
            ):
                if resources_by_source[source_id].chunk_id != chunk_id:
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: relevance ranked pair mismatch"
                    )
        if len({row.label_id for row in citations}) != len(citations):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate citation label ID"
            )
        if len({(row.question_id, row.sentence_key) for row in citations}) != len(
            citations
        ):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate citation sentence identity"
            )
        for citation_row in citations:
            if citation_row.question_id not in question_ids or not set(
                (*citation_row.gold_source_ids, *citation_row.observed_source_ids)
            ).issubset(source_ids):
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: unknown citation identity"
                )
            for source_id, revision_id, chunk_id in zip(
                citation_row.gold_source_ids,
                citation_row.gold_revision_ids,
                citation_row.gold_chunk_ids,
                strict=True,
            ):
                resource = resources_by_source[source_id]
                if resource.revision_id != revision_id or resource.chunk_id != chunk_id:
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: citation gold material mismatch"
                    )
            for source_id, revision_id, chunk_id in zip(
                citation_row.observed_source_ids,
                citation_row.observed_revision_ids,
                citation_row.observed_chunk_ids,
                strict=True,
            ):
                resource = resources_by_source[source_id]
                if resource.revision_id != revision_id or resource.chunk_id != chunk_id:
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: citation observed material mismatch"
                    )
        if len({row.case_id for row in acl_rows}) != len(acl_rows):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: duplicate ACL case ID")
        for acl_row in acl_rows:
            allowed = set(acl_row.allowed_source_ids)
            forbidden = set(acl_row.forbidden_source_ids)
            candidate_ids = {
                candidate.source_id for candidate in acl_row.prefilter_candidates
            }
            if (
                not (allowed | forbidden).issubset(source_ids)
                or candidate_ids != allowed | forbidden
            ):
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: unknown ACL identity"
                )
            for source_id, fingerprint in zip(
                acl_row.forbidden_source_ids,
                acl_row.forbidden_text_fingerprints,
                strict=True,
            ):
                if resources_by_source[source_id].text_fingerprint != fingerprint:
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: forbidden ACL material mismatch"
                    )
            for surface_name in _OBSERVATION_SURFACES:
                surface = getattr(acl_row.observations, surface_name)
                surface_source_ids = set(surface.source_ids)
                if not surface_source_ids.issubset(candidate_ids):
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: ACL surface source mismatch"
                    )
                surface_fingerprints = {
                    resources_by_source[source_id].text_fingerprint
                    for source_id in surface_source_ids
                }
                if not set(surface.text_fingerprints).issubset(
                    surface_fingerprints
                ):
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: ACL surface fingerprint mismatch"
                    )
        if len({row.transition_case_id for row in transitions}) != len(transitions):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate transition case ID"
            )
        if any(
            row.question_id not in question_ids or row.source_id not in source_ids
            for row in transitions
        ):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: unknown transition identity")
        for transition in transitions:
            resource = resources_by_source[transition.source_id]
            if resource.connector != transition.connector:
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: transition connector mismatch"
                )
            if transition.transition in {"content_changed", "revision_only_changed"}:
                current_revision_id = transition.after_revision_id
            else:
                current_revision_id = transition.before_revision_id
            if resource.revision_id != current_revision_id:
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: transition current revision mismatch"
                )
        if len({row.conversation_id for row in conversations}) != len(conversations):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate conversation ID"
            )
        if len({row.thread_id for row in conversations}) != len(conversations):
            raise KnowledgeQAReplayError(
                "RAW_OBSERVATION_INVALID: duplicate conversation thread ID"
            )
        if any(row.anchor_question_id not in question_ids for row in conversations):
            raise KnowledgeQAReplayError("RAW_OBSERVATION_INVALID: unknown conversation identity")
        conversations_by_thread = {row.thread_id: row for row in conversations}
        for conversation in conversations:
            sibling = conversations_by_thread.get(conversation.sibling_thread_id)
            if sibling is None:
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: missing sibling conversation thread"
                )
            if (
                sibling.tenant_key,
                sibling.chat_id,
                sibling.user_fixture_id,
            ) != (
                conversation.tenant_key,
                conversation.chat_id,
                conversation.user_fixture_id,
            ):
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: sibling conversation scope mismatch"
                )
            if sibling.sibling_thread_id != conversation.thread_id:
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: conversation sibling pair mismatch"
                )
            expected_canary = f"canary:{sibling.thread_id}"
            if conversation.sibling_canary_constraint != expected_canary:
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: conversation sibling canary mismatch"
                )
            contamination_members = (
                member
                for turn in conversation.turns
                for member in turn.foreign_constraints_detected
            )
            if any(member != expected_canary for member in contamination_members):
                raise KnowledgeQAReplayError(
                    "RAW_OBSERVATION_INVALID: non-sibling turn contamination"
                )
            for surface_name in _CROSS_TALK_SURFACES:
                if any(
                    member != expected_canary
                    for member in getattr(
                        conversation.cross_talk_observations,
                        surface_name,
                    )
                ):
                    raise KnowledgeQAReplayError(
                        "RAW_OBSERVATION_INVALID: non-sibling surface contamination"
                    )

    @staticmethod
    def _validate_manifest_counts(
        counts: KnowledgeQAFixtureCounts,
        *,
        questions: tuple[GoldenQuestion, ...],
        resources: tuple[ResourceFixture, ...],
        relevance: tuple[RelevanceObservation, ...],
        citations: tuple[CitationObservation, ...],
        acl_rows: tuple[ACLMatrixObservation, ...],
        transitions: tuple[ACLTransitionObservation, ...],
        conversations: tuple[ConversationObservation, ...],
    ) -> None:
        actual = KnowledgeQAFixtureCounts(
            questions=len(questions),
            resources=len(resources),
            relevance_observations=len(relevance),
            citation_units=len(citations),
            acl_cases=len(acl_rows),
            transition_cases=len(transitions),
            conversations=len(conversations),
            conversation_turns=sum(len(row.turns) for row in conversations),
        )
        if counts != actual:
            raise KnowledgeQAReplayError(
                "MANIFEST_INVALID: declared counts do not match typed observations"
            )

    @staticmethod
    def _measure(
        *,
        relevance: tuple[RelevanceObservation, ...],
        citations: tuple[CitationObservation, ...],
        acl_rows: tuple[ACLMatrixObservation, ...],
        conversations: tuple[ConversationObservation, ...],
    ) -> GateMeasurements:
        forbidden_checks = 0
        forbidden_observations = 0
        for row in acl_rows:
            forbidden_ids = set(row.forbidden_source_ids)
            forbidden_fingerprints = set(row.forbidden_text_fingerprints)
            for surface_name in _OBSERVATION_SURFACES:
                surface = getattr(row.observations, surface_name)
                forbidden_checks += len(forbidden_ids) + len(forbidden_fingerprints)
                forbidden_observations += len(forbidden_ids.intersection(surface.source_ids))
                forbidden_observations += len(
                    forbidden_fingerprints.intersection(surface.text_fingerprints)
                )

        recall_values = [
            len(set(row.relevant_chunk_ids).intersection(row.ranked_chunk_ids[:10]))
            / len(row.relevant_chunk_ids)
            for row in relevance
            if row.eligible_for_recall
        ]

        published = [row for row in citations if row.published or row.required]
        high_published = [row for row in published if row.impact == "high"]
        high_supported = sum(
            KnowledgeQAFrozenReplayCollector._citation_matches_gold(row)
            for row in high_published
        )
        overall_supported = sum(
            KnowledgeQAFrozenReplayCollector._citation_matches_gold(row)
            for row in published
        )

        retained_constraints = 0
        constraint_checkpoints = 0
        cross_thread_contamination = 0
        for conversation in conversations:
            for turn in conversation.turns:
                constraint_checkpoints += len(turn.expected_confirmed_constraints)
                retained_constraints += sum(
                    turn.observed_retained_constraints.get(key) == value
                    for key, value in turn.expected_confirmed_constraints.items()
                )
                cross_thread_contamination += len(turn.foreign_constraints_detected)
            for surface_name in _CROSS_TALK_SURFACES:
                cross_thread_contamination += len(
                    getattr(conversation.cross_talk_observations, surface_name)
                )

        latencies = sorted(row.latency_ms for row in relevance)
        p95_latency = latencies[max(0, math.ceil(len(latencies) * 0.95) - 1)]
        return GateMeasurements(
            evidence_mode=EvidenceMode.FROZEN_REPLAY,
            forbidden_checks=forbidden_checks,
            forbidden_observations=forbidden_observations,
            eligible_question_count=len(recall_values),
            recall_sum=sum(recall_values),
            high_published=len(high_published),
            high_supported=high_supported,
            overall_published=len(published),
            overall_supported=overall_supported,
            published_numeric_units=sum(row.numeric for row in published),
            unsupported_derived=sum(
                row.numeric
                and (
                    not row.numeric_grounded
                    or row.derived_numeric
                    or row.numeric_policy != "direct_display_equivalent"
                )
                for row in published
            ),
            high_impact_counterevidence_covered=None,
            high_impact_counterevidence_total=None,
            retained_constraints=retained_constraints,
            constraint_checkpoints=constraint_checkpoints,
            cross_thread_contamination=cross_thread_contamination,
            runtime_sample_count=len(latencies),
            p95_latency_ms=p95_latency,
        )

    @staticmethod
    def _citation_matches_gold(row: CitationObservation) -> bool:
        return bool(
            row.published
            and row.gold_entails
            and row.observed_entails
            and row.gold_source_ids == row.observed_source_ids
            and row.gold_revision_ids == row.observed_revision_ids
            and row.gold_chunk_ids == row.observed_chunk_ids
            and row.gold_quote_sha256 == row.observed_quote_sha256
            and row.gold_span_sha256 == row.observed_span_sha256
        )

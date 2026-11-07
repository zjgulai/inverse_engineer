from __future__ import annotations

import errno
import json
import os
import stat
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.evaluation import runner as runner_module
from app.evaluation.contracts import (
    EvaluationRun,
    EvidenceMode,
    Gate,
    GateEvidenceRef,
    GateMeasurements,
    GateResult,
    GateStatus,
    aggregate_gate_status,
)
from app.evaluation.knowledge_qa_replay import CollectedGateEvidence
from app.evaluation.runner import QualityGateRunner

CONFIG_HASH = "a" * 64
EVIDENCE_REF = GateEvidenceRef(
    kind="raw_observation",
    locator="tests/golden/knowledge_qa/relevance.jsonl",
    sha256="b" * 64,
)
EVIDENCE_REFS = (EVIDENCE_REF,)
MEASUREMENTS = GateMeasurements(
    evidence_mode=EvidenceMode.FROZEN_REPLAY,
    forbidden_checks=1,
    forbidden_observations=0,
    eligible_question_count=1,
    recall_sum=1.0,
    high_published=1,
    high_supported=1,
    overall_published=1,
    overall_supported=1,
    published_numeric_units=1,
    unsupported_derived=0,
    retained_constraints=1,
    constraint_checkpoints=1,
    cross_thread_contamination=0,
)
COLLECTED = CollectedGateEvidence(
    dataset_version="fixture-v1",
    evidence_mode=EvidenceMode.FROZEN_REPLAY,
    config_hash=CONFIG_HASH,
    measurements=MEASUREMENTS,
    evidence_refs=EVIDENCE_REFS,
    limitations=("synthetic fixture",),
)


def _gate_result(
    gate: Gate,
    status: GateStatus,
    *,
    evidence_refs: tuple[GateEvidenceRef, ...] = EVIDENCE_REFS,
) -> GateResult:
    evaluated = status is not GateStatus.NOT_EVALUATED
    return GateResult(
        gate=gate,
        status=status,
        numerator=1.0 if evaluated else None,
        denominator=1.0 if evaluated else None,
        value=1.0 if evaluated else None,
        threshold=1.0,
        evidence_refs=evidence_refs,
        reason=f"{gate.value} {status.value}",
    )


def _results(
    *,
    status: GateStatus = GateStatus.PASS,
    missing: Gate | None = None,
) -> tuple[GateResult, ...]:
    return tuple(
        _gate_result(gate, status)
        for gate in Gate
        if gate is not missing
    )


def _evaluation_run(
    *,
    status: GateStatus = GateStatus.PASS,
    run_id: str = "save-run",
) -> EvaluationRun:
    results = _results(status=status)
    timestamp = datetime(2026, 8, 10, 12, 0, tzinfo=UTC)
    return EvaluationRun(
        run_id=run_id,
        dataset_version="fixture-v1",
        build_id="build-123",
        config_hash=CONFIG_HASH,
        evidence_mode=EvidenceMode.FROZEN_REPLAY,
        started_at=timestamp,
        completed_at=timestamp,
        required_gates=tuple(Gate),
        gate_results=results,
        overall_status=aggregate_gate_status(results, tuple(Gate)),
    )


class _Collector:
    def __init__(
        self,
        calls: list[tuple[object, ...]],
        *,
        collected: CollectedGateEvidence = COLLECTED,
    ) -> None:
        self._calls = calls
        self._collected = collected

    async def collect(
        self,
        *,
        dataset_dir: Path,
        run_id: str,
    ) -> CollectedGateEvidence:
        self._calls.append(("collect", dataset_dir, run_id))
        return self._collected


class _Evaluator:
    def __init__(
        self,
        calls: list[tuple[object, ...]],
        results: tuple[GateResult, ...],
    ) -> None:
        self._calls = calls
        self._results = results

    async def evaluate_all(
        self,
        measurements: GateMeasurements,
        evidence_refs: tuple[GateEvidenceRef, ...],
    ) -> tuple[GateResult, ...]:
        self._calls.append(("evaluate", measurements, evidence_refs))
        return self._results


def _stateless_runner() -> QualityGateRunner:
    return object.__new__(QualityGateRunner)


def _directory_bytes(directory: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in directory.iterdir()}


def _path_inventory(root: Path) -> tuple[tuple[str, str, bytes | None], ...]:
    return tuple(
        (
            str(path.relative_to(root)),
            "symlink" if path.is_symlink() else "file" if path.is_file() else "directory",
            path.read_bytes() if path.is_file() and not path.is_symlink() else None,
        )
        for path in sorted(root.rglob("*"))
    )


def _fd_identity(file_descriptor: int) -> tuple[int, int, int, int]:
    descriptor_stat = os.fstat(file_descriptor)
    return (
        descriptor_stat.st_dev,
        descriptor_stat.st_ino,
        stat.S_IFMT(descriptor_stat.st_mode),
        descriptor_stat.st_rdev,
    )


@pytest.mark.asyncio
async def test_run_collects_then_evaluates_once_and_binds_exact_metadata(
    tmp_path: Path,
) -> None:
    calls: list[tuple[object, ...]] = []
    results = _results()
    runner = QualityGateRunner(
        collector=_Collector(calls),
        evaluator=_Evaluator(calls, results),
    )

    run = await runner.run(
        dataset_dir=tmp_path,
        run_id="runner-sequence",
        build_id="build-sequence",
    )

    assert calls == [
        ("collect", tmp_path, "runner-sequence"),
        ("evaluate", MEASUREMENTS, EVIDENCE_REFS),
    ]
    assert run.run_id == "runner-sequence"
    assert run.dataset_version == COLLECTED.dataset_version
    assert run.build_id == "build-sequence"
    assert run.config_hash == COLLECTED.config_hash
    assert run.evidence_mode is COLLECTED.evidence_mode
    assert run.required_gates == tuple(Gate)
    assert run.gate_results == results
    assert run.overall_status is GateStatus.PASS
    assert run.started_at.tzinfo is not None
    assert run.completed_at.tzinfo is not None
    assert run.completed_at >= run.started_at
    assert all(result.evidence_refs == EVIDENCE_REFS for result in run.gate_results)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("results", "expected"),
    [
        (_results(), GateStatus.PASS),
        (
            tuple(
                _gate_result(
                    gate,
                    GateStatus.FAIL if gate is Gate.G3_CITATION else GateStatus.PASS,
                )
                for gate in Gate
            ),
            GateStatus.FAIL,
        ),
        (
            tuple(
                _gate_result(
                    gate,
                    (
                        GateStatus.NOT_EVALUATED
                        if gate is Gate.G5_COUNTEREVIDENCE
                        else GateStatus.PASS
                    ),
                )
                for gate in Gate
            ),
            GateStatus.NOT_EVALUATED,
        ),
        (_results(missing=Gate.G7_RUNTIME), GateStatus.NOT_EVALUATED),
    ],
)
async def test_run_aggregates_only_canonical_gate_results(
    tmp_path: Path,
    results: tuple[GateResult, ...],
    expected: GateStatus,
) -> None:
    calls: list[tuple[object, ...]] = []
    runner = QualityGateRunner(
        collector=_Collector(calls),
        evaluator=_Evaluator(calls, results),
    )

    run = await runner.run(
        dataset_dir=tmp_path,
        run_id="aggregate-run",
        build_id="aggregate-build",
    )

    assert run.overall_status is expected
    assert run.required_gates == tuple(Gate)


@pytest.mark.asyncio
async def test_run_rejects_evaluator_results_not_bound_to_collected_evidence(
    tmp_path: Path,
) -> None:
    calls: list[tuple[object, ...]] = []
    forged_ref = GateEvidenceRef(
        kind="raw_observation",
        locator="forged.jsonl",
        sha256="c" * 64,
    )
    forged = tuple(
        _gate_result(gate, GateStatus.PASS, evidence_refs=(forged_ref,))
        for gate in Gate
    )
    runner = QualityGateRunner(
        collector=_Collector(calls),
        evaluator=_Evaluator(calls, forged),
    )

    with pytest.raises(RuntimeError, match="evidence"):
        await runner.run(
            dataset_dir=tmp_path,
            run_id="forged-evidence",
            build_id="build-evidence",
        )


@pytest.mark.asyncio
async def test_run_rejects_collector_evidence_mode_drift(tmp_path: Path) -> None:
    calls: list[tuple[object, ...]] = []
    drifted = COLLECTED.model_copy(update={"evidence_mode": EvidenceMode.LIVE_PIPELINE})
    runner = QualityGateRunner(
        collector=_Collector(calls, collected=drifted),
        evaluator=_Evaluator(calls, _results()),
    )

    with pytest.raises(RuntimeError, match="evidence mode"):
        await runner.run(
            dataset_dir=tmp_path,
            run_id="mode-drift",
            build_id="build-mode",
        )


@pytest.mark.asyncio
async def test_run_does_not_read_or_mutate_legacy_results(tmp_path: Path) -> None:
    legacy = tmp_path / "gate_results.json"
    legacy.write_text('{"overall_status":"pass","forged":true}\n', encoding="utf-8")
    before = _directory_bytes(tmp_path)
    calls: list[tuple[object, ...]] = []
    runner = QualityGateRunner(
        collector=_Collector(calls),
        evaluator=_Evaluator(calls, _results(status=GateStatus.FAIL)),
    )

    run = await runner.run(
        dataset_dir=tmp_path,
        run_id="legacy-independent",
        build_id="build-legacy",
    )

    assert run.overall_status is GateStatus.FAIL
    assert _directory_bytes(tmp_path) == before


def test_save_is_deterministic_atomic_and_mode_0600(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    output.write_text("old-content", encoding="utf-8")
    output.chmod(0o644)
    run = _evaluation_run()
    events: list[tuple[str, object]] = []
    real_fsync = os.fsync
    real_replace = os.replace
    expected_existing = [
        b"old-content",
        (run.model_dump_json(indent=2) + "\n").encode("utf-8"),
    ]

    def observing_fsync(fd: int) -> None:
        descriptor_kind = "directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"
        events.append(("fsync", descriptor_kind))
        real_fsync(fd)

    def observing_replace(
        source: str | bytes,
        destination: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
    ) -> None:
        source_path = Path(os.fsdecode(source))
        destination_path = Path(os.fsdecode(destination))
        expected = expected_existing.pop(0)
        if src_dir_fd is None or dst_dir_fd is None:
            assert source_path.parent == destination_path.parent == tmp_path
            assert destination_path.read_bytes() == expected
        else:
            assert src_dir_fd == dst_dir_fd
            assert source_path.parent == destination_path.parent == Path(".")
            destination_fd = os.open(
                destination_path.name,
                os.O_RDONLY | os.O_NOFOLLOW,
                dir_fd=dst_dir_fd,
            )
            try:
                observed = bytearray()
                while chunk := os.read(destination_fd, 4096):
                    observed.extend(chunk)
                assert bytes(observed) == expected
            finally:
                os.close(destination_fd)
        events.append(("replace", destination_path.name))
        real_replace(
            source,
            destination,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
        )

    monkeypatch.setattr(os, "fsync", observing_fsync)
    monkeypatch.setattr(os, "replace", observing_replace)

    _stateless_runner().save(output_path=output, run=run)
    first_bytes = output.read_bytes()
    _stateless_runner().save(output_path=output, run=run)

    assert output.read_bytes() == first_bytes
    assert first_bytes.endswith(b"\n")
    assert json.loads(first_bytes) == run.model_dump(mode="json")
    assert stat.S_IMODE(output.stat().st_mode) == 0o600
    assert events == [
        ("fsync", "file"),
        ("replace", "evaluation.json"),
        ("fsync", "directory"),
        ("fsync", "file"),
        ("replace", "evaluation.json"),
        ("fsync", "directory"),
    ]
    assert list(tmp_path.glob(".evaluation.json.*.tmp")) == []


@pytest.mark.parametrize("failure_point", ["write", "file_fsync", "replace", "dir_fsync"])
def test_save_failure_is_reported_and_owned_temp_is_cleaned(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_point: str,
) -> None:
    output = tmp_path / "evaluation.json"
    output.write_text("previous", encoding="utf-8")
    run = _evaluation_run()
    real_write = os.write
    real_fsync = os.fsync
    real_replace = os.replace

    def failing_write(fd: int, data: bytes) -> int:
        if failure_point == "write":
            raise OSError("sensitive-write-failure")
        return real_write(fd, data)

    def failing_fsync(fd: int) -> None:
        is_directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        if failure_point == "file_fsync" and not is_directory:
            raise OSError("sensitive-file-fsync-failure")
        if failure_point == "dir_fsync" and is_directory:
            raise OSError("sensitive-dir-fsync-failure")
        real_fsync(fd)

    def failing_replace(
        source: str | bytes,
        destination: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
    ) -> None:
        if failure_point == "replace":
            raise OSError("sensitive-replace-failure")
        real_replace(
            source,
            destination,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
        )

    monkeypatch.setattr(os, "write", failing_write)
    monkeypatch.setattr(os, "fsync", failing_fsync)
    monkeypatch.setattr(os, "replace", failing_replace)

    with pytest.raises(RuntimeError):
        _stateless_runner().save(output_path=output, run=run)

    assert list(tmp_path.glob(".evaluation.json.*.tmp")) == []
    if failure_point != "dir_fsync":
        assert output.read_text(encoding="utf-8") == "previous"


def test_save_preserves_first_failure_during_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    run = _evaluation_run()
    temp_fd: int | None = None
    real_open = os.open
    real_close = os.close
    opened: list[int] = []
    closed: list[int] = []

    def observing_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal temp_fd
        if dir_fd is None:
            fd = real_open(path, flags, mode)
        else:
            fd = real_open(path, flags, mode, dir_fd=dir_fd)
        opened.append(fd)
        if flags & os.O_CREAT and flags & os.O_EXCL:
            temp_fd = fd
        return fd

    def first_failure(fd: int, data: bytes) -> int:
        del fd, data
        raise OSError("first-write-failure")

    def cleanup_failure(fd: int) -> None:
        closed.append(fd)
        if fd == temp_fd:
            real_close(fd)
            raise OSError("later-close-failure")
        real_close(fd)

    monkeypatch.setattr(os, "open", observing_open)
    monkeypatch.setattr(os, "write", first_failure)
    monkeypatch.setattr(os, "close", cleanup_failure)

    with pytest.raises(RuntimeError) as exc_info:
        _stateless_runner().save(output_path=output, run=run)

    assert exc_info.value.__cause__ is not None
    assert "first-write-failure" in str(exc_info.value.__cause__)
    assert "later-close-failure" not in str(exc_info.value.__cause__)
    assert set(opened) <= set(closed)
    assert list(tmp_path.glob(".evaluation.json.*.tmp")) == []


def test_save_retries_partial_writes_until_the_full_json_is_durable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    run = _evaluation_run()
    real_write = os.write
    partial_writes = 0

    def partial_write(fd: int, data: bytes) -> int:
        nonlocal partial_writes
        partial_writes += 1
        count = max(1, len(data) // 2)
        return real_write(fd, data[:count])

    monkeypatch.setattr(os, "write", partial_write)

    _stateless_runner().save(output_path=output, run=run)

    assert partial_writes > 1
    assert EvaluationRun.model_validate_json(output.read_text(encoding="utf-8")) == run


def test_save_closes_every_owned_descriptor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    run = _evaluation_run()
    real_open = os.open
    real_close = os.close
    opened: list[int] = []
    closed: list[int] = []

    def observing_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        if dir_fd is None:
            fd = real_open(path, flags, mode)
        else:
            fd = real_open(path, flags, mode, dir_fd=dir_fd)
        opened.append(fd)
        return fd

    def observing_close(fd: int) -> None:
        closed.append(fd)
        real_close(fd)

    monkeypatch.setattr(os, "open", observing_open)
    monkeypatch.setattr(os, "close", observing_close)

    _stateless_runner().save(output_path=output, run=run)

    assert opened
    assert set(opened) <= set(closed)
    for fd in set(opened):
        with pytest.raises(OSError):
            os.fstat(fd)


@pytest.mark.parametrize("alias_kind", ["parent", "leaf"])
def test_save_rejects_symlinked_output_aliases(
    tmp_path: Path,
    alias_kind: str,
) -> None:
    run = _evaluation_run()
    trusted_parent = tmp_path / "trusted"
    trusted_parent.mkdir()
    protected = tmp_path / "protected.json"
    protected.write_text("protected", encoding="utf-8")
    if alias_kind == "parent":
        alias = tmp_path / "alias"
        alias.symlink_to(trusted_parent, target_is_directory=True)
        output = alias / "evaluation.json"
    else:
        output = trusted_parent / "evaluation.json"
        output.symlink_to(protected)

    with pytest.raises(RuntimeError):
        _stateless_runner().save(output_path=output, run=run)

    assert protected.read_text(encoding="utf-8") == "protected"
    assert list(trusted_parent.glob(".evaluation.json.*.tmp")) == []


def test_save_rejects_lexical_parent_component_before_namespace_mutation(
    tmp_path: Path,
) -> None:
    output = tmp_path / "created-parent" / ".." / "evaluation.json"
    before = _path_inventory(tmp_path)

    with pytest.raises(RuntimeError, match="path"):
        _stateless_runner().save(output_path=output, run=_evaluation_run())

    assert _path_inventory(tmp_path) == before


def test_save_retries_owned_temp_unlink_after_partial_write_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    real_open = os.open
    real_close = os.close
    real_write = os.write
    real_unlink = os.unlink
    temp_fd: int | None = None
    write_attempts = 0
    unlink_attempts = 0
    cleanup_events: list[str] = []

    def observing_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal temp_fd
        if dir_fd is None:
            fd = real_open(path, flags, mode)
        else:
            fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if flags & os.O_CREAT and flags & os.O_EXCL:
            temp_fd = fd
        return fd

    def partial_then_fail(fd: int, data: bytes) -> int:
        nonlocal write_attempts
        write_attempts += 1
        if write_attempts == 1:
            return real_write(fd, data[:8])
        raise OSError("second-write-primary")

    def transient_unlink(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        *,
        dir_fd: int | None = None,
    ) -> None:
        nonlocal unlink_attempts
        if os.fsdecode(path).startswith(".evaluation.json."):
            unlink_attempts += 1
            cleanup_events.append("unlink")
            if unlink_attempts == 1:
                raise OSError("transient-unlink-before-kernel")
        if dir_fd is None:
            real_unlink(path)
        else:
            real_unlink(path, dir_fd=dir_fd)

    def observing_close(fd: int) -> None:
        if fd == temp_fd:
            cleanup_events.append("temp-close")
        real_close(fd)

    monkeypatch.setattr(os, "open", observing_open)
    monkeypatch.setattr(os, "write", partial_then_fail)
    monkeypatch.setattr(os, "unlink", transient_unlink)
    monkeypatch.setattr(os, "close", observing_close)

    with pytest.raises(RuntimeError) as exc_info:
        _stateless_runner().save(output_path=output, run=_evaluation_run())

    assert exc_info.value.__cause__ is not None
    assert "second-write-primary" in str(exc_info.value.__cause__)
    assert unlink_attempts == 2
    assert cleanup_events.index("unlink") < cleanup_events.index("temp-close")
    assert list(tmp_path.glob(".evaluation.json.*.tmp")) == []


@pytest.mark.parametrize("failure_stage", ["directory_transition", "temp", "parent"])
def test_save_retries_close_before_kernel_for_every_owned_descriptor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_stage: str,
) -> None:
    output = tmp_path / "nested" / "evaluation.json"
    real_open = os.open
    real_close = os.close
    opened: list[tuple[int, tuple[int, int, int, int]]] = []
    transition_target: tuple[int, tuple[int, int, int, int]] | None = None
    temp_target: tuple[int, tuple[int, int, int, int]] | None = None
    parent_target: tuple[int, tuple[int, int, int, int]] | None = None
    failed: set[tuple[int, tuple[int, int, int, int]]] = set()

    def observing_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal transition_target, temp_target, parent_target
        if dir_fd is None:
            fd = real_open(path, flags, mode)
        else:
            fd = real_open(path, flags, mode, dir_fd=dir_fd)
        identity = _fd_identity(fd)
        opened.append((fd, identity))
        if flags & os.O_DIRECTORY and dir_fd is not None and transition_target is None:
            transition_target = (dir_fd, _fd_identity(dir_fd))
        if flags & os.O_CREAT and flags & os.O_EXCL:
            temp_target = (fd, identity)
            assert dir_fd is not None
            parent_target = (dir_fd, _fd_identity(dir_fd))
        return fd

    def failing_write(fd: int, data: bytes) -> int:
        del fd, data
        raise OSError("write-primary")

    def close_before_kernel(fd: int) -> None:
        try:
            identity = _fd_identity(fd)
        except OSError:
            real_close(fd)
            return
        targets = {
            "directory_transition": transition_target,
            "temp": temp_target,
            "parent": parent_target,
        }
        target = targets[failure_stage]
        key = (fd, identity)
        if target == key and key not in failed:
            failed.add(key)
            raise OSError(f"{failure_stage}-close-before-kernel")
        real_close(fd)

    monkeypatch.setattr(os, "open", observing_open)
    monkeypatch.setattr(os, "write", failing_write)
    monkeypatch.setattr(os, "close", close_before_kernel)

    try:
        with pytest.raises(RuntimeError):
            _stateless_runner().save(output_path=output, run=_evaluation_run())

        assert len(failed) == 1
        for fd in {fd for fd, _identity in opened}:
            with pytest.raises(OSError):
                os.fstat(fd)
        assert list(tmp_path.rglob(".evaluation.json.*.tmp")) == []
    finally:
        for fd in {fd for fd, _identity in opened}:
            try:
                real_close(fd)
            except OSError:
                pass


@pytest.mark.parametrize("failure_stage", ["directory_transition", "temp", "parent"])
def test_save_never_closes_reused_fd_after_close_side_effect_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_stage: str,
) -> None:
    output = tmp_path / "nested" / "evaluation.json"
    real_open = os.open
    real_close = os.close
    transition_target: tuple[int, tuple[int, int, int, int]] | None = None
    temp_target: tuple[int, tuple[int, int, int, int]] | None = None
    parent_target: tuple[int, tuple[int, int, int, int]] | None = None
    injected = False
    replacement_fd: int | None = None
    replacement_identity: tuple[int, int, int, int] | None = None
    replacement_close_attempted = False

    def observing_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal transition_target, temp_target, parent_target
        if dir_fd is None:
            fd = real_open(path, flags, mode)
        else:
            fd = real_open(path, flags, mode, dir_fd=dir_fd)
        identity = _fd_identity(fd)
        if flags & os.O_DIRECTORY and dir_fd is not None and transition_target is None:
            transition_target = (dir_fd, _fd_identity(dir_fd))
        if flags & os.O_CREAT and flags & os.O_EXCL:
            temp_target = (fd, identity)
            assert dir_fd is not None
            parent_target = (dir_fd, _fd_identity(dir_fd))
        return fd

    def failing_write(fd: int, data: bytes) -> int:
        del fd, data
        raise OSError("write-primary")

    def close_after_kernel_and_reuse(fd: int) -> None:
        nonlocal injected, replacement_fd, replacement_identity
        nonlocal replacement_close_attempted
        identity = _fd_identity(fd)
        targets = {
            "directory_transition": transition_target,
            "temp": temp_target,
            "parent": parent_target,
        }
        target = targets[failure_stage]
        if not injected and target == (fd, identity):
            injected = True
            real_close(fd)
            candidate = real_open(os.devnull, os.O_RDONLY)
            if candidate != fd:
                os.dup2(candidate, fd)
                real_close(candidate)
            replacement_fd = fd
            replacement_identity = _fd_identity(fd)
            raise OSError(f"{failure_stage}-close-after-kernel")
        if replacement_fd == fd and replacement_identity == identity:
            replacement_close_attempted = True
        real_close(fd)

    monkeypatch.setattr(os, "open", observing_open)
    monkeypatch.setattr(os, "write", failing_write)
    monkeypatch.setattr(os, "close", close_after_kernel_and_reuse)

    try:
        with pytest.raises(RuntimeError):
            _stateless_runner().save(output_path=output, run=_evaluation_run())

        assert injected
        assert replacement_fd is not None
        assert replacement_identity is not None
        assert not replacement_close_attempted
        assert _fd_identity(replacement_fd) == replacement_identity
    finally:
        if replacement_fd is not None:
            try:
                real_close(replacement_fd)
            except OSError:
                pass


def test_close_unknown_identity_probe_is_terminal_after_kernel_side_effect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owned_path = tmp_path / "owned.txt"
    owned_path.write_text("owned", encoding="utf-8")
    real_open = os.open
    real_close = os.close
    real_descriptor_identity = runner_module._descriptor_identity
    descriptor = runner_module._own_descriptor(real_open(owned_path, os.O_RDONLY))
    primary_error = OSError("close-after-kernel-primary")
    injected = False
    probe_failed = False
    replacement_fd: int | None = None
    replacement_identity: tuple[int, int, int, int] | None = None
    replacement_close_attempts = 0

    def close_after_kernel_and_reuse(fd: int) -> None:
        nonlocal injected, replacement_fd, replacement_identity
        nonlocal replacement_close_attempts
        if not injected and fd == descriptor.value:
            injected = True
            real_close(fd)
            candidate = real_open(os.devnull, os.O_RDONLY)
            if candidate != fd:
                os.dup2(candidate, fd)
                real_close(candidate)
            replacement_fd = fd
            replacement_identity = _fd_identity(fd)
            raise primary_error
        if replacement_fd == fd and _fd_identity(fd) == replacement_identity:
            replacement_close_attempts += 1
        real_close(fd)

    def unknown_identity_probe(fd: int) -> runner_module._FileIdentity:
        nonlocal probe_failed
        if injected and fd == descriptor.value and not probe_failed:
            probe_failed = True
            raise OSError(errno.EIO, "identity-probe-unknown")
        return real_descriptor_identity(fd)

    monkeypatch.setattr(os, "close", close_after_kernel_and_reuse)
    monkeypatch.setattr(runner_module, "_descriptor_identity", unknown_identity_probe)

    try:
        first_error = runner_module._close_owned_descriptor(descriptor)
        attempts_after_unknown_probe = descriptor.close_attempts
        second_error = runner_module._close_owned_descriptor(descriptor)

        assert first_error is primary_error
        assert second_error is None
        assert injected and probe_failed
        assert descriptor.close_attempts == attempts_after_unknown_probe
        assert replacement_close_attempts == 0
        assert replacement_fd is not None
        assert replacement_identity is not None
        assert _fd_identity(replacement_fd) == replacement_identity
    finally:
        if replacement_fd is not None:
            try:
                real_close(replacement_fd)
            except OSError:
                pass


def test_save_unknown_identity_probe_never_retries_reused_temp_descriptor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    real_open = os.open
    real_close = os.close
    real_descriptor_identity = runner_module._descriptor_identity
    primary_error = OSError("temp-close-after-kernel-primary")
    temp_fd: int | None = None
    temp_identity: tuple[int, int, int, int] | None = None
    injected = False
    probe_failed = False
    replacement_fd: int | None = None
    replacement_identity: tuple[int, int, int, int] | None = None
    replacement_close_attempts = 0

    def observing_open(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal temp_fd, temp_identity
        if dir_fd is None:
            fd = real_open(path, flags, mode)
        else:
            fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if flags & os.O_CREAT and flags & os.O_EXCL:
            temp_fd = fd
            temp_identity = _fd_identity(fd)
        return fd

    def close_after_kernel_and_reuse(fd: int) -> None:
        nonlocal injected, replacement_fd, replacement_identity
        nonlocal replacement_close_attempts
        identity = _fd_identity(fd)
        if not injected and temp_fd == fd and temp_identity == identity:
            injected = True
            real_close(fd)
            candidate = real_open(os.devnull, os.O_RDONLY)
            if candidate != fd:
                os.dup2(candidate, fd)
                real_close(candidate)
            replacement_fd = fd
            replacement_identity = _fd_identity(fd)
            raise primary_error
        if replacement_fd == fd and replacement_identity == identity:
            replacement_close_attempts += 1
        real_close(fd)

    def unknown_identity_probe(fd: int) -> runner_module._FileIdentity:
        nonlocal probe_failed
        if injected and fd == replacement_fd and not probe_failed:
            probe_failed = True
            raise OSError(errno.EIO, "identity-probe-unknown")
        return real_descriptor_identity(fd)

    monkeypatch.setattr(os, "open", observing_open)
    monkeypatch.setattr(os, "close", close_after_kernel_and_reuse)
    monkeypatch.setattr(runner_module, "_descriptor_identity", unknown_identity_probe)

    try:
        with pytest.raises(RuntimeError) as exc_info:
            _stateless_runner().save(output_path=output, run=_evaluation_run())

        assert exc_info.value.__cause__ is primary_error
        assert injected and probe_failed
        assert replacement_close_attempts == 0
        assert replacement_fd is not None
        assert replacement_identity is not None
        assert _fd_identity(replacement_fd) == replacement_identity
        assert not output.exists()
        assert list(tmp_path.glob(".evaluation.json.*.tmp")) == []
    finally:
        if replacement_fd is not None:
            try:
                real_close(replacement_fd)
            except OSError:
                pass


def test_save_never_unlinks_replacement_after_unlink_side_effect_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = tmp_path / "evaluation.json"
    real_open = os.open
    real_close = os.close
    real_write = os.write
    real_unlink = os.unlink
    injected = False
    unsafe_retry = False
    replacement_path: Path | None = None

    def failing_write(fd: int, data: bytes) -> int:
        del fd, data
        raise OSError("write-primary")

    def unlink_then_replace(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        *,
        dir_fd: int | None = None,
    ) -> None:
        nonlocal injected, unsafe_retry, replacement_path
        name = os.fsdecode(path)
        if name.startswith(".evaluation.json.") and not injected:
            assert dir_fd is not None
            injected = True
            real_unlink(path, dir_fd=dir_fd)
            replacement_fd = real_open(
                path,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=dir_fd,
            )
            try:
                real_write(replacement_fd, b"replacement-canary")
            finally:
                real_close(replacement_fd)
            replacement_path = output.parent / name
            raise OSError("unlink-after-kernel")
        if name.startswith(".evaluation.json."):
            unsafe_retry = True
        if dir_fd is None:
            real_unlink(path)
        else:
            real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(os, "write", failing_write)
    monkeypatch.setattr(os, "unlink", unlink_then_replace)

    try:
        with pytest.raises(RuntimeError) as exc_info:
            _stateless_runner().save(output_path=output, run=_evaluation_run())

        assert exc_info.value.__cause__ is not None
        assert "write-primary" in str(exc_info.value.__cause__)
        assert injected
        assert not unsafe_retry
        assert replacement_path is not None
        assert replacement_path.read_bytes() == b"replacement-canary"
    finally:
        if replacement_path is not None and replacement_path.exists():
            real_unlink(replacement_path)


@pytest.mark.parametrize("first_error", [KeyboardInterrupt(), SystemExit(23)])
def test_save_re_raises_first_base_exception_after_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    first_error: BaseException,
) -> None:
    output = tmp_path / "evaluation.json"

    def raise_base_exception(fd: int, data: bytes) -> int:
        del fd, data
        raise first_error

    monkeypatch.setattr(os, "write", raise_base_exception)

    with pytest.raises(type(first_error)) as exc_info:
        _stateless_runner().save(output_path=output, run=_evaluation_run())

    assert exc_info.value is first_error
    assert list(tmp_path.glob(".evaluation.json.*.tmp")) == []

from __future__ import annotations

import os
import shutil
import stat
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.evaluation.contracts import (
    EvaluationRun,
    EvidenceMode,
    Gate,
    GateEvidenceRef,
    GateResult,
    GateStatus,
    aggregate_gate_status,
)
from scripts import run_quality_gates as cli

PROJECT_ROOT = Path(__file__).parents[3]
DATASET = PROJECT_ROOT / "tests" / "golden" / "knowledge_qa"
SAFE_ERROR = "QUALITY_GATE_ERROR: evaluation could not be completed safely\n"


def _gate_result(gate: Gate, status: GateStatus) -> GateResult:
    evaluated = status is not GateStatus.NOT_EVALUATED
    return GateResult(
        gate=gate,
        status=status,
        numerator=1.0 if evaluated else None,
        denominator=1.0 if evaluated else None,
        value=1.0 if evaluated else None,
        threshold=1.0,
        evidence_refs=(
            GateEvidenceRef(
                kind="raw_observation",
                locator="tests/golden/knowledge_qa/relevance.jsonl",
                sha256="d" * 64,
            ),
        ),
        reason=f"{gate.value} {status.value}",
    )


def _run_for_status(status: GateStatus) -> EvaluationRun:
    results = tuple(_gate_result(gate, status) for gate in Gate)
    timestamp = datetime(2026, 8, 10, 12, 0, tzinfo=UTC)
    return EvaluationRun(
        run_id="cli-mapped",
        dataset_version="fixture-v1",
        build_id="build-mapped",
        config_hash="e" * 64,
        evidence_mode=EvidenceMode.FROZEN_REPLAY,
        started_at=timestamp,
        completed_at=timestamp,
        required_gates=tuple(Gate),
        gate_results=results,
        overall_status=aggregate_gate_status(results, tuple(Gate)),
    )


def _tree_bytes(root: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _path_inventory(root: Path) -> tuple[tuple[str, str, bytes | None], ...]:
    return tuple(
        (
            str(path.relative_to(root)),
            "symlink" if path.is_symlink() else "file" if path.is_file() else "directory",
            path.read_bytes() if path.is_file() and not path.is_symlink() else None,
        )
        for path in sorted(root.rglob("*"))
    )


@pytest.fixture
def artifact_dir(tmp_path: Path) -> Iterator[Path]:
    path = PROJECT_ROOT / "artifacts" / "q4-tests" / tmp_path.name
    if path.is_symlink():
        path.unlink()
    elif path.exists():
        shutil.rmtree(path)
    yield path
    if path.is_symlink():
        path.unlink()
    elif path.exists():
        shutil.rmtree(path)


@pytest.fixture
def default_output(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    run_id = f"default-{tmp_path.name}"
    output = PROJECT_ROOT / "artifacts" / "evaluations" / run_id / "evaluation.json"
    if output.parent.exists():
        shutil.rmtree(output.parent)
    yield run_id, output
    if output.parent.exists():
        shutil.rmtree(output.parent)


@pytest.mark.parametrize(
    ("status", "expected_exit"),
    [
        (GateStatus.PASS, 0),
        (GateStatus.FAIL, 1),
        (GateStatus.NOT_EVALUATED, 2),
    ],
)
def test_cli_maps_canonical_aggregate_status_to_exit_code(
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    status: GateStatus,
    expected_exit: int,
) -> None:
    run = _run_for_status(status)
    output = artifact_dir / "mapped.json"
    saves: list[tuple[Path, EvaluationRun]] = []

    class FakeRunner:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            del kwargs
            return run

        def save(self, *, output_path: Path, run: EvaluationRun) -> None:
            saves.append((output_path, run))

    monkeypatch.setattr(cli, "QualityGateRunner", FakeRunner)

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            "cli-mapped",
            "--build-id",
            "build-mapped",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == expected_exit
    assert saves == [(output, run)]
    assert captured.out == ""
    assert captured.err == ""


def test_current_frozen_replay_exits_two_and_writes_bound_artifact_without_mutation(
    artifact_dir: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = artifact_dir / "evaluation.json"
    before = _tree_bytes(DATASET)

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            "kq-current-frozen",
            "--build-id",
            "build-current-frozen",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    run = EvaluationRun.model_validate_json(output.read_text(encoding="utf-8"))
    assert exit_code == 2
    assert captured.out == ""
    assert captured.err == ""
    assert _tree_bytes(DATASET) == before
    assert run.run_id == "kq-current-frozen"
    assert run.dataset_version == "kq-golden-v1"
    assert run.build_id == "build-current-frozen"
    assert run.config_hash == (
        "983b83072ad0b50250dd3e385da1f36f444f00d6df2a51b8f437ce412653a6a8"
    )
    assert run.evidence_mode is EvidenceMode.FROZEN_REPLAY
    assert run.required_gates == tuple(Gate)
    assert {result.gate: result.status for result in run.gate_results} == {
        Gate.G1_ACL: GateStatus.PASS,
        Gate.G2_RECALL: GateStatus.PASS,
        Gate.G3_CITATION: GateStatus.PASS,
        Gate.G4_NUMERIC: GateStatus.PASS,
        Gate.G5_COUNTEREVIDENCE: GateStatus.NOT_EVALUATED,
        Gate.G6_MULTITURN: GateStatus.PASS,
        Gate.G7_RUNTIME: GateStatus.NOT_EVALUATED,
    }
    assert all(result.evidence_refs for result in run.gate_results)
    assert all(
        result.evidence_refs
        for result in run.gate_results
        if result.value is not None
    )
    assert stat.S_IMODE(output.stat().st_mode) == 0o600


def test_default_output_is_under_ignored_artifacts_namespace(
    tmp_path: Path,
    default_output: tuple[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    run_id, output = default_output

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            run_id,
            "--build-id",
            "build-default-artifact",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert output.is_file()
    assert EvaluationRun.model_validate_json(output.read_text(encoding="utf-8")).run_id == (
        run_id
    )
    assert "artifacts/" in (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert captured.out == ""
    assert captured.err == ""


def test_output_inside_dataset_is_rejected_before_collection_or_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dataset = tmp_path / "dataset-secret"
    dataset.mkdir()
    (dataset / "raw.jsonl").write_text('{"secret":"credential-value"}\n', encoding="utf-8")
    output = dataset / "new" / "evaluation.json"
    before = _tree_bytes(dataset)
    run_calls = 0

    class FailIfRun:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            nonlocal run_calls
            del kwargs
            run_calls += 1
            raise AssertionError("collection must not run")

        def save(self, **kwargs: object) -> None:
            del kwargs
            raise AssertionError("save must not run")

    monkeypatch.setattr(cli, "QualityGateRunner", FailIfRun)

    exit_code = cli.main(
        [
            "--dataset",
            str(dataset),
            "--mode",
            "frozen-replay",
            "--run-id",
            "contained-output",
            "--build-id",
            "build-contained-output",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 3
    assert run_calls == 0
    assert _tree_bytes(dataset) == before
    assert not output.parent.exists()
    assert captured.out == ""
    assert captured.err == SAFE_ERROR
    assert str(dataset) not in captured.err
    assert "credential-value" not in captured.err


def test_internal_error_returns_three_with_only_fixed_secret_safe_stderr(
    tmp_path: Path,
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = artifact_dir / "evaluation.json"
    secret = "token=super-secret-value"

    class FailingRunner:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            del kwargs
            raise RuntimeError(f"{secret}; path={tmp_path}")

        def save(self, **kwargs: object) -> None:
            del kwargs
            raise AssertionError("save must not run")

    monkeypatch.setattr(cli, "QualityGateRunner", FailingRunner)

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            "internal-error",
            "--build-id",
            "build-internal-error",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 3
    assert captured.out == ""
    assert captured.err == SAFE_ERROR
    assert secret not in captured.err
    assert str(tmp_path) not in captured.err
    assert not output.exists()


def test_persistent_owned_temp_unlink_failure_returns_three_and_keeps_mode_0600(
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = artifact_dir / "evaluation.json"
    real_unlink = os.unlink
    unlink_attempts = 0

    def failing_write(fd: int, data: bytes) -> int:
        del fd, data
        raise OSError("write-primary")

    def persistent_unlink(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        *,
        dir_fd: int | None = None,
    ) -> None:
        nonlocal unlink_attempts
        if os.fsdecode(path).startswith(".evaluation.json."):
            unlink_attempts += 1
            raise OSError("persistent-unlink-before-kernel")
        if dir_fd is None:
            real_unlink(path)
        else:
            real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(os, "write", failing_write)
    monkeypatch.setattr(os, "unlink", persistent_unlink)

    residues: list[Path] = []
    try:
        exit_code = cli.main(
            [
                "--dataset",
                str(DATASET),
                "--mode",
                "frozen-replay",
                "--run-id",
                "persistent-cleanup",
                "--build-id",
                "build-persistent-cleanup",
                "--output",
                str(output),
            ]
        )
        residues = list(artifact_dir.glob(".evaluation.json.*.tmp"))

        captured = capsys.readouterr()
        assert exit_code == 3
        assert unlink_attempts == 2
        assert len(residues) == 1
        assert stat.S_IMODE(residues[0].stat().st_mode) == 0o600
        assert captured.out == ""
        assert captured.err == SAFE_ERROR
    finally:
        for residue in residues:
            real_unlink(residue)


@pytest.mark.parametrize("first_error", [KeyboardInterrupt(), SystemExit(23)])
def test_cli_does_not_swallow_non_exception_base_errors(
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    first_error: BaseException,
) -> None:
    output = artifact_dir / "evaluation.json"

    class InterruptingRunner:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            del kwargs
            raise first_error

        def save(self, **kwargs: object) -> None:
            del kwargs
            raise AssertionError("save must not run")

    monkeypatch.setattr(cli, "QualityGateRunner", InterruptingRunner)

    with pytest.raises(type(first_error)) as exc_info:
        cli.main(
            [
                "--dataset",
                str(DATASET),
                "--mode",
                "frozen-replay",
                "--run-id",
                "base-error",
                "--build-id",
                "build-base-error",
                "--output",
                str(output),
            ]
        )

    captured = capsys.readouterr()
    assert exc_info.value is first_error
    assert captured.out == ""
    assert captured.err == ""


def test_explicit_output_outside_artifacts_is_rejected_before_collection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = tmp_path / "external-secret" / "evaluation.json"
    run_calls = 0

    class FailIfRun:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            nonlocal run_calls
            del kwargs
            run_calls += 1
            raise AssertionError("collection must not run")

        def save(self, **kwargs: object) -> None:
            del kwargs
            raise AssertionError("save must not run")

    monkeypatch.setattr(cli, "QualityGateRunner", FailIfRun)

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            "external-output",
            "--build-id",
            "build-external-output",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 3
    assert run_calls == 0
    assert not output.parent.exists()
    assert captured.out == ""
    assert captured.err == SAFE_ERROR
    assert str(output) not in captured.err


def test_explicit_output_with_internal_parent_component_is_rejected_before_collection(
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = artifact_dir / "nested" / ".." / "evaluation.json"
    artifacts_root = PROJECT_ROOT / "artifacts"
    before = _path_inventory(artifacts_root)
    run_calls = 0
    save_calls = 0

    class FailIfCalled:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            nonlocal run_calls
            del kwargs
            run_calls += 1
            return _run_for_status(GateStatus.PASS)

        def save(self, **kwargs: object) -> None:
            nonlocal save_calls
            del kwargs
            save_calls += 1

    monkeypatch.setattr(cli, "QualityGateRunner", FailIfCalled)

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            "internal-parent",
            "--build-id",
            "build-internal-parent",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 3
    assert run_calls == 0
    assert save_calls == 0
    assert _path_inventory(artifacts_root) == before
    assert captured.out == ""
    assert captured.err == SAFE_ERROR


@pytest.mark.parametrize("alias_kind", ["parent", "leaf"])
def test_symlinked_output_alias_is_rejected_before_collection(
    tmp_path: Path,
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    alias_kind: str,
) -> None:
    dataset = tmp_path / "dataset-secret"
    dataset.mkdir()
    protected = dataset / "raw.jsonl"
    protected.write_text('{"secret":"credential-value"}\n', encoding="utf-8")
    run_calls = 0
    artifact_dir.parent.mkdir(parents=True, exist_ok=True)
    if alias_kind == "parent":
        artifact_dir.symlink_to(dataset, target_is_directory=True)
        output = artifact_dir / "evaluation.json"
    else:
        artifact_dir.mkdir()
        output = artifact_dir / "evaluation.json"
        output.symlink_to(protected)

    class FailIfRun:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        async def run(self, **kwargs: object) -> EvaluationRun:
            nonlocal run_calls
            del kwargs
            run_calls += 1
            raise AssertionError("collection must not run")

        def save(self, **kwargs: object) -> None:
            del kwargs
            raise AssertionError("save must not run")

    monkeypatch.setattr(cli, "QualityGateRunner", FailIfRun)

    exit_code = cli.main(
        [
            "--dataset",
            str(DATASET),
            "--mode",
            "frozen-replay",
            "--run-id",
            f"symlink-{alias_kind}",
            "--build-id",
            "build-symlink-output",
            "--output",
            str(output),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 3
    assert run_calls == 0
    assert protected.read_text(encoding="utf-8") == '{"secret":"credential-value"}\n'
    assert captured.out == ""
    assert captured.err == SAFE_ERROR


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--dataset", "somewhere", "--mode", "offline", "--run-id", "r", "--build-id", "b"],
        [
            "--dataset",
            "somewhere",
            "--mode",
            "frozen-replay",
            "--run-id",
            "../escape",
            "--build-id",
            "b",
        ],
    ],
)
def test_invalid_cli_configuration_returns_three_without_argparse_or_path_leak(
    argv: list[str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = cli.main(argv)

    captured = capsys.readouterr()
    assert exit_code == 3
    assert captured.out == ""
    assert captured.err == SAFE_ERROR
    assert "usage:" not in captured.err.lower()
    assert "../escape" not in captured.err

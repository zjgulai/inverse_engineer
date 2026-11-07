import ast
import asyncio
import errno
import importlib
import inspect
import json
import os
import re
import shlex
import signal
import socket
import stat
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path

import pytest
from pydantic import SecretStr

import scripts.project_preflight as preflight_cli
from app.config import Settings
from app.operations.preflight import (
    PreflightCheck,
    PreflightCollector,
    PreflightReport,
    PreflightStatus,
    ProbeResult,
    _ProductionServiceProbe,
    _SubprocessCommandProbe,
)
from app.operations.preflight_supervisor import ProductionPreflightSupervisor
from scripts.project_preflight import (
    AtomicWriteRecoveryError,
    _atomic_write,
    _parser,
    _resolve_output_path,
    _run_cli,
    _serialize_report,
    _status_exit_code,
    main,
)

BASELINE_SHA = "5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0"


def _settings() -> Settings:
    return Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://agent:password@127.0.0.1/agent",
        migration_database_url=(
            "postgresql+asyncpg://migrator:password@127.0.0.1/agent"
        ),
        test_database_url=(
            "postgresql+asyncpg://agent_test:password@127.0.0.1/agent_test"
        ),
        redis_url="redis://127.0.0.1:6379/0",
        object_store_endpoint="http://127.0.0.1:9000",
        object_store_bucket="agent-artifacts",
        object_store_region="us-east-1",
        object_store_access_key="access-key",
        object_store_secret_key="secret-key",
        report_token_active_key_id="local-v1",
        report_token_peppers={"local-v1": SecretStr("pepper")},
    )


class FakeCommandProbe:
    def __init__(self, results: dict[tuple[str, ...], ProbeResult]) -> None:
        self._results = results

    async def run(
        self, argv: tuple[str, ...], *, timeout_seconds: float
    ) -> ProbeResult:
        del timeout_seconds
        try:
            return self._results[argv]
        except KeyError as error:
            raise AssertionError(f"unexpected command shape: {argv!r}") from error


class FakeServiceProbe:
    def __init__(
        self,
        *,
        postgres: PreflightCheck | BaseException,
        redis: PreflightCheck | BaseException,
        object_storage: PreflightCheck | BaseException,
    ) -> None:
        self._postgres = postgres
        self._redis = redis
        self._object_storage = object_storage

    async def postgres(self, settings: Settings) -> PreflightCheck:
        del settings
        if isinstance(self._postgres, BaseException):
            raise self._postgres
        return self._postgres

    async def redis(self, settings: Settings) -> PreflightCheck:
        del settings
        if isinstance(self._redis, BaseException):
            raise self._redis
        return self._redis

    async def object_storage(self, settings: Settings) -> PreflightCheck:
        del settings
        if isinstance(self._object_storage, BaseException):
            raise self._object_storage
        return self._object_storage


class ForbiddenServiceProbe:
    async def postgres(self, settings: Settings) -> PreflightCheck:
        raise AssertionError(f"service probe must not run: {settings!r}")

    async def redis(self, settings: Settings) -> PreflightCheck:
        raise AssertionError(f"service probe must not run: {settings!r}")

    async def object_storage(self, settings: Settings) -> PreflightCheck:
        raise AssertionError(f"service probe must not run: {settings!r}")


class FakeManagedService:
    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.close_called = False
        self.operation_cancelled = False
        self.close_cancelled = False

    async def probe(self) -> None:
        if self.mode == "error":
            raise RuntimeError("postgresql://user:secret@internal/token=value")
        if self.mode == "operation_timeout":
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.operation_cancelled = True
                raise

    async def close(self) -> None:
        self.close_called = True
        if self.mode == "close_timeout":
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.close_cancelled = True
                raise


class FakeManagedServiceFactory:
    def __init__(self, service: FakeManagedService) -> None:
        self.service = service

    def postgres(self, settings: Settings) -> FakeManagedService:
        del settings
        return self.service

    def redis(self, settings: Settings) -> FakeManagedService:
        del settings
        return self.service

    def object_storage(self, settings: Settings) -> FakeManagedService:
        del settings
        return self.service


class StaticSupervisor:
    def __init__(self, report: PreflightReport | BaseException) -> None:
        self.report = report

    def collect(self, *, project_root: Path) -> PreflightReport:
        del project_root
        if isinstance(self.report, BaseException):
            raise self.report
        return self.report


class RecordingAtomicOperations:
    def __init__(
        self,
        *,
        fail_replace: bool = False,
        fail_post_replace_fsync: bool = False,
        replace_artifacts_root: Path | None = None,
        replace_project_root: Path | None = None,
        concurrent_replacement: str | None = None,
    ) -> None:
        self.events: list[str] = []
        self._fail_replace = fail_replace
        self._fail_post_replace_fsync = fail_post_replace_fsync
        self._failed_post_replace_fsync = False
        self._replace_artifacts_root = replace_artifacts_root
        self._replace_project_root = replace_project_root
        self._concurrent_replacement = concurrent_replacement
        self._replace_count = 0
        self.concurrent_identity: tuple[int, int] | None = None

    def fsync(self, file_descriptor: int) -> None:
        self.events.append("fsync")
        if (
            self._fail_post_replace_fsync
            and self._replace_count > 0
            and not self._failed_post_replace_fsync
        ):
            self._failed_post_replace_fsync = True
            if self._concurrent_replacement is not None:
                concurrent_name = ".concurrent-replacement"
                concurrent_fd = os.open(
                    concurrent_name,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o600,
                    dir_fd=file_descriptor,
                )
                os.write(
                    concurrent_fd,
                    self._concurrent_replacement.encode("utf-8"),
                )
                os.fsync(concurrent_fd)
                self.concurrent_identity = (
                    os.fstat(concurrent_fd).st_dev,
                    os.fstat(concurrent_fd).st_ino,
                )
                os.close(concurrent_fd)
                os.replace(
                    concurrent_name,
                    "local.json",
                    src_dir_fd=file_descriptor,
                    dst_dir_fd=file_descriptor,
                )
            raise OSError("post-replace directory fsync failed")
        os.fsync(file_descriptor)

    def replace(
        self,
        source: str,
        destination: str,
        *,
        source_directory_fd: int,
        destination_directory_fd: int,
    ) -> None:
        self.events.append("replace")
        self._replace_count += 1
        if self._fail_replace and self._replace_count == 1:
            raise OSError("replace failed")
        os.replace(
            source,
            destination,
            src_dir_fd=source_directory_fd,
            dst_dir_fd=destination_directory_fd,
        )
        if self._replace_artifacts_root is not None and self._replace_count == 1:
            artifacts = self._replace_artifacts_root / "artifacts"
            artifacts.rename(self._replace_artifacts_root / "artifacts-replaced")
            artifacts.mkdir()
        if self._replace_project_root is not None and self._replace_count == 1:
            replacement = self._replace_project_root.with_name(
                f"{self._replace_project_root.name}-replaced"
            )
            self._replace_project_root.rename(replacement)
            self._replace_project_root.mkdir()


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    ("helper", "failure_point"),
    tuple(
        (helper, failure_point)
        for helper in ("trusted_root", "existing_destination")
        for failure_point in ("stat", "open", "fstat", "recheck")
    ),
)
def test_directory_open_helpers_close_local_fds_on_every_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    helper: str,
    failure_point: str,
) -> None:
    project_root = (tmp_path / helper / failure_point).resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text("unchanged", encoding="utf-8")

    def tree_inventory() -> tuple[tuple[str, int, int], ...]:
        return tuple(
            sorted(
                (
                    str(path.relative_to(project_root)),
                    path.lstat().st_mode,
                    path.lstat().st_ino,
                )
                for path in project_root.rglob("*")
            )
        )

    initial_inventory = tree_inventory()
    original_open = os.open
    original_close = os.close
    original_stat = os.stat
    original_fstat = os.fstat
    original_recheck = preflight_cli._recheck_bindings

    for attempt in range(3):
        primary_error = OSError(f"primary-{helper}-{failure_point}-{attempt}")
        opened_fds: list[int] = []
        opened_names: dict[int, str] = {}
        close_attempts: list[int] = []
        actually_closed: set[int] = set()
        close_failure_raised = False
        recheck_calls = 0

        def injected_open(
            path: str | bytes,
            flags: int,
            mode: int = 0o777,
            *,
            dir_fd: int | None = None,
            _primary_error: OSError = primary_error,
            _opened_fds: list[int] = opened_fds,
            _opened_names: dict[int, str] = opened_names,
        ) -> int:
            decoded = os.fsdecode(path)
            if (
                failure_point == "open"
                and (
                    (helper == "trusted_root" and dir_fd is not None)
                    or (helper == "existing_destination" and decoded == "artifacts")
                )
            ):
                raise _primary_error
            descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
            if flags & os.O_DIRECTORY:
                _opened_fds.append(descriptor)
                _opened_names[descriptor] = decoded
            return descriptor

        def injected_close(
            descriptor: int,
            _opened_fds: list[int] = opened_fds,
            _close_attempts: list[int] = close_attempts,
            _actually_closed: set[int] = actually_closed,
        ) -> None:
            nonlocal close_failure_raised
            if descriptor in _opened_fds:
                _close_attempts.append(descriptor)
            original_close(descriptor)
            _actually_closed.add(descriptor)
            if descriptor in _opened_fds and not close_failure_raised:
                close_failure_raised = True
                raise OSError("secondary-close-failure")

        def injected_stat(
            path: str | bytes,
            *,
            dir_fd: int | None = None,
            follow_symlinks: bool = True,
            _primary_error: OSError = primary_error,
        ) -> os.stat_result:
            decoded = os.fsdecode(path)
            if (
                failure_point == "stat"
                and dir_fd is not None
                and (
                    helper == "trusted_root"
                    or (helper == "existing_destination" and decoded == "artifacts")
                )
            ):
                raise _primary_error
            return original_stat(
                path,
                dir_fd=dir_fd,
                follow_symlinks=follow_symlinks,
            )

        def injected_fstat(
            descriptor: int,
            _opened_names: dict[int, str] = opened_names,
            _primary_error: OSError = primary_error,
        ) -> os.stat_result:
            if failure_point == "fstat":
                if helper == "trusted_root" and _opened_names.get(descriptor) != "/":
                    raise _primary_error
                if (
                    helper == "existing_destination"
                    and _opened_names.get(descriptor) == "artifacts"
                ):
                    raise _primary_error
            return original_fstat(descriptor)

        def injected_recheck(
            bindings: object,
            _primary_error: OSError = primary_error,
        ) -> None:
            nonlocal recheck_calls
            recheck_calls += 1
            if failure_point == "recheck" and (
                helper == "trusted_root"
                or (helper == "existing_destination" and recheck_calls == 2)
            ):
                raise _primary_error
            original_recheck(bindings)  # type: ignore[arg-type]

        stable_fds = set(os.listdir("/dev/fd"))
        caught_error: BaseException | None = None
        observed_fds: set[str] = set()
        try:
            with monkeypatch.context() as context:
                context.setattr(preflight_cli.os, "open", injected_open)
                context.setattr(preflight_cli.os, "close", injected_close)
                context.setattr(preflight_cli.os, "stat", injected_stat)
                context.setattr(preflight_cli.os, "fstat", injected_fstat)
                context.setattr(
                    preflight_cli,
                    "_recheck_bindings",
                    injected_recheck,
                )
                try:
                    if helper == "trusted_root":
                        preflight_cli._open_trusted_root(project_root)
                    else:
                        preflight_cli._open_existing_destination_directory(
                            project_root=project_root,
                            relative_destination=Path(
                                "artifacts/preflight/local.json"
                            ),
                        )
                except BaseException as error:
                    caught_error = error
                observed_fds = set(os.listdir("/dev/fd"))
        finally:
            for descriptor in reversed(opened_fds):
                if descriptor not in actually_closed:
                    original_close(descriptor)

        assert caught_error is primary_error
        assert set(opened_fds) <= set(close_attempts)
        assert observed_fds == stable_fds
        assert tree_inventory() == initial_inventory


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize("failure_point", ("first_fstat", "second_fstat", "recheck"))
@pytest.mark.parametrize("close_raises", (False, True))
def test_open_or_create_directory_keeps_child_fd_until_validated_transfer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_point: str,
    close_raises: bool,
) -> None:
    parent = tmp_path / failure_point
    child = parent / "child"
    child.mkdir(parents=True)
    initial_inventory = tuple(
        (path.name, path.lstat().st_mode, path.lstat().st_ino)
        for path in sorted(parent.iterdir())
    )
    parent_fd = os.open(parent, preflight_cli._directory_flags())
    original_open = os.open
    original_close = os.close
    original_fstat = os.fstat
    original_recheck = preflight_cli._recheck_bindings
    opened_child_fds: list[int] = []
    close_attempts: list[int] = []
    actually_closed: set[int] = set()
    fstat_calls = 0
    recheck_calls = 0
    primary_error = OSError(f"primary-{failure_point}-{close_raises}")
    bindings: list[object] = []

    def injected_open(
        path: str | bytes,
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if os.fsdecode(path) == "child" and dir_fd == parent_fd:
            opened_child_fds.append(descriptor)
        return descriptor

    def injected_fstat(descriptor: int) -> os.stat_result:
        nonlocal fstat_calls
        if descriptor in opened_child_fds:
            fstat_calls += 1
            if failure_point == f"{'first' if fstat_calls == 1 else 'second'}_fstat":
                raise primary_error
        return original_fstat(descriptor)

    def injected_recheck(candidate_bindings: object) -> None:
        nonlocal recheck_calls
        recheck_calls += 1
        if failure_point == "recheck" and recheck_calls == 2:
            raise primary_error
        original_recheck(candidate_bindings)  # type: ignore[arg-type]

    def injected_close(descriptor: int) -> None:
        if descriptor in opened_child_fds:
            close_attempts.append(descriptor)
        original_close(descriptor)
        actually_closed.add(descriptor)
        if descriptor in opened_child_fds and close_raises:
            raise OSError("secondary-close-failure")

    stable_fds = set(os.listdir("/dev/fd"))
    caught_error: BaseException | None = None
    observed_fds: set[str] = set()
    try:
        with monkeypatch.context() as context:
            context.setattr(preflight_cli.os, "open", injected_open)
            context.setattr(preflight_cli.os, "close", injected_close)
            context.setattr(preflight_cli.os, "fstat", injected_fstat)
            context.setattr(preflight_cli, "_recheck_bindings", injected_recheck)
            try:
                preflight_cli._open_or_create_directory(
                    parent_fd=parent_fd,
                    name="child",
                    operations=RecordingAtomicOperations(),
                    bindings=bindings,  # type: ignore[arg-type]
                )
            except BaseException as error:
                caught_error = error
            observed_fds = set(os.listdir("/dev/fd"))
    finally:
        for descriptor in reversed(opened_child_fds):
            if descriptor not in actually_closed:
                original_close(descriptor)
        original_close(parent_fd)

    assert caught_error is primary_error
    assert opened_child_fds and set(opened_child_fds) <= set(close_attempts)
    assert observed_fds == stable_fds
    assert bindings == []
    assert tuple(
        (path.name, path.lstat().st_mode, path.lstat().st_ino)
        for path in sorted(parent.iterdir())
    ) == initial_inventory


def _result(
    exit_code: int = 0,
    *,
    stdout: str = "",
    stderr: str = "",
    timed_out: bool = False,
) -> ProbeResult:
    return ProbeResult(
        exit_code=exit_code,
        stdout=stdout,
        stderr=stderr,
        timed_out=timed_out,
    )


def _command_results() -> dict[tuple[str, ...], ProbeResult]:
    return {
        ("git", "rev-parse", "HEAD"): _result(stdout=f"{BASELINE_SHA}\n"),
        ("git", "branch", "--show-current"): _result(stdout="main\n"),
        (
            "git",
            "merge-base",
            "--is-ancestor",
            BASELINE_SHA,
            "HEAD",
        ): _result(),
        ("git", "status", "--porcelain"): _result(),
        (sys.executable, "--version"): _result(stdout="Python 3.12.9\n"),
        (sys.executable, "-c", "import app"): _result(),
        ("gitleaks", "version"): _result(stdout="8.24.0\n"),
        (
            "docker",
            "info",
            "--format",
            "{{json .ServerVersion}}",
        ): _result(stdout='"27.0.0"\n'),
        (sys.executable, "-m", "alembic", "current"): _result(
            stdout="0018_m1a_worker_execution (head)\n"
        ),
    }


def _check(check_id: str, status: PreflightStatus, detail: str) -> PreflightCheck:
    return PreflightCheck(
        check_id=check_id,
        required_for=("integration",),
        status=status,
        detail=detail,
    )


def _ready_services() -> FakeServiceProbe:
    return FakeServiceProbe(
        postgres=_check(
            "postgres.connectivity", PreflightStatus.READY, "postgres_reachable"
        ),
        redis=_check("redis.connectivity", PreflightStatus.READY, "redis_reachable"),
        object_storage=_check(
            "object_storage.connectivity",
            PreflightStatus.READY,
            "object_storage_reachable",
        ),
    )


def _project_root(tmp_path: Path) -> Path:
    (tmp_path / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    return tmp_path


def _collect(
    *,
    project_root: Path,
    command_results: dict[tuple[str, ...], ProbeResult],
    service_probe: FakeServiceProbe | ForbiddenServiceProbe,
    settings: Settings | None = None,
) -> PreflightReport:
    collector = PreflightCollector(
        command_probe=FakeCommandProbe(command_results),
        service_probe=service_probe,
    )
    return asyncio.run(
        collector.collect(
            project_root=project_root,
            settings=settings if settings is not None else _settings(),
        )
    )


def test_scope_aggregation_is_independent_and_uses_strict_precedence(
    tmp_path: Path,
) -> None:
    commands = _command_results()
    commands[("git", "branch", "--show-current")] = _result(
        stdout="feature/unsafe\n"
    )
    commands[("gitleaks", "version")] = _result(exit_code=127)
    commands[("docker", "info", "--format", "{{json .ServerVersion}}")] = _result(
        exit_code=1
    )
    services = FakeServiceProbe(
        postgres=_check(
            "postgres.connectivity",
            PreflightStatus.MISCONFIGURED,
            "postgres_configuration_invalid",
        ),
        redis=_check("redis.connectivity", PreflightStatus.READY, "redis_reachable"),
        object_storage=_check(
            "object_storage.connectivity",
            PreflightStatus.READY,
            "object_storage_reachable",
        ),
    )

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=commands,
        service_probe=services,
    )

    assert report.local_status is PreflightStatus.MISCONFIGURED
    assert report.integration_status is PreflightStatus.MISCONFIGURED
    assert report.live_status is PreflightStatus.UNAVAILABLE
    assert _status_exit_code(report, "local") == 1


def test_docker_down_makes_integration_unavailable_not_ready(tmp_path: Path) -> None:
    commands = _command_results()
    commands[("docker", "info", "--format", "{{json .ServerVersion}}")] = _result(
        exit_code=1,
        stderr="Cannot connect to the Docker daemon",
    )

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=commands,
        service_probe=_ready_services(),
    )

    docker = next(check for check in report.checks if check.check_id == "docker.daemon")
    assert docker.status is PreflightStatus.UNAVAILABLE
    assert docker.detail == "docker_daemon_unavailable"
    assert report.integration_status is PreflightStatus.UNAVAILABLE
    assert _status_exit_code(report, "integration") == 2


def test_migration_head_pins_m1a_worker_execution_revision(tmp_path: Path) -> None:
    commands = _command_results()
    commands[(sys.executable, "-m", "alembic", "current")] = _result(
        stdout="0018_m1a_worker_execution (head)\n"
    )

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=commands,
        service_probe=_ready_services(),
    )

    migration = next(
        check for check in report.checks if check.check_id == "postgres.migration_head"
    )
    assert migration.status is PreflightStatus.READY
    assert migration.detail == "migration_head_current"


def test_malformed_database_dsn_is_misconfigured_without_connecting(
    tmp_path: Path,
) -> None:
    malformed = _settings().model_copy(
        update={"database_url": SecretStr("postgresql://user:do-not-print@")}
    )

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=_command_results(),
        service_probe=ForbiddenServiceProbe(),
        settings=malformed,
    )

    config = next(
        check for check in report.checks if check.check_id == "config.required_keys"
    )
    assert config.status is PreflightStatus.MISCONFIGURED
    assert config.detail == "required_config_invalid"
    assert report.integration_status is PreflightStatus.MISCONFIGURED
    assert "do-not-print" not in _serialize_report(report)


def test_missing_gitleaks_is_unavailable_not_pass(tmp_path: Path) -> None:
    commands = _command_results()
    commands[("gitleaks", "version")] = _result(exit_code=127)

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=commands,
        service_probe=_ready_services(),
    )

    gitleaks = next(
        check for check in report.checks if check.check_id == "secret.gitleaks"
    )
    assert gitleaks.status is PreflightStatus.UNAVAILABLE
    assert gitleaks.detail == "gitleaks_unavailable"
    assert report.local_status is PreflightStatus.UNAVAILABLE


def test_package_import_timeout_is_unavailable_not_misconfigured(
    tmp_path: Path,
) -> None:
    commands = _command_results()
    commands[(sys.executable, "-c", "import app")] = _result(
        exit_code=124,
        timed_out=True,
    )

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=commands,
        service_probe=_ready_services(),
    )

    package = next(
        check for check in report.checks if check.check_id == "package.import"
    )
    assert package.status is PreflightStatus.UNAVAILABLE
    assert package.detail == "package_import_unavailable"
    assert report.local_status is PreflightStatus.UNAVAILABLE


@pytest.mark.skipif(os.name != "posix", reason="POSIX process-group boundary")
def test_subprocess_timeout_reaps_descendant_holding_pipe(tmp_path: Path) -> None:
    descendant_pid_path = tmp_path / "descendant.pid"
    child_code = (
        "import pathlib, subprocess, sys, time; "
        "child = subprocess.Popen([sys.executable, '-c', "
        "'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "time.sleep(10)']); "
        f"pathlib.Path({str(descendant_pid_path)!r}).write_text(str(child.pid)); "
        "time.sleep(10)"
    )
    probe = _SubprocessCommandProbe(cwd=tmp_path)
    started = time.monotonic()
    descendant_pid: int | None = None

    try:
        result = asyncio.run(
            asyncio.wait_for(
                probe.run(
                    (sys.executable, "-c", child_code),
                    timeout_seconds=0.1,
                ),
                timeout=1.5,
            )
        )
        elapsed = time.monotonic() - started
        descendant_pid = int(descendant_pid_path.read_text(encoding="utf-8"))

        assert result == ProbeResult(
            exit_code=124,
            stdout="",
            stderr="",
            timed_out=True,
        )
        assert elapsed < 1.0
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            try:
                os.kill(descendant_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.01)
        else:
            pytest.fail("timed-out descendant was not reaped")
    finally:
        if descendant_pid is None and descendant_pid_path.exists():
            descendant_pid = int(descendant_pid_path.read_text(encoding="utf-8"))
        if descendant_pid is not None:
            try:
                os.kill(descendant_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_subprocess_probe_fails_closed_before_spawn_on_non_posix(
    tmp_path: Path,
) -> None:
    probe = _SubprocessCommandProbe(cwd=tmp_path, platform_name="nt")

    result = asyncio.run(
        probe.run(("command-must-not-run",), timeout_seconds=0.01)
    )

    assert result == ProbeResult(
        exit_code=126,
        stdout="",
        stderr="",
        timed_out=False,
    )


@pytest.mark.parametrize(
    "obsolete_argument",
    (
        {"start_new_session": False},
        {"capture_limit_bytes": 1},
        {"contained_popen_factory": subprocess.Popen},
        {"pipe_factory": os.pipe},
        {"read_factory": os.read},
    ),
)
def test_subprocess_probe_rejects_obsolete_contained_mode_arguments(
    tmp_path: Path,
    obsolete_argument: dict[str, object],
) -> None:
    with pytest.raises(TypeError):
        _SubprocessCommandProbe(cwd=tmp_path, **obsolete_argument)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process-group boundary")
def test_subprocess_repeated_cancellation_completes_group_cleanup(
    tmp_path: Path,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    child_code = (
        "import os, pathlib, signal, subprocess, sys, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "child = subprocess.Popen([sys.executable, '-c', "
        "'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "time.sleep(10)']); "
        f"pathlib.Path({str(process_ids_path)!r}).write_text("
        "f'{os.getpid()} {child.pid}'); "
        "time.sleep(10)"
    )
    probe = _SubprocessCommandProbe(cwd=tmp_path)

    async def exercise() -> tuple[bool, tuple[int, ...], tuple[int, ...], float]:
        started = time.monotonic()
        probe_task = asyncio.create_task(
            probe.run(
                (sys.executable, "-c", child_code),
                timeout_seconds=5.0,
            )
        )
        await asyncio.to_thread(_wait_for_path, process_ids_path, 1.0)
        leader_pid, descendant_pid = (
            int(value)
            for value in process_ids_path.read_text(encoding="utf-8").split()
        )
        probe_task.cancel()
        await asyncio.sleep(0.02)
        probe_task.cancel()
        cancelled = False
        try:
            await probe_task
        except asyncio.CancelledError:
            cancelled = True
        await asyncio.sleep(0.05)
        alive = tuple(
            pid
            for pid in (leader_pid, descendant_pid)
            if _process_is_running(pid)
        )
        pending = tuple(
            id(task)
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task() and not task.done()
        )
        if alive:
            try:
                os.killpg(leader_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        remaining = [
            task
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task() and not task.done()
        ]
        if remaining:
            await asyncio.wait(remaining, timeout=0.3)
        return cancelled, alive, pending, time.monotonic() - started

    cancelled, alive, pending, elapsed = asyncio.run(exercise())

    assert cancelled
    assert elapsed < 1.0
    assert alive == ()
    assert pending == ()


def _process_is_running(process_id: int) -> bool:
    result = subprocess.run(
        ("/bin/ps", "-o", "stat=", "-p", str(process_id)),
        check=False,
        capture_output=True,
        text=True,
        timeout=0.2,
    )
    state = result.stdout.strip()
    return result.returncode == 0 and bool(state) and not state.startswith("Z")


def _wait_for_processes_non_running(
    process_ids: tuple[int, ...], timeout_seconds: float = 0.5
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if not any(_process_is_running(process_id) for process_id in process_ids):
            return
        time.sleep(0.005)
    running = tuple(
        process_id
        for process_id in process_ids
        if _process_is_running(process_id)
    )
    assert running == (), f"processes still running: {running}"


def _wait_for_path(path: Path, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.005)
    if not path.exists():
        raise TimeoutError("subprocess identity file was not created")


def test_object_storage_head_uses_s3_payload_signing_without_network() -> None:
    from app.operations.preflight import _build_object_storage_head_request

    request = _build_object_storage_head_request(_settings())

    assert request.method == "HEAD"
    assert request.url == "http://127.0.0.1:9000/agent-artifacts"
    assert request.headers["X-Amz-Content-SHA256"] == (
        "e3b0c44298fc1c149afbf4c8996fb924"
        "27ae41e4649b934ca495991b7852b855"
    )
    assert request.headers["Authorization"].startswith("AWS4-HMAC-SHA256 ")


@pytest.mark.parametrize(
    ("service_name", "expected_check_id", "expected_ready_detail"),
    (
        ("postgres", "postgres.connectivity", "postgres_reachable"),
        ("redis", "redis.connectivity", "redis_reachable"),
        (
            "object_storage",
            "object_storage.connectivity",
            "object_storage_reachable",
        ),
    ),
)
@pytest.mark.parametrize(
    ("mode", "expected_status"),
    (
        ("success", PreflightStatus.READY),
        ("error", PreflightStatus.UNAVAILABLE),
        ("operation_timeout", PreflightStatus.UNAVAILABLE),
        ("close_timeout", PreflightStatus.UNAVAILABLE),
    ),
)
def test_production_service_probe_bounds_operation_and_cleanup_with_fakes(
    service_name: str,
    expected_check_id: str,
    expected_ready_detail: str,
    mode: str,
    expected_status: PreflightStatus,
) -> None:
    service = FakeManagedService(mode)
    probe = _ProductionServiceProbe(
        factory=FakeManagedServiceFactory(service),
        operation_timeout_seconds=0.01,
        cleanup_timeout_seconds=0.01,
    )
    started = time.monotonic()

    check = asyncio.run(getattr(probe, service_name)(_settings()))

    assert time.monotonic() - started < 0.2
    assert check.check_id == expected_check_id
    assert check.status is expected_status
    assert check.detail == (
        expected_ready_detail
        if expected_status is PreflightStatus.READY
        else f"{service_name}_unavailable"
    )
    assert service.close_called
    if mode == "operation_timeout":
        assert service.operation_cancelled
    if mode == "close_timeout":
        assert service.close_cancelled
    assert "secret" not in check.model_dump_json()


def test_command_and_service_errors_never_reach_report_json(tmp_path: Path) -> None:
    secret_values = (
        "postgresql://user:database-secret@db.internal/agent",
        "token=live-token-value",
        "cookie=session-cookie-value",
    )
    commands = _command_results()
    for argv in tuple(commands):
        if argv != ("git", "rev-parse", "HEAD"):
            commands[argv] = _result(
                exit_code=1,
                stdout=secret_values[0],
                stderr=f"{secret_values[1]} {secret_values[2]}",
            )
    services = FakeServiceProbe(
        postgres=RuntimeError(secret_values[0]),
        redis=RuntimeError(secret_values[1]),
        object_storage=RuntimeError(secret_values[2]),
    )

    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=commands,
        service_probe=services,
    )
    payload = _serialize_report(report)

    for secret in secret_values:
        assert secret not in payload
    assert "database-secret" not in payload
    assert "live-token-value" not in payload
    assert "session-cookie-value" not in payload


def test_report_json_is_deterministic_and_scope_mapping_is_exact(tmp_path: Path) -> None:
    report = _collect(
        project_root=_project_root(tmp_path),
        command_results=_command_results(),
        service_probe=_ready_services(),
    )
    repeated_report = _collect(
        project_root=tmp_path,
        command_results=_command_results(),
        service_probe=_ready_services(),
    )

    assert _serialize_report(report) == _serialize_report(repeated_report)
    assert _status_exit_code(report, "local") == 0
    assert [check.check_id for check in report.checks] == [
        "git.branch",
        "git.baseline_ancestor",
        "git.clean",
        "python.version",
        "uv.lock",
        "package.import",
        "config.required_keys",
        "secret.gitleaks",
        "docker.daemon",
        "postgres.connectivity",
        "postgres.migration_head",
        "redis.connectivity",
        "object_storage.connectivity",
        "feishu.live_scope",
        "model.live_scope",
        "connector.live_scope",
    ]
    assert {
        check.check_id: check.required_for for check in report.checks
    } == {
        "git.branch": ("local",),
        "git.baseline_ancestor": ("local",),
        "git.clean": ("local",),
        "python.version": ("local",),
        "uv.lock": ("local",),
        "package.import": ("local",),
        "config.required_keys": ("local",),
        "secret.gitleaks": ("local",),
        "docker.daemon": ("integration",),
        "postgres.connectivity": ("integration",),
        "postgres.migration_head": ("integration",),
        "redis.connectivity": ("integration",),
        "object_storage.connectivity": ("integration",),
        "feishu.live_scope": ("live",),
        "model.live_scope": ("live",),
        "connector.live_scope": ("live",),
    }


def test_collect_has_no_filesystem_side_effects(tmp_path: Path) -> None:
    project_root = _project_root(tmp_path)
    before = sorted(path.relative_to(project_root) for path in project_root.rglob("*"))

    _collect(
        project_root=project_root,
        command_results=_command_results(),
        service_probe=_ready_services(),
    )

    after = sorted(path.relative_to(project_root) for path in project_root.rglob("*"))
    assert after == before


def test_output_path_is_confined_to_artifacts_by_default(tmp_path: Path) -> None:
    project_root = tmp_path.resolve()

    assert _resolve_output_path(
        project_root=project_root,
        output=Path("artifacts/preflight/local.json"),
    ) == project_root / "artifacts/preflight/local.json"
    with pytest.raises(ValueError, match="outside artifacts"):
        _resolve_output_path(
            project_root=project_root,
            output=Path("docs/evaluation/project-status.json"),
        )


def test_output_path_rejects_artifacts_symlink_outside_project(tmp_path: Path) -> None:
    project_root = tmp_path / "project"
    external = tmp_path / "external"
    project_root.mkdir()
    external.mkdir()
    (project_root / "artifacts").symlink_to(external, target_is_directory=True)

    with pytest.raises(ValueError, match="outside artifacts"):
        _resolve_output_path(
            project_root=project_root,
            output=Path("artifacts/preflight/local.json"),
        )


def test_preflight_parser_rejects_canonical_output_bypass(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        _parser().parse_args(
            [
                "--scope",
                "local",
                "--output",
                str(tmp_path / "canonical.json"),
                "--allow-canonical-output",
            ]
        )

    with pytest.raises(ValueError):
        _parser().parse_args(["--sc", "local"])


def test_public_main_returns_usage_code_without_starting_probes(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["--scope", "not-a-scope"]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "preflight_usage_error\n"


def test_public_main_production_runtime_composes_rpc_supervisor() -> None:
    runtime = preflight_cli._production_cli_runtime()
    assert isinstance(runtime.supervisor, ProductionPreflightSupervisor)
    assert not hasattr(preflight_cli, "_ProductionWorkerSupervisor")


def _report_with_local_status(status: PreflightStatus) -> PreflightReport:
    return PreflightReport(
        schema_version="project-preflight-v1",
        commit_sha=BASELINE_SHA,
        checks=(),
        local_status=status,
        integration_status=PreflightStatus.UNAVAILABLE,
        live_status=PreflightStatus.UNAVAILABLE,
    )


@pytest.mark.parametrize(
    ("status", "expected_code"),
    (
        (PreflightStatus.READY, 0),
        (PreflightStatus.MISCONFIGURED, 1),
        (PreflightStatus.UNAVAILABLE, 2),
    ),
)
def test_public_main_maps_ready_and_non_ready_to_exact_codes(
    tmp_path: Path,
    status: PreflightStatus,
    expected_code: int,
) -> None:
    runtime = preflight_cli._CliRuntime(
        project_root=tmp_path,
        supervisor=StaticSupervisor(_report_with_local_status(status)),
        writer=lambda **kwargs: None,
        serializer=_serialize_report,
    )
    token = preflight_cli._CLI_RUNTIME_FACTORY.set(lambda: runtime)
    try:
        assert main(
            ["--scope", "local", "--output", "artifacts/preflight/result.json"]
        ) == expected_code
    finally:
        preflight_cli._CLI_RUNTIME_FACTORY.reset(token)


@pytest.mark.parametrize(
    "failure_stage",
    ("runtime", "collector", "serialization", "writer"),
)
def test_public_main_normalizes_internal_failures_to_three_without_secret_leak(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    failure_stage: str,
) -> None:
    secret_error = RuntimeError("postgresql://user:secret@internal/token=value")
    runtime: preflight_cli._CliRuntime | None = None
    if failure_stage == "runtime":
        pass
    else:
        supervisor = StaticSupervisor(
            secret_error
            if failure_stage == "collector"
            else _report_with_local_status(PreflightStatus.READY)
        )

        def serializer(report: PreflightReport) -> str:
            if failure_stage == "serialization":
                raise secret_error
            return _serialize_report(report)

        def writer(**kwargs: object) -> None:
            del kwargs
            if failure_stage == "writer":
                raise secret_error

        runtime = preflight_cli._CliRuntime(
            project_root=tmp_path,
            supervisor=supervisor,
            writer=writer,
            serializer=serializer,
        )

    def runtime_factory() -> preflight_cli._CliRuntime:
        if failure_stage == "runtime":
            raise secret_error
        assert runtime is not None
        return runtime

    token = preflight_cli._CLI_RUNTIME_FACTORY.set(runtime_factory)
    try:
        assert main(
            ["--scope", "local", "--output", "artifacts/preflight/result.json"]
        ) == 3
    finally:
        preflight_cli._CLI_RUNTIME_FACTORY.reset(token)
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "preflight_internal_error\n"
    assert "secret" not in captured.err


def test_public_main_bounds_cancellation_ignoring_service_style_worker(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    module = _write_worker_fixture(
        tmp_path,
        "cancellation_ignoring_worker",
        "import asyncio, signal\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "secret = 'postgresql://user:secret@internal/token=value'\n"
        "async def run():\n"
        "    while True:\n"
        "        try:\n"
        "            await asyncio.Event().wait()\n"
        "        except asyncio.CancelledError:\n"
        "            assert secret\n"
        "asyncio.run(run())\n",
    )
    supervisor = _worker_supervisor(
        worker_module=module,
        execution_timeout_seconds=0.03,
    )
    exit_code, elapsed, stdout, stderr = _run_main_with_supervisor(
        tmp_path=tmp_path,
        supervisor=supervisor,
        capsys=capsys,
    )

    assert exit_code == 3
    assert elapsed < 0.3
    assert stdout == ""
    assert stderr == "preflight_internal_error\n"


def _write_worker_fixture(tmp_path: Path, name: str, source: str) -> str:
    (tmp_path / f"{name}.py").write_text(source, encoding="utf-8")
    return name


def _worker_supervisor(
    *,
    worker_module: str,
    execution_timeout_seconds: float = 0.05,
    max_output_bytes: int = 1024 * 1024,
    platform_name: str = os.name,
):
    del max_output_bytes
    return ProductionPreflightSupervisor(
        worker_module=worker_module,
        worker_spawn_budget_seconds=0.2,
        worker_execution_timeout_seconds=execution_timeout_seconds,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.2,
        platform_name=platform_name,
    )


def _run_main_with_supervisor(
    *,
    tmp_path: Path,
    supervisor: object,
    capsys: pytest.CaptureFixture[str],
) -> tuple[int, float, str, str]:
    runtime_type = preflight_cli._CliRuntime
    runtime = runtime_type(
        project_root=tmp_path,
        supervisor=supervisor,
        writer=lambda **kwargs: None,
        serializer=_serialize_report,
    )
    token = preflight_cli._CLI_RUNTIME_FACTORY.set(lambda: runtime)
    started = time.monotonic()
    try:
        exit_code = main(["--scope", "local"])
    finally:
        preflight_cli._CLI_RUNTIME_FACTORY.reset(token)
    captured = capsys.readouterr()
    return exit_code, time.monotonic() - started, captured.out, captured.err


def test_public_main_hard_deadline_kills_synchronously_blocked_worker(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    report_json = _serialize_report(
        _report_with_local_status(PreflightStatus.READY)
    ).strip()
    module = _write_worker_fixture(
        tmp_path,
        "blocking_worker",
        f"import time\ntime.sleep(0.25)\nprint({report_json!r})\n",
    )
    supervisor = _worker_supervisor(
        worker_module=module,
        execution_timeout_seconds=0.02,
    )

    exit_code, elapsed, stdout, stderr = _run_main_with_supervisor(
        tmp_path=tmp_path,
        supervisor=supervisor,
        capsys=capsys,
    )

    assert exit_code == 3
    assert elapsed < 0.2
    assert stdout == ""
    assert stderr == "preflight_internal_error\n"


def test_worker_spawn_over_budget_fails_after_handle_and_releases_lock(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import fcntl

    lock_path = tmp_path / "slow-spawn.lock"
    ready_path = tmp_path / "slow-spawn.ready"
    pid_path = tmp_path / "slow-spawn.pid"
    module = _write_worker_fixture(
        tmp_path,
        "fast_worker_after_slow_spawn",
        "import fcntl, os, pathlib, signal, time\n"
        f"handle=open({str(lock_path)!r}, 'w')\n"
        "fcntl.flock(handle, fcntl.LOCK_EX)\n"
        f"pathlib.Path({str(pid_path)!r}).write_text(str(os.getpid()))\n"
        f"pathlib.Path({str(ready_path)!r}).write_text('ready')\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "time.sleep(10)\n",
    )

    def delayed_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)  # type: ignore[arg-type]
        _wait_for_path(ready_path, 1.0)
        time.sleep(0.05)
        return process

    supervisor = ProductionPreflightSupervisor(
        worker_module=module,
        worker_spawn_budget_seconds=0.02,
        worker_execution_timeout_seconds=0.2,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.2,
        platform_name=os.name,
        popen_factory=delayed_spawn,
    )

    exit_code, elapsed, stdout, stderr = _run_main_with_supervisor(
        tmp_path=tmp_path,
        supervisor=supervisor,
        capsys=capsys,
    )

    assert exit_code == 3
    assert 0.05 <= elapsed < 0.4
    assert stdout == ""
    assert stderr == "preflight_internal_error\n"
    worker_pid = int(pid_path.read_text(encoding="utf-8"))
    _wait_for_processes_non_running((worker_pid,))
    with lock_path.open("a", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(handle, fcntl.LOCK_UN)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process-group boundary")
def test_worker_timeout_reaps_term_ignoring_descendant_and_releases_lock(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import fcntl

    lock_path = tmp_path / "worker.lock"
    ready_path = tmp_path / "worker.ready"
    ids_path = tmp_path / "worker.ids"
    descendant_code = (
        "import fcntl, pathlib, signal, time; "
        f"handle=open({str(lock_path)!r}, 'w'); "
        "fcntl.flock(handle, fcntl.LOCK_EX); "
        f"pathlib.Path({str(ready_path)!r}).write_text('ready'); "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(10)"
    )
    module = _write_worker_fixture(
        tmp_path,
        "locking_worker",
        "import os, pathlib, signal, subprocess, sys, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        f"child=subprocess.Popen([sys.executable, '-c', {descendant_code!r}])\n"
        f"pathlib.Path({str(ids_path)!r}).write_text(f'{{os.getpid()}} {{child.pid}}')\n"
        "time.sleep(10)\n",
    )
    supervisor = _worker_supervisor(
        worker_module=module,
        execution_timeout_seconds=0.08,
    )

    exit_code, elapsed, stdout, stderr = _run_main_with_supervisor(
        tmp_path=tmp_path,
        supervisor=supervisor,
        capsys=capsys,
    )

    assert exit_code == 3
    assert elapsed < 0.5
    assert stdout == ""
    assert stderr == "preflight_internal_error\n"
    leader_pid, descendant_pid = (
        int(value) for value in ids_path.read_text(encoding="utf-8").split()
    )
    _wait_for_processes_non_running((leader_pid, descendant_pid))
    with lock_path.open("a", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(handle, fcntl.LOCK_UN)
    assert ready_path.read_text(encoding="utf-8") == "ready"


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal-mask boundary")
def test_public_main_mixed_repeated_signals_cannot_skip_worker_reap(
    tmp_path: Path,
) -> None:
    import fcntl

    project_root = Path(__file__).resolve().parents[3]
    lock_path = tmp_path / "repeated-interrupt.lock"
    ready_path = tmp_path / "repeated-interrupt.ready"
    ids_path = tmp_path / "repeated-interrupt.ids"
    reap_state_path = tmp_path / "repeated-interrupt.reap"
    descendant_code = (
        "import fcntl, pathlib, signal, time; "
        f"handle=open({str(lock_path)!r}, 'w'); "
        "fcntl.flock(handle, fcntl.LOCK_EX); "
        f"pathlib.Path({str(ready_path)!r}).write_text('ready'); "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(10)"
    )
    worker_module = _write_worker_fixture(
        tmp_path,
        "repeated_interrupt_worker",
        "import os, pathlib, signal, subprocess, sys, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        f"child=subprocess.Popen([sys.executable, '-c', {descendant_code!r}])\n"
        f"pathlib.Path({str(ids_path)!r}).write_text(f'{{os.getpid()}} {{child.pid}}')\n"
        "time.sleep(10)\n",
    )
    parent_module = _write_worker_fixture(
        tmp_path,
        "repeated_interrupt_parent",
        "import pathlib, subprocess\n"
        "import scripts.project_preflight as preflight\n"
        "processes=[]\n"
        "def spawn(*args, **kwargs):\n"
        "    process=subprocess.Popen(*args, **kwargs)\n"
        "    processes.append(process)\n"
        "    return process\n"
        "supervisor=preflight.ProductionPreflightSupervisor(\n"
        f"    worker_module={worker_module!r}, worker_spawn_budget_seconds=0.2,\n"
        "    worker_execution_timeout_seconds=5.0, worker_terminate_grace_seconds=0.15,\n"
        "    worker_kill_reap_seconds=0.3,\n"
        "    platform_name='posix', popen_factory=spawn)\n"
        "runtime=preflight._CliRuntime(\n"
        f"    project_root=pathlib.Path({str(tmp_path)!r}), supervisor=supervisor,\n"
        "    writer=lambda **kwargs: None, serializer=preflight._serialize_report)\n"
        "token=preflight._CLI_RUNTIME_FACTORY.set(lambda: runtime)\n"
        "try:\n"
        "    code=preflight.main(['--scope', 'local'])\n"
        "finally:\n"
        "    preflight._CLI_RUNTIME_FACTORY.reset(token)\n"
        f"pathlib.Path({str(reap_state_path)!r}).write_text("
        "'reaped' if processes[0].returncode is not None else 'unreaped')\n"
        "raise SystemExit(code)\n",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(project_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )
    parent = subprocess.Popen(
        [sys.executable, "-m", parent_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    worker_ids: tuple[int, int] | None = None
    try:
        _wait_for_path(ready_path, 1.0)
        worker_ids = tuple(
            int(value) for value in ids_path.read_text(encoding="utf-8").split()
        )
        os.kill(parent.pid, signal.SIGINT)
        time.sleep(0.03)
        os.kill(parent.pid, signal.SIGTERM)
        time.sleep(0.03)
        os.kill(parent.pid, signal.SIGINT)
        stdout, stderr = parent.communicate(timeout=1.0)

        assert parent.returncode == 3
        assert stdout == b""
        assert stderr == b"preflight_internal_error\n"
        assert reap_state_path.read_text(encoding="utf-8") == "reaped"
        _wait_for_processes_non_running(worker_ids)
        with lock_path.open("a", encoding="utf-8") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(handle, fcntl.LOCK_UN)
    finally:
        if parent.poll() is None:
            os.killpg(parent.pid, signal.SIGKILL)
            parent.communicate(timeout=0.5)
        if worker_ids is not None:
            for process_id in worker_ids:
                if _process_is_running(process_id):
                    os.kill(process_id, signal.SIGKILL)


def test_project_preflight_worker_parser_requires_exact_root_and_control_fd(
    tmp_path: Path,
) -> None:
    worker = importlib.import_module("scripts.project_preflight_worker")
    parsed = worker._parser().parse_args(
        ["--project-root", str(tmp_path), "--control-fd", "7"]
    )
    assert parsed.project_root == str(tmp_path)
    assert parsed.control_fd == 7

    invalid_argv = (
        ["--project-root", str(tmp_path)],
        ["--control-fd", "7"],
        ["--project-root", str(tmp_path), "--control-fd", "7", "--scope", "local"],
        ["--project-root", str(tmp_path), "--control-fd", "7", "--output", "x"],
        ["--project-root", str(tmp_path), "--control-fd", "7", "--unknown", "x"],
        [
            "--project-root",
            str(tmp_path),
            "--project-root",
            str(tmp_path),
            "--control-fd",
            "7",
        ],
        [
            "--project-root",
            str(tmp_path),
            "--control-fd",
            "7",
            "--control-fd",
            "8",
        ],
    )
    for argv in invalid_argv:
        with pytest.raises(ValueError, match="invalid preflight worker arguments"):
            worker._parser().parse_args(argv)


def test_project_preflight_worker_sends_final_only_after_asyncio_shutdown(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = importlib.import_module("scripts.project_preflight_worker")
    expected = _report_with_local_status(PreflightStatus.READY)
    lifecycle: list[str] = []
    resolved_root = tmp_path.resolve(strict=True)

    class RecordingSocket:
        def shutdown(self, how: int) -> None:
            assert how == socket.SHUT_WR
            lifecycle.append("shutdown")

        def close(self) -> None:
            lifecycle.append("close")

    control_socket = RecordingSocket()

    class FakeProbe:
        request_count = 8

        def __init__(self, received_socket: object) -> None:
            assert received_socket is control_socket

    class FakeServiceProbe:
        pass

    class FakeCollector:
        def __init__(self, *, command_probe: object, service_probe: object) -> None:
            assert isinstance(command_probe, FakeProbe)
            assert isinstance(service_probe, FakeServiceProbe)

        async def collect(
            self, *, project_root: Path, settings: Settings | None
        ) -> PreflightReport:
            del settings
            assert project_root == resolved_root
            return expected

    real_asyncio_run = asyncio.run

    def run_and_mark_shutdown(coroutine: object) -> PreflightReport:
        result = real_asyncio_run(coroutine)
        lifecycle.append("asyncio_shutdown")
        return result

    def record_final(
        received_socket: object,
        report: PreflightReport,
        *,
        request_count: int,
        deadline: float,
    ) -> None:
        assert received_socket is control_socket
        assert lifecycle == ["asyncio_shutdown"]
        lifecycle.append("final_report")
        assert report == expected
        assert request_count == 8
        assert deadline == 11.0

    monkeypatch.setattr(
        worker, "open_inherited_control_socket", lambda file_descriptor: control_socket
    )
    monkeypatch.setattr(worker, "RpcCommandProbe", FakeProbe)
    monkeypatch.setattr(worker, "_ProductionServiceProbe", FakeServiceProbe)
    monkeypatch.setattr(worker, "PreflightCollector", FakeCollector)
    monkeypatch.setattr(worker.asyncio, "run", run_and_mark_shutdown)
    monkeypatch.setattr(worker.time, "monotonic", lambda: 10.0)
    monkeypatch.setattr(worker, "send_final_report", record_final)

    assert worker._run_cli(
        ["--project-root", str(tmp_path), "--control-fd", "7"],
        settings_factory=lambda: None,
    ) == 0
    captured = capsys.readouterr()
    assert lifecycle == ["asyncio_shutdown", "final_report", "shutdown", "close"]
    assert captured.out == ""
    assert captured.err == ""


def test_project_preflight_worker_settings_construction_error_yields_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pydantic_settings.exceptions import SettingsError

    worker = importlib.import_module("scripts.project_preflight_worker")

    def broken_settings() -> Settings:
        raise SettingsError(
            'error parsing value for field "report_token_peppers" from '
            'source "EnvSettingsSource"'
        )

    monkeypatch.setattr(worker, "Settings", broken_settings)
    assert worker._load_settings() is None


def test_project_preflight_worker_failure_is_silent_secret_free_and_closes_socket(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = importlib.import_module("scripts.project_preflight_worker")
    lifecycle = {"closed": False}

    class RecordingSocket:
        def close(self) -> None:
            lifecycle["closed"] = True

    control_socket = RecordingSocket()

    class FakeProbe:
        request_count = 1

        def __init__(self, received_socket: object) -> None:
            assert received_socket is control_socket

    class ExplodingCollector:
        def __init__(self, *, command_probe: object, service_probe: object) -> None:
            del command_probe, service_probe

        async def collect(
            self, *, project_root: Path, settings: Settings | None
        ) -> PreflightReport:
            del project_root, settings
            raise RuntimeError("postgresql://user:secret@internal/token=value")

    monkeypatch.setattr(
        worker, "open_inherited_control_socket", lambda file_descriptor: control_socket
    )
    monkeypatch.setattr(worker, "RpcCommandProbe", FakeProbe)
    monkeypatch.setattr(worker, "PreflightCollector", ExplodingCollector)

    assert worker._run_cli(
        ["--project-root", str(tmp_path), "--control-fd", "7"],
        settings_factory=lambda: None,
    ) == 1
    captured = capsys.readouterr()
    assert lifecycle["closed"] is True
    assert captured.out == ""
    assert captured.err == ""


@pytest.mark.parametrize("primary_failure", ("settings", "collector", "final"))
def test_project_preflight_worker_primary_and_close_failures_stay_silent(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    primary_failure: str,
) -> None:
    worker = importlib.import_module("scripts.project_preflight_worker")
    expected = _report_with_local_status(PreflightStatus.READY)
    lifecycle: list[str] = []

    class CloseFailureSocket:
        def close(self) -> None:
            lifecycle.append("close")
            raise OSError("credential=close-secret")

    control_socket = CloseFailureSocket()

    class FakeProbe:
        request_count = 8

        def __init__(self, received_socket: object) -> None:
            assert received_socket is control_socket

    class StageCollector:
        def __init__(self, *, command_probe: object, service_probe: object) -> None:
            del command_probe, service_probe

        async def collect(
            self, *, project_root: Path, settings: Settings | None
        ) -> PreflightReport:
            del project_root, settings
            if primary_failure == "collector":
                raise RuntimeError("credential=collector-secret")
            return expected

    def settings_factory() -> None:
        if primary_failure == "settings":
            raise RuntimeError("credential=settings-secret")
        return None

    def final_sender(*args: object, **kwargs: object) -> None:
        del args, kwargs
        if primary_failure == "final":
            raise OSError("credential=final-secret")

    monkeypatch.setattr(
        worker, "open_inherited_control_socket", lambda file_descriptor: control_socket
    )
    monkeypatch.setattr(worker, "RpcCommandProbe", FakeProbe)
    monkeypatch.setattr(worker, "PreflightCollector", StageCollector)
    monkeypatch.setattr(worker, "send_final_report", final_sender)

    assert worker._run_cli(
        ["--project-root", str(tmp_path), "--control-fd", "7"],
        settings_factory=settings_factory,
    ) == 1
    captured = capsys.readouterr()
    assert lifecycle == ["close"]
    assert captured.out == ""
    assert captured.err == ""


@pytest.mark.parametrize("cleanup_failure", ("shutdown", "close"))
def test_project_preflight_worker_cleanup_failures_stay_silent(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    cleanup_failure: str,
) -> None:
    worker = importlib.import_module("scripts.project_preflight_worker")
    expected = _report_with_local_status(PreflightStatus.READY)
    lifecycle: list[str] = []

    class CleanupFailureSocket:
        def shutdown(self, how: int) -> None:
            assert how == socket.SHUT_WR
            lifecycle.append("shutdown")
            if cleanup_failure == "shutdown":
                raise OSError("credential=shutdown-secret")

        def close(self) -> None:
            lifecycle.append("close")
            if cleanup_failure == "close":
                raise OSError("credential=close-secret")

    control_socket = CleanupFailureSocket()

    class FakeProbe:
        request_count = 8

        def __init__(self, received_socket: object) -> None:
            assert received_socket is control_socket

    class SuccessfulCollector:
        def __init__(self, *, command_probe: object, service_probe: object) -> None:
            del command_probe, service_probe

        async def collect(
            self, *, project_root: Path, settings: Settings | None
        ) -> PreflightReport:
            del project_root, settings
            return expected

    monkeypatch.setattr(
        worker, "open_inherited_control_socket", lambda file_descriptor: control_socket
    )
    monkeypatch.setattr(worker, "RpcCommandProbe", FakeProbe)
    monkeypatch.setattr(worker, "PreflightCollector", SuccessfulCollector)
    monkeypatch.setattr(worker, "send_final_report", lambda *args, **kwargs: None)

    assert worker._run_cli(
        ["--project-root", str(tmp_path), "--control-fd", "7"],
        settings_factory=lambda: None,
    ) == 1
    captured = capsys.readouterr()
    assert lifecycle == ["shutdown", "close"]
    assert captured.out == ""
    assert captured.err == ""


def test_project_preflight_worker_has_no_command_or_artifact_ownership() -> None:
    worker = importlib.import_module("scripts.project_preflight_worker")
    syntax_tree = ast.parse(inspect.getsource(worker))
    imported = {
        alias.name.split(".", maxsplit=1)[0]
        for node in ast.walk(syntax_tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    } | {
        node.module.split(".", maxsplit=1)[0]
        for node in ast.walk(syntax_tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    }
    called_names = {
        node.func.id
        for node in ast.walk(syntax_tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    } | {
        node.func.attr
        for node in ast.walk(syntax_tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }
    assert imported.isdisjoint({"subprocess", "tempfile"})
    assert called_names.isdisjoint(
        {
            "Popen",
            "create_subprocess_exec",
            "getpgid",
            "killpg",
            "setsid",
            "mkstemp",
            "NamedTemporaryFile",
            "TemporaryFile",
            "_atomic_write",
            "write_text",
            "write_bytes",
        }
    )


def test_atomic_write_rejects_parent_replaced_by_external_symlink(
    tmp_path: Path,
) -> None:
    project_root = tmp_path / "project"
    nested = project_root / "artifacts" / "preflight"
    external = tmp_path / "external"
    nested.mkdir(parents=True)
    external.mkdir()
    _resolve_output_path(
        project_root=project_root,
        output=Path("artifacts/preflight/local.json"),
    )
    nested.rmdir()
    nested.symlink_to(external, target_is_directory=True)

    with pytest.raises(OSError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
        )

    assert not (external / "local.json").exists()


@pytest.mark.parametrize(
    "destination",
    (
        "/tmp/preflight.json",
        "artifacts/./preflight.json",
        "artifacts/../preflight.json",
        "../artifacts/preflight.json",
        "docs/preflight.json",
        "artifacts",
        ".",
    ),
)
def test_atomic_write_directly_rejects_untrusted_path_shapes(
    tmp_path: Path, destination: str
) -> None:
    with pytest.raises(ValueError):
        _atomic_write(
            project_root=tmp_path,
            destination=destination,
            payload='{"safe":true}\n',
        )


def test_atomic_write_rejects_artifacts_identity_change_after_replace(
    tmp_path: Path,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations(replace_artifacts_root=project_root)

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    replaced = project_root / "artifacts-replaced/preflight/local.json"
    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert isinstance(captured.value.__cause__, OSError)
    assert "identity changed" in str(captured.value.__cause__)
    assert replaced.read_text(encoding="utf-8") == '{"safe":true}\n'
    assert not (project_root / "artifacts/preflight/local.json").exists()


def test_atomic_write_rejects_project_root_identity_change_after_replace(
    tmp_path: Path,
) -> None:
    project_root = tmp_path / "project"
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations(replace_project_root=project_root)

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    replaced = tmp_path / "project-replaced/artifacts/preflight/local.json"
    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert isinstance(captured.value.__cause__, OSError)
    assert "identity changed" in str(captured.value.__cause__)
    assert replaced.read_text(encoding="utf-8") == '{"safe":true}\n'
    assert not (project_root / "artifacts/preflight/local.json").exists()


@pytest.mark.parametrize("destination_exists", (True, False))
def test_atomic_write_post_replace_fsync_failure_preserves_durability_evidence(
    tmp_path: Path, destination_exists: bool
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    if destination_exists:
        destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations(fail_post_replace_fsync=True)

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert captured.value.state is preflight_cli._TerminalState.DURABILITY_UNKNOWN
    assert isinstance(captured.value.__cause__, OSError)
    assert str(captured.value.__cause__) == "post-replace directory fsync failed"
    assert destination.read_text(encoding="utf-8") == '{"safe":true}\n'
    backups = list(destination.parent.glob("*.bak"))
    if destination_exists:
        assert len(backups) == 1
        assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    else:
        assert backups == []
    assert list(destination.parent.glob("*.tmp")) == []
    assert list(destination.parent.glob("*.recovery")) == []
    assert list(destination.parent.glob("*.quarantine")) == []


@pytest.mark.parametrize("destination_exists", (True, False))
def test_atomic_write_never_overwrites_concurrent_leaf_during_recovery(
    tmp_path: Path, destination_exists: bool
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    if destination_exists:
        destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations(
        fail_post_replace_fsync=True,
        concurrent_replacement='{"concurrent":true}\n',
    )

    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    destination_metadata = destination.stat(follow_symlinks=False)
    assert destination.read_text(encoding="utf-8") == '{"concurrent":true}\n'
    assert (destination_metadata.st_dev, destination_metadata.st_ino) == (
        operations.concurrent_identity
    )
    backups = list(destination.parent.glob("*.bak"))
    if destination_exists:
        assert len(backups) == 1
        assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    else:
        assert backups == []
    assert list(destination.parent.glob("*.tmp")) == []


def test_cleanup_no_replace_collision_preserves_owned_source_and_unknown_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path.resolve()
    directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    source_name = ".owned.tmp"
    target_name = f".{'a' * 16}.{'b' * 24}.quarantine"
    source = directory / source_name
    target = directory / target_name
    source.write_bytes(b"owned-source")
    source_metadata = source.stat(follow_symlinks=False)
    source_identity = (source_metadata.st_dev, source_metadata.st_ino)
    target_identity: tuple[int, int] | None = None
    def install_unknown_target() -> None:
        nonlocal target_identity
        if target_identity is not None:
            return
        target.write_bytes(b"unknown-target")
        target_metadata = target.stat(follow_symlinks=False)
        target_identity = (target_metadata.st_dev, target_metadata.st_ino)

    def atomic_collision(
        source_directory_fd: int,
        source_path: str,
        target_directory_fd: int,
        target_path: str,
    ) -> None:
        del source_directory_fd, source_path, target_directory_fd
        assert target_path == target_name
        install_unknown_target()
        raise FileExistsError(errno.EEXIST, "atomic target collision")

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        atomic_collision,
        raising=False,
    )
    try:
        transition = preflight_cli._move_role_no_replace(
            directory_fd=directory_fd,
            source=preflight_cli._OwnedRole(
                transaction_id="1" * 24,
                role=preflight_cli._TransactionRole.TMP,
                parent_identity=(
                    os.fstat(directory_fd).st_dev,
                    os.fstat(directory_fd).st_ino,
                ),
                name=source_name,
                expected_identity=source_identity,
                primitive="test-source-to-quarantine",
            ),
            target_name=target_name,
        )
    finally:
        os.close(directory_fd)

    assert transition.outcome is preflight_cli._OperationOutcome.UNCHANGED_PROVEN
    assert type(transition.error) is FileExistsError
    assert source.read_bytes() == b"owned-source"
    observed_source = source.stat(follow_symlinks=False)
    assert (observed_source.st_dev, observed_source.st_ino) == source_identity
    assert target.read_bytes() == b"unknown-target"
    observed_target = target.stat(follow_symlinks=False)
    assert (observed_target.st_dev, observed_target.st_ino) == target_identity


def test_atomic_recovery_no_replace_collision_preserves_both_endpoints(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    collision_identity: tuple[int, int] | None = None
    recovery_path: Path | None = None
    original_rename = os.rename

    def install_collision(directory_fd: int, target_name: str) -> None:
        nonlocal collision_identity, recovery_path
        if collision_identity is not None:
            return
        descriptor = os.open(
            target_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory_fd,
        )
        try:
            os.write(descriptor, b'{"unknown-recovery":true}\n')
            os.fsync(descriptor)
            metadata = os.fstat(descriptor)
            collision_identity = (metadata.st_dev, metadata.st_ino)
        finally:
            os.close(descriptor)
        recovery_path = destination.parent / target_name

    def colliding_rename(
        source: str | bytes,
        target: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
    ) -> None:
        if (
            isinstance(target, str)
            and target.endswith(".recovery")
            and dst_dir_fd is not None
        ):
            install_collision(dst_dir_fd, target)
        original_rename(
            source,
            target,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
        )

    def atomic_collision(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        del source_directory_fd, source
        install_collision(target_directory_fd, target)
        raise FileExistsError(errno.EEXIST, "atomic recovery collision")

    monkeypatch.setattr(preflight_cli.os, "rename", colliding_rename)
    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        atomic_collision,
        raising=False,
    )
    operations = RecordingAtomicOperations()
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert destination.read_text(encoding="utf-8") == '{"safe":true}\n'
    assert recovery_path is not None
    assert recovery_path.read_text(encoding="utf-8") == (
        '{"unknown-recovery":true}\n'
    )
    recovery_metadata = recovery_path.stat(follow_symlinks=False)
    assert (recovery_metadata.st_dev, recovery_metadata.st_ino) == (
        collision_identity
    )
    backups = list(destination.parent.glob("*.bak"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_quarantine_cleanup_same_inode_dual_link_is_terminal_and_fsynced(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    timeline: list[str] = []
    original_no_replace = preflight_cli._rename_no_replace

    class FailingReplaceOperations:
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            target: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            del source, target, source_directory_fd, destination_directory_fd
            timeline.append("replace")
            raise OSError("replace failed")

    def move_then_create_same_inode_dual_link(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if target.endswith((".cleanup", ".quarantine")):
            subprocess.run(
                (
                    sys.executable,
                    "-c",
                    "import os,sys; os.link(sys.argv[1], sys.argv[2])",
                    str(destination.parent / target),
                    str(destination.parent / source),
                ),
                check=True,
                timeout=1.0,
            )
            timeline.append("dual-link")

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        move_then_create_same_inode_dual_link,
    )
    try:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=FailingReplaceOperations(),
        )
    except BaseException as error:
        observed_error = error
    else:
        pytest.fail("ambiguous same-inode state returned success")

    dual_index = timeline.index("dual-link")
    assert timeline[dual_index + 1 :] == ["fsync"]
    retained = list(destination.parent.iterdir())
    assert len(retained) == 2
    assert retained[0].stat().st_ino == retained[1].stat().st_ino
    assert isinstance(observed_error, AtomicWriteRecoveryError)
    assert str(observed_error) == "preflight atomic recovery failed"


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_successful_no_replace_provenance_fsyncs_after_actor_rewrites_endpoints(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path.resolve()
    source_name = ".owned.tmp"
    target_name = f".{'a' * 16}.{'b' * 24}.quarantine"
    actor_name = ".controlled-actor-unknown"
    source = directory / source_name
    target = directory / target_name
    actor_unknown = directory / actor_name
    source.write_bytes(b"owned-payload")
    actor_unknown.write_bytes(b"actor-payload")
    expected_identity = preflight_cli._file_identity(
        source.stat(follow_symlinks=False)
    )
    unknown_identity = preflight_cli._file_identity(
        actor_unknown.stat(follow_symlinks=False)
    )
    original_no_replace = preflight_cli._rename_no_replace
    original_link = os.link
    original_replace = os.replace
    timeline: list[str] = []
    primitive_calls = 0

    def primitive_then_actor_rewrite(
        source_directory_fd: int,
        primitive_source: str,
        target_directory_fd: int,
        primitive_target: str,
    ) -> None:
        nonlocal primitive_calls
        primitive_calls += 1
        original_no_replace(
            source_directory_fd,
            primitive_source,
            target_directory_fd,
            primitive_target,
        )
        original_link(
            primitive_target,
            primitive_source,
            src_dir_fd=target_directory_fd,
            dst_dir_fd=source_directory_fd,
            follow_symlinks=False,
        )
        original_replace(
            actor_name,
            primitive_target,
            src_dir_fd=target_directory_fd,
            dst_dir_fd=target_directory_fd,
        )
        timeline.append("primitive-success-and-actor-rewrite")

    class TimelineOperations:
        def fsync(self, file_descriptor: int) -> None:
            assert stat.S_ISDIR(os.fstat(file_descriptor).st_mode)
            timeline.append("fsync")
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("no later namespace transition is allowed")

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        primitive_then_actor_rewrite,
    )
    directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises(AtomicWriteRecoveryError) as error:
            preflight_cli._quarantine_role(
                directory_fd=directory_fd,
                source=preflight_cli._OwnedRole(
                    transaction_id="b" * 24,
                    role=preflight_cli._TransactionRole.TMP,
                    parent_identity=preflight_cli._file_identity(
                        os.fstat(directory_fd)
                    ),
                    name=source_name,
                    expected_identity=expected_identity,
                    primitive="test-success-provenance",
                ),
                quarantine_name=target_name,
                operations=TimelineOperations(),
                first_error=None,
            )
    finally:
        os.close(directory_fd)

    assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert primitive_calls == 1
    assert timeline == ["primitive-success-and-actor-rewrite", "fsync"]
    assert source.read_bytes() == b"owned-payload"
    assert preflight_cli._file_identity(
        source.stat(follow_symlinks=False)
    ) == expected_identity
    assert target.read_bytes() == b"actor-payload"
    assert preflight_cli._file_identity(
        target.stat(follow_symlinks=False)
    ) == unknown_identity
    assert not actor_unknown.exists()


def test_successful_link_provenance_fsyncs_after_actor_unlinks_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    previous_identity = preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    )
    timeline: list[str] = []
    primitive_calls = 0
    linked_identity: tuple[int, int] | None = None
    original_link = os.link
    original_unlink = os.unlink

    class TimelineOperations:
        def fsync(self, file_descriptor: int) -> None:
            timeline.append(
                "directory-fsync"
                if stat.S_ISDIR(os.fstat(file_descriptor).st_mode)
                else "file-fsync"
            )
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            timeline.append("forbidden-replace")
            raise AssertionError("no later namespace transition is allowed")

    def link_then_actor_unlink(
        source: str | bytes,
        target: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
        follow_symlinks: bool = True,
    ) -> None:
        nonlocal primitive_calls, linked_identity
        primitive_calls += 1
        original_link(
            source,
            target,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
            follow_symlinks=follow_symlinks,
        )
        assert dst_dir_fd is not None
        linked_identity = preflight_cli._file_identity(
            os.stat(target, dir_fd=dst_dir_fd, follow_symlinks=False)
        )
        original_unlink(target, dir_fd=dst_dir_fd)
        timeline.append("link-success-then-target-unlink")

    monkeypatch.setattr(preflight_cli.os, "link", link_then_actor_unlink)
    with pytest.raises(AtomicWriteRecoveryError) as error:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=TimelineOperations(),
        )

    mutation_index = timeline.index("link-success-then-target-unlink")
    assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert primitive_calls == 1
    assert linked_identity == previous_identity
    assert timeline[mutation_index + 1 :] == ["directory-fsync"]
    assert preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    ) == previous_identity
    assert destination.read_text(encoding="utf-8") == '{"old":true}\n'
    temporary = next(destination.parent.glob("*.tmp"))
    temporary_identity = preflight_cli._file_identity(
        temporary.stat(follow_symlinks=False)
    )
    assert temporary.read_text(encoding="utf-8") == '{"safe":true}\n'
    assert temporary_identity != previous_identity
    assert list(destination.parent.glob("*.bak")) == []
    assert list(destination.parent.glob("*.recovery")) == []
    assert list(destination.parent.glob("*.quarantine")) == []


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_quarantine_final_unlink_replacement_preserves_unknown_inode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    unknown_payload = b'{"unknown":true}\n'
    unknown_identity: tuple[int, int] | None = None
    unknown_path: Path | None = None
    original_identity = preflight_cli._destination_identity

    class FailingReplaceOperations(RecordingAtomicOperations):
        def __init__(self) -> None:
            super().__init__(fail_replace=True)

    def replace_after_final_identity_read(
        directory_fd: int,
        name: str,
    ) -> tuple[int, int] | None:
        nonlocal unknown_identity, unknown_path
        observed = original_identity(directory_fd, name)
        if (
            observed is not None
            and unknown_identity is None
            and name.endswith((".cleanup", ".quarantine"))
        ):
            candidate = ".unknown-final-unlink-replacement"
            descriptor = os.open(
                candidate,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=directory_fd,
            )
            try:
                os.write(descriptor, unknown_payload)
                os.fsync(descriptor)
                metadata = os.fstat(descriptor)
                unknown_identity = (metadata.st_dev, metadata.st_ino)
            finally:
                os.close(descriptor)
            os.replace(
                candidate,
                name,
                src_dir_fd=directory_fd,
                dst_dir_fd=directory_fd,
            )
            unknown_path = destination.parent / name
        return observed

    monkeypatch.setattr(
        preflight_cli,
        "_destination_identity",
        replace_after_final_identity_read,
    )
    with pytest.raises(OSError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=FailingReplaceOperations(),
        )

    assert unknown_identity is not None
    assert unknown_path is not None
    assert unknown_path.read_bytes() == unknown_payload
    metadata = unknown_path.stat(follow_symlinks=False)
    assert (metadata.st_dev, metadata.st_ino) == unknown_identity


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_quarantine_recovery_same_inode_dual_link_is_terminal_and_fsynced(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    timeline: list[str] = []
    original_no_replace = preflight_cli._rename_no_replace

    class TimelineOperations(RecordingAtomicOperations):
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            super().fsync(file_descriptor)

    def move_then_create_same_inode_dual_link(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if source == destination.name and target.endswith(".recovery"):
            subprocess.run(
                (
                    sys.executable,
                    "-c",
                    "import os,sys; os.link(sys.argv[1], sys.argv[2])",
                    str(destination.parent / target),
                    str(destination),
                ),
                check=True,
                timeout=1.0,
            )
            timeline.append("recovery-dual-link")

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        move_then_create_same_inode_dual_link,
    )
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )

    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=TimelineOperations(),
        )

    dual_index = timeline.index("recovery-dual-link")
    assert timeline[dual_index + 1 :] == ["fsync"]
    recovery = next(destination.parent.glob("*.recovery"))
    assert recovery.stat().st_ino == destination.stat().st_ino


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_quarantine_move_side_effect_then_error_stops_after_terminal_fsync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    timeline: list[str] = []
    original_no_replace = preflight_cli._rename_no_replace
    injected_error = OSError("recovery move reported error")

    class TimelineOperations(RecordingAtomicOperations):
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            super().fsync(file_descriptor)

    def move_then_raise(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if source == destination.name and target.endswith(".recovery"):
            timeline.append("side-effect-error")
            raise injected_error

    monkeypatch.setattr(preflight_cli, "_rename_no_replace", move_then_raise)
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=TimelineOperations(),
        )

    error_index = timeline.index("side-effect-error")
    assert timeline[error_index + 1 :] == ["fsync"]
    assert captured.value.__cause__ is injected_error
    assert len(list(destination.parent.iterdir())) <= 4


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_quarantine_endpoint_lookup_uncertainty_retains_evidence_after_fsync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    move_completed = False
    lookup_failed = False
    timeline: list[str] = []
    original_no_replace = preflight_cli._rename_no_replace
    original_identity = preflight_cli._destination_identity

    class FailingReplaceOperations:
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            target: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            del source, target, source_directory_fd, destination_directory_fd
            raise OSError("replace failed")

    def move_then_mark(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        nonlocal move_completed
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if target.endswith((".cleanup", ".quarantine")):
            move_completed = True
            timeline.append("move-completed")

    def uncertain_source_lookup(
        directory_fd: int,
        name: str,
    ) -> tuple[int, int] | None:
        nonlocal lookup_failed
        if move_completed and not lookup_failed and name.endswith(".tmp"):
            lookup_failed = True
            timeline.append("lookup-uncertain")
            raise OSError("endpoint lookup uncertain")
        return original_identity(directory_fd, name)

    monkeypatch.setattr(preflight_cli, "_rename_no_replace", move_then_mark)
    monkeypatch.setattr(
        preflight_cli,
        "_destination_identity",
        uncertain_source_lookup,
    )

    with pytest.raises(OSError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=FailingReplaceOperations(),
        )

    uncertainty_index = timeline.index("lookup-uncertain")
    assert timeline[uncertainty_index + 1 :] == ["fsync"]
    retained = list(destination.parent.iterdir())
    assert len(retained) >= 1
    assert retained[0].read_text(encoding="utf-8") == '{"safe":true}\n'


def test_bounded_retry_refuses_unresolved_transaction_without_new_identity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    generated: list[str] = []
    transaction_ids = iter(("1" * 24, "2" * 24, "3" * 24))

    def record_transaction_id(byte_count: int) -> str:
        assert byte_count == 12
        value = next(transaction_ids)
        generated.append(value)
        return value

    monkeypatch.setattr(preflight_cli.secrets, "token_hex", record_transaction_id)
    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=RecordingAtomicOperations(fail_replace=True),
        )
    first_inventory = tuple(sorted(path.name for path in destination.parent.iterdir()))

    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=RecordingAtomicOperations(fail_replace=True),
        )

    assert generated == ["1" * 24]
    assert tuple(sorted(path.name for path in destination.parent.iterdir())) == (
        first_inventory
    )
    assert len(first_inventory) <= 4
    assert all(
        name.endswith((".tmp", ".bak", ".recovery", ".quarantine"))
        for name in first_inventory
    )


def test_canonical_role_name_limit_fails_before_transaction_or_namespace_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    generated: list[int] = []
    monkeypatch.setattr(preflight_cli.os, "fpathconf", lambda fd, name: 32)
    monkeypatch.setattr(
        preflight_cli.secrets,
        "token_hex",
        lambda byte_count: generated.append(byte_count) or "1" * 24,
    )

    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
        )

    assert generated == []
    assert list(destination.parent.iterdir()) == []


@pytest.mark.parametrize("name_limit", ("too-small", "unavailable"))
def test_name_limit_is_proven_before_creating_an_empty_destination_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    name_limit: str,
) -> None:
    project_root = (tmp_path / "project").resolve()
    project_root.mkdir()
    root_identity = preflight_cli._file_identity(project_root.stat())
    original_mkdir = os.mkdir
    mkdir_attempts: list[str] = []
    generated: list[int] = []
    checked_identities: list[tuple[int, int]] = []
    operations = RecordingAtomicOperations()

    def record_mkdir(
        path: str | bytes,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> None:
        mkdir_attempts.append(os.fsdecode(path))
        original_mkdir(path, mode, dir_fd=dir_fd)

    def constrained_name_limit(file_descriptor: int, name: str) -> int:
        assert name == "PC_NAME_MAX"
        checked_identities.append(
            preflight_cli._file_identity(os.fstat(file_descriptor))
        )
        if name_limit == "unavailable":
            raise OSError(errno.ENOTSUP, "name limit unavailable")
        return 32

    monkeypatch.setattr(preflight_cli.os, "mkdir", record_mkdir)
    monkeypatch.setattr(preflight_cli.os, "fpathconf", constrained_name_limit)
    monkeypatch.setattr(
        preflight_cli.secrets,
        "token_hex",
        lambda byte_count: generated.append(byte_count) or "1" * 24,
    )

    with pytest.raises(AtomicWriteRecoveryError) as error:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/nested/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert checked_identities == [root_identity]
    assert mkdir_attempts == []
    assert operations.events == []
    assert generated == []
    assert list(project_root.iterdir()) == []


def test_name_limit_is_revalidated_on_final_directory_before_transaction_id(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = (tmp_path / "project").resolve()
    project_root.mkdir()
    root_identity = preflight_cli._file_identity(project_root.stat())
    events: list[str] = []
    checked_identities: list[tuple[int, int]] = []

    def record_name_limit(file_descriptor: int, name: str) -> int:
        assert name == "PC_NAME_MAX"
        events.append("name-limit")
        checked_identities.append(
            preflight_cli._file_identity(os.fstat(file_descriptor))
        )
        return 255

    def record_transaction_id(byte_count: int) -> str:
        assert byte_count == 12
        events.append("transaction-id")
        return "1" * 24

    monkeypatch.setattr(preflight_cli.os, "fpathconf", record_name_limit)
    monkeypatch.setattr(
        preflight_cli.secrets,
        "token_hex",
        record_transaction_id,
    )

    _atomic_write(
        project_root=project_root,
        destination="artifacts/preflight/nested/local.json",
        payload='{"safe":true}\n',
    )

    destination_parent = project_root / "artifacts/preflight/nested"
    assert events == ["name-limit", "name-limit", "transaction-id"]
    assert checked_identities == [
        root_identity,
        preflight_cli._file_identity(destination_parent.stat()),
    ]


@pytest.mark.parametrize(
    "failure_mode",
    ("parent-fsync", "mkdir-side-effect-then-error"),
)
def test_mkdir_uncertainty_is_durable_terminal_and_closes_every_fd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure_mode: str,
) -> None:
    project_root = (tmp_path / "project").resolve()
    project_root.mkdir()
    primary_error = OSError(f"token={failure_mode}-secret")
    original_open = os.open
    original_close = os.close
    original_mkdir = os.mkdir
    opened_directory_fds: list[int] = []
    close_attempts: list[int] = []
    mkdir_attempts: list[str] = []
    role_open_attempts: list[str] = []
    generated: list[int] = []

    def record_open(
        path: str | bytes,
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        decoded = os.fsdecode(path)
        if decoded.endswith((".tmp", ".bak", ".recovery", ".quarantine")):
            role_open_attempts.append(decoded)
        descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if flags & os.O_DIRECTORY:
            opened_directory_fds.append(descriptor)
        return descriptor

    def record_close(descriptor: int) -> None:
        if descriptor in opened_directory_fds:
            close_attempts.append(descriptor)
        original_close(descriptor)

    def uncertain_mkdir(
        path: str | bytes,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> None:
        decoded = os.fsdecode(path)
        mkdir_attempts.append(decoded)
        original_mkdir(path, mode, dir_fd=dir_fd)
        if failure_mode == "mkdir-side-effect-then-error":
            raise primary_error

    class MkdirFailureOperations:
        def __init__(self) -> None:
            self.directory_fsyncs = 0

        def fsync(self, file_descriptor: int) -> None:
            assert stat.S_ISDIR(os.fstat(file_descriptor).st_mode)
            self.directory_fsyncs += 1
            if failure_mode == "parent-fsync":
                raise primary_error
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("replacement must not be reached")

    operations = MkdirFailureOperations()
    errors: list[AtomicWriteRecoveryError] = []

    def writer(**kwargs: object) -> None:
        try:
            _atomic_write(
                operations=operations,
                **kwargs,  # type: ignore[arg-type]
            )
        except AtomicWriteRecoveryError as error:
            errors.append(error)
            raise

    monkeypatch.setattr(preflight_cli.os, "open", record_open)
    monkeypatch.setattr(preflight_cli.os, "close", record_close)
    monkeypatch.setattr(preflight_cli.os, "mkdir", uncertain_mkdir)
    monkeypatch.setattr(
        preflight_cli.secrets,
        "token_hex",
        lambda byte_count: generated.append(byte_count) or "1" * 24,
    )

    stable_fds = set(os.listdir("/dev/fd"))
    result = _run_cli(
        ["--scope", "local", "--output", "artifacts/preflight/local.json"],
        project_root=project_root,
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.READY)
        ),
        writer=writer,
    )
    observed_fds = set(os.listdir("/dev/fd"))

    captured = capsys.readouterr()
    assert result == 3
    assert captured.out == ""
    assert captured.err == "preflight_internal_error\n"
    assert "secret" not in captured.err
    assert len(errors) == 1
    assert errors[0].state is preflight_cli._TerminalState.DURABILITY_UNKNOWN
    assert errors[0].__cause__ is primary_error
    assert mkdir_attempts == ["artifacts"]
    assert operations.directory_fsyncs == 1
    assert generated == []
    assert role_open_attempts == []
    assert set(opened_directory_fds) <= set(close_attempts)
    assert observed_fds == stable_fds
    assert [path.name for path in project_root.iterdir()] == ["artifacts"]
    assert list((project_root / "artifacts").iterdir()) == []


def test_normal_writer_distrusts_syntactically_valid_old_role_name(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination_key = preflight_cli._destination_key(
        Path("artifacts/preflight/local.json")
    )
    old_role = destination.parent / f".{destination_key}.{'a' * 24}.tmp"
    outside = project_root / "outside"
    outside.write_text("unknown", encoding="utf-8")
    old_role.symlink_to(outside)
    generated: list[int] = []
    monkeypatch.setattr(
        preflight_cli.secrets,
        "token_hex",
        lambda byte_count: generated.append(byte_count) or "1" * 24,
    )

    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
        )

    assert generated == []
    assert old_role.is_symlink()
    assert not destination.exists()


def test_terminal_quarantine_fsync_failure_is_durability_unknown_and_closes_fds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    original_open = os.open
    original_close = os.close
    directory_fds: list[int] = []
    close_attempts: list[int] = []

    def recording_open(
        path: str | bytes,
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if flags & os.O_DIRECTORY:
            directory_fds.append(descriptor)
        return descriptor

    def recording_close(descriptor: int) -> None:
        if descriptor in directory_fds:
            close_attempts.append(descriptor)
        original_close(descriptor)

    class TerminalFsyncFailureOperations:
        def __init__(self) -> None:
            self.directory_fsyncs = 0

        def fsync(self, file_descriptor: int) -> None:
            metadata = os.fstat(file_descriptor)
            if stat.S_ISDIR(metadata.st_mode):
                self.directory_fsyncs += 1
                if self.directory_fsyncs == 2:
                    raise OSError("token=terminal-fsync-secret")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            target: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            del source, target, source_directory_fd, destination_directory_fd
            raise OSError("password=primary-secret")

    monkeypatch.setattr(preflight_cli.os, "open", recording_open)
    monkeypatch.setattr(preflight_cli.os, "close", recording_close)
    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=TerminalFsyncFailureOperations(),
        )

    assert captured.value.state is preflight_cli._TerminalState.DURABILITY_UNKNOWN
    assert str(captured.value) == "preflight atomic recovery failed"
    assert "secret" not in str(captured.value)
    assert set(directory_fds) <= set(close_attempts)
    retained = list(destination.parent.iterdir())
    assert len(retained) == 1
    assert retained[0].name.endswith(".quarantine")
    assert retained[0].read_text(encoding="utf-8") == '{"safe":true}\n'


def test_first_temp_directory_fsync_failure_closes_unowned_fd_and_is_private(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    original_open = os.open
    original_close = os.close
    original_fstat = os.fstat
    temp_fds: list[int] = []
    close_attempts: list[int] = []

    def recording_open(
        path: str | bytes,
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if os.fsdecode(path).endswith(".tmp"):
            temp_fds.append(descriptor)
        return descriptor

    def recording_close(descriptor: int) -> None:
        if descriptor in temp_fds:
            close_attempts.append(descriptor)
        original_close(descriptor)

    class FirstDirectoryFsyncFails:
        def fsync(self, file_descriptor: int) -> None:
            if stat.S_ISDIR(original_fstat(file_descriptor).st_mode):
                raise OSError("token=first-directory-fsync-secret")
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("replacement must not be reached")

    operations = FirstDirectoryFsyncFails()
    errors: list[AtomicWriteRecoveryError] = []

    def writer(**kwargs: object) -> None:
        try:
            _atomic_write(
                operations=operations,
                **kwargs,  # type: ignore[arg-type]
            )
        except AtomicWriteRecoveryError as error:
            errors.append(error)
            raise

    monkeypatch.setattr(preflight_cli.os, "open", recording_open)
    monkeypatch.setattr(preflight_cli.os, "close", recording_close)
    stable_fds = set(os.listdir("/dev/fd"))
    try:
        result = _run_cli(
            ["--scope", "local", "--output", "artifacts/preflight/local.json"],
            project_root=project_root,
            supervisor=StaticSupervisor(
                _report_with_local_status(PreflightStatus.READY)
            ),
            writer=writer,
        )
        observed_fds = set(os.listdir("/dev/fd"))
    finally:
        for descriptor in temp_fds:
            if descriptor not in close_attempts:
                original_close(descriptor)

    captured = capsys.readouterr()
    assert result == 3
    assert captured.out == ""
    assert captured.err == "preflight_internal_error\n"
    assert "secret" not in captured.err
    assert len(errors) == 1
    assert errors[0].state is preflight_cli._TerminalState.DURABILITY_UNKNOWN
    assert isinstance(errors[0].__cause__, OSError)
    assert str(errors[0].__cause__) == "token=first-directory-fsync-secret"
    assert temp_fds and set(temp_fds) <= set(close_attempts)
    assert observed_fds == stable_fds
    retained = list(destination.parent.glob("*.tmp"))
    assert len(retained) == 1
    assert len(list(destination.parent.iterdir())) == 1


def test_temp_identity_failure_fsyncs_namespace_closes_fd_and_is_private(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    original_open = os.open
    original_close = os.close
    original_fstat = os.fstat
    temp_fds: list[int] = []
    close_attempts: list[int] = []
    identity_failure_raised = False

    def recording_open(
        path: str | bytes,
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if os.fsdecode(path).endswith(".tmp"):
            temp_fds.append(descriptor)
        return descriptor

    def recording_close(descriptor: int) -> None:
        if descriptor in temp_fds:
            close_attempts.append(descriptor)
        original_close(descriptor)

    def fail_temp_identity_once(descriptor: int) -> os.stat_result:
        nonlocal identity_failure_raised
        if descriptor in temp_fds and not identity_failure_raised:
            identity_failure_raised = True
            raise OSError("password=temp-identity-secret")
        return original_fstat(descriptor)

    class RecordingOperations:
        def __init__(self) -> None:
            self.directory_fsyncs = 0

        def fsync(self, file_descriptor: int) -> None:
            if stat.S_ISDIR(original_fstat(file_descriptor).st_mode):
                self.directory_fsyncs += 1
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("replacement must not be reached")

    operations = RecordingOperations()
    errors: list[AtomicWriteRecoveryError] = []

    def writer(**kwargs: object) -> None:
        try:
            _atomic_write(
                operations=operations,
                **kwargs,  # type: ignore[arg-type]
            )
        except AtomicWriteRecoveryError as error:
            errors.append(error)
            raise

    monkeypatch.setattr(preflight_cli.os, "open", recording_open)
    monkeypatch.setattr(preflight_cli.os, "close", recording_close)
    monkeypatch.setattr(preflight_cli.os, "fstat", fail_temp_identity_once)
    stable_fds = set(os.listdir("/dev/fd"))
    try:
        result = _run_cli(
            ["--scope", "local", "--output", "artifacts/preflight/local.json"],
            project_root=project_root,
            supervisor=StaticSupervisor(
                _report_with_local_status(PreflightStatus.READY)
            ),
            writer=writer,
        )
        observed_fds = set(os.listdir("/dev/fd"))
    finally:
        for descriptor in temp_fds:
            if descriptor not in close_attempts:
                original_close(descriptor)

    captured = capsys.readouterr()
    assert result == 3
    assert captured.out == ""
    assert captured.err == "preflight_internal_error\n"
    assert "secret" not in captured.err
    assert len(errors) == 1
    assert errors[0].state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert isinstance(errors[0].__cause__, OSError)
    assert str(errors[0].__cause__) == "password=temp-identity-secret"
    assert operations.directory_fsyncs == 1
    assert temp_fds and set(temp_fds) <= set(close_attempts)
    assert observed_fds == stable_fds
    retained = list(destination.parent.glob("*.tmp"))
    assert len(retained) == 1
    assert len(list(destination.parent.iterdir())) == 1


def _transaction_id_from_role(path: Path) -> str:
    parts = path.name.split(".")
    assert len(parts) == 4
    return parts[2]


def _create_same_inode_quarantine_state(
    *,
    project_root: Path,
    monkeypatch: pytest.MonkeyPatch,
    actor: subprocess.Popen[bytes] | None = None,
    actor_ready: Path | None = None,
) -> Path:
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    original_no_replace = preflight_cli._rename_no_replace

    def move_then_install_dual_link(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if target.endswith(".quarantine"):
            if actor is None:
                os.link(
                    target,
                    source,
                    src_dir_fd=target_directory_fd,
                    dst_dir_fd=source_directory_fd,
                    follow_symlinks=False,
                )
            else:
                assert actor_ready is not None
                _wait_for_path(actor_ready, 1.0)

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        move_then_install_dual_link,
    )
    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
        )
    return destination


def _directory_inventory(directory: Path) -> tuple[tuple[str, str, int], ...]:
    inventory: list[tuple[str, str, int]] = []
    for path in sorted(directory.iterdir()):
        metadata = path.lstat()
        kind = (
            "symlink"
            if path.is_symlink()
            else "directory"
            if path.is_dir()
            else "file"
        )
        inventory.append((path.name, kind, metadata.st_ino))
    return tuple(inventory)


def _create_exclusive_selection_state(
    *,
    project_root: Path,
    state: str,
) -> tuple[Path, str, tuple[int, int] | None, tuple[int, int] | None]:
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    transaction_id = "a" * 24
    names = preflight_cli._transaction_names(
        destination_key=preflight_cli._destination_key(
            Path("artifacts/preflight/local.json")
        ),
        transaction_id=transaction_id,
    )
    old_payload = b'{"old":true}\n'
    new_payload = b'{"safe":true}\n'

    if state == "clean_commit":
        destination.write_bytes(new_payload)
        (destination.parent / names.quarantine).write_bytes(old_payload)
        previous_identity = preflight_cli._file_identity(
            (destination.parent / names.quarantine).stat(follow_symlinks=False)
        )
        committed_identity = preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        )
    elif state == "rollback_residue":
        destination.write_bytes(old_payload)
        os.link(destination, destination.parent / names.backup)
        (destination.parent / names.recovery).write_bytes(new_payload)
        previous_identity = preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        )
        committed_identity = preflight_cli._file_identity(
            (destination.parent / names.recovery).stat(follow_symlinks=False)
        )
    else:
        assert state == "original_absence"
        (destination.parent / names.recovery).write_bytes(new_payload)
        previous_identity = None
        committed_identity = preflight_cli._file_identity(
            (destination.parent / names.recovery).stat(follow_symlinks=False)
        )
    return destination, transaction_id, previous_identity, committed_identity


def _create_actual_tmp_recovery_state(
    *,
    project_root: Path,
    state: str,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[
    Path,
    str,
    tuple[int, int] | None,
    tuple[int, int],
    AtomicWriteRecoveryError,
]:
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination_exists = state in {"public_old_tmp", "public_old_tmp_backup"}
    if destination_exists:
        destination.write_bytes(b'{"old":true}\n')
    original_fstat = os.fstat

    class PreReplaceFailureOperations:
        def __init__(self) -> None:
            self.directory_fsyncs = 0
            self.file_fsyncs = 0

        def fsync(self, file_descriptor: int) -> None:
            if stat.S_ISDIR(original_fstat(file_descriptor).st_mode):
                self.directory_fsyncs += 1
                if state == "first_directory_fsync":
                    raise OSError("first directory fsync failed")
            else:
                self.file_fsyncs += 1
                if state in {"public_absent_tmp", "public_old_tmp"}:
                    os.fsync(file_descriptor)
                    raise OSError("file fsync reported failure")
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("public replacement must not be reached")

    if state == "public_old_tmp_backup":
        checkpoints = 0

        def fail_after_backup() -> None:
            nonlocal checkpoints
            checkpoints += 1
            if checkpoints == 2:
                raise OSError("checkpoint failed after backup")

        monkeypatch.setattr(
            preflight_cli,
            "_raise_if_cli_interrupted",
            fail_after_backup,
        )

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=PreReplaceFailureOperations(),
        )

    temporary = next(destination.parent.glob("*.tmp"))
    transaction_id = _transaction_id_from_role(temporary)
    previous_identity = (
        preflight_cli._file_identity(destination.stat(follow_symlinks=False))
        if destination_exists
        else None
    )
    committed_identity = preflight_cli._file_identity(
        temporary.stat(follow_symlinks=False)
    )
    expected_roles = (
        {"tmp", "bak"}
        if state == "public_old_tmp_backup"
        else {"tmp"}
    )
    assert {
        path.suffix.removeprefix(".")
        for path in destination.parent.iterdir()
        if path.name.startswith(".")
    } == expected_roles
    return (
        destination,
        transaction_id,
        previous_identity,
        committed_identity,
        captured.value,
    )


def _create_actual_singleton_tmp_failure_state(
    *,
    project_root: Path,
    failure_mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Path, str, tuple[int, int], tuple[int, int], bytes]:
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b'{"old":true}\n')
    previous_identity = preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    )
    injected_error = OSError(f"incomplete singleton tmp: {failure_mode}")
    original_fdopen = os.fdopen

    class FailureHandle:
        def __init__(self, handle: object) -> None:
            self._handle = handle

        def __enter__(self) -> object:
            return self

        def __exit__(
            self,
            error_type: type[BaseException] | None,
            error: BaseException | None,
            traceback: object,
        ) -> bool:
            del error, traceback
            handle = self._handle
            if failure_mode == "close-error" and error_type is None:
                handle.close()  # type: ignore[attr-defined]
                raise injected_error
            handle.close()  # type: ignore[attr-defined]
            return False

        def write(self, payload: str) -> int:
            handle = self._handle
            if failure_mode == "write-error":
                raise injected_error
            if failure_mode == "partial-write-error":
                handle.write(payload[:5])  # type: ignore[attr-defined]
                handle.flush()  # type: ignore[attr-defined]
                raise injected_error
            return handle.write(payload)  # type: ignore[attr-defined,no-any-return]

        def flush(self) -> None:
            handle = self._handle
            handle.flush()  # type: ignore[attr-defined]
            if failure_mode == "flush-error":
                raise injected_error

        def fileno(self) -> int:
            return self._handle.fileno()  # type: ignore[attr-defined,no-any-return]

    def failing_fdopen(
        file_descriptor: int,
        mode: str,
        *,
        encoding: str | None = None,
    ) -> FailureHandle:
        return FailureHandle(
            original_fdopen(file_descriptor, mode, encoding=encoding)
        )

    class FailureOperations:
        def fsync(self, file_descriptor: int) -> None:
            os.fsync(file_descriptor)
            if (
                failure_mode == "file-fsync-error"
                and stat.S_ISREG(os.fstat(file_descriptor).st_mode)
            ):
                raise injected_error

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("incomplete temp must not reach replace")

    monkeypatch.setattr(preflight_cli.os, "fdopen", failing_fdopen)
    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=FailureOperations(),
        )

    roles = list(destination.parent.glob(".*.*.*"))
    assert len(roles) == 1
    temporary = roles[0]
    assert temporary.suffix == ".tmp"
    return (
        destination,
        _transaction_id_from_role(temporary),
        previous_identity,
        preflight_cli._file_identity(temporary.stat(follow_symlinks=False)),
        temporary.read_bytes(),
    )


def _create_actual_role_matrix_state(
    *,
    project_root: Path,
    state: str,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[
    Path,
    str,
    tuple[int, int] | None,
    tuple[int, int],
    int,
]:
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    states_with_previous = {
        "tmp_backup",
        "backup_quarantine",
        "clean_quarantine",
        "backup_recovery",
        "public_recovery_dual",
        "singleton_backup",
    }
    previous_identity: tuple[int, int] | None = None
    if state in states_with_previous:
        destination.write_bytes(b'{"old":true}\n')
        previous_identity = preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        )

    fail_public_replace = state in {
        "absent_quarantine",
        "tmp_quarantine_dual",
        "backup_quarantine",
    }

    class WriterOperations:
        def fsync(self, file_descriptor: int) -> None:
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            destination_name: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            if fail_public_replace:
                raise OSError("controlled public replace failure")
            os.replace(
                source,
                destination_name,
                src_dir_fd=source_directory_fd,
                dst_dir_fd=destination_directory_fd,
            )

    if state == "tmp_backup":
        checkpoints = 0

        def fail_after_backup() -> None:
            nonlocal checkpoints
            checkpoints += 1
            if checkpoints == 2:
                raise OSError("controlled checkpoint after backup")

        monkeypatch.setattr(
            preflight_cli,
            "_raise_if_cli_interrupted",
            fail_after_backup,
        )

    rollback_states = {
        "recovery_absent",
        "backup_recovery",
        "public_recovery_dual",
        "singleton_backup",
    }
    if state in rollback_states:
        monkeypatch.setattr(
            preflight_cli,
            "_block_cli_interrupts",
            lambda: (_ for _ in ()).throw(
                OSError("controlled commit-arbitration failure")
            ),
        )

    original_no_replace = preflight_cli._rename_no_replace

    def controlled_no_replace(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        if (
            state == "singleton_backup"
            and source == destination.name
            and target.endswith(".recovery")
        ):
            raise OSError("controlled unchanged recovery move")
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if (
            state == "tmp_quarantine_dual"
            and source.endswith(".tmp")
            and target.endswith(".quarantine")
        ) or (
            state == "public_recovery_dual"
            and source == destination.name
            and target.endswith(".recovery")
        ):
            os.link(
                target,
                source,
                src_dir_fd=target_directory_fd,
                dst_dir_fd=source_directory_fd,
                follow_symlinks=False,
            )

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        controlled_no_replace,
    )
    with pytest.raises(AtomicWriteRecoveryError):
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=WriterOperations(),
        )

    destination_key = preflight_cli._destination_key(
        Path("artifacts/preflight/local.json")
    )
    roles = sorted(destination.parent.glob(f".{destination_key}.*.*"))
    assert roles
    transaction_ids = {_transaction_id_from_role(role) for role in roles}
    assert len(transaction_ids) == 1
    expected_role_sets = {
        "absent_quarantine": {"quarantine"},
        "tmp_quarantine_dual": {"tmp", "quarantine"},
        "tmp_backup": {"tmp", "bak"},
        "backup_quarantine": {"bak", "quarantine"},
        "clean_quarantine": {"quarantine"},
        "recovery_absent": {"recovery"},
        "backup_recovery": {"bak", "recovery"},
        "public_recovery_dual": {"bak", "recovery"},
        "singleton_backup": {"bak"},
    }
    assert {role.suffix.removeprefix(".") for role in roles} == (
        expected_role_sets[state]
    )
    candidates = [*roles]
    if destination.exists():
        candidates.append(destination)
    committed_identities = {
        preflight_cli._file_identity(path.stat(follow_symlinks=False))
        for path in candidates
        if path.read_bytes() == b'{"safe":true}\n'
    }
    assert len(committed_identities) == 1
    committed_identity = committed_identities.pop()
    if state in {"absent_quarantine", "tmp_quarantine_dual", "recovery_absent"}:
        assert not destination.exists()
    if state == "tmp_quarantine_dual":
        assert len(
            {
                preflight_cli._file_identity(role.stat(follow_symlinks=False))
                for role in roles
            }
        ) == 1
    if state == "public_recovery_dual":
        recovery = next(role for role in roles if role.suffix == ".recovery")
        assert preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        ) == preflight_cli._file_identity(recovery.stat(follow_symlinks=False))
    return (
        destination,
        transaction_ids.pop(),
        previous_identity,
        committed_identity,
        len(roles),
    )


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    ("state", "choice"),
    tuple(
        (state, choice)
        for state in (
            "public_absent_tmp",
            "public_old_tmp",
            "public_old_tmp_backup",
            "first_directory_fsync",
        )
        for choice in (
            preflight_cli._RecoveryChoice.PREVIOUS,
            preflight_cli._RecoveryChoice.COMMITTED,
        )
    ),
)
def test_exclusive_recovery_selects_actual_pre_replace_tmp_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    state: str,
    choice: preflight_cli._RecoveryChoice,
) -> None:
    project_root = (tmp_path / state / choice.name.lower()).resolve()
    (
        destination,
        transaction_id,
        previous_identity,
        committed_identity,
        writer_error,
    ) = _create_actual_tmp_recovery_state(
        project_root=project_root,
        state=state,
        monkeypatch=monkeypatch,
    )
    if state == "first_directory_fsync":
        assert writer_error.state is preflight_cli._TerminalState.DURABILITY_UNKNOWN
    else:
        assert writer_error.state is preflight_cli._TerminalState.QUARANTINED_SYNCED

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    if (
        choice is preflight_cli._RecoveryChoice.COMMITTED
        and state != "public_old_tmp_backup"
    ):
        before = _directory_inventory(destination.parent)
        temporary = next(destination.parent.glob("*.tmp"))
        temporary_payload = temporary.read_bytes()
        with pytest.raises(AtomicWriteRecoveryError) as error:
            preflight_cli._bind_exclusive_recovery(
                project_root=project_root,
                destination="artifacts/preflight/local.json",
                transaction_id=transaction_id,
                choice=choice,
                authority=authority,
            )
        assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
        assert _directory_inventory(destination.parent) == before
        assert preflight_cli._file_identity(
            temporary.stat(follow_symlinks=False)
        ) == committed_identity
        assert temporary.read_bytes() == temporary_payload
        if previous_identity is None:
            assert not destination.exists()
        else:
            assert preflight_cli._file_identity(
                destination.stat(follow_symlinks=False)
            ) == previous_identity
        return

    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=choice,
        authority=authority,
    )
    fsyncs: list[str] = []

    class RecoveryOperations:
        def fsync(self, file_descriptor: int) -> None:
            fsyncs.append("fsync")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            destination_name: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            os.replace(
                source,
                destination_name,
                src_dir_fd=source_directory_fd,
                dst_dir_fd=destination_directory_fd,
            )

    result = preflight_cli._exclusive_recover(
        binding=binding,
        authority=authority,
        operations=RecoveryOperations(),
    )

    expected_identity = (
        previous_identity
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else committed_identity
    )
    assert result is (
        preflight_cli._TerminalState.RECOVERED_PREVIOUS
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else preflight_cli._TerminalState.RECOVERED_COMMITTED
    )
    assert len(fsyncs) == (2 if state == "public_old_tmp_backup" else 1)
    if expected_identity is None:
        assert not destination.exists()
    else:
        assert preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        ) == expected_identity
        expected_payload = (
            b'{"old":true}\n'
            if choice is preflight_cli._RecoveryChoice.PREVIOUS
            else b'{"safe":true}\n'
        )
        assert destination.read_bytes() == expected_payload
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    ("failure_mode", "choice"),
    tuple(
        (failure_mode, choice)
        for failure_mode in (
            "partial-write-error",
            "write-error",
            "flush-error",
            "file-fsync-error",
            "close-error",
        )
        for choice in (
            preflight_cli._RecoveryChoice.PREVIOUS,
            preflight_cli._RecoveryChoice.COMMITTED,
        )
    ),
)
def test_singleton_tmp_without_completion_proof_never_publishes_committed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
    choice: preflight_cli._RecoveryChoice,
) -> None:
    project_root = (tmp_path / failure_mode / choice.name.lower()).resolve()
    (
        destination,
        transaction_id,
        previous_identity,
        temporary_identity,
        temporary_payload,
    ) = _create_actual_singleton_tmp_failure_state(
        project_root=project_root,
        failure_mode=failure_mode,
        monkeypatch=monkeypatch,
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    if choice is preflight_cli._RecoveryChoice.COMMITTED:
        before = _directory_inventory(destination.parent)
        with pytest.raises(AtomicWriteRecoveryError) as error:
            preflight_cli._bind_exclusive_recovery(
                project_root=project_root,
                destination="artifacts/preflight/local.json",
                transaction_id=transaction_id,
                choice=choice,
                authority=authority,
            )
        assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
        temporary = next(destination.parent.glob("*.tmp"))
        assert preflight_cli._file_identity(
            temporary.stat(follow_symlinks=False)
        ) == temporary_identity
        assert temporary.read_bytes() == temporary_payload
        assert preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        ) == previous_identity
        assert destination.read_bytes() == b'{"old":true}\n'
        assert _directory_inventory(destination.parent) == before
        return

    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=choice,
        authority=authority,
    )
    fsyncs: list[str] = []

    class PreviousRecoveryOperations:
        def fsync(self, file_descriptor: int) -> None:
            fsyncs.append("fsync")
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("PREVIOUS singleton TMP must not replace public")

    stable_fds = set(os.listdir("/dev/fd"))
    result = preflight_cli._exclusive_recover(
        binding=binding,
        authority=authority,
        operations=PreviousRecoveryOperations(),
    )

    assert result is preflight_cli._TerminalState.RECOVERED_PREVIOUS
    assert preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    ) == previous_identity
    assert destination.read_bytes() == b'{"old":true}\n'
    assert fsyncs == ["fsync"]
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []
    assert set(os.listdir("/dev/fd")) == stable_fds


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    "choice",
    (
        preflight_cli._RecoveryChoice.PREVIOUS,
        preflight_cli._RecoveryChoice.COMMITTED,
    ),
)
def test_exclusive_recovery_converges_actual_absent_previous_public_recovery_dual(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    choice: preflight_cli._RecoveryChoice,
) -> None:
    project_root = (tmp_path / choice.name.lower()).resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    original_no_replace = preflight_cli._rename_no_replace

    def rollback_then_restore_public_link(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if source == destination.name and target.endswith(".recovery"):
            os.link(
                target,
                source,
                src_dir_fd=target_directory_fd,
                dst_dir_fd=source_directory_fd,
                follow_symlinks=False,
            )

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        rollback_then_restore_public_link,
    )
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(
            OSError("controlled absent-previous rollback")
        ),
    )
    with pytest.raises(AtomicWriteRecoveryError) as writer_error:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
        )

    assert writer_error.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    recovery = next(destination.parent.glob("*.recovery"))
    transaction_id = _transaction_id_from_role(recovery)
    committed_identity = preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    )
    assert preflight_cli._file_identity(
        recovery.stat(follow_symlinks=False)
    ) == committed_identity
    assert destination.read_bytes() == recovery.read_bytes() == b'{"safe":true}\n'
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == [recovery]

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=choice,
        authority=authority,
    )
    fsyncs: list[str] = []
    unlinks: list[tuple[str, tuple[int, int]]] = []
    original_unlink = os.unlink

    class RecoveryOperations:
        def fsync(self, file_descriptor: int) -> None:
            fsyncs.append("fsync")
            os.fsync(file_descriptor)

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("dual-link selection must not replace public")

    def record_unlink(
        path: str | bytes,
        *,
        dir_fd: int | None = None,
    ) -> None:
        assert dir_fd is not None
        unlinks.append(
            (
                os.fsdecode(path),
                preflight_cli._file_identity(
                    os.stat(path, dir_fd=dir_fd, follow_symlinks=False)
                ),
            )
        )
        original_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(preflight_cli.os, "unlink", record_unlink)
    stable_fds = set(os.listdir("/dev/fd"))
    result = preflight_cli._exclusive_recover(
        binding=binding,
        authority=authority,
        operations=RecoveryOperations(),
    )

    assert result is (
        preflight_cli._TerminalState.RECOVERED_PREVIOUS
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else preflight_cli._TerminalState.RECOVERED_COMMITTED
    )
    assert [identity for _, identity in unlinks] == [
        committed_identity
    ] * (2 if choice is preflight_cli._RecoveryChoice.PREVIOUS else 1)
    assert len(fsyncs) == len(unlinks)
    if choice is preflight_cli._RecoveryChoice.PREVIOUS:
        assert not destination.exists()
    else:
        assert preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        ) == committed_identity
        assert destination.read_bytes() == b'{"safe":true}\n'
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []
    assert set(os.listdir("/dev/fd")) == stable_fds


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    "choice",
    (
        preflight_cli._RecoveryChoice.PREVIOUS,
        preflight_cli._RecoveryChoice.COMMITTED,
    ),
)
def test_exclusive_recovery_converges_actual_absent_public_backup_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    choice: preflight_cli._RecoveryChoice,
) -> None:
    project_root = (tmp_path / choice.name.lower()).resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b'{"old":true}\n')
    previous_identity = preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    )
    original_link = os.link
    rollback_link_attempts = 0

    def fail_backup_to_public_link(
        source: str | bytes,
        target: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
        follow_symlinks: bool = True,
    ) -> None:
        nonlocal rollback_link_attempts
        if os.fsdecode(source).endswith(".bak") and os.fsdecode(target) == destination.name:
            rollback_link_attempts += 1
            raise OSError("controlled backup-to-public link failure")
        original_link(
            source,
            target,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
            follow_symlinks=follow_symlinks,
        )

    monkeypatch.setattr(preflight_cli.os, "link", fail_backup_to_public_link)
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(
            OSError("controlled previous-present rollback")
        ),
    )
    with pytest.raises(AtomicWriteRecoveryError) as writer_error:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
        )

    assert writer_error.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    assert rollback_link_attempts == 1
    assert not destination.exists()
    backup = next(destination.parent.glob("*.bak"))
    recovery = next(destination.parent.glob("*.recovery"))
    transaction_id = _transaction_id_from_role(backup)
    assert _transaction_id_from_role(recovery) == transaction_id
    committed_identity = preflight_cli._file_identity(
        recovery.stat(follow_symlinks=False)
    )
    assert preflight_cli._file_identity(
        backup.stat(follow_symlinks=False)
    ) == previous_identity
    assert previous_identity != committed_identity
    assert backup.read_bytes() == b'{"old":true}\n'
    assert recovery.read_bytes() == b'{"safe":true}\n'

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=choice,
        authority=authority,
    )
    timeline: list[str] = []
    original_unlink = os.unlink

    class RecoveryOperations:
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            destination_name: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            timeline.append(f"replace:{Path(source).suffix}")
            os.replace(
                source,
                destination_name,
                src_dir_fd=source_directory_fd,
                dst_dir_fd=destination_directory_fd,
            )

    def record_unlink(
        path: str | bytes,
        *,
        dir_fd: int | None = None,
    ) -> None:
        timeline.append(f"unlink:{Path(os.fsdecode(path)).suffix}")
        original_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(preflight_cli.os, "unlink", record_unlink)
    stable_fds = set(os.listdir("/dev/fd"))
    result = preflight_cli._exclusive_recover(
        binding=binding,
        authority=authority,
        operations=RecoveryOperations(),
    )

    selected_suffix = ".bak" if choice is preflight_cli._RecoveryChoice.PREVIOUS else ".recovery"
    discarded_suffix = ".recovery" if choice is preflight_cli._RecoveryChoice.PREVIOUS else ".bak"
    selected_identity = (
        previous_identity
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else committed_identity
    )
    assert result is (
        preflight_cli._TerminalState.RECOVERED_PREVIOUS
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else preflight_cli._TerminalState.RECOVERED_COMMITTED
    )
    assert timeline == [
        f"replace:{selected_suffix}",
        "fsync",
        f"unlink:{discarded_suffix}",
        "fsync",
    ]
    assert preflight_cli._file_identity(
        destination.stat(follow_symlinks=False)
    ) == selected_identity
    assert destination.read_bytes() == (
        b'{"old":true}\n'
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else b'{"safe":true}\n'
    )
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []
    assert set(os.listdir("/dev/fd")) == stable_fds


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    ("state", "choice"),
    tuple(
        (state, choice)
        for state in (
            "absent_quarantine",
            "tmp_quarantine_dual",
            "tmp_backup",
            "backup_quarantine",
            "clean_quarantine",
            "recovery_absent",
            "backup_recovery",
            "public_recovery_dual",
            "singleton_backup",
        )
        for choice in (
            preflight_cli._RecoveryChoice.PREVIOUS,
            preflight_cli._RecoveryChoice.COMMITTED,
        )
    ),
)
def test_exclusive_recovery_converges_every_actual_writer_role_relationship(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    state: str,
    choice: preflight_cli._RecoveryChoice,
) -> None:
    project_root = (tmp_path / state / choice.name.lower()).resolve()
    (
        destination,
        transaction_id,
        previous_identity,
        committed_identity,
        role_count,
    ) = _create_actual_role_matrix_state(
        project_root=project_root,
        state=state,
        monkeypatch=monkeypatch,
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=choice,
        authority=authority,
    )
    fsyncs: list[str] = []

    class MatrixRecoveryOperations:
        def fsync(self, file_descriptor: int) -> None:
            fsyncs.append("fsync")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            destination_name: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            os.replace(
                source,
                destination_name,
                src_dir_fd=source_directory_fd,
                dst_dir_fd=destination_directory_fd,
            )

    stable_fds = set(os.listdir("/dev/fd"))
    result = preflight_cli._exclusive_recover(
        binding=binding,
        authority=authority,
        operations=MatrixRecoveryOperations(),
    )

    expected_identity = (
        previous_identity
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else committed_identity
    )
    assert result is (
        preflight_cli._TerminalState.RECOVERED_PREVIOUS
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else preflight_cli._TerminalState.RECOVERED_COMMITTED
    )
    if expected_identity is None:
        assert not destination.exists()
    else:
        assert preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        ) == expected_identity
        assert destination.read_bytes() == (
            b'{"old":true}\n'
            if choice is preflight_cli._RecoveryChoice.PREVIOUS
            else b'{"safe":true}\n'
        )
    assert len(fsyncs) == role_count
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []
    assert set(os.listdir("/dev/fd")) == stable_fds


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
@pytest.mark.parametrize(
    ("state", "choice"),
    tuple(
        (state, choice)
        for state in ("clean_commit", "rollback_residue", "original_absence")
        for choice in (
            preflight_cli._RecoveryChoice.PREVIOUS,
            preflight_cli._RecoveryChoice.COMMITTED,
        )
    ),
)
def test_exclusive_recovery_selects_exact_public_identity_and_payload(
    tmp_path: Path,
    state: str,
    choice: preflight_cli._RecoveryChoice,
) -> None:
    project_root = (tmp_path / state / choice.name.lower()).resolve()
    (
        destination,
        transaction_id,
        previous_identity,
        committed_identity,
    ) = _create_exclusive_selection_state(
        project_root=project_root,
        state=state,
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=choice,
        authority=authority,
    )
    fsyncs: list[str] = []

    class RecordingRecoveryOperations:
        def fsync(self, file_descriptor: int) -> None:
            fsyncs.append("fsync")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            destination_name: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            os.replace(
                source,
                destination_name,
                src_dir_fd=source_directory_fd,
                dst_dir_fd=destination_directory_fd,
            )

    stable_fds = set(os.listdir("/dev/fd"))
    result = preflight_cli._exclusive_recover(
        binding=binding,
        authority=authority,
        operations=RecordingRecoveryOperations(),
    )

    expected_identity = (
        previous_identity
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else committed_identity
    )
    expected_state = (
        preflight_cli._TerminalState.RECOVERED_PREVIOUS
        if choice is preflight_cli._RecoveryChoice.PREVIOUS
        else preflight_cli._TerminalState.RECOVERED_COMMITTED
    )
    assert result is expected_state
    assert len(fsyncs) == (2 if state == "rollback_residue" else 1)
    if expected_identity is None:
        assert not destination.exists()
    else:
        assert preflight_cli._file_identity(
            destination.stat(follow_symlinks=False)
        ) == expected_identity
        expected_payload = (
            b'{"old":true}\n'
            if choice is preflight_cli._RecoveryChoice.PREVIOUS
            else b'{"safe":true}\n'
        )
        assert destination.read_bytes() == expected_payload
    assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []
    assert set(os.listdir("/dev/fd")) == stable_fds


@pytest.mark.parametrize("invalid_choice", (True, "committed", object()))
def test_exclusive_recovery_bind_rejects_invalid_choice_before_mutation(
    tmp_path: Path,
    invalid_choice: object,
) -> None:
    project_root = (tmp_path / type(invalid_choice).__name__).resolve()
    destination, transaction_id, _, _ = _create_exclusive_selection_state(
        project_root=project_root,
        state="clean_commit",
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    before = _directory_inventory(destination.parent)
    with pytest.raises(AtomicWriteRecoveryError) as captured:
        preflight_cli._bind_exclusive_recovery(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            transaction_id=transaction_id,
            choice=invalid_choice,  # type: ignore[arg-type]
            authority=FixtureAuthority(),
        )

    assert str(captured.value) == "preflight atomic recovery failed"
    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert _directory_inventory(destination.parent) == before


@pytest.mark.parametrize("invalid_choice", (True, "committed", object()))
def test_exclusive_recovery_fabricated_choice_refuses_before_mutation(
    tmp_path: Path,
    invalid_choice: object,
) -> None:
    project_root = (tmp_path / type(invalid_choice).__name__).resolve()
    destination, transaction_id, _, _ = _create_exclusive_selection_state(
        project_root=project_root,
        state="clean_commit",
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=preflight_cli._RecoveryChoice.COMMITTED,
        authority=authority,
    )
    fabricated = replace(binding, choice=invalid_choice)
    before = _directory_inventory(destination.parent)

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        preflight_cli._exclusive_recover(
            binding=fabricated,  # type: ignore[arg-type]
            authority=authority,
        )

    assert str(captured.value) == "preflight atomic recovery failed"
    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert _directory_inventory(destination.parent) == before


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_exclusive_recovery_reaps_actor_then_removes_same_inode_roles(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    actor_ready = project_root / "actor.ready"
    actor_stop = project_root / "actor.stop"
    actor_code = (
        "import os,pathlib,sys,time; "
        "directory=pathlib.Path(sys.argv[1]); "
        "ready=pathlib.Path(sys.argv[2]); stop=pathlib.Path(sys.argv[3]); "
        "deadline=time.monotonic()+2; quarantine=None; "
        "\nwhile time.monotonic()<deadline:\n"
        " matches=list(directory.glob('.*.quarantine'));\n"
        " if matches: quarantine=matches[0]; break\n"
        " time.sleep(0.002)\n"
        "\nif quarantine is None: raise SystemExit(4)\n"
        "backup=quarantine.with_name(quarantine.name[:-10]+'bak'); "
        "os.link(quarantine, backup); ready.write_text('ready'); "
        "\nwhile not stop.exists(): time.sleep(0.002)\n"
    )
    actor = subprocess.Popen(
        (
            sys.executable,
            "-c",
            actor_code,
            str(project_root / "artifacts/preflight"),
            str(actor_ready),
            str(actor_stop),
        ),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        destination = _create_same_inode_quarantine_state(
            project_root=project_root,
            monkeypatch=monkeypatch,
            actor=actor,
            actor_ready=actor_ready,
        )
        actor_stop.write_text("stop", encoding="utf-8")
        actor.communicate(timeout=1.0)
        assert actor.returncode == 0

        class ReapedFixtureAuthority(preflight_cli._QuiescenceAuthority):
            def assert_quiesced(self) -> None:
                assert actor.poll() is not None

        authority = ReapedFixtureAuthority()
        quarantine = next(destination.parent.glob("*.quarantine"))
        transaction_id = _transaction_id_from_role(quarantine)
        binding = preflight_cli._bind_exclusive_recovery(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            transaction_id=transaction_id,
            choice=preflight_cli._RecoveryChoice.COMMITTED,
            authority=authority,
        )
        timeline: list[str] = []

        class TimelineOperations:
            def fsync(self, file_descriptor: int) -> None:
                timeline.append("fsync")
                os.fsync(file_descriptor)

            def replace(self, *args: object, **kwargs: object) -> None:
                del args, kwargs
                raise AssertionError("exclusive recovery cannot replace public state")

        original_unlink = preflight_cli.os.unlink

        def recording_unlink(path: str | bytes, *, dir_fd: int | None = None) -> None:
            timeline.append(f"unlink:{os.fsdecode(path).rsplit('.', maxsplit=1)[-1]}")
            original_unlink(path, dir_fd=dir_fd)

        monkeypatch.setattr(preflight_cli.os, "unlink", recording_unlink)
        stable_fds = set(os.listdir("/dev/fd"))
        recovered = preflight_cli._exclusive_recover(
            binding=binding,
            authority=authority,
            operations=TimelineOperations(),
        )

        assert recovered is preflight_cli._TerminalState.RECOVERED_COMMITTED
        assert timeline == ["unlink:bak", "fsync", "unlink:quarantine", "fsync"]
        assert destination.read_text(encoding="utf-8") == '{"safe":true}\n'
        assert list(destination.parent.glob(f".*.{transaction_id}.*")) == []
        assert set(os.listdir("/dev/fd")) == stable_fds
    finally:
        if actor.poll() is None:
            actor_stop.write_text("stop", encoding="utf-8")
            actor.communicate(timeout=1.0)


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_exclusive_recovery_rejects_boolean_or_inferred_quiescence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = _create_same_inode_quarantine_state(
        project_root=project_root,
        monkeypatch=monkeypatch,
    )
    quarantine = next(destination.parent.glob("*.quarantine"))
    transaction_id = _transaction_id_from_role(quarantine)
    before = _directory_inventory(destination.parent)

    for inferred in (True, object()):
        with pytest.raises(AtomicWriteRecoveryError):
            preflight_cli._bind_exclusive_recovery(
                project_root=project_root,
                destination="artifacts/preflight/local.json",
                transaction_id=transaction_id,
                choice=preflight_cli._RecoveryChoice.COMMITTED,
                authority=inferred,
            )
        assert _directory_inventory(destination.parent) == before


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory FD contract")
def test_exclusive_recovery_rechecks_full_ancestor_chain_before_transition(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = (tmp_path / "ancestor-chain").resolve()
    destination, transaction_id, _, _ = _create_exclusive_selection_state(
        project_root=project_root,
        state="clean_commit",
    )

    def tree_inventory() -> tuple[tuple[str, int, int, bytes | None], ...]:
        return tuple(
            sorted(
                (
                    str(path.relative_to(project_root)),
                    path.lstat().st_mode,
                    path.lstat().st_ino,
                    path.read_bytes() if path.is_file() else None,
                )
                for path in project_root.rglob("*")
            )
        )

    class AncestorReplacingAuthority(preflight_cli._QuiescenceAuthority):
        def __init__(self) -> None:
            self.armed = False
            self.recovery_checks = 0
            self.inventory_after_mutation: tuple[
                tuple[str, int, int, bytes | None], ...
            ] | None = None

        def assert_quiesced(self) -> None:
            if not self.armed:
                return
            self.recovery_checks += 1
            if self.recovery_checks != 2:
                return
            artifacts = project_root / "artifacts"
            detached = project_root / "detached-original-artifacts"
            artifacts.rename(detached)
            artifacts.mkdir()
            (detached / "preflight").rename(artifacts / "preflight")
            self.inventory_after_mutation = tree_inventory()

    authority = AncestorReplacingAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=preflight_cli._RecoveryChoice.COMMITTED,
        authority=authority,
    )
    original_parent_identity = preflight_cli._file_identity(
        destination.parent.stat(follow_symlinks=False)
    )
    unlink_attempts: list[str] = []
    fsyncs: list[str] = []

    def forbidden_unlink(
        path: str | bytes,
        *,
        dir_fd: int | None = None,
    ) -> None:
        del dir_fd
        unlink_attempts.append(os.fsdecode(path))
        raise AssertionError("ancestor drift must stop before unlink")

    class RecordingOperations:
        def fsync(self, file_descriptor: int) -> None:
            del file_descriptor
            fsyncs.append("fsync")

        def replace(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            raise AssertionError("ancestor drift must stop before replace")

    monkeypatch.setattr(preflight_cli.os, "unlink", forbidden_unlink)
    authority.armed = True
    with pytest.raises(AtomicWriteRecoveryError) as error:
        preflight_cli._exclusive_recover(
            binding=binding,
            authority=authority,
            operations=RecordingOperations(),
        )

    assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert authority.inventory_after_mutation is not None
    assert preflight_cli._file_identity(
        destination.parent.stat(follow_symlinks=False)
    ) == original_parent_identity
    assert unlink_attempts == []
    assert fsyncs == []
    assert tree_inventory() == authority.inventory_after_mutation


@pytest.mark.parametrize(
    "fabrication",
    (
        "absolute-destination",
        "parent-destination",
        "normalized-escape-destination",
        "wrong-project-root",
        "wrong-destination-key",
        "invalid-transaction-id",
        "wrong-role-name",
        "boolean-binding",
        "object-binding",
        "string-binding",
        "direct-dataclass",
    ),
)
def test_exclusive_recovery_rejects_fabricated_binding_before_namespace_access(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fabrication: str,
) -> None:
    project_root = (tmp_path / fabrication / "project").resolve()
    destination, transaction_id, _, _ = _create_exclusive_selection_state(
        project_root=project_root,
        state="clean_commit",
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=preflight_cli._RecoveryChoice.COMMITTED,
        authority=authority,
    )
    fabricated: object
    if fabrication == "absolute-destination":
        fabricated = replace(
            binding,
            relative_destination=project_root.parent / "escape.json",
        )
    elif fabrication == "parent-destination":
        fabricated = replace(
            binding,
            relative_destination=Path("../escape.json"),
        )
    elif fabrication == "normalized-escape-destination":
        fabricated = replace(
            binding,
            relative_destination=Path("artifacts/../escape.json"),
        )
    elif fabrication == "wrong-project-root":
        fabricated = replace(binding, project_root=project_root.parent)
    elif fabrication == "wrong-destination-key":
        fabricated = replace(binding, destination_key="0" * 16)
    elif fabrication == "invalid-transaction-id":
        fabricated = replace(binding, transaction_id="A" * 24)
    elif fabrication == "wrong-role-name":
        fabricated = replace(
            binding,
            roles=(replace(binding.roles[0], name=".fabricated.quarantine"),),
        )
    elif fabrication == "boolean-binding":
        fabricated = True
    elif fabrication == "object-binding":
        fabricated = object()
    elif fabrication == "string-binding":
        fabricated = "binding"
    else:
        fabricated = preflight_cli._ExclusiveRecoveryBinding(
            project_root=binding.project_root,
            relative_destination=binding.relative_destination,
            transaction_id=binding.transaction_id,
            destination_key=binding.destination_key,
            parent_identity=binding.parent_identity,
            ancestor_identities=binding.ancestor_identities,
            public_identity=binding.public_identity,
            roles=binding.roles,
            choice=binding.choice,
        )

    before = _directory_inventory(destination.parent)
    namespace_calls: list[str] = []

    def forbid_namespace(name: str) -> object:
        def forbidden(*args: object, **kwargs: object) -> object:
            del args, kwargs
            namespace_calls.append(name)
            raise AssertionError(f"fabricated binding reached os.{name}")

        return forbidden

    with monkeypatch.context() as context:
        for syscall_name in (
            "open",
            "stat",
            "listdir",
            "link",
            "replace",
            "unlink",
            "mkdir",
        ):
            context.setattr(
                preflight_cli.os,
                syscall_name,
                forbid_namespace(syscall_name),
            )

        with pytest.raises(AtomicWriteRecoveryError) as error:
            preflight_cli._exclusive_recover(
                binding=fabricated,  # type: ignore[arg-type]
                authority=authority,
            )

    assert str(error.value) == "preflight atomic recovery failed"
    assert error.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert namespace_calls == []
    assert _directory_inventory(destination.parent) == before


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
@pytest.mark.parametrize("mutation", ("identity", "type", "relationship"))
def test_exclusive_recovery_binding_mutation_refuses_without_namespace_change(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mutation: str,
) -> None:
    project_root = (tmp_path / mutation).resolve()
    destination = _create_same_inode_quarantine_state(
        project_root=project_root,
        monkeypatch=monkeypatch,
    )

    class FixtureAuthority(preflight_cli._QuiescenceAuthority):
        def assert_quiesced(self) -> None:
            return None

    authority = FixtureAuthority()
    quarantine = next(destination.parent.glob("*.quarantine"))
    backup = next(destination.parent.glob("*.bak"))
    transaction_id = _transaction_id_from_role(quarantine)
    binding = preflight_cli._bind_exclusive_recovery(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        transaction_id=transaction_id,
        choice=preflight_cli._RecoveryChoice.COMMITTED,
        authority=authority,
    )

    if mutation == "identity":
        replacement = destination.parent / ".replacement"
        replacement.write_text("unknown", encoding="utf-8")
        replacement.replace(quarantine)
    elif mutation == "type":
        quarantine.unlink()
        quarantine.symlink_to(destination)
    else:
        backup.unlink()
        backup.write_bytes(quarantine.read_bytes())
    before = _directory_inventory(destination.parent)

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        preflight_cli._exclusive_recover(
            binding=binding,
            authority=authority,
        )

    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    assert _directory_inventory(destination.parent) == before


def test_public_cli_never_calls_exclusive_recovery_and_quiescence_is_not_evaluated(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination_key = preflight_cli._destination_key(
        Path("artifacts/preflight/local.json")
    )
    unresolved = destination.parent / f".{destination_key}.{'a' * 24}.quarantine"
    unresolved.write_text("evidence", encoding="utf-8")

    def forbidden_recovery(*args: object, **kwargs: object) -> None:
        del args, kwargs
        raise AssertionError("public CLI invoked private recovery")

    monkeypatch.setattr(
        preflight_cli,
        "_exclusive_recover",
        forbidden_recovery,
        raising=False,
    )
    assert _run_cli(
        ["--scope", "local", "--output", "artifacts/preflight/local.json"],
        project_root=project_root,
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.READY)
        ),
        writer=_atomic_write,
    ) == 3
    assert preflight_cli._PRODUCTION_QUIESCENCE_STATUS == "NOT_EVALUATED"
    assert "_exclusive_recover" not in inspect.getsource(preflight_cli._run_cli)
    assert inspect.getdoc(preflight_cli._QuiescenceAuthority) == (
        "Caller claim only; this module does not establish or infer quiescence."
    )


@pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"},
    reason="platform has no supported no-replace rename API",
)
def test_no_replace_rename_uses_supported_platform_atomic_boundary(
    tmp_path: Path,
) -> None:
    directory_fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    source = tmp_path / "source"
    target = tmp_path / "target"
    source.write_bytes(b"source")
    target.write_bytes(b"target")
    source_metadata = source.stat(follow_symlinks=False)
    target_metadata = target.stat(follow_symlinks=False)
    try:
        with pytest.raises(FileExistsError) as captured:
            preflight_cli._rename_no_replace(
                directory_fd,
                source.name,
                directory_fd,
                target.name,
            )
        assert captured.value.errno == errno.EEXIST
        assert source.read_bytes() == b"source"
        assert target.read_bytes() == b"target"
        assert source.stat(follow_symlinks=False).st_ino == source_metadata.st_ino
        assert target.stat(follow_symlinks=False).st_ino == target_metadata.st_ino

        target.unlink()
        preflight_cli._rename_no_replace(
            directory_fd,
            source.name,
            directory_fd,
            target.name,
        )
    finally:
        os.close(directory_fd)

    assert not source.exists()
    assert target.read_bytes() == b"source"
    assert target.stat(follow_symlinks=False).st_ino == source_metadata.st_ino


def test_no_replace_rename_fails_closed_when_platform_api_is_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory_fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    source = tmp_path / "source"
    target = tmp_path / "target"
    source.write_bytes(b"source")
    monkeypatch.setattr(preflight_cli.sys, "platform", "unsupported-no-replace")
    try:
        with pytest.raises(OSError) as captured:
            preflight_cli._rename_no_replace(
                directory_fd,
                source.name,
                directory_fd,
                target.name,
            )
    finally:
        os.close(directory_fd)

    assert captured.value.errno == errno.ENOTSUP
    assert source.read_bytes() == b"source"
    assert not target.exists()


def test_atomic_recovery_move_side_effect_then_error_quarantines_without_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    previous_metadata = destination.stat(follow_symlinks=False)
    previous_identity = (previous_metadata.st_dev, previous_metadata.st_ino)
    timeline: list[str] = []
    side_effect_raised = False
    original_no_replace = preflight_cli._rename_no_replace

    class TimelineOperations(RecordingAtomicOperations):
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            super().fsync(file_descriptor)

    def move_then_raise(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        nonlocal side_effect_raised
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if target.endswith(".recovery") and not side_effect_raised:
            side_effect_raised = True
            timeline.append("recovery-move-side-effect")
            raise OSError("recovery move reported error")

    monkeypatch.setattr(preflight_cli, "_rename_no_replace", move_then_raise)
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )
    operations = TimelineOperations()

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert side_effect_raised
    assert captured.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    assert isinstance(captured.value.__cause__, OSError)
    assert str(captured.value.__cause__) == "recovery move reported error"
    assert not destination.exists()
    mutation_index = timeline.index("recovery-move-side-effect")
    assert timeline[mutation_index + 1 :] == ["fsync"]
    assert list(destination.parent.glob("*.tmp")) == []
    backups = list(destination.parent.glob("*.bak"))
    recoveries = list(destination.parent.glob("*.recovery"))
    assert len(backups) == 1
    assert len(recoveries) == 1
    assert backups[0].stat().st_ino == previous_identity[1]
    assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    assert recoveries[0].read_text(encoding="utf-8") == '{"safe":true}\n'
    assert list(destination.parent.glob("*.quarantine")) == []


def test_atomic_recovery_link_side_effect_then_error_quarantines_without_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    previous_metadata = destination.stat(follow_symlinks=False)
    previous_identity = (previous_metadata.st_dev, previous_metadata.st_ino)
    timeline: list[str] = []
    side_effect_raised = False
    original_link = os.link

    class TimelineOperations(RecordingAtomicOperations):
        def fsync(self, file_descriptor: int) -> None:
            timeline.append("fsync")
            super().fsync(file_descriptor)

    def link_then_raise(
        source: str | bytes,
        target: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
        follow_symlinks: bool = True,
    ) -> None:
        nonlocal side_effect_raised
        original_link(
            source,
            target,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
            follow_symlinks=follow_symlinks,
        )
        if (
            isinstance(source, str)
            and source.endswith(".bak")
            and target == destination.name
            and not side_effect_raised
        ):
            side_effect_raised = True
            timeline.append("recovery-link-side-effect")
            raise OSError("recovery link reported error")

    monkeypatch.setattr(preflight_cli.os, "link", link_then_raise)
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )
    operations = TimelineOperations()

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert side_effect_raised
    assert captured.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    assert isinstance(captured.value.__cause__, OSError)
    assert str(captured.value.__cause__) == "recovery link reported error"
    observed_destination = destination.stat(follow_symlinks=False)
    assert (observed_destination.st_dev, observed_destination.st_ino) == (
        previous_identity
    )
    assert destination.read_text(encoding="utf-8") == '{"old":true}\n'
    mutation_index = timeline.index("recovery-link-side-effect")
    assert timeline[mutation_index + 1 :] == ["fsync"]
    assert list(destination.parent.glob("*.tmp")) == []
    backups = list(destination.parent.glob("*.bak"))
    recoveries = list(destination.parent.glob("*.recovery"))
    assert len(backups) == 1
    assert len(recoveries) == 1
    assert backups[0].stat().st_ino == previous_identity[1]
    assert recoveries[0].read_text(encoding="utf-8") == '{"safe":true}\n'
    assert list(destination.parent.glob("*.quarantine")) == []


@pytest.mark.parametrize("destination_exists", (True, False))
def test_atomic_write_recovery_move_aside_preserves_late_concurrent_leaf(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    destination_exists: bool,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    if destination_exists:
        destination.write_text('{"old":true}\n', encoding="utf-8")

    concurrent_payload = b'{"late-concurrent":true}\n'
    concurrent_identity: tuple[int, int] | None = None
    injected = False
    original_no_replace = preflight_cli._rename_no_replace

    def install_concurrent_leaf(directory_fd: int) -> None:
        nonlocal concurrent_identity, injected
        if injected:
            return
        concurrent_name = ".late-concurrent"
        concurrent_fd = os.open(
            concurrent_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory_fd,
        )
        try:
            os.write(concurrent_fd, concurrent_payload)
            os.fsync(concurrent_fd)
            metadata = os.fstat(concurrent_fd)
            concurrent_identity = (metadata.st_dev, metadata.st_ino)
        finally:
            os.close(concurrent_fd)
        os.replace(
            concurrent_name,
            destination.name,
            src_dir_fd=directory_fd,
            dst_dir_fd=directory_fd,
        )
        injected = True

    def move_then_install_concurrent(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if (
            source == destination.name
            and target.endswith(".recovery")
        ):
            install_concurrent_leaf(target_directory_fd)

    monkeypatch.setattr(
        preflight_cli,
        "_rename_no_replace",
        move_then_install_concurrent,
    )
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )
    operations = RecordingAtomicOperations()

    with pytest.raises(OSError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert injected
    assert captured.value.state is preflight_cli._TerminalState.CONFLICT_PRESERVED
    destination_metadata = destination.stat(follow_symlinks=False)
    assert destination.read_bytes() == concurrent_payload
    assert (destination_metadata.st_dev, destination_metadata.st_ino) == (
        concurrent_identity
    )
    assert type(captured.value) is AtomicWriteRecoveryError
    recovery_files = list(destination.parent.glob("*.recovery"))
    assert len(recovery_files) == 1
    assert recovery_files[0].read_text(encoding="utf-8") == '{"safe":true}\n'
    backups = list(destination.parent.glob("*.bak"))
    if destination_exists:
        assert len(backups) == 1
        assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    else:
        assert backups == []
    assert list(destination.parent.glob("*.tmp")) == []


def test_atomic_write_reports_recovery_failure_explicitly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations()
    original_link = os.link

    def fail_recovery_link(
        source: str | bytes,
        target: str | bytes,
        *,
        src_dir_fd: int | None = None,
        dst_dir_fd: int | None = None,
        follow_symlinks: bool = True,
    ) -> None:
        if (
            isinstance(source, str)
            and source.endswith(".bak")
            and target == destination.name
        ):
            raise OSError("recovery link failed")
        original_link(
            source,
            target,
            src_dir_fd=src_dir_fd,
            dst_dir_fd=dst_dir_fd,
            follow_symlinks=follow_symlinks,
        )

    monkeypatch.setattr(preflight_cli.os, "link", fail_recovery_link)
    monkeypatch.setattr(
        preflight_cli,
        "_block_cli_interrupts",
        lambda: (_ for _ in ()).throw(OSError("commit arbitration failed")),
    )

    with pytest.raises(Exception) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert type(captured.value).__name__ == "AtomicWriteRecoveryError"
    assert captured.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    assert isinstance(captured.value.__cause__, OSError)
    assert str(captured.value.__cause__) == "recovery link failed"
    assert not destination.exists()
    backups = list(destination.parent.glob("*.bak"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    recovery_files = list(destination.parent.glob("*.recovery"))
    assert len(recovery_files) == 1
    assert recovery_files[0].read_text(encoding="utf-8") == '{"safe":true}\n'
    assert list(destination.parent.glob("*.tmp")) == []


def test_atomic_write_cleanup_is_failure_independent_and_namespace_durable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")

    original_open = os.open
    original_close = os.close
    original_unlink = os.unlink
    original_no_replace = preflight_cli._rename_no_replace
    directory_fds: list[int] = []
    close_attempts: list[int] = []
    timeline: list[str] = []
    first_cleanup_error_raised = False
    first_close_error_raised = False
    cleanup_started = False
    concurrent_backup_identity: tuple[int, int] | None = None

    def recording_open(
        path: str | bytes,
        flags: int,
        mode: int = 0o777,
        *,
        dir_fd: int | None = None,
    ) -> int:
        descriptor = original_open(path, flags, mode, dir_fd=dir_fd)
        if flags & os.O_DIRECTORY:
            directory_fds.append(descriptor)
        return descriptor

    def failing_close(descriptor: int) -> None:
        nonlocal first_close_error_raised
        if descriptor in directory_fds:
            close_attempts.append(descriptor)
        original_close(descriptor)
        if descriptor in directory_fds and not first_close_error_raised:
            first_close_error_raised = True
            raise OSError("later close error")

    def install_concurrent_backup(name: str, directory_fd: int) -> None:
        nonlocal concurrent_backup_identity
        if concurrent_backup_identity is not None:
            return
        candidate = ".cleanup-concurrent"
        descriptor = original_open(
            candidate,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory_fd,
        )
        try:
            os.write(descriptor, b'{"cleanup-concurrent":true}\n')
            os.fsync(descriptor)
            metadata = os.fstat(descriptor)
            concurrent_backup_identity = (metadata.st_dev, metadata.st_ino)
        finally:
            original_close(descriptor)
        os.replace(
            candidate,
            name,
            src_dir_fd=directory_fd,
            dst_dir_fd=directory_fd,
        )

    def cleanup_unlink(
        path: str | bytes,
        *,
        dir_fd: int | None = None,
    ) -> None:
        nonlocal cleanup_started, first_cleanup_error_raised
        name = os.fsdecode(path)
        if dir_fd is not None and name.endswith(".bak"):
            install_concurrent_backup(name, dir_fd)
        if name.endswith((".tmp", ".bak", ".recovery", ".quarantine")):
            cleanup_started = True
            timeline.append(f"unlink:{name.rsplit('.', maxsplit=1)[-1]}")
        original_unlink(path, dir_fd=dir_fd)
        if (
            name.endswith((".tmp", ".cleanup"))
            and not first_cleanup_error_raised
        ):
            first_cleanup_error_raised = True
            raise OSError("first cleanup error")

    def cleanup_move(
        source_directory_fd: int,
        source: str,
        target_directory_fd: int,
        target: str,
    ) -> None:
        nonlocal cleanup_started
        original_no_replace(
            source_directory_fd,
            source,
            target_directory_fd,
            target,
        )
        if target.endswith(".quarantine"):
            cleanup_started = True
            timeline.append(
                f"rename:{source.rsplit('.', maxsplit=1)[-1]}"
            )
        if (
            source.endswith(".tmp")
            and target.endswith(".quarantine")
        ):
            install_concurrent_backup(target, target_directory_fd)

    class CleanupOperations:
        def fsync(self, file_descriptor: int) -> None:
            if file_descriptor in directory_fds:
                timeline.append(
                    "cleanup-fsync:directory"
                    if cleanup_started
                    else "fsync:directory"
                )
            else:
                timeline.append("fsync:file")
            os.fsync(file_descriptor)

        def replace(
            self,
            source: str,
            target: str,
            *,
            source_directory_fd: int,
            destination_directory_fd: int,
        ) -> None:
            del source, target, source_directory_fd, destination_directory_fd
            raise OSError("replace failed")

    monkeypatch.setattr(preflight_cli.os, "open", recording_open)
    monkeypatch.setattr(preflight_cli.os, "close", failing_close)
    monkeypatch.setattr(preflight_cli.os, "unlink", cleanup_unlink)
    monkeypatch.setattr(preflight_cli, "_rename_no_replace", cleanup_move)

    try:
        with pytest.raises(OSError) as captured:
            _atomic_write(
                project_root=project_root,
                destination="artifacts/preflight/local.json",
                payload='{"safe":true}\n',
                operations=CleanupOperations(),
            )
    finally:
        for descriptor in directory_fds:
            try:
                original_close(descriptor)
            except OSError:
                pass

    backups = list(destination.parent.glob("*.bak"))
    quarantines = list(destination.parent.glob("*.quarantine"))
    observed = {
        "error": str(captured.value),
        "state": captured.value.state,
        "all_close_attempted": set(directory_fds) <= set(close_attempts),
        "cleanup_directory_fsync": "cleanup-fsync:directory" in timeline,
        "online_unlink": any(event.startswith("unlink:") for event in timeline),
        "owned_temp_residue": len(list(destination.parent.glob("*.tmp"))),
        "owned_recovery_residue": len(
            list(destination.parent.glob("*.recovery"))
        ),
        "owned_cleanup_residue": len(list(destination.parent.glob("*.cleanup"))),
        "backup_preserved": (
            len(backups) == 1
            and backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
        ),
        "concurrent_quarantine_preserved": (
            len(quarantines) == 1
            and concurrent_backup_identity is not None
            and (
                quarantines[0].stat(follow_symlinks=False).st_dev,
                quarantines[0].stat(follow_symlinks=False).st_ino,
            )
            == concurrent_backup_identity
        ),
    }
    assert observed == {
        "error": "preflight atomic recovery failed",
        "state": preflight_cli._TerminalState.CONFLICT_PRESERVED,
        "all_close_attempted": True,
        "cleanup_directory_fsync": True,
        "online_unlink": False,
        "owned_temp_residue": 0,
        "owned_recovery_residue": 0,
        "owned_cleanup_residue": 0,
        "backup_preserved": True,
        "concurrent_quarantine_preserved": True,
    }


def test_atomic_write_existing_destination_publishes_new_and_quarantines_old(
    tmp_path: Path,
) -> None:
    project_root = tmp_path.resolve()
    (project_root / "artifacts/preflight").mkdir(parents=True)
    destination = _resolve_output_path(
        project_root=project_root,
        output=Path("artifacts/preflight/local.json"),
    )
    destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations()

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert captured.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    assert str(captured.value) == "preflight atomic recovery failed"
    assert destination.read_text(encoding="utf-8") == '{"safe":true}\n'
    quarantines = list(destination.parent.glob("*.quarantine"))
    assert len(quarantines) == 1
    assert quarantines[0].read_text(encoding="utf-8") == '{"old":true}\n'
    assert list(destination.parent.glob("*.tmp")) == []
    assert list(destination.parent.glob("*.bak")) == []
    assert list(destination.parent.glob("*.recovery")) == []
    assert operations.events == [
        "fsync",
        "fsync",
        "fsync",
        "replace",
        "fsync",
        "fsync",
    ]


def test_atomic_write_absent_destination_commits_with_zero_roles(tmp_path: Path) -> None:
    project_root = tmp_path.resolve()
    (project_root / "artifacts/preflight").mkdir(parents=True)
    destination = _resolve_output_path(
        project_root=project_root,
        output=Path("artifacts/preflight/local.json"),
    )
    operations = RecordingAtomicOperations()

    _atomic_write(
        project_root=project_root,
        destination="artifacts/preflight/local.json",
        payload='{"safe":true}\n',
        operations=operations,
    )

    assert destination.read_text(encoding="utf-8") == '{"safe":true}\n'
    assert [path.name for path in destination.parent.iterdir()] == ["local.json"]
    assert operations.events == ["fsync", "fsync", "replace", "fsync"]


def test_atomic_write_replace_failure_preserves_old_and_quarantines_new(
    tmp_path: Path,
) -> None:
    project_root = tmp_path.resolve()
    (project_root / "artifacts/preflight").mkdir(parents=True)
    destination = _resolve_output_path(
        project_root=project_root,
        output=Path("artifacts/preflight/local.json"),
    )
    destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = RecordingAtomicOperations(fail_replace=True)

    with pytest.raises(AtomicWriteRecoveryError) as captured:
        _atomic_write(
            project_root=project_root,
            destination="artifacts/preflight/local.json",
            payload='{"safe":true}\n',
            operations=operations,
        )

    assert captured.value.state is preflight_cli._TerminalState.QUARANTINED_SYNCED
    assert str(captured.value) == "preflight atomic recovery failed"
    assert isinstance(captured.value.__cause__, OSError)
    assert str(captured.value.__cause__) == "replace failed"
    assert destination.read_text(encoding="utf-8") == '{"old":true}\n'
    backups = list(destination.parent.glob("*.bak"))
    quarantines = list(destination.parent.glob("*.quarantine"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    assert len(quarantines) == 1
    assert quarantines[0].read_text(encoding="utf-8") == '{"safe":true}\n'
    assert list(destination.parent.glob("*.tmp")) == []
    assert list(destination.parent.glob("*.recovery")) == []
    assert operations.events == [
        "fsync",
        "fsync",
        "fsync",
        "replace",
        "fsync",
    ]


def test_cli_keyboard_interrupt_after_replace_preserves_durability_evidence(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    class KeyboardInterruptAfterReplace(RecordingAtomicOperations):
        def __init__(self) -> None:
            super().__init__()
            self.interrupted = False

        def fsync(self, file_descriptor: int) -> None:
            if self._replace_count > 0 and not self.interrupted:
                self.interrupted = True
                raise KeyboardInterrupt("password=must-not-leak")
            super().fsync(file_descriptor)

    project_root = tmp_path.resolve()
    destination = project_root / "artifacts/preflight/local.json"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    operations = KeyboardInterruptAfterReplace()

    def writer(**kwargs: object) -> None:
        _atomic_write(operations=operations, **kwargs)  # type: ignore[arg-type]

    assert _run_cli(
        ["--scope", "local", "--output", "artifacts/preflight/local.json"],
        project_root=project_root,
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.READY)
        ),
        writer=writer,
    ) == 3

    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "preflight_internal_error\n"
    assert "must-not-leak" not in captured.err
    assert destination.read_text(encoding="utf-8") == _serialize_report(
        _report_with_local_status(PreflightStatus.READY)
    )
    assert list(destination.parent.glob("*.tmp")) == []
    backups = list(destination.parent.glob("*.bak"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
    assert list(destination.parent.glob("*.recovery")) == []
    assert list(destination.parent.glob("*.quarantine")) == []


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
@pytest.mark.parametrize(
    ("signal_window", "destination_exists"),
    (
        ("pre_replace", True),
        ("backup", True),
        ("replace", True),
        ("fsync", True),
        ("fsync", False),
        ("arbitration", True),
        ("precommit_quarantine", True),
        ("postcommit_quarantine", True),
    ),
)
def test_public_cli_sigterm_during_atomic_window_is_fail_closed(
    tmp_path: Path,
    signal_window: str,
    destination_exists: bool,
) -> None:
    project_root = Path(__file__).resolve().parents[3]
    fixture_root = tmp_path / signal_window
    destination = fixture_root / "artifacts/preflight/local.json"
    marker = fixture_root / "window.ready"
    gate = fixture_root / "window.release"
    replacement_observed = fixture_root / "replacement.observed"
    backup_observed = fixture_root / "backup.observed"
    destination.parent.mkdir(parents=True)
    if destination_exists:
        destination.write_text('{"old":true}\n', encoding="utf-8")
    fixture_module = _write_worker_fixture(
        tmp_path,
        f"atomic_signal_{signal_window}",
        "import os, pathlib, time\n"
        "import scripts.project_preflight as preflight\n"
        "from app.operations.preflight import (\n"
        "    PreflightReport, PreflightStatus,\n"
        ")\n"
        f"root=pathlib.Path({str(fixture_root)!r})\n"
        f"marker=pathlib.Path({str(marker)!r})\n"
        f"gate=pathlib.Path({str(gate)!r})\n"
        f"replacement_observed=pathlib.Path({str(replacement_observed)!r})\n"
        f"backup_observed=pathlib.Path({str(backup_observed)!r})\n"
        f"target={signal_window!r}\n"
        f"destination_exists={destination_exists!r}\n"
        "class Supervisor:\n"
        "    def collect(self, *, project_root):\n"
        "        del project_root\n"
        "        return PreflightReport(\n"
        "            schema_version='project-preflight-v1',\n"
        f"            commit_sha={BASELINE_SHA!r}, checks=(),\n"
        "            local_status=PreflightStatus.READY,\n"
        "            integration_status=PreflightStatus.UNAVAILABLE,\n"
        "            live_status=PreflightStatus.UNAVAILABLE)\n"
        "class Operations:\n"
        "    def __init__(self):\n"
        "        self.fsync_count=0\n"
        "        self.replace_count=0\n"
        "    def pause(self):\n"
        "        marker.write_text('ready')\n"
        "        while not gate.exists():\n"
        "            time.sleep(0.005)\n"
        "    def fsync(self, fd):\n"
        "        self.fsync_count += 1\n"
        "        os.fsync(fd)\n"
        "        expected={'pre_replace': 1,\n"
        "                  'fsync': 4 if destination_exists else 3}\n"
        "        if expected.get(target) == self.fsync_count:\n"
        "            self.pause()\n"
        "    def replace(self, source, destination, *,\n"
        "                source_directory_fd, destination_directory_fd):\n"
        "        self.replace_count += 1\n"
        "        replacement_observed.write_text(str(self.replace_count))\n"
        "        if target == 'precommit_quarantine':\n"
        "            raise OSError('enter precommit quarantine')\n"
        "        os.replace(source, destination,\n"
        "                   src_dir_fd=source_directory_fd,\n"
        "                   dst_dir_fd=destination_directory_fd)\n"
        "        if target == 'replace' and self.replace_count == 1:\n"
        "            self.pause()\n"
        "operations=Operations()\n"
        "original_link=preflight.os.link\n"
        "def link(*args, **kwargs):\n"
        "    backup_observed.write_text('linked')\n"
        "    result=original_link(*args, **kwargs)\n"
        "    if target == 'backup' and not marker.exists():\n"
        "        operations.pause()\n"
        "    return result\n"
        "preflight.os.link=link\n"
        "original_block=preflight._block_cli_interrupts\n"
        "def block_at_arbitration():\n"
        "    if target == 'arbitration' and not marker.exists():\n"
        "        operations.pause()\n"
        "    return original_block()\n"
        "preflight._block_cli_interrupts=block_at_arbitration\n"
        "original_rename=preflight._rename_no_replace\n"
        "def rename(source_fd, source, target_fd, target_name):\n"
        "    if (target == 'precommit_quarantine' and not marker.exists()\n"
        "            and str(source).endswith('.tmp')\n"
        "            and str(target_name).endswith('.quarantine')):\n"
        "        operations.pause()\n"
        "    if (target == 'postcommit_quarantine' and not marker.exists()\n"
        "            and str(source).endswith('.bak')\n"
        "            and str(target_name).endswith('.quarantine')):\n"
        "        operations.pause()\n"
        "    original_rename(source_fd, source, target_fd, target_name)\n"
        "preflight._rename_no_replace=rename\n"
        "def writer(**kwargs):\n"
        "    preflight._atomic_write(operations=operations, **kwargs)\n"
        "raise SystemExit(preflight._run_cli(\n"
        "    ['--scope', 'local', '--output',\n"
        "     'artifacts/preflight/local.json'],\n"
        "    project_root=root, supervisor=Supervisor(), writer=writer))\n",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(project_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )
    process = subprocess.Popen(
        [sys.executable, "-m", fixture_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        _wait_for_path(marker, 1.0)
        os.kill(process.pid, signal.SIGTERM)
        gate.write_text("release", encoding="utf-8")
        stdout, stderr = process.communicate(timeout=1.0)

        assert process.returncode == 3
        assert stdout == b""
        assert stderr == b"preflight_internal_error\n"
        if signal_window == "postcommit_quarantine":
            observed_payload = destination.read_text(encoding="utf-8")
            assert '"schema_version":"project-preflight-v1"' in observed_payload
            assert '"local_status":"ready"' in observed_payload
        elif destination_exists:
            assert destination.read_text(encoding="utf-8") == '{"old":true}\n'
        else:
            assert not destination.exists()
        if signal_window == "pre_replace":
            assert not replacement_observed.exists()
            assert not backup_observed.exists()
        expected_roles = {
            "pre_replace": {"tmp"},
            "backup": {"tmp", "bak"},
            "replace": {"bak", "recovery"},
            "fsync": {"bak", "recovery"} if destination_exists else {"recovery"},
            "arbitration": {"bak", "recovery"},
            "precommit_quarantine": {"bak", "quarantine"},
            "postcommit_quarantine": {"quarantine"},
        }[signal_window]
        roles = {
            suffix: list(destination.parent.glob(f"*.{suffix}"))
            for suffix in ("tmp", "bak", "recovery", "quarantine")
        }
        assert {suffix for suffix, paths in roles.items() if paths} == expected_roles
        assert all(len(paths) <= 1 for paths in roles.values())
        role_paths = [path for paths in roles.values() for path in paths]
        assert len(role_paths) <= 4
        assert len({_transaction_id_from_role(path) for path in role_paths}) == 1
        destination_key = preflight_cli._destination_key(
            Path("artifacts/preflight/local.json")
        )
        assert all(path.name.startswith(f".{destination_key}.") for path in role_paths)
        assert list(destination.parent.glob("*.cleanup")) == []
        for path in roles["tmp"] + roles["recovery"]:
            payload = path.read_text(encoding="utf-8")
            assert '"schema_version":"project-preflight-v1"' in payload
            assert '"local_status":"ready"' in payload
        for path in roles["bak"]:
            assert path.read_text(encoding="utf-8") == '{"old":true}\n'
        for path in roles["quarantine"]:
            if signal_window == "postcommit_quarantine":
                assert path.read_text(encoding="utf-8") == '{"old":true}\n'
            else:
                payload = path.read_text(encoding="utf-8")
                assert '"schema_version":"project-preflight-v1"' in payload
                assert '"local_status":"ready"' in payload
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=0.5)


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
def test_public_cli_signal_at_final_quarantine_entry_retains_canonical_evidence(
    tmp_path: Path,
) -> None:
    project_root = Path(__file__).resolve().parents[3]
    fixture_root = tmp_path / "quarantine-mask-entry"
    destination = fixture_root / "artifacts/preflight/local.json"
    marker = fixture_root / "quarantine-mask-entry.ready"
    gate = fixture_root / "quarantine-mask-entry.release"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    fixture_module = _write_worker_fixture(
        tmp_path,
        "atomic_signal_quarantine_mask_entry",
        "import os, pathlib, time\n"
        "import scripts.project_preflight as preflight\n"
        "from app.operations.preflight import (\n"
        "    PreflightReport, PreflightStatus,\n"
        ")\n"
        f"root=pathlib.Path({str(fixture_root)!r})\n"
        f"marker=pathlib.Path({str(marker)!r})\n"
        f"gate=pathlib.Path({str(gate)!r})\n"
        "class Supervisor:\n"
        "    def collect(self, *, project_root):\n"
        "        del project_root\n"
        "        return PreflightReport(\n"
        "            schema_version='project-preflight-v1',\n"
        f"            commit_sha={BASELINE_SHA!r}, checks=(),\n"
        "            local_status=PreflightStatus.READY,\n"
        "            integration_status=PreflightStatus.UNAVAILABLE,\n"
        "            live_status=PreflightStatus.UNAVAILABLE)\n"
        "class Operations:\n"
        "    def fsync(self, fd):\n"
        "        os.fsync(fd)\n"
        "    def replace(self, source, destination, *,\n"
        "                source_directory_fd, destination_directory_fd):\n"
        "        del source, destination, source_directory_fd\n"
        "        del destination_directory_fd\n"
        "        raise OSError('force precommit quarantine')\n"
        "operations=Operations()\n"
        "original_rename=preflight._rename_no_replace\n"
        "def rename_at_quarantine_entry(source_fd, source, target_fd, target):\n"
        "    if (str(source).endswith('.tmp')\n"
        "            and str(target).endswith('.quarantine')\n"
        "            and not marker.exists()):\n"
        "        marker.write_text('ready')\n"
        "        while not gate.exists():\n"
        "            time.sleep(0.005)\n"
        "    return original_rename(source_fd, source, target_fd, target)\n"
        "preflight._rename_no_replace=rename_at_quarantine_entry\n"
        "def writer(**kwargs):\n"
        "    preflight._atomic_write(operations=operations, **kwargs)\n"
        "raise SystemExit(preflight._run_cli(\n"
        "    ['--scope', 'local', '--output',\n"
        "     'artifacts/preflight/local.json'],\n"
        "    project_root=root, supervisor=Supervisor(), writer=writer))\n",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(project_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )
    process = subprocess.Popen(
        [sys.executable, "-m", fixture_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        _wait_for_path(marker, 1.0)
        os.kill(process.pid, signal.SIGTERM)
        gate.write_text("release", encoding="utf-8")
        stdout, stderr = process.communicate(timeout=1.0)

        assert process.returncode == 3
        assert stdout == b""
        assert stderr == b"preflight_internal_error\n"
        assert destination.read_text(encoding="utf-8") == '{"old":true}\n'
        assert list(destination.parent.glob("*.tmp")) == []
        backups = list(destination.parent.glob("*.bak"))
        quarantines = list(destination.parent.glob("*.quarantine"))
        assert len(backups) == 1
        assert backups[0].read_text(encoding="utf-8") == '{"old":true}\n'
        assert len(quarantines) == 1
        payload = quarantines[0].read_text(encoding="utf-8")
        assert '"schema_version":"project-preflight-v1"' in payload
        assert '"local_status":"ready"' in payload
        assert list(destination.parent.glob("*.recovery")) == []
        assert list(destination.parent.glob("*.cleanup")) == []
        assert _transaction_id_from_role(backups[0]) == _transaction_id_from_role(
            quarantines[0]
        )
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=0.5)


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
def test_public_cli_signal_during_serialization_never_enters_writer(
    tmp_path: Path,
) -> None:
    project_root = Path(__file__).resolve().parents[3]
    fixture_root = tmp_path / "serialize"
    destination = fixture_root / "artifacts/preflight/local.json"
    marker = fixture_root / "serialize.ready"
    gate = fixture_root / "serialize.release"
    writer_entered = fixture_root / "writer.entered"
    destination.parent.mkdir(parents=True)
    destination.write_text('{"old":true}\n', encoding="utf-8")
    fixture_module = _write_worker_fixture(
        tmp_path,
        "atomic_signal_serialize",
        "import pathlib, time\n"
        "import scripts.project_preflight as preflight\n"
        "from app.operations.preflight import (\n"
        "    PreflightReport, PreflightStatus,\n"
        ")\n"
        f"root=pathlib.Path({str(fixture_root)!r})\n"
        f"marker=pathlib.Path({str(marker)!r})\n"
        f"gate=pathlib.Path({str(gate)!r})\n"
        f"writer_entered=pathlib.Path({str(writer_entered)!r})\n"
        "class Supervisor:\n"
        "    def collect(self, *, project_root):\n"
        "        del project_root\n"
        "        return PreflightReport(\n"
        "            schema_version='project-preflight-v1',\n"
        f"            commit_sha={BASELINE_SHA!r}, checks=(),\n"
        "            local_status=PreflightStatus.READY,\n"
        "            integration_status=PreflightStatus.UNAVAILABLE,\n"
        "            live_status=PreflightStatus.UNAVAILABLE)\n"
        "def serializer(report):\n"
        "    marker.write_text('ready')\n"
        "    while not gate.exists():\n"
        "        time.sleep(0.005)\n"
        "    return preflight._serialize_report(report)\n"
        "def writer(**kwargs):\n"
        "    del kwargs\n"
        "    writer_entered.write_text('entered')\n"
        "raise SystemExit(preflight._run_cli(\n"
        "    ['--scope', 'local', '--output',\n"
        "     'artifacts/preflight/local.json'],\n"
        "    project_root=root, supervisor=Supervisor(), writer=writer,\n"
        "    serializer=serializer))\n",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(project_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )
    process = subprocess.Popen(
        [sys.executable, "-m", fixture_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        _wait_for_path(marker, 1.0)
        os.kill(process.pid, signal.SIGINT)
        gate.write_text("release", encoding="utf-8")
        stdout, stderr = process.communicate(timeout=1.0)

        assert process.returncode == 3
        assert stdout == b""
        assert stderr == b"preflight_internal_error\n"
        assert destination.read_text(encoding="utf-8") == '{"old":true}\n'
        assert not writer_entered.exists()
        assert list(destination.parent.glob("*.tmp")) == []
        assert list(destination.parent.glob("*.bak")) == []
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=0.5)


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
def test_public_cli_signal_at_final_context_restore_is_classified_and_exact(
    tmp_path: Path,
) -> None:
    project_root = Path(__file__).resolve().parents[3]
    fixture_root = tmp_path / "final-restore"
    destination = fixture_root / "artifacts/preflight/local.json"
    marker = fixture_root / "restore.ready"
    gate = fixture_root / "restore.release"
    restored = fixture_root / "restore.exact"
    fixture_root.mkdir()
    fixture_module = _write_worker_fixture(
        tmp_path,
        "atomic_signal_final_restore",
        "import os, pathlib, signal, time\n"
        "import app.operations.preflight_supervisor as supervisor_module\n"
        "import scripts.project_preflight as preflight\n"
        "from app.operations.preflight import (\n"
        "    PreflightReport, PreflightStatus,\n"
        ")\n"
        f"root=pathlib.Path({str(fixture_root)!r})\n"
        f"marker=pathlib.Path({str(marker)!r})\n"
        f"gate=pathlib.Path({str(gate)!r})\n"
        f"restored=pathlib.Path({str(restored)!r})\n"
        "target_signals=(signal.SIGINT, signal.SIGTERM)\n"
        "original_handlers={n: signal.getsignal(n) for n in target_signals}\n"
        "original_mask=signal.pthread_sigmask(signal.SIG_BLOCK, set())\n"
        "original_wakeup=signal.set_wakeup_fd(-1)\n"
        "caller_read, caller_write=os.pipe()\n"
        "os.set_blocking(caller_read, False)\n"
        "os.set_blocking(caller_write, False)\n"
        "caller_calls=[]\n"
        "def caller_handler(signum, frame):\n"
        "    del frame\n"
        "    caller_calls.append(signum)\n"
        "target_mask=set(original_mask) | {signal.SIGTERM}\n"
        "try:\n"
        "    for number in target_signals:\n"
        "        signal.signal(number, caller_handler)\n"
        "    signal.set_wakeup_fd(caller_write, warn_on_full_buffer=False)\n"
        "    signal.pthread_sigmask(signal.SIG_SETMASK, target_mask)\n"
        "    stable_fds=set(os.listdir('/dev/fd'))\n"
        "    original_restore=supervisor_module._SignalBoundary.restore\n"
        "    def restore_at_marker(boundary):\n"
        "        marker.write_text('ready')\n"
        "        while not gate.exists():\n"
        "            time.sleep(0.005)\n"
        "        original_restore(boundary)\n"
        "    supervisor_module._SignalBoundary.restore=restore_at_marker\n"
        "    class Supervisor:\n"
        "        def collect(self, *, project_root):\n"
        "            del project_root\n"
        "            return PreflightReport(\n"
        "                schema_version='project-preflight-v1',\n"
        f"                commit_sha={BASELINE_SHA!r}, checks=(),\n"
        "                local_status=PreflightStatus.READY,\n"
        "                integration_status=PreflightStatus.UNAVAILABLE,\n"
        "                live_status=PreflightStatus.UNAVAILABLE)\n"
        "    code=preflight._run_cli(\n"
        "        ['--scope', 'local', '--output',\n"
        "         'artifacts/preflight/local.json'],\n"
        "        project_root=root, supervisor=Supervisor(),\n"
        "        writer=preflight._atomic_write)\n"
        "    assert caller_calls == []\n"
        "    assert all(signal.getsignal(n) is caller_handler\n"
        "               for n in target_signals)\n"
        "    assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == target_mask\n"
        "    observed_wakeup=signal.set_wakeup_fd(-1)\n"
        "    assert observed_wakeup == caller_write\n"
        "    signal.set_wakeup_fd(observed_wakeup, warn_on_full_buffer=False)\n"
        "    assert set(os.listdir('/dev/fd')) == stable_fds\n"
        "    restored.write_text('exact')\n"
        "finally:\n"
        "    supervisor_module._SignalBoundary.restore=original_restore\n"
        "    signal.pthread_sigmask(signal.SIG_BLOCK, set(target_signals))\n"
        "    signal.set_wakeup_fd(original_wakeup, warn_on_full_buffer=False)\n"
        "    for number, handler in original_handlers.items():\n"
        "        signal.signal(number, handler)\n"
        "    signal.pthread_sigmask(signal.SIG_SETMASK, original_mask)\n"
        "    os.close(caller_read)\n"
        "    os.close(caller_write)\n"
        "raise SystemExit(code)\n",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(project_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )
    process = subprocess.Popen(
        [sys.executable, "-m", fixture_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        _wait_for_path(marker, 1.0)
        os.kill(process.pid, signal.SIGINT)
        gate.write_text("release", encoding="utf-8")
        stdout, stderr = process.communicate(timeout=1.0)

        assert process.returncode == 3
        assert stdout == b""
        assert stderr == b"preflight_internal_error\n"
        assert restored.read_text(encoding="utf-8") == "exact"
        observed_payload = destination.read_text(encoding="utf-8")
        assert '"schema_version":"project-preflight-v1"' in observed_payload
        assert list(destination.parent.glob("*.tmp")) == []
        assert list(destination.parent.glob("*.bak")) == []
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=0.5)


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
def test_public_cli_signal_mid_restore_remains_private_and_restores_exactly(
    tmp_path: Path,
) -> None:
    project_root = Path(__file__).resolve().parents[3]
    fixture_root = tmp_path / "mid-restore"
    destination = fixture_root / "artifacts/preflight/local.json"
    marker = fixture_root / "mid-restore.ready"
    gate = fixture_root / "mid-restore.release"
    restored = fixture_root / "mid-restore.exact"
    fixture_root.mkdir()
    fixture_module = _write_worker_fixture(
        tmp_path,
        "atomic_signal_mid_restore",
        "import os, pathlib, signal, time\n"
        "import app.operations.preflight_supervisor as supervisor_module\n"
        "import scripts.project_preflight as preflight\n"
        "from app.operations.preflight import (\n"
        "    PreflightReport, PreflightStatus,\n"
        ")\n"
        f"root=pathlib.Path({str(fixture_root)!r})\n"
        f"marker=pathlib.Path({str(marker)!r})\n"
        f"gate=pathlib.Path({str(gate)!r})\n"
        f"restored=pathlib.Path({str(restored)!r})\n"
        "target_signals=(signal.SIGINT, signal.SIGTERM)\n"
        "original_handlers={n: signal.getsignal(n) for n in target_signals}\n"
        "original_mask=signal.pthread_sigmask(signal.SIG_BLOCK, set())\n"
        "original_wakeup=signal.set_wakeup_fd(-1)\n"
        "caller_read, caller_write=os.pipe()\n"
        "os.set_blocking(caller_read, False)\n"
        "os.set_blocking(caller_write, False)\n"
        "caller_calls=[]\n"
        "def caller_handler(signum, frame):\n"
        "    del frame\n"
        "    caller_calls.append(signum)\n"
        "target_mask=set(original_mask) | {signal.SIGTERM}\n"
        "original_set_wakeup_fd=supervisor_module.signal.set_wakeup_fd\n"
        "pause_enabled=False\n"
        "try:\n"
        "    for number in target_signals:\n"
        "        signal.signal(number, caller_handler)\n"
        "    original_set_wakeup_fd(caller_write, warn_on_full_buffer=False)\n"
        "    signal.pthread_sigmask(signal.SIG_SETMASK, target_mask)\n"
        "    stable_fds=set(os.listdir('/dev/fd'))\n"
        "    def pause_after_wakeup_restore(fd, *args, **kwargs):\n"
        "        result=original_set_wakeup_fd(fd, *args, **kwargs)\n"
        "        if pause_enabled and fd == caller_write and not marker.exists():\n"
        "            marker.write_text('ready')\n"
        "            while not gate.exists():\n"
        "                time.sleep(0.005)\n"
        "        return result\n"
        "    supervisor_module.signal.set_wakeup_fd=pause_after_wakeup_restore\n"
        "    pause_enabled=True\n"
        "    class Supervisor:\n"
        "        def collect(self, *, project_root):\n"
        "            del project_root\n"
        "            return PreflightReport(\n"
        "                schema_version='project-preflight-v1',\n"
        f"                commit_sha={BASELINE_SHA!r}, checks=(),\n"
        "                local_status=PreflightStatus.READY,\n"
        "                integration_status=PreflightStatus.UNAVAILABLE,\n"
        "                live_status=PreflightStatus.UNAVAILABLE)\n"
        "    code=preflight._run_cli(\n"
        "        ['--scope', 'local', '--output',\n"
        "         'artifacts/preflight/local.json'],\n"
        "        project_root=root, supervisor=Supervisor(),\n"
        "        writer=preflight._atomic_write)\n"
        "    assert code == 3\n"
        "    assert caller_calls == []\n"
        "    assert all(signal.getsignal(n) is caller_handler\n"
        "               for n in target_signals)\n"
        "    assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == target_mask\n"
        "    observed_wakeup=original_set_wakeup_fd(-1)\n"
        "    assert observed_wakeup == caller_write\n"
        "    original_set_wakeup_fd(observed_wakeup, warn_on_full_buffer=False)\n"
        "    assert set(os.listdir('/dev/fd')) == stable_fds\n"
        "    restored.write_text('exact')\n"
        "finally:\n"
        "    supervisor_module.signal.set_wakeup_fd=original_set_wakeup_fd\n"
        "    signal.pthread_sigmask(signal.SIG_BLOCK, set(target_signals))\n"
        "    original_set_wakeup_fd(original_wakeup, warn_on_full_buffer=False)\n"
        "    for number, handler in original_handlers.items():\n"
        "        signal.signal(number, handler)\n"
        "    signal.pthread_sigmask(signal.SIG_SETMASK, original_mask)\n"
        "    os.close(caller_read)\n"
        "    os.close(caller_write)\n"
        "raise SystemExit(code)\n",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(project_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )
    process = subprocess.Popen(
        [sys.executable, "-m", fixture_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        _wait_for_path(marker, 1.0)
        os.kill(process.pid, signal.SIGINT)
        gate.write_text("release", encoding="utf-8")
        stdout, stderr = process.communicate(timeout=1.0)

        assert process.returncode == 3
        assert stdout == b""
        assert stderr == b"preflight_internal_error\n"
        assert restored.read_text(encoding="utf-8") == "exact"
        assert destination.exists()
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=0.5)


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
def test_cli_atomic_boundary_restores_exact_handlers_and_mask(
    tmp_path: Path,
) -> None:
    original_handlers = {
        number: signal.getsignal(number)
        for number in (signal.SIGINT, signal.SIGTERM)
    }
    original_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    target_mask = original_mask | {signal.SIGTERM}

    def caller_handler(signum: int, frame: object) -> None:
        del signum, frame

    signal.pthread_sigmask(signal.SIG_SETMASK, target_mask)
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, caller_handler)
    try:
        assert _run_cli(
            ["--scope", "local"],
            project_root=tmp_path,
            supervisor=StaticSupervisor(
                _report_with_local_status(PreflightStatus.READY)
            ),
            writer=lambda **kwargs: None,
        ) == 0

        assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == target_mask
        for number in (signal.SIGINT, signal.SIGTERM):
            assert signal.getsignal(number) is caller_handler
    finally:
        signal.pthread_sigmask(
            signal.SIG_BLOCK,
            {signal.SIGINT, signal.SIGTERM},
        )
        for number, handler in original_handlers.items():
            signal.signal(number, handler)
        signal.pthread_sigmask(signal.SIG_SETMASK, original_mask)


def test_cli_runner_maps_ready_misconfigured_and_unavailable_to_exact_codes(
    tmp_path: Path,
) -> None:
    output = Path("artifacts/preflight/result.json")

    assert _run_cli(
        ["--scope", "local", "--output", str(output)],
        project_root=_project_root(tmp_path),
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.READY)
        ),
        writer=lambda **kwargs: None,
    ) == 0

    assert _run_cli(
        ["--scope", "local", "--output", str(output)],
        project_root=tmp_path,
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.MISCONFIGURED)
        ),
        writer=lambda **kwargs: None,
    ) == 1

    assert _run_cli(
        ["--scope", "local", "--output", str(output)],
        project_root=tmp_path,
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.UNAVAILABLE)
        ),
        writer=lambda **kwargs: None,
    ) == 2


def test_cli_runner_normalizes_output_failure_to_code_three(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_write(**kwargs: object) -> None:
        del kwargs
        raise OSError("password=must-not-leak")

    assert _run_cli(
        ["--scope", "local", "--output", "artifacts/preflight/result.json"],
        project_root=_project_root(tmp_path),
        supervisor=StaticSupervisor(
            _report_with_local_status(PreflightStatus.READY)
        ),
        writer=fail_write,
    ) == 3
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "preflight_internal_error\n"


def test_development_verification_matrix_enforces_evidence_boundaries() -> None:
    project_root = Path(__file__).resolve().parents[3]
    verification_path = (
        project_root / "docs/operations/development-verification.md"
    )
    deployment_path = project_root / "docs/operations/deployment-sop.md"
    verification_text = verification_path.read_text(encoding="utf-8")
    deployment_text = deployment_path.read_text(encoding="utf-8")
    marker = "```json verification-matrix-v1\n"
    assert marker in verification_text
    payload_text = verification_text.split(marker, maxsplit=1)[1].split(
        "\n```", maxsplit=1
    )[0]
    matrix = json.loads(payload_text)

    assert matrix["schema_version"] == "development-verification-v1"
    rows = matrix["rows"]
    assert isinstance(rows, list)
    assert rows
    assert {row["evidence_class"] for row in rows} == {
        "Local",
        "Integration",
        "CI",
        "Deployment",
        "Live",
    }

    required_commands = {
        "rtk .venv/bin/python -m pytest tests/unit tests/contracts -q",
        "rtk .venv/bin/python -m pytest tests/adversarial tests/golden -q",
        "rtk .venv/bin/python -m pytest tests/integration -q",
        "rtk .venv/bin/python -m pytest tests/e2e -q",
        "rtk .venv/bin/python -m ruff check app tests migrations scripts",
        "rtk .venv/bin/python -m mypy app scripts",
        "rtk uv lock --check",
        "rtk .venv/bin/python -m alembic heads",
        (
            "rtk .venv/bin/python -m scripts.project_preflight "
            "--scope integration --output "
            "artifacts/preflight/integration.json"
        ),
    }
    commands = {row["command"] for row in rows if row["command"] is not None}
    assert required_commands <= commands
    for row in rows:
        for field in (
            "id",
            "environment",
            "evidence_class",
            "success_semantics",
            "output_location",
            "owner",
            "non_coverage",
            "status",
        ):
            assert row[field]
        command = row["command"]
        if command is not None:
            assert shlex.split(command)[0] == "rtk"
            assert ".venv/bin/pytest" not in command
        artifact_path = row.get("generated_artifact")
        if row.get("artifact_kind") in {"quality", "preflight"}:
            assert isinstance(artifact_path, str)
            assert artifact_path.startswith("artifacts/")
            assert subprocess.run(
                ["git", "check-ignore", "--quiet", artifact_path],
                cwd=project_root,
                check=False,
            ).returncode == 0

    gate_rows = {
        row["evidence_class"]: row
        for row in rows
        if row.get("independent_gate") is True
    }
    assert set(gate_rows) == {"CI", "Deployment", "Live"}
    for evidence_class, row in gate_rows.items():
        assert row["status"] == "NOT_EVALUATED"
        assert row["command"] is None
        assert evidence_class.lower() in row["non_coverage"].lower()
    assert matrix["current_boundaries"]["real_feishu_connect"] == "PROHIBITED"

    governed_text = verification_text + "\n" + deployment_text
    assert re.search(r"\b\d+\s+passed\b", governed_text, re.IGNORECASE) is None
    assert re.search(
        r"[\"']?overall_pass[\"']?\s*[:=]\s*true",
        governed_text,
        re.IGNORECASE,
    ) is None

from __future__ import annotations

import asyncio
import fcntl
import os
import selectors
import signal
import socket
import struct
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.operations.preflight import (
    PreflightCheck,
    PreflightReport,
    PreflightStatus,
    ProbeResult,
)
from app.operations.preflight_rpc import (
    BASELINE_COMMIT,
    COMMAND_CAPTURE_LIMIT_BYTES,
    COMMAND_SPECS,
    COMMAND_TIMEOUT_SECONDS,
    GENERAL_FRAME_MAX_BYTES,
    REQUEST_FRAME_MAX_BYTES,
    RPC_SCHEMA_VERSION,
    RPC_SEND_TIMEOUT_SECONDS,
    CommandId,
    CommandRequest,
    CommandResponse,
    CommandResultWire,
    CommandSpec,
    FinalReportFrame,
    RpcCommandProbe,
    RpcFrameDecoder,
    command_id_for_invocation,
    encode_frame,
    open_inherited_control_socket,
    send_final_report,
    send_frame_with_deadline,
)
from app.operations.preflight_supervisor import (
    CommandCleanupError,
    CommandRunnerError,
    ParentCommandRunner,
    PreflightSupervisorError,
    ProductionPreflightSupervisor,
    _active_signal_boundary,
    _SignalBoundary,
)


def _request(request_id: int = 1) -> CommandRequest:
    return CommandRequest(
        schema_version=RPC_SCHEMA_VERSION,
        kind="command_request",
        request_id=request_id,
        command_id=CommandId.GIT_HEAD,
    )


def _final() -> FinalReportFrame:
    return FinalReportFrame(
        schema_version=RPC_SCHEMA_VERSION,
        kind="final_report",
        request_count=1,
        report=PreflightReport(
            schema_version="project-preflight-v1",
            commit_sha="a" * 40,
            checks=(),
            local_status=PreflightStatus.READY,
            integration_status=PreflightStatus.UNAVAILABLE,
            live_status=PreflightStatus.UNAVAILABLE,
        ),
    )


def test_command_request_rejects_argv_timeout_and_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        CommandRequest.model_validate(
            {
                "schema_version": RPC_SCHEMA_VERSION,
                "kind": "command_request",
                "request_id": 1,
                "command_id": "git.head",
                "argv": ["git", "rev-parse", "HEAD"],
            }
        )
    with pytest.raises(ValidationError):
        CommandRequest.model_validate(
            {
                "schema_version": RPC_SCHEMA_VERSION,
                "kind": "command_request",
                "request_id": 1,
                "command_id": "git.head",
                "timeout_seconds": 5,
            }
        )
    with pytest.raises(ValidationError):
        CommandRequest.model_validate(
            {
                "schema_version": RPC_SCHEMA_VERSION,
                "kind": "command_request",
                "request_id": 0,
                "command_id": "git.head",
            }
        )


@pytest.mark.parametrize("request_id", ("1", 1.0))
def test_wire_models_reject_coerced_scalar_values(request_id: object) -> None:
    with pytest.raises(ValidationError):
        CommandRequest.model_validate(
            {
                "schema_version": RPC_SCHEMA_VERSION,
                "kind": "command_request",
                "request_id": request_id,
                "command_id": "git.head",
            }
        )
    with pytest.raises(ValidationError):
        CommandResultWire.model_validate(
            {
                "exit_code": "0",
                "stdout": "",
                "stderr": "",
                "timed_out": "false",
            }
        )


def test_decoder_roundtrips_one_frame_at_every_split() -> None:
    frame = _request()
    encoded = encode_frame(frame)

    for split in range(len(encoded) + 1):
        decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
        decoded = decoder.feed(encoded[:split]) + decoder.feed(encoded[split:])
        assert decoded == (frame,)


def test_encoder_is_deterministic_and_enforces_wire_limits() -> None:
    encoded = encode_frame(_request())
    assert encoded == encode_frame(_request())
    assert encoded[:4] == struct.pack("!I", len(encoded) - 4)
    assert b'"command_id":"git.head"' in encoded
    assert b", " not in encoded

    oversized_request = (
        b'{"kind":"command_request","padding":"'
        + b"x" * REQUEST_FRAME_MAX_BYTES
        + b'"}'
    )
    decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
    with pytest.raises(ValueError, match="command_request"):
        decoder.feed(struct.pack("!I", len(oversized_request)) + oversized_request)

    oversized_general = struct.pack("!I", GENERAL_FRAME_MAX_BYTES + 1)
    with pytest.raises(ValueError, match="frame length"):
        RpcFrameDecoder(allowed_kinds=frozenset({"command_request"})).feed(
            oversized_general
        )


@pytest.mark.parametrize(
    "payload",
    [
        b"\xff",
        b"not-json",
        b"[]",
        b'{"kind":"unknown","schema_version":"project-preflight-rpc-v1"}',
    ],
)
def test_decoder_rejects_invalid_utf8_json_shape_and_kind(payload: bytes) -> None:
    decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
    with pytest.raises(ValueError):
        decoder.feed(struct.pack("!I", len(payload)) + payload)


def test_decoder_rejects_zero_length_and_partial_eof() -> None:
    decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
    with pytest.raises(ValueError, match="zero"):
        decoder.feed(struct.pack("!I", 0))

    partial = encode_frame(_request())[:-1]
    decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
    assert decoder.feed(partial) == ()
    with pytest.raises(ValueError, match="partial"):
        decoder.finish_eof(require_terminal=False)


def test_decoder_allows_two_non_terminal_frames() -> None:
    first = _request(1)
    second = _request(2)
    decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
    assert decoder.feed(encode_frame(first) + encode_frame(second)) == (first, second)
    decoder.finish_eof(require_terminal=False)


def test_command_response_uses_the_exact_nested_wire_shape() -> None:
    frame = CommandResponse(
        schema_version=RPC_SCHEMA_VERSION,
        kind="command_response",
        request_id=1,
        command_id=CommandId.GIT_HEAD,
        result=CommandResultWire(
            exit_code=0,
            stdout="commit\n",
            stderr="",
            timed_out=False,
        ),
    )
    decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_response"}))
    assert decoder.feed(encode_frame(frame)) == (frame,)


def test_decoder_terminal_requires_clean_eof_and_rejects_all_trailing_forms() -> None:
    final = encode_frame(_final())
    request = encode_frame(_request())
    decoder = RpcFrameDecoder(
        allowed_kinds=frozenset({"command_request", "final_report"}),
        terminal_kind="final_report",
    )
    assert decoder.feed(final) == (_final(),)
    assert decoder.terminal_seen is True
    decoder.finish_eof(require_terminal=True)

    with pytest.raises(ValueError, match="terminal"):
        RpcFrameDecoder(allowed_kinds=frozenset({"command_request"})).finish_eof(
            require_terminal=True
        )

    for trailing in (request, request[:1]):
        decoder = RpcFrameDecoder(
            allowed_kinds=frozenset({"command_request", "final_report"}),
            terminal_kind="final_report",
        )
        with pytest.raises(ValueError, match="terminal"):
            decoder.feed(final + trailing)

    decoder = RpcFrameDecoder(
        allowed_kinds=frozenset({"command_request", "final_report"}),
        terminal_kind="final_report",
    )
    decoder.feed(final)
    with pytest.raises(ValueError, match="terminal"):
        decoder.feed(b"x")

    decoder = RpcFrameDecoder(
        allowed_kinds=frozenset({"command_request", "final_report"}),
        terminal_kind="final_report",
    )
    decoder.feed(encode_frame(_request()))
    with pytest.raises(ValueError, match="terminal"):
        decoder.finish_eof(require_terminal=True)


def test_registry_has_exact_ordinal_argv_timeout_and_capture_contract() -> None:
    assert tuple(spec.ordinal for spec in COMMAND_SPECS) == tuple(range(1, 10))
    assert tuple(spec.command_id for spec in COMMAND_SPECS) == tuple(CommandId)
    assert tuple(spec.argv for spec in COMMAND_SPECS) == (
        ("git", "rev-parse", "HEAD"),
        ("git", "branch", "--show-current"),
        ("git", "merge-base", "--is-ancestor", BASELINE_COMMIT, "HEAD"),
        ("git", "status", "--porcelain"),
        (os.sys.executable, "--version"),
        (os.sys.executable, "-c", "import app"),
        ("gitleaks", "version"),
        ("docker", "info", "--format", "{{json .ServerVersion}}"),
        (os.sys.executable, "-m", "alembic", "current"),
    )
    for spec in COMMAND_SPECS:
        assert spec.spawn_budget_seconds == 2.0
        assert spec.execution_timeout_seconds == COMMAND_TIMEOUT_SECONDS
        assert spec.terminate_grace_seconds == 0.2
        assert spec.kill_reap_seconds == 0.5
        assert spec.capture_limit_bytes == COMMAND_CAPTURE_LIMIT_BYTES


def test_invocation_mapping_accepts_only_exact_registry_tuples() -> None:
    assert (
        command_id_for_invocation(
            ("git", "branch", "--show-current"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        is CommandId.GIT_BRANCH
    )
    with pytest.raises(ValueError):
        command_id_for_invocation(
            ("git", "branch", "--show-current"), timeout_seconds=4.9
        )
    with pytest.raises(ValueError):
        command_id_for_invocation(("git", "status"), timeout_seconds=COMMAND_TIMEOUT_SECONDS)


class _TrackingSelector:
    def __init__(self) -> None:
        self.registered: list[object] = []
        self.unregistered: list[object] = []
        self.select_calls = 0
        self.closed = False

    def register(self, fileobj: object, _: int) -> None:
        self.registered.append(fileobj)

    def unregister(self, fileobj: object) -> None:
        self.unregistered.append(fileobj)

    def select(self, _: float) -> list[tuple[object, int]]:
        self.select_calls += 1
        return [(object(), 0)]

    def close(self) -> None:
        self.closed = True


class _ScriptedSocket:
    def __init__(self, sock: socket.socket, actions: list[int | BaseException]) -> None:
        self._sock = sock
        self._actions = iter(actions)
        self.sent = bytearray()

    def fileno(self) -> int:
        return self._sock.fileno()

    def getblocking(self) -> bool:
        return self._sock.getblocking()

    def gettimeout(self) -> float | None:
        return self._sock.gettimeout()

    def setblocking(self, flag: bool) -> None:
        self._sock.setblocking(flag)

    def settimeout(self, value: float | None) -> None:
        self._sock.settimeout(value)

    def send(self, data: memoryview) -> int:
        action = next(self._actions)
        if isinstance(action, BaseException):
            raise action
        self.sent.extend(data[:action])
        return action


def test_send_helper_handles_partial_write_and_temporary_block_without_fd_residue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.operations.preflight_rpc as rpc

    sender, receiver = socket.socketpair()
    tracker = _TrackingSelector()
    scripted = _ScriptedSocket(sender, [2, BlockingIOError(), 3])
    monkeypatch.setattr(rpc.selectors, "DefaultSelector", lambda: tracker)
    try:
        send_frame_with_deadline(scripted, b"abcde", deadline=time.monotonic() + 1.0)
        assert tracker.select_calls == 1
        assert tracker.registered == [scripted]
        assert tracker.unregistered == [scripted]
        assert tracker.closed is True
        assert scripted.sent == b"abcde"
    finally:
        sender.close()
        receiver.close()


def test_send_helper_rejects_closed_peer() -> None:
    sender, receiver = socket.socketpair()
    receiver.close()
    try:
        with pytest.raises(OSError):
            send_frame_with_deadline(sender, b"x", deadline=time.monotonic() + 1.0)
    finally:
        sender.close()


def test_send_helper_restores_a_positive_socket_timeout() -> None:
    sender, receiver = socket.socketpair()
    scripted = _ScriptedSocket(sender, [1])
    sender.settimeout(0.25)
    try:
        send_frame_with_deadline(scripted, b"x", deadline=time.monotonic() + 1.0)
        assert sender.gettimeout() == 0.25
    finally:
        sender.close()
        receiver.close()


def test_send_helper_expires_under_backpressure_without_busy_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.operations.preflight_rpc as rpc

    sender, receiver = socket.socketpair()
    tracker = _TrackingSelector()
    scripted = _ScriptedSocket(sender, [BlockingIOError()])
    clock_values = iter((0.0, 1.0))
    monkeypatch.setattr(rpc.selectors, "DefaultSelector", lambda: tracker)
    monkeypatch.setattr(rpc.time, "monotonic", lambda: next(clock_values))
    try:
        with pytest.raises(TimeoutError):
            send_frame_with_deadline(scripted, b"x", deadline=0.5)
        assert tracker.select_calls == 1
        assert tracker.closed is True
    finally:
        sender.close()
        receiver.close()


def _command_spec(
    source: str,
    *,
    spawn_budget_seconds: float = 2.0,
    execution_timeout_seconds: float = 1.0,
    terminate_grace_seconds: float = 0.05,
    kill_reap_seconds: float = 0.5,
    capture_limit_bytes: int = COMMAND_CAPTURE_LIMIT_BYTES,
) -> CommandSpec:
    return replace(
        COMMAND_SPECS[4],
        argv=(sys.executable, "-c", source),
        spawn_budget_seconds=spawn_budget_seconds,
        execution_timeout_seconds=execution_timeout_seconds,
        terminate_grace_seconds=terminate_grace_seconds,
        kill_reap_seconds=kill_reap_seconds,
        capture_limit_bytes=capture_limit_bytes,
    )


def test_rpc_supervisor_public_boundary_is_available() -> None:
    assert issubclass(PreflightSupervisorError, RuntimeError)
    assert callable(ProductionPreflightSupervisor)


def _wait_until(predicate: Callable[[], bool], timeout: float = 1.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def _process_non_running(process_id: int) -> bool:
    try:
        os.kill(process_id, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    status = subprocess.run(
        ("ps", "-o", "stat=", "-p", str(process_id)),
        check=False,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return not status or status.startswith("Z")


def _group_absent(process_group_id: int) -> bool:
    try:
        os.killpg(process_group_id, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _read_process_ids(path: Path) -> tuple[int, ...]:
    return tuple(int(value) for value in path.read_text().split())


def _assert_lock_reacquirable(path: Path) -> None:
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def _forking_source(
    *,
    process_ids_path: Path,
    lock_path: Path,
    leader_exits: bool,
    leader_gate_path: Path | None = None,
) -> str:
    return "\n".join(
        (
            "import fcntl, os, signal, time",
            f"lock_fd = os.open({str(lock_path)!r}, os.O_RDWR | os.O_CREAT, 0o600)",
            "fcntl.flock(lock_fd, fcntl.LOCK_EX)",
            "child_pid = os.fork()",
            "if child_pid == 0:",
            "    signal.signal(signal.SIGTERM, signal.SIG_IGN)",
            "    while True: time.sleep(1)",
            f"with open({str(process_ids_path)!r}, 'w') as pid_file:",
            "    pid_file.write(f'{os.getpid()} {child_pid}')",
            "    pid_file.flush()",
            "    os.fsync(pid_file.fileno())",
            "os.write(1, b'leader-tail')",
            *(
                (
                    f"while not os.path.exists({str(leader_gate_path)!r}): time.sleep(0.001)",
                )
                if leader_gate_path is not None
                else ()
            ),
            *(('os._exit(0)',) if leader_exits else ()),
            *(
                (
                    "signal.signal(signal.SIGTERM, signal.SIG_IGN)",
                    "while True: time.sleep(1)",
                )
                if not leader_exits
                else ()
            ),
        )
    )


class _RecordingSelector:
    def __init__(self) -> None:
        self._selector = selectors.DefaultSelector()
        self.closed = False

    def register(self, fileobj: object, events: int, data: object = None) -> object:
        return self._selector.register(fileobj, events, data)

    def unregister(self, fileobj: object) -> object:
        return self._selector.unregister(fileobj)

    def select(self, timeout: float | None = None) -> list[tuple[object, int]]:
        return list(self._selector.select(timeout))

    def get_map(self) -> object:
        return self._selector.get_map()

    def close(self) -> None:
        self.closed = True
        self._selector.close()


def test_command_runner_success_nonzero_missing_and_utf8_replacement(
    tmp_path: Path,
) -> None:
    runner = ParentCommandRunner()

    success = runner.run(
        _command_spec("import os; os.write(1, b'ok'); os.write(2, b'warn')"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert success.exit_code == 0
    assert success.stdout == "ok"
    assert success.stderr == "warn"
    assert success.timed_out is False

    nonzero = runner.run(
        _command_spec("import os; os.write(2, b'bad'); raise SystemExit(7)"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert (nonzero.exit_code, nonzero.stdout, nonzero.stderr) == (7, "", "bad")

    missing = runner.run(
        replace(COMMAND_SPECS[0], argv=(str(tmp_path / "missing-command"),)),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert (missing.exit_code, missing.stdout, missing.stderr, missing.timed_out) == (
        127,
        "",
        "",
        False,
    )

    replacement = runner.run(
        _command_spec("import os; os.write(1, b'\\xff')"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert replacement.stdout == "\N{REPLACEMENT CHARACTER}"


def test_command_runner_never_calls_communicate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden_communicate(*_: object, **__: object) -> None:
        raise AssertionError("communicate must not be called")

    monkeypatch.setattr(subprocess.Popen, "communicate", forbidden_communicate)
    result = ParentCommandRunner().run(
        _command_spec("print('selector-owned')"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert result.stdout == "selector-owned\n"


def test_command_runner_uses_exact_target_root_for_git_import_and_alembic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target_root = Path.cwd().resolve()
    caller_root = tmp_path / "caller"
    caller_root.mkdir()
    monkeypatch.chdir(caller_root)
    calls: list[tuple[tuple[str, ...], Path]] = []
    sessions: list[tuple[int, int]] = []

    def recording_popen(
        argv: tuple[str, ...], **kwargs: object
    ) -> subprocess.Popen[bytes]:
        calls.append((argv, Path(str(kwargs["cwd"]))))
        process = subprocess.Popen(
            (sys.executable, "-c", "import os; print(os.getcwd())"),
            **kwargs,
        )
        sessions.append((process.pid, os.getpgid(process.pid)))
        return process

    runner = ParentCommandRunner(popen_factory=recording_popen)
    relevant = tuple(
        spec
        for spec in COMMAND_SPECS
        if spec.command_id.value.startswith("git.")
        or spec.command_id in {CommandId.PACKAGE_IMPORT, CommandId.ALEMBIC_CURRENT}
    )
    for spec in relevant:
        result = runner.run(
            spec,
            project_root=target_root,
            overall_deadline=time.monotonic() + 2.0,
        )
        assert result.stdout.strip() == str(target_root)

    assert tuple(argv for argv, _ in calls) == tuple(spec.argv for spec in relevant)
    assert {cwd for _, cwd in calls} == {target_root}
    assert len({process_id for process_id, _ in sessions}) == len(relevant)
    assert all(process_id == group_id for process_id, group_id in sessions)


def test_command_runner_spawn_oserror_and_spawn_over_budget_are_safe(
    tmp_path: Path,
) -> None:
    def broken_spawn(*_: object, **__: object) -> subprocess.Popen[bytes]:
        raise OSError("injected spawn failure")

    broken = ParentCommandRunner(popen_factory=broken_spawn).run(
        _command_spec("raise AssertionError"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert broken.exit_code == 126

    spawned: list[subprocess.Popen[bytes]] = []

    def slow_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        time.sleep(0.02)
        return process

    slow = ParentCommandRunner(popen_factory=slow_spawn).run(
        _command_spec("import time; time.sleep(10)", spawn_budget_seconds=0.001),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert slow.exit_code == 126
    assert spawned[0].returncode is not None
    assert _group_absent(spawned[0].pid)


def test_command_runner_overall_deadline_precedes_spawn_budget_classification(
    tmp_path: Path,
) -> None:
    spawned: list[subprocess.Popen[bytes]] = []

    def slow_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        time.sleep(0.03)
        return process

    runner = ParentCommandRunner(popen_factory=slow_spawn)
    with pytest.raises(CommandRunnerError, match="overall deadline"):
        runner.run(
            _command_spec(
                "import time; time.sleep(10)",
                spawn_budget_seconds=0.001,
            ),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 0.005,
        )
    assert spawned[0].returncode is not None
    assert _group_absent(spawned[0].pid)


def test_command_runner_enforces_shared_cap_n_plus_one_and_json_expansion(
    tmp_path: Path,
) -> None:
    runner = ParentCommandRunner()
    exact = runner.run(
        _command_spec(
            "import os; os.write(1, b'a' * 32768); os.write(2, b'b' * 32768)"
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert exact.exit_code == 0
    assert len(exact.stdout.encode()) + len(exact.stderr.encode()) == 65536

    overflow = runner.run(
        _command_spec(
            "import os; os.write(1, b'a' * 32768); os.write(2, b'b' * 32769)"
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert (overflow.exit_code, overflow.stdout, overflow.stderr) == (126, "", "")

    expanded = runner.run(
        _command_spec("import os; os.write(1, b'\\x00' * 65536)"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert (expanded.exit_code, expanded.stdout, expanded.stderr) == (126, "", "")


@pytest.mark.skipif(
    sys.platform == "darwin",
    reason=(
        "os.killpg in ParentCommandRunner cleanup raises EPERM on macOS for the "
        "exited leader's group; the M0 preflight RPC acceptance was recorded on Linux"
    ),
)
def test_command_runner_detects_n_plus_one_during_leader_exit_drain(
    tmp_path: Path,
) -> None:
    release_path = tmp_path / "release-leader"

    class ReleasingSelector(_RecordingSelector):
        released = False

        def select(self, timeout: float | None = None) -> list[tuple[object, int]]:
            if not self.released:
                self.released = True
                release_path.touch()
                time.sleep(0.02)
                return []
            return super().select(timeout)

    result = ParentCommandRunner(selector_factory=ReleasingSelector).run(
        _command_spec(
            "import os, time; "
            f"\nwhile not os.path.exists({str(release_path)!r}): time.sleep(0.001)"
            "\n"
            "os.write(1, b'12345678'); "
            "os._exit(0)",
            capture_limit_bytes=7,
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert (result.exit_code, result.stdout, result.stderr) == (126, "", "")


def test_command_runner_detects_overflow_during_final_cleanup_drain(
    tmp_path: Path,
) -> None:
    ready_path = tmp_path / "descendant-ready"
    source = "\n".join(
        (
            "import os, signal, time",
            "child_pid = os.fork()",
            "if child_pid == 0:",
            "    signal.signal(signal.SIGTERM, signal.SIG_IGN)",
            f"    open({str(ready_path)!r}, 'w').close()",
            "    time.sleep(0.03)",
            "    os.write(1, b'12345678')",
            "    while True: time.sleep(1)",
            f"while not os.path.exists({str(ready_path)!r}): time.sleep(0.001)",
            "os._exit(0)",
        )
    )
    result = ParentCommandRunner().run(
        _command_spec(
            source,
            capture_limit_bytes=7,
            terminate_grace_seconds=0.08,
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert (result.exit_code, result.stdout, result.stderr) == (126, "", "")


def test_command_runner_selector_oserror_is_safe_and_reaps_group(
    tmp_path: Path,
) -> None:
    class FaultingSelector(_RecordingSelector):
        def select(self, timeout: float | None = None) -> list[tuple[object, int]]:
            raise OSError("injected selector failure")

    spawned: list[subprocess.Popen[bytes]] = []

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        return process

    runner = ParentCommandRunner(
        popen_factory=recording_spawn,
        selector_factory=FaultingSelector,
    )
    try:
        result = runner.run(
            _command_spec("import time; time.sleep(10)"),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 2.0,
        )
        assert (result.exit_code, result.stdout, result.stderr) == (126, "", "")
        assert spawned[0].returncode is not None
        assert _group_absent(spawned[0].pid)
    finally:
        runner.cleanup_active()


def test_command_runner_reads_at_most_remaining_plus_one(
    tmp_path: Path,
) -> None:
    requested_sizes: list[int] = []

    def recording_read(file_descriptor: int, size: int) -> bytes:
        requested_sizes.append(size)
        return os.read(file_descriptor, size)

    result = ParentCommandRunner(read_factory=recording_read).run(
        _command_spec(
            "import os; os.write(1, b'12345678')", capture_limit_bytes=7
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert result.exit_code == 126
    assert requested_sizes
    assert max(requested_sizes) <= 8


def test_command_runner_read_oserror_returns_safe_result_and_closes_fds(
    tmp_path: Path,
) -> None:
    created_fds: list[int] = []
    failed = False

    def recording_pipe() -> tuple[int, int]:
        pair = os.pipe()
        created_fds.extend(pair)
        return pair

    def broken_read(file_descriptor: int, size: int) -> bytes:
        nonlocal failed
        if not failed:
            failed = True
            raise OSError("injected read failure")
        return os.read(file_descriptor, size)

    result = ParentCommandRunner(
        pipe_factory=recording_pipe,
        read_factory=broken_read,
    ).run(
        _command_spec("import os; os.write(1, b'x'); import time; time.sleep(10)"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert result.exit_code == 126
    for file_descriptor in created_fds:
        with pytest.raises(OSError):
            os.fstat(file_descriptor)


def test_command_runner_sweeps_successful_leader_descendant_before_response(
    tmp_path: Path,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    lock_path = tmp_path / "held.lock"
    selectors_seen: list[_RecordingSelector] = []

    def selector_factory() -> _RecordingSelector:
        selector = _RecordingSelector()
        selectors_seen.append(selector)
        return selector

    runner = ParentCommandRunner(selector_factory=selector_factory)
    result = runner.run(
        _command_spec(
            _forking_source(
                process_ids_path=process_ids_path,
                lock_path=lock_path,
                leader_exits=True,
            )
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    process_ids = _read_process_ids(process_ids_path)
    assert result.exit_code == 0
    assert result.stdout == "leader-tail"
    assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
    assert _group_absent(process_ids[0])
    _assert_lock_reacquirable(lock_path)
    assert all(not selector.get_map() for selector in selectors_seen)
    assert all(selector.closed for selector in selectors_seen)
    runner.cleanup_active()
    runner.cleanup_active()


def test_command_runner_timeout_terms_kills_reaps_group_and_restores_mask(
    tmp_path: Path,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    lock_path = tmp_path / "held.lock"
    spawned: list[subprocess.Popen[bytes]] = []
    delivered_signals: list[int] = []

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        return process

    def recording_killpg(process_group_id: int, signal_number: int) -> None:
        delivered_signals.append(signal_number)
        os.killpg(process_group_id, signal_number)

    original_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    runner = ParentCommandRunner(
        popen_factory=recording_spawn,
        killpg_factory=recording_killpg,
    )
    result = runner.run(
        _command_spec(
            _forking_source(
                process_ids_path=process_ids_path,
                lock_path=lock_path,
                leader_exits=False,
            ),
            execution_timeout_seconds=0.1,
        ),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    process_ids = _read_process_ids(process_ids_path)
    assert result.exit_code == 124
    assert result.timed_out is True
    assert delivered_signals[:2] == [signal.SIGTERM, signal.SIGKILL]
    assert spawned[0].returncode is not None
    assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
    assert _group_absent(spawned[0].pid)
    assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == original_mask
    _assert_lock_reacquirable(lock_path)


def test_command_runner_whole_run_deadline_raises_only_after_cleanup(
    tmp_path: Path,
) -> None:
    spawned: list[subprocess.Popen[bytes]] = []

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        return process

    runner = ParentCommandRunner(popen_factory=recording_spawn)
    with pytest.raises(CommandRunnerError, match="overall deadline"):
        runner.run(
            _command_spec(
                "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                "time.sleep(10)",
                execution_timeout_seconds=1.0,
            ),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 0.05,
        )
    assert spawned[0].returncode is not None
    assert _group_absent(spawned[0].pid)
    runner.cleanup_active()


@pytest.mark.parametrize("deadline_kind", ("command", "overall"))
def test_command_runner_late_selector_rechecks_deadline_before_leader_success(
    tmp_path: Path,
    deadline_kind: str,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    leader_gate_path = tmp_path / "leader-gate"
    lock_path = tmp_path / "held.lock"
    spawned: list[subprocess.Popen[bytes]] = []
    selectors_seen: list[_RecordingSelector] = []
    pipe_fds: list[int] = []
    late_started: float | None = None

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        return process

    def recording_pipe() -> tuple[int, int]:
        pair = os.pipe()
        pipe_fds.extend(pair)
        return pair

    def deadline_clock() -> float:
        if late_started is None:
            return 0.0
        return 1.0 + time.monotonic() - late_started

    class LateSelector(_RecordingSelector):
        def select(self, timeout: float | None = None) -> list[tuple[object, int]]:
            nonlocal late_started
            assert timeout is not None and timeout > 0
            assert _wait_until(process_ids_path.exists)
            leader_gate_path.touch()
            assert _wait_until(lambda: spawned[0].poll() is not None)
            late_started = time.monotonic()
            return super().select(0.0)

    def selector_factory() -> LateSelector:
        selector = LateSelector()
        selectors_seen.append(selector)
        return selector

    runner = ParentCommandRunner(
        popen_factory=recording_spawn,
        pipe_factory=recording_pipe,
        selector_factory=selector_factory,
        monotonic=deadline_clock,
    )
    spec = _command_spec(
        _forking_source(
            process_ids_path=process_ids_path,
            lock_path=lock_path,
            leader_exits=True,
            leader_gate_path=leader_gate_path,
        ),
        execution_timeout_seconds=0.001 if deadline_kind == "command" else 2.0,
    )

    if deadline_kind == "command":
        result = runner.run(
            spec,
            project_root=tmp_path,
            overall_deadline=10.0,
        )
        assert (result.exit_code, result.stdout, result.stderr, result.timed_out) == (
            124,
            "",
            "",
            True,
        )
    else:
        with pytest.raises(CommandRunnerError, match="overall deadline"):
            runner.run(
                spec,
                project_root=tmp_path,
                overall_deadline=0.05,
            )

    process_ids = _read_process_ids(process_ids_path)
    assert spawned[0].returncode is not None
    assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
    assert _group_absent(spawned[0].pid)
    _assert_lock_reacquirable(lock_path)
    assert all(not selector.get_map() for selector in selectors_seen)
    assert all(selector.closed for selector in selectors_seen)
    for file_descriptor in pipe_fds:
        with pytest.raises(OSError):
            os.fstat(file_descriptor)
    runner.cleanup_active()
    runner.cleanup_active()


@pytest.mark.parametrize("control_event", ("data", "eof"))
def test_command_runner_control_socket_early_activity_aborts_after_cleanup(
    tmp_path: Path, control_event: str
) -> None:
    parent_socket, worker_socket = socket.socketpair()
    spawned: list[subprocess.Popen[bytes]] = []

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        if control_event == "data":
            worker_socket.sendall(b"early")
        else:
            worker_socket.close()
        return process

    runner = ParentCommandRunner(popen_factory=recording_spawn)
    try:
        with pytest.raises(CommandRunnerError, match="control socket"):
            runner.run(
                _command_spec("import time; time.sleep(10)"),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
                control_socket=parent_socket,
            )
        assert spawned[0].returncode is not None
        assert _group_absent(spawned[0].pid)
        if control_event == "data":
            assert parent_socket.recv(5) == b"early"
    finally:
        parent_socket.close()
        worker_socket.close()


@pytest.mark.parametrize("control_event", ("data", "eof"))
@pytest.mark.parametrize("overall_seconds", (0.005, 2.0))
def test_command_runner_control_abort_precedes_slow_spawn_classification(
    tmp_path: Path,
    control_event: str,
    overall_seconds: float,
) -> None:
    parent_socket, worker_socket = socket.socketpair()
    spawned: list[subprocess.Popen[bytes]] = []

    def slow_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        if control_event == "data":
            worker_socket.sendall(b"early")
        else:
            worker_socket.close()
        time.sleep(0.02)
        return process

    runner = ParentCommandRunner(popen_factory=slow_spawn)
    try:
        with pytest.raises(CommandRunnerError, match="control socket"):
            runner.run(
                _command_spec(
                    "import time; time.sleep(10)",
                    spawn_budget_seconds=0.001,
                ),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + overall_seconds,
                control_socket=parent_socket,
            )
        assert spawned[0].returncode is not None
        assert _group_absent(spawned[0].pid)
        if control_event == "data":
            assert parent_socket.recv(5) == b"early"
    finally:
        runner.cleanup_active()
        parent_socket.close()
        worker_socket.close()


@pytest.mark.parametrize("control_event", ("data", "eof"))
def test_command_runner_control_abort_precedes_stream_failure_in_same_batch(
    tmp_path: Path,
    control_event: str,
) -> None:
    parent_socket, worker_socket = socket.socketpair()

    class StreamFirstControlSelector(_RecordingSelector):
        triggered = False

        def select(self, timeout: float | None = None) -> list[tuple[object, int]]:
            events = super().select(timeout)
            if self.triggered:
                return events
            stream_event = next(
                (event for event in events if event[0].data[0] == "stream"),
                None,
            )
            if stream_event is None:
                return events
            self.triggered = True
            if control_event == "data":
                worker_socket.sendall(b"early")
            else:
                worker_socket.close()
            control_key = next(
                key
                for key in self._selector.get_map().values()
                if key.data[0] == "control"
            )
            return [stream_event, (control_key, selectors.EVENT_READ)]

    runner = ParentCommandRunner(selector_factory=StreamFirstControlSelector)
    try:
        with pytest.raises(CommandRunnerError, match="control socket"):
            runner.run(
                _command_spec(
                    "import os, time; os.write(1, b'xx'); time.sleep(10)",
                    capture_limit_bytes=1,
                ),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
                control_socket=parent_socket,
            )
        if control_event == "data":
            assert parent_socket.recv(5) == b"early"
    finally:
        runner.cleanup_active()
        parent_socket.close()
        worker_socket.close()


def test_command_runner_control_abort_precedes_command_deadline_classification(
    tmp_path: Path,
) -> None:
    parent_socket, worker_socket = socket.socketpair()
    clock_calls = 0
    cleanup_clock_started = time.monotonic()

    class DelayedControlSocket:
        recv_calls = 0

        def fileno(self) -> int:
            return parent_socket.fileno()

        def recv(self, size: int, flags: int = 0) -> bytes:
            self.recv_calls += 1
            if self.recv_calls == 1:
                raise BlockingIOError
            if self.recv_calls == 2:
                worker_socket.sendall(b"deadline-control")
            return parent_socket.recv(size, flags)

    def deadline_clock() -> float:
        nonlocal clock_calls
        clock_calls += 1
        if clock_calls <= 3:
            return 0.0
        if clock_calls == 4:
            return 1.0
        return 1.0 + time.monotonic() - cleanup_clock_started

    runner = ParentCommandRunner(monotonic=deadline_clock)
    try:
        with pytest.raises(CommandRunnerError, match="control socket"):
            runner.run(
                _command_spec("import time; time.sleep(10)", execution_timeout_seconds=0.1),
                project_root=tmp_path,
                overall_deadline=100.0,
                control_socket=DelayedControlSocket(),  # type: ignore[arg-type]
            )
        assert parent_socket.recv(32) == b"deadline-control"
    finally:
        runner.cleanup_active()
        parent_socket.close()
        worker_socket.close()


def test_command_runner_wakeup_fd_drains_without_false_interruption(
    tmp_path: Path,
) -> None:
    wakeup_read, wakeup_write = os.pipe()
    os.set_blocking(wakeup_read, False)
    try:
        os.write(wakeup_write, b"x")
        result = ParentCommandRunner().run(
            _command_spec("print('continued')"),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 2.0,
            signal_wakeup_fd=wakeup_read,
            interruption_requested=lambda: False,
        )
        assert result.stdout == "continued\n"
        os.fstat(wakeup_read)
        with pytest.raises(BlockingIOError):
            os.read(wakeup_read, 1)
    finally:
        os.close(wakeup_read)
        os.close(wakeup_write)


def test_command_cleanup_completes_before_injected_interruption_escapes(
    tmp_path: Path,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    lock_path = tmp_path / "held.lock"
    wakeup_read, wakeup_write = os.pipe()
    os.set_blocking(wakeup_read, False)
    spawned: list[subprocess.Popen[bytes]] = []
    selectors_seen: list[_RecordingSelector] = []
    pipe_fds: list[int] = []
    callback_calls = 0

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        assert _wait_until(process_ids_path.exists)
        os.write(wakeup_write, b"xy")
        return process

    def recording_pipe() -> tuple[int, int]:
        pair = os.pipe()
        pipe_fds.extend(pair)
        return pair

    def selector_factory() -> _RecordingSelector:
        selector = _RecordingSelector()
        selectors_seen.append(selector)
        return selector

    def interruption_requested() -> bool:
        nonlocal callback_calls
        callback_calls += 1
        return True

    runner = ParentCommandRunner(
        popen_factory=recording_spawn,
        pipe_factory=recording_pipe,
        selector_factory=selector_factory,
    )
    try:
        with pytest.raises(CommandRunnerError, match="interrupted"):
            runner.run(
                _command_spec(
                    _forking_source(
                        process_ids_path=process_ids_path,
                        lock_path=lock_path,
                        leader_exits=False,
                    )
                ),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
                signal_wakeup_fd=wakeup_read,
                interruption_requested=interruption_requested,
            )
        process_ids = _read_process_ids(process_ids_path)
        assert callback_calls == 1
        assert spawned[0].returncode is not None
        assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
        assert _group_absent(spawned[0].pid)
        _assert_lock_reacquirable(lock_path)
        assert all(not selector.get_map() for selector in selectors_seen)
        assert all(selector.closed for selector in selectors_seen)
        for file_descriptor in pipe_fds:
            with pytest.raises(OSError):
                os.fstat(file_descriptor)
        runner.cleanup_active()
        runner.cleanup_active()
    finally:
        os.close(wakeup_read)
        os.close(wakeup_write)


@pytest.mark.parametrize("inject_at", (signal.SIGTERM, signal.SIGKILL))
def test_command_cleanup_defers_interruption_arriving_during_group_sweep(
    tmp_path: Path,
    inject_at: int,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    lock_path = tmp_path / "held.lock"
    wakeup_read, wakeup_write = os.pipe()
    os.set_blocking(wakeup_read, False)
    spawned: list[subprocess.Popen[bytes]] = []
    interruption_state = False
    callback_calls = 0

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        assert _wait_until(process_ids_path.exists)
        return process

    def injecting_killpg(process_group_id: int, signal_number: int) -> None:
        nonlocal interruption_state
        if signal_number == inject_at:
            interruption_state = True
            os.write(wakeup_write, b"x")
        os.killpg(process_group_id, signal_number)

    def interruption_requested() -> bool:
        nonlocal callback_calls
        callback_calls += 1
        return interruption_state

    runner = ParentCommandRunner(
        popen_factory=recording_spawn,
        killpg_factory=injecting_killpg,
    )
    try:
        with pytest.raises(CommandRunnerError, match="interrupted"):
            runner.run(
                _command_spec(
                    _forking_source(
                        process_ids_path=process_ids_path,
                        lock_path=lock_path,
                        leader_exits=False,
                    ),
                    execution_timeout_seconds=0.1,
                ),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
                signal_wakeup_fd=wakeup_read,
                interruption_requested=interruption_requested,
            )
        process_ids = _read_process_ids(process_ids_path)
        assert callback_calls == 1
        assert spawned[0].returncode is not None
        assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
        assert _group_absent(spawned[0].pid)
        _assert_lock_reacquirable(lock_path)
        os.fstat(wakeup_read)
        with pytest.raises(BlockingIOError):
            os.read(wakeup_read, 1)
        runner.cleanup_active()
        runner.cleanup_active()
    finally:
        os.close(wakeup_read)
        os.close(wakeup_write)


def test_command_cleanup_checks_interruption_after_slow_spawn_sweep(
    tmp_path: Path,
) -> None:
    process_ids_path = tmp_path / "process-ids"
    lock_path = tmp_path / "held.lock"
    wakeup_read, wakeup_write = os.pipe()
    os.set_blocking(wakeup_read, False)
    spawned: list[subprocess.Popen[bytes]] = []
    interruption_state = False

    def slow_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        assert _wait_until(process_ids_path.exists)
        time.sleep(0.02)
        return process

    def injecting_killpg(process_group_id: int, signal_number: int) -> None:
        nonlocal interruption_state
        if signal_number == signal.SIGTERM:
            interruption_state = True
            os.write(wakeup_write, b"x")
        os.killpg(process_group_id, signal_number)

    runner = ParentCommandRunner(
        popen_factory=slow_spawn,
        killpg_factory=injecting_killpg,
    )
    try:
        with pytest.raises(CommandRunnerError, match="interrupted"):
            runner.run(
                _command_spec(
                    _forking_source(
                        process_ids_path=process_ids_path,
                        lock_path=lock_path,
                        leader_exits=False,
                    ),
                    spawn_budget_seconds=0.001,
                ),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
                signal_wakeup_fd=wakeup_read,
                interruption_requested=lambda: interruption_state,
            )
        process_ids = _read_process_ids(process_ids_path)
        assert spawned[0].returncode is not None
        assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
        assert _group_absent(spawned[0].pid)
        _assert_lock_reacquirable(lock_path)
        with pytest.raises(BlockingIOError):
            os.read(wakeup_read, 1)
    finally:
        runner.cleanup_active()
        os.close(wakeup_read)
        os.close(wakeup_write)


def test_command_cleanup_preserves_reused_fd_identity_and_is_idempotent(
    tmp_path: Path,
) -> None:
    replacement_fd: int | None = None

    def reuse_then_fail(file_descriptor: int, _: int) -> bytes:
        nonlocal replacement_fd
        if replacement_fd is None:
            os.close(file_descriptor)
            replacement_fd = os.open(os.devnull, os.O_RDONLY)
            assert replacement_fd == file_descriptor
            raise OSError("fd was externally replaced")
        return os.read(file_descriptor, 1)

    runner = ParentCommandRunner(read_factory=reuse_then_fail)
    result = runner.run(
        _command_spec("import os, time; os.write(1, b'x'); time.sleep(10)"),
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 2.0,
    )
    assert result.exit_code == 126
    assert replacement_fd is not None
    try:
        os.fstat(replacement_fd)
        runner.cleanup_active()
        runner.cleanup_active()
        os.fstat(replacement_fd)
    finally:
        os.close(replacement_fd)


def test_command_cleanup_error_retains_active_handle_for_retry(
    tmp_path: Path,
) -> None:
    allow_kill = False
    spawned: list[subprocess.Popen[bytes]] = []

    def recording_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)
        spawned.append(process)
        return process

    def gated_killpg(process_group_id: int, signal_number: int) -> None:
        if signal_number != signal.SIGKILL or allow_kill:
            os.killpg(process_group_id, signal_number)

    runner = ParentCommandRunner(
        popen_factory=recording_spawn,
        killpg_factory=gated_killpg,
    )
    original_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    with pytest.raises(CommandCleanupError):
        runner.run(
            _command_spec(
                "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                "time.sleep(10)",
                execution_timeout_seconds=0.05,
                kill_reap_seconds=0.02,
            ),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 2.0,
        )
    assert spawned[0].returncode is None
    assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == original_mask
    with pytest.raises(CommandRunnerError, match="active"):
        runner.run(
            _command_spec("raise AssertionError"),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 2.0,
        )

    allow_kill = True
    runner.cleanup_active()
    runner.cleanup_active()
    assert spawned[0].returncode is not None
    assert _group_absent(spawned[0].pid)


def test_command_runner_wrong_live_pgid_fails_closed_and_reaps_direct_leader(
    tmp_path: Path,
) -> None:
    parent_group_id = os.getpgrp()
    spawned: list[subprocess.Popen[bytes]] = []

    def invalid_spawn(
        argv: tuple[str, ...], **kwargs: object
    ) -> subprocess.Popen[bytes]:
        kwargs["start_new_session"] = False
        process = subprocess.Popen(argv, **kwargs)
        spawned.append(process)
        assert os.getpgid(process.pid) == parent_group_id
        return process

    def forbidden_killpg(*_: object) -> None:
        raise AssertionError("an untrusted parent PGID must never be signalled")

    runner = ParentCommandRunner(
        popen_factory=invalid_spawn,
        killpg_factory=forbidden_killpg,
    )
    try:
        with pytest.raises(CommandRunnerError, match="ownership"):
            runner.run(
                _command_spec("import time; time.sleep(10)"),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
            )
        assert spawned[0].returncode is not None
        assert os.getpgrp() == parent_group_id
        runner.cleanup_active()
        runner.cleanup_active()
    finally:
        if spawned and spawned[0].poll() is None:
            spawned[0].kill()
            spawned[0].wait(timeout=1.0)


def test_command_runner_fast_wrong_pgid_descendant_never_returns_success(
    tmp_path: Path,
) -> None:
    descendant_path = tmp_path / "descendant-pid"
    parent_group_id = os.getpgrp()
    spawned: list[subprocess.Popen[bytes]] = []
    descendant_pid: int | None = None
    source = "\n".join(
        (
            "import os, signal, time",
            "child_pid = os.fork()",
            "if child_pid == 0:",
            "    signal.signal(signal.SIGTERM, signal.SIG_IGN)",
            f"    with open({str(descendant_path)!r}, 'w') as pid_file:",
            "        pid_file.write(str(os.getpid()))",
            "        pid_file.flush()",
            "        os.fsync(pid_file.fileno())",
            "    while True: time.sleep(1)",
            "os._exit(0)",
        )
    )

    def invalid_spawn(
        argv: tuple[str, ...], **kwargs: object
    ) -> subprocess.Popen[bytes]:
        kwargs["start_new_session"] = False
        process = subprocess.Popen(argv, **kwargs)
        spawned.append(process)
        assert _wait_until(descendant_path.exists)
        time.sleep(0.02)
        return process

    def forbidden_killpg(*_: object) -> None:
        raise AssertionError("an untrusted parent PGID must never be signalled")

    runner = ParentCommandRunner(
        popen_factory=invalid_spawn,
        killpg_factory=forbidden_killpg,
    )
    try:
        with pytest.raises(CommandRunnerError, match="ownership"):
            runner.run(
                _command_spec(source),
                project_root=tmp_path,
                overall_deadline=time.monotonic() + 2.0,
            )
        descendant_pid = int(descendant_path.read_text())
        assert spawned[0].returncode == 0
        assert os.getpgid(descendant_pid) == parent_group_id
        assert os.getpgrp() == parent_group_id
    finally:
        runner.cleanup_active()
        if spawned and spawned[0].poll() is None:
            spawned[0].kill()
            spawned[0].wait(timeout=1.0)
        if descendant_pid is None and descendant_path.exists():
            descendant_pid = int(descendant_path.read_text())
        if descendant_pid is not None and not _process_non_running(descendant_pid):
            os.kill(descendant_pid, signal.SIGKILL)
            assert _wait_until(lambda: _process_non_running(descendant_pid))


def test_command_runner_rejects_non_posix_before_spawn(tmp_path: Path) -> None:
    spawn_called = False

    def forbidden_spawn(*_: object, **__: object) -> subprocess.Popen[bytes]:
        nonlocal spawn_called
        spawn_called = True
        raise AssertionError("spawn must not run")

    with pytest.raises(CommandRunnerError, match="POSIX"):
        ParentCommandRunner(
            platform_name="nt", popen_factory=forbidden_spawn
        ).run(
            _command_spec("raise AssertionError"),
            project_root=tmp_path,
            overall_deadline=time.monotonic() + 2.0,
        )
    assert spawn_called is False


async def _recv_exact(sock: socket.socket, size: int) -> bytes:
    loop = asyncio.get_running_loop()
    received = bytearray()
    while len(received) < size:
        chunk = await loop.sock_recv(sock, size - len(received))
        if not chunk:
            raise AssertionError("unexpected EOF in test parent")
        received.extend(chunk)
    return bytes(received)


async def _recv_one_wire_frame(sock: socket.socket) -> bytes:
    header = await _recv_exact(sock, 4)
    payload_length = struct.unpack("!I", header)[0]
    return header + await _recv_exact(sock, payload_length)


def _response(
    *,
    request_id: int,
    command_id: CommandId,
    result: ProbeResult | None = None,
) -> CommandResponse:
    probe_result = result or ProbeResult(
        exit_code=0,
        stdout="ok\n",
        stderr="",
        timed_out=False,
    )
    return CommandResponse(
        schema_version=RPC_SCHEMA_VERSION,
        kind="command_response",
        request_id=request_id,
        command_id=command_id,
        result=CommandResultWire(
            exit_code=probe_result.exit_code,
            stdout=probe_result.stdout,
            stderr=probe_result.stderr,
            timed_out=probe_result.timed_out,
        ),
    )


def test_rpc_probe_sends_exact_request_bytes_and_returns_matching_response() -> None:
    async def exercise() -> None:
        worker_socket, parent_socket = socket.socketpair()
        worker_socket.setblocking(False)
        parent_socket.setblocking(False)
        probe = RpcCommandProbe(worker_socket)
        expected_payload = (
            b'{"command_id":"git.branch","kind":"command_request",'
            b'"request_id":1,"schema_version":"project-preflight-rpc-v1"}'
        )
        expected_request = struct.pack("!I", len(expected_payload)) + expected_payload

        async def fake_parent() -> None:
            assert await _recv_one_wire_frame(parent_socket) == expected_request
            await asyncio.get_running_loop().sock_sendall(
                parent_socket,
                encode_frame(
                    _response(
                        request_id=1,
                        command_id=CommandId.GIT_BRANCH,
                        result=ProbeResult(0, "main\n", "", False),
                    )
                ),
            )

        parent_task = asyncio.create_task(fake_parent())
        try:
            result = await probe.run(
                ("git", "branch", "--show-current"),
                timeout_seconds=COMMAND_TIMEOUT_SECONDS,
            )
            await parent_task
            assert result == ProbeResult(0, "main", "", False)
            assert probe.request_count == 1
        finally:
            worker_socket.close()
            parent_socket.close()

    asyncio.run(exercise())


def test_rpc_probe_uses_consecutive_ids_and_rejects_non_registry_invocations() -> None:
    async def exercise() -> None:
        worker_socket, parent_socket = socket.socketpair()
        worker_socket.setblocking(False)
        parent_socket.setblocking(False)
        probe = RpcCommandProbe(worker_socket)

        async def fake_parent() -> None:
            decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
            observed: list[CommandRequest] = []
            for command_id in (CommandId.GIT_HEAD, CommandId.GIT_BRANCH):
                wire = await _recv_one_wire_frame(parent_socket)
                frames = decoder.feed(wire)
                assert len(frames) == 1
                request = frames[0]
                assert isinstance(request, CommandRequest)
                observed.append(request)
                await asyncio.get_running_loop().sock_sendall(
                    parent_socket,
                    encode_frame(
                        _response(
                            request_id=request.request_id,
                            command_id=command_id,
                        )
                    ),
                )
            assert [(item.request_id, item.command_id) for item in observed] == [
                (1, CommandId.GIT_HEAD),
                (2, CommandId.GIT_BRANCH),
            ]

        parent_task = asyncio.create_task(fake_parent())
        try:
            with pytest.raises(ValueError, match="registry"):
                await probe.run(
                    ("git", "status"),
                    timeout_seconds=COMMAND_TIMEOUT_SECONDS,
                )
            with pytest.raises(ValueError, match="registry"):
                await probe.run(
                    ("git", "rev-parse", "HEAD"),
                    timeout_seconds=COMMAND_TIMEOUT_SECONDS - 0.1,
                )
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(
                    asyncio.get_running_loop().sock_recv(parent_socket, 1),
                    timeout=0.01,
                )

            await probe.run(
                ("git", "rev-parse", "HEAD"),
                timeout_seconds=COMMAND_TIMEOUT_SECONDS,
            )
            await probe.run(
                ("git", "branch", "--show-current"),
                timeout_seconds=COMMAND_TIMEOUT_SECONDS,
            )
            await parent_task
            assert probe.request_count == 2
        finally:
            worker_socket.close()
            parent_socket.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "failure_kind",
    ("request_id", "command_id", "eof", "malformed", "oversized", "trailing"),
)
def test_rpc_probe_protocol_failures_permanently_close_socket(
    failure_kind: str,
) -> None:
    async def exercise() -> None:
        worker_socket, parent_socket = socket.socketpair()
        worker_socket.setblocking(False)
        parent_socket.setblocking(False)
        probe = RpcCommandProbe(worker_socket)

        async def fake_parent() -> None:
            await _recv_one_wire_frame(parent_socket)
            if failure_kind == "eof":
                parent_socket.close()
                return
            if failure_kind == "request_id":
                payload = encode_frame(
                    _response(request_id=2, command_id=CommandId.GIT_HEAD)
                )
            elif failure_kind == "command_id":
                payload = encode_frame(
                    _response(request_id=1, command_id=CommandId.GIT_BRANCH)
                )
            elif failure_kind == "malformed":
                payload = struct.pack("!I", 1) + b"{"
            elif failure_kind == "oversized":
                payload = struct.pack("!I", GENERAL_FRAME_MAX_BYTES + 1)
            else:
                payload = (
                    encode_frame(
                        _response(request_id=1, command_id=CommandId.GIT_HEAD)
                    )
                    + b"x"
                )
            await asyncio.get_running_loop().sock_sendall(parent_socket, payload)

        parent_task = asyncio.create_task(fake_parent())
        try:
            with pytest.raises(RuntimeError, match="RPC protocol failure"):
                await probe.run(
                    ("git", "rev-parse", "HEAD"),
                    timeout_seconds=COMMAND_TIMEOUT_SECONDS,
                )
            await parent_task
            assert worker_socket.fileno() == -1
            with pytest.raises(RuntimeError, match="unavailable"):
                await probe.run(
                    ("git", "rev-parse", "HEAD"),
                    timeout_seconds=COMMAND_TIMEOUT_SECONDS,
                )
        finally:
            worker_socket.close()
            parent_socket.close()

    asyncio.run(exercise())


def test_rpc_probe_single_flight_and_parent_silence_end_on_caller_cancellation() -> None:
    async def exercise() -> None:
        worker_socket, parent_socket = socket.socketpair()
        worker_socket.setblocking(False)
        parent_socket.setblocking(False)
        probe = RpcCommandProbe(worker_socket)
        first = asyncio.create_task(
            probe.run(
                ("git", "rev-parse", "HEAD"),
                timeout_seconds=COMMAND_TIMEOUT_SECONDS,
            )
        )
        second: asyncio.Task[ProbeResult] | None = None
        try:
            await _recv_one_wire_frame(parent_socket)
            second = asyncio.create_task(
                probe.run(
                    ("git", "branch", "--show-current"),
                    timeout_seconds=COMMAND_TIMEOUT_SECONDS,
                )
            )
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(
                    asyncio.get_running_loop().sock_recv(parent_socket, 1),
                    timeout=0.02,
                )
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            with pytest.raises(RuntimeError, match="unavailable"):
                await second
            assert worker_socket.fileno() == -1
        finally:
            if not first.done():
                first.cancel()
            if second is not None and not second.done():
                second.cancel()
            worker_socket.close()
            parent_socket.close()

    asyncio.run(exercise())


def test_rpc_probe_request_send_backpressure_is_bounded_and_closes_socket() -> None:
    worker_socket, parent_socket = socket.socketpair()
    worker_socket.setblocking(False)
    parent_socket.setblocking(False)
    try:
        while True:
            try:
                worker_socket.send(b"x" * 4096)
            except BlockingIOError:
                break
        probe = RpcCommandProbe(worker_socket)
        started = time.monotonic()
        with pytest.raises(RuntimeError, match="RPC protocol failure"):
            asyncio.run(
                probe.run(
                    ("git", "rev-parse", "HEAD"),
                    timeout_seconds=COMMAND_TIMEOUT_SECONDS,
                )
            )
        assert time.monotonic() - started < 1.5
        assert worker_socket.fileno() == -1
    finally:
        worker_socket.close()
        parent_socket.close()


def test_open_inherited_control_socket_accepts_only_unix_stream_and_owns_fd(
    tmp_path: Path,
) -> None:
    parent_socket, child_socket = socket.socketpair()
    inherited_fd = child_socket.detach()
    opened = open_inherited_control_socket(inherited_fd)
    try:
        assert opened.family == socket.AF_UNIX
        assert opened.type & socket.SOCK_STREAM == socket.SOCK_STREAM
        assert opened.getblocking() is False
    finally:
        opened.close()
        parent_socket.close()
    with pytest.raises(OSError):
        os.fstat(inherited_fd)

    regular_path = tmp_path / "not-a-socket"
    regular_path.write_bytes(b"")
    regular_fd = os.open(regular_path, os.O_RDONLY)
    with pytest.raises(ValueError, match="control socket"):
        open_inherited_control_socket(regular_fd)
    with pytest.raises(OSError):
        os.fstat(regular_fd)
    with pytest.raises(ValueError, match="control socket"):
        open_inherited_control_socket(-1)

    internet_stream = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    datagram_peer, unix_datagram = socket.socketpair(
        socket.AF_UNIX,
        socket.SOCK_DGRAM,
    )
    try:
        for wrong_socket in (internet_stream, unix_datagram):
            wrong_fd = wrong_socket.detach()
            try:
                opened_wrong = open_inherited_control_socket(wrong_fd)
            except ValueError:
                pass
            else:
                opened_wrong.close()
                pytest.fail("non-AF_UNIX-stream descriptor was accepted")
            with pytest.raises(OSError):
                os.fstat(wrong_fd)
    finally:
        internet_stream.close()
        unix_datagram.close()
        datagram_peer.close()


def test_send_final_report_uses_shared_partial_write_and_backpressure_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.operations.preflight_rpc as rpc

    sender, receiver = socket.socketpair()
    expected = encode_frame(_final())
    tracker = _TrackingSelector()
    scripted = _ScriptedSocket(
        sender,
        [2, BlockingIOError(), len(expected) - 2],
    )
    monkeypatch.setattr(rpc.selectors, "DefaultSelector", lambda: tracker)
    try:
        send_final_report(
            scripted,
            _final().report,
            request_count=1,
            deadline=time.monotonic() + 1.0,
        )
        assert scripted.sent == expected
        assert tracker.select_calls == 1
        assert tracker.closed is True
    finally:
        sender.close()
        receiver.close()


def test_send_final_report_expires_at_monotonic_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.operations.preflight_rpc as rpc

    sender, receiver = socket.socketpair()
    tracker = _TrackingSelector()
    scripted = _ScriptedSocket(sender, [BlockingIOError()])
    clock_values = iter((0.0, 1.0))
    monkeypatch.setattr(rpc.selectors, "DefaultSelector", lambda: tracker)
    monkeypatch.setattr(rpc.time, "monotonic", lambda: next(clock_values))
    try:
        with pytest.raises(TimeoutError):
            send_final_report(
                scripted,
                _final().report,
                request_count=1,
                deadline=0.5,
            )
        assert tracker.closed is True
    finally:
        sender.close()
        receiver.close()


_SUPERVISOR_CHECK_SHAPES = (
    ("git.branch", ("local",)),
    ("git.baseline_ancestor", ("local",)),
    ("git.clean", ("local",)),
    ("python.version", ("local",)),
    ("uv.lock", ("local",)),
    ("package.import", ("local",)),
    ("config.required_keys", ("local",)),
    ("secret.gitleaks", ("local",)),
    ("docker.daemon", ("integration",)),
    ("postgres.connectivity", ("integration",)),
    ("postgres.migration_head", ("integration",)),
    ("redis.connectivity", ("integration",)),
    ("object_storage.connectivity", ("integration",)),
    ("feishu.live_scope", ("live",)),
    ("model.live_scope", ("live",)),
    ("connector.live_scope", ("live",)),
)


def _supervisor_report(
    *,
    commit_sha: str = "a" * 40,
    config_status: PreflightStatus = PreflightStatus.MISCONFIGURED,
) -> PreflightReport:
    checks = tuple(
        PreflightCheck(
            check_id=check_id,
            required_for=required_for,
            status=(
                config_status
                if check_id == "config.required_keys"
                else (
                    PreflightStatus.UNAVAILABLE
                    if required_for == ("live",)
                    else PreflightStatus.READY
                )
            ),
            detail="fixture_detail",
        )
        for check_id, required_for in _SUPERVISOR_CHECK_SHAPES
    )
    return PreflightReport(
        schema_version="project-preflight-v1",
        commit_sha=commit_sha,
        checks=checks,
        local_status=(
            PreflightStatus.READY
            if config_status is PreflightStatus.READY
            else config_status
        ),
        integration_status=PreflightStatus.READY,
        live_status=PreflightStatus.UNAVAILABLE,
    )


def _write_rpc_supervisor_worker(
    tmp_path: Path,
    name: str,
    *,
    requests: tuple[tuple[int, CommandId], ...],
    report: PreflightReport,
    wait_for_each_response: bool = True,
    trailing: bytes = b"",
    partial_final: bool = False,
    exit_code: int = 0,
) -> str:
    request_values = tuple((request_id, command_id.value) for request_id, command_id in requests)
    source_root = Path(__file__).resolve().parents[3]
    source = f"""
import socket, struct, sys
sys.path.insert(0, {str(source_root)!r})
from app.operations.preflight import PreflightReport
from app.operations.preflight_rpc import (
    RPC_SCHEMA_VERSION, CommandId, CommandRequest, FinalReportFrame, encode_frame
)

def recv_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise SystemExit(9)
        data.extend(chunk)
    return bytes(data)

def recv_frame(sock):
    header = recv_exact(sock, 4)
    return header + recv_exact(sock, struct.unpack('!I', header)[0])

fd = int(sys.argv[sys.argv.index('--control-fd') + 1])
control = socket.socket(fileno=fd)
control.setblocking(True)
for request_id, command_id in {request_values!r}:
    control.sendall(encode_frame(CommandRequest(
        schema_version=RPC_SCHEMA_VERSION,
        kind='command_request',
        request_id=request_id,
        command_id=CommandId(command_id),
    )))
    if {wait_for_each_response!r}:
        recv_frame(control)
report = PreflightReport.model_validate_json({report.model_dump_json()!r})
if {partial_final!r}:
    control.sendall(struct.pack('!I', 20) + b'{{')
else:
    control.sendall(encode_frame(FinalReportFrame(
        schema_version=RPC_SCHEMA_VERSION,
        kind='final_report',
        request_count={len(requests)!r},
        report=report,
    )))
    if {trailing!r}:
        control.sendall({trailing!r})
control.shutdown(socket.SHUT_WR)
control.close()
raise SystemExit({exit_code!r})
"""
    (tmp_path / f"{name}.py").write_text(source, encoding="utf-8")
    return name


def _write_raw_rpc_supervisor_worker(
    tmp_path: Path,
    name: str,
    *,
    wire: bytes,
    linger_seconds: float = 0.0,
    exit_code: int = 0,
) -> str:
    source = f"""
import socket, sys, time
fd = int(sys.argv[sys.argv.index('--control-fd') + 1])
control = socket.socket(fileno=fd)
control.setblocking(True)
if {wire!r}:
    control.sendall({wire!r})
control.shutdown(socket.SHUT_WR)
time.sleep({linger_seconds!r})
control.close()
raise SystemExit({exit_code!r})
"""
    (tmp_path / f"{name}.py").write_text(source, encoding="utf-8")
    return name


class _SupervisorRecordingRunner:
    def __init__(self, *, events: list[str] | None = None) -> None:
        self.specs: list[CommandSpec] = []
        self.cleanup_calls = 0
        self.events = events

    def run(self, spec: CommandSpec, **kwargs: object) -> ProbeResult:
        assert Path(str(kwargs["project_root"])).is_absolute()
        assert kwargs["control_socket"] is not None
        assert type(kwargs["signal_wakeup_fd"]) is int
        assert callable(kwargs["interruption_requested"])
        self.specs.append(spec)
        if self.events is not None:
            self.events.append(f"command:{spec.command_id.value}")
        stdout = "a" * 40 if spec.command_id is CommandId.GIT_HEAD else ""
        return ProbeResult(0, stdout, "", False)

    def cleanup_active(self) -> None:
        self.cleanup_calls += 1
        if self.events is not None:
            self.events.append("command_cleanup")


class _RecordingWorkerPopen:
    def __init__(self) -> None:
        self.calls: list[tuple[object, dict[str, object]]] = []
        self.processes: list[subprocess.Popen[bytes]] = []
        self.groups: list[tuple[int, int]] = []

    def __call__(self, argv: object, **kwargs: object) -> subprocess.Popen[bytes]:
        self.calls.append((argv, dict(kwargs)))
        process = subprocess.Popen(argv, **kwargs)  # type: ignore[arg-type]
        self.processes.append(process)
        self.groups.append((process.pid, os.getpgid(process.pid)))
        return process


class _CloseFailureSocket:
    def __init__(self, wrapped: socket.socket) -> None:
        self.wrapped = wrapped
        self.failed = False

    def __getattr__(self, name: str) -> object:
        return getattr(self.wrapped, name)

    def close(self) -> None:
        self.wrapped.close()
        if not self.failed:
            self.failed = True
            raise OSError("credential=must-not-leak")


def _rpc_supervisor(
    *,
    worker_module: str,
    runner: _SupervisorRecordingRunner,
    popen_factory: Callable[..., subprocess.Popen[bytes]] = subprocess.Popen,
    platform_name: str = os.name,
    send_frame: Callable[..., None] = send_frame_with_deadline,
) -> ProductionPreflightSupervisor:
    return ProductionPreflightSupervisor(
        worker_module=worker_module,
        command_runner=runner,  # type: ignore[arg-type]
        worker_spawn_budget_seconds=0.5,
        worker_execution_timeout_seconds=1.0,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.3,
        platform_name=platform_name,
        popen_factory=popen_factory,
        send_frame=send_frame,
    )


def test_rpc_supervisor_happy_sequence_binds_worker_and_fds(tmp_path: Path) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_happy_worker",
        requests=tuple((index, spec.command_id) for index, spec in enumerate(COMMAND_SPECS[:8], 1)),
        report=report,
    )
    runner = _SupervisorRecordingRunner()
    popen = _RecordingWorkerPopen()

    observed = _rpc_supervisor(
        worker_module=module,
        runner=runner,
        popen_factory=popen,
    ).collect(project_root=tmp_path)

    assert observed == report
    assert tuple(spec.command_id for spec in runner.specs) == tuple(
        spec.command_id for spec in COMMAND_SPECS[:8]
    )
    assert len(popen.calls) == 1
    argv, kwargs = popen.calls[0]
    assert tuple(argv) == (
        sys.executable,
        "-m",
        module,
        "--project-root",
        str(tmp_path.resolve()),
        "--control-fd",
        str(kwargs["pass_fds"][0]),
    )
    assert kwargs["cwd"] == tmp_path.resolve()
    assert kwargs["close_fds"] is True
    assert len(kwargs["pass_fds"]) == 1
    assert kwargs["start_new_session"] is True
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["stdout"] == subprocess.DEVNULL
    assert kwargs["stderr"] == subprocess.DEVNULL
    assert popen.groups[0][0] == popen.groups[0][1]
    assert popen.processes[0].returncode == 0
    assert runner.cleanup_calls >= 1


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal boundary")
def test_rpc_supervisor_borrows_existing_signal_owner_without_restoring_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_borrowed_signal_owner_worker",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
    )
    boundary = _SignalBoundary.install()
    read_fd = boundary.read_fd.number
    write_fd = boundary.write_fd.number

    def forbidden_second_owner(cls: type[_SignalBoundary]) -> _SignalBoundary:
        del cls
        raise AssertionError("borrowed supervisor installed a second signal owner")

    monkeypatch.setattr(
        _SignalBoundary,
        "install",
        classmethod(forbidden_second_owner),
    )
    try:
        observed = _rpc_supervisor(
            worker_module=module,
            runner=_SupervisorRecordingRunner(),
        ).collect(project_root=tmp_path)

        assert observed == report
        assert _active_signal_boundary() is boundary
        assert boundary.restored is False
        assert boundary.read_fd.still_owned()
        assert boundary.write_fd.still_owned()
    finally:
        boundary.restore()

    assert _active_signal_boundary() is None
    for file_descriptor in (read_fd, write_fd):
        with pytest.raises(OSError):
            os.fstat(file_descriptor)


@pytest.mark.parametrize(
    "mode",
    ("out_of_order", "duplicate", "missing", "commit_mismatch", "trailing", "partial"),
)
def test_rpc_supervisor_rejects_sequence_and_terminal_binding_failures(
    tmp_path: Path,
    mode: str,
) -> None:
    requests = tuple((index, spec.command_id) for index, spec in enumerate(COMMAND_SPECS[:8], 1))
    report = _supervisor_report(commit_sha="b" * 40 if mode == "commit_mismatch" else "a" * 40)
    if mode == "out_of_order":
        requests = ((2, CommandId.GIT_HEAD),)
    elif mode == "duplicate":
        requests = ((1, CommandId.GIT_HEAD), (1, CommandId.GIT_BRANCH))
    elif mode == "missing":
        requests = ((1, CommandId.GIT_HEAD),)
    module = _write_rpc_supervisor_worker(
        tmp_path,
        f"rpc_invalid_{mode}",
        requests=requests,
        report=report,
        trailing=b"x" if mode == "trailing" else b"",
        partial_final=mode == "partial",
    )
    runner = _SupervisorRecordingRunner()

    with pytest.raises(PreflightSupervisorError):
        _rpc_supervisor(worker_module=module, runner=runner).collect(project_root=tmp_path)

    assert runner.cleanup_calls >= 1


def test_rpc_supervisor_requires_alembic_only_for_ready_config(tmp_path: Path) -> None:
    report = _supervisor_report(config_status=PreflightStatus.READY)
    missing_module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_missing_alembic",
        requests=tuple((index, spec.command_id) for index, spec in enumerate(COMMAND_SPECS[:8], 1)),
        report=report,
    )
    with pytest.raises(PreflightSupervisorError):
        _rpc_supervisor(
            worker_module=missing_module,
            runner=_SupervisorRecordingRunner(),
        ).collect(project_root=tmp_path)

    complete_module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_with_alembic",
        requests=tuple((index, spec.command_id) for index, spec in enumerate(COMMAND_SPECS, 1)),
        report=report,
    )
    assert _rpc_supervisor(
        worker_module=complete_module,
        runner=_SupervisorRecordingRunner(),
    ).collect(project_root=tmp_path) == report


def test_rpc_supervisor_rejects_nonzero_worker_after_bound_final(
    tmp_path: Path,
) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_nonzero_after_final",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
        exit_code=7,
    )

    with pytest.raises(PreflightSupervisorError):
        _rpc_supervisor(
            worker_module=module,
            runner=_SupervisorRecordingRunner(),
        ).collect(project_root=tmp_path)


def test_rpc_supervisor_rejects_non_posix_before_socket_or_spawn(tmp_path: Path) -> None:
    runner = _SupervisorRecordingRunner()

    def forbidden_spawn(*_: object, **__: object) -> subprocess.Popen[bytes]:
        raise AssertionError("worker must not spawn")

    with pytest.raises(PreflightSupervisorError, match="POSIX"):
        _rpc_supervisor(
            worker_module="must_not_spawn",
            runner=runner,
            popen_factory=forbidden_spawn,
            platform_name="nt",
        ).collect(project_root=tmp_path)
    assert runner.specs == []


def test_rpc_supervisor_bounds_response_send_and_cleans_worker(tmp_path: Path) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_response_backpressure",
        requests=((1, CommandId.GIT_HEAD),),
        report=report,
    )
    runner = _SupervisorRecordingRunner()
    popen = _RecordingWorkerPopen()

    def blocked_send(*_: object, **__: object) -> None:
        raise TimeoutError("injected response deadline")

    with pytest.raises(PreflightSupervisorError):
        _rpc_supervisor(
            worker_module=module,
            runner=runner,
            popen_factory=popen,
            send_frame=blocked_send,
        ).collect(project_root=tmp_path)
    assert popen.processes[0].returncode is not None
    assert runner.cleanup_calls >= 1


def test_rpc_supervisor_execution_deadline_starts_after_spawn_returns(
    tmp_path: Path,
) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_worker_after_allowed_spawn",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
    )

    def delayed_spawn(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        time.sleep(0.04)
        return subprocess.Popen(*args, **kwargs)  # type: ignore[arg-type]

    supervisor = ProductionPreflightSupervisor(
        worker_module=module,
        command_runner=_SupervisorRecordingRunner(),  # type: ignore[arg-type]
        worker_spawn_budget_seconds=0.1,
        worker_execution_timeout_seconds=1.0,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.3,
        platform_name=os.name,
        popen_factory=delayed_spawn,
    )

    assert supervisor.collect(project_root=tmp_path) == report


def test_rpc_supervisor_composes_finite_bounded_response_deadlines(
    tmp_path: Path,
) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_bounded_response_deadlines",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
    )
    observed_deadlines: list[tuple[float, float]] = []

    def recording_send(
        control_socket: socket.socket,
        frame: object,
        *,
        deadline: float,
    ) -> None:
        observed_now = time.monotonic()
        assert deadline != float("inf")
        assert observed_now < deadline
        assert deadline <= observed_now + RPC_SEND_TIMEOUT_SECONDS
        observed_deadlines.append((observed_now, deadline))
        send_frame_with_deadline(
            control_socket,
            frame,  # type: ignore[arg-type]
            deadline=deadline,
        )

    observed = _rpc_supervisor(
        worker_module=module,
        runner=_SupervisorRecordingRunner(),
        send_frame=recording_send,
    ).collect(project_root=tmp_path)

    assert observed == report
    assert len(observed_deadlines) == 8


@pytest.mark.parametrize(
    ("mode", "wire"),
    (
        ("malformed", struct.pack("!I", 1) + b"{"),
        ("oversized", struct.pack("!I", GENERAL_FRAME_MAX_BYTES + 1)),
        (
            "unknown",
            struct.pack("!I", 91)
            + b'{"schema_version":"project-preflight-rpc-v1","kind":"command_request",'
            + b'"request_id":1,"command_id":"unknown"}',
        ),
        ("partial_header", b"\x00\x00"),
        ("partial_payload", struct.pack("!I", 20) + b"{"),
        ("early_eof", b""),
    ),
)
def test_rpc_supervisor_rejects_raw_frame_and_eof_failures(
    tmp_path: Path,
    mode: str,
    wire: bytes,
) -> None:
    if mode == "unknown":
        payload = wire[4:]
        wire = struct.pack("!I", len(payload)) + payload
    module = _write_raw_rpc_supervisor_worker(
        tmp_path,
        f"rpc_raw_{mode}",
        wire=wire,
    )
    runner = _SupervisorRecordingRunner()

    with pytest.raises(PreflightSupervisorError):
        _rpc_supervisor(worker_module=module, runner=runner).collect(
            project_root=tmp_path
        )

    assert runner.specs == []
    assert runner.cleanup_calls >= 1


@pytest.mark.parametrize("mode", ("check", "scope", "request_count"))
def test_rpc_supervisor_rejects_final_report_binding_mismatches(
    tmp_path: Path,
    mode: str,
) -> None:
    report = _supervisor_report()
    requests = tuple(
        (index, spec.command_id) for index, spec in enumerate(COMMAND_SPECS[:8], 1)
    )
    if mode == "check":
        changed = report.checks[0].model_copy(update={"check_id": "git.wrong"})
        report = report.model_copy(update={"checks": (changed, *report.checks[1:])})
    elif mode == "scope":
        changed = report.checks[0].model_copy(
            update={"required_for": ("integration",)}
        )
        report = report.model_copy(update={"checks": (changed, *report.checks[1:])})
    request_count = 7 if mode == "request_count" else len(requests)
    module = _write_rpc_supervisor_worker(
        tmp_path,
        f"rpc_final_mismatch_{mode}",
        requests=requests,
        report=report,
    )
    if mode == "request_count":
        module_path = tmp_path / f"{module}.py"
        module_path.write_text(
            module_path.read_text(encoding="utf-8").replace(
                f"request_count={len(requests)!r}",
                f"request_count={request_count!r}",
            ),
            encoding="utf-8",
        )

    with pytest.raises(PreflightSupervisorError):
        _rpc_supervisor(
            worker_module=module,
            runner=_SupervisorRecordingRunner(),
        ).collect(project_root=tmp_path)


def test_rpc_supervisor_spawn_oserror_closes_both_socket_endpoints(
    tmp_path: Path,
) -> None:
    endpoint_fds: list[int] = []

    def recording_socketpair(*args: object) -> tuple[socket.socket, socket.socket]:
        endpoints = socket.socketpair(*args)  # type: ignore[arg-type]
        endpoint_fds.extend(endpoint.fileno() for endpoint in endpoints)
        return endpoints

    def failing_spawn(*_: object, **__: object) -> subprocess.Popen[bytes]:
        raise OSError("token=must-not-leak")

    supervisor = ProductionPreflightSupervisor(
        worker_module="must_not_spawn",
        command_runner=_SupervisorRecordingRunner(),  # type: ignore[arg-type]
        platform_name=os.name,
        popen_factory=failing_spawn,
        socketpair_factory=recording_socketpair,
    )
    with pytest.raises(PreflightSupervisorError) as raised:
        supervisor.collect(project_root=tmp_path)

    assert "token" not in str(raised.value)
    assert len(endpoint_fds) == 2
    for file_descriptor in endpoint_fds:
        with pytest.raises(OSError):
            os.fstat(file_descriptor)


def test_rpc_supervisor_child_endpoint_close_failure_reaps_worker_and_fds(
    tmp_path: Path,
) -> None:
    module = _write_raw_rpc_supervisor_worker(
        tmp_path,
        "rpc_child_close_failure",
        wire=b"",
        linger_seconds=5.0,
    )
    endpoint_fds: list[int] = []
    child_wrapper: _CloseFailureSocket | None = None

    def failing_child_socketpair(
        *args: object,
    ) -> tuple[socket.socket, socket.socket]:
        nonlocal child_wrapper
        parent, child = socket.socketpair(*args)  # type: ignore[arg-type]
        endpoint_fds.extend((parent.fileno(), child.fileno()))
        child_wrapper = _CloseFailureSocket(child)
        return parent, child_wrapper  # type: ignore[return-value]

    popen = _RecordingWorkerPopen()
    supervisor = ProductionPreflightSupervisor(
        worker_module=module,
        command_runner=_SupervisorRecordingRunner(),  # type: ignore[arg-type]
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.3,
        platform_name=os.name,
        popen_factory=popen,
        socketpair_factory=failing_child_socketpair,
    )
    with pytest.raises(PreflightSupervisorError):
        supervisor.collect(project_root=tmp_path)

    assert child_wrapper is not None and child_wrapper.failed is True
    assert popen.processes[0].returncode is not None
    assert _group_absent(popen.groups[0][1])
    for file_descriptor in endpoint_fds:
        with pytest.raises(OSError):
            os.fstat(file_descriptor)


def test_rpc_supervisor_preserves_first_cleanup_error_over_primary_and_later_close(
    tmp_path: Path,
) -> None:
    module = _write_raw_rpc_supervisor_worker(
        tmp_path,
        "rpc_cleanup_error_precedence",
        wire=b"",
        linger_seconds=0.2,
    )
    first_cleanup_error = OSError("first-cleanup-secret=must-not-leak")
    endpoint_fds: list[int] = []
    parent_wrapper: _CloseFailureSocket | None = None

    class FailingCleanupRunner(_SupervisorRecordingRunner):
        def cleanup_active(self) -> None:
            self.cleanup_calls += 1
            raise first_cleanup_error

    def failing_parent_socketpair(
        *args: object,
    ) -> tuple[socket.socket, socket.socket]:
        nonlocal parent_wrapper
        parent, child = socket.socketpair(*args)  # type: ignore[arg-type]
        endpoint_fds.extend((parent.fileno(), child.fileno()))
        parent_wrapper = _CloseFailureSocket(parent)
        return parent_wrapper, child  # type: ignore[return-value]

    popen = _RecordingWorkerPopen()
    with pytest.raises(
        PreflightSupervisorError,
        match=r"^preflight supervisor cleanup failed$",
    ) as raised:
        ProductionPreflightSupervisor(
            worker_module=module,
            command_runner=FailingCleanupRunner(),  # type: ignore[arg-type]
            worker_spawn_budget_seconds=0.5,
            worker_execution_timeout_seconds=1.0,
            worker_terminate_grace_seconds=0.05,
            worker_kill_reap_seconds=0.3,
            platform_name=os.name,
            popen_factory=popen,
            socketpair_factory=failing_parent_socketpair,
        ).collect(project_root=tmp_path)

    assert raised.value.__cause__ is first_cleanup_error
    assert "second-close-secret" not in str(raised.value)
    assert parent_wrapper is not None and parent_wrapper.failed is True
    assert popen.processes[0].returncode is not None
    assert _group_absent(popen.groups[0][1])
    for file_descriptor in endpoint_fds:
        with pytest.raises(OSError):
            os.fstat(file_descriptor)


@pytest.mark.parametrize("mode", ("eof", "malformed", "early_second"))
def test_rpc_supervisor_cleans_active_command_before_worker_on_control_failure(
    tmp_path: Path,
    mode: str,
) -> None:
    process_ids_path = tmp_path / f"active-{mode}.ids"
    lock_path = tmp_path / f"active-{mode}.lock"
    command_source = _forking_source(
        process_ids_path=process_ids_path,
        lock_path=lock_path,
        leader_exits=False,
    )
    first = encode_frame(_request(1))
    if mode == "malformed":
        wire = first + struct.pack("!I", 1) + b"{"
    elif mode == "early_second":
        wire = first + encode_frame(
            CommandRequest(
                schema_version=RPC_SCHEMA_VERSION,
                kind="command_request",
                request_id=2,
                command_id=CommandId.GIT_BRANCH,
            )
        )
    else:
        wire = first
    module = _write_raw_rpc_supervisor_worker(
        tmp_path,
        f"rpc_active_{mode}",
        wire=wire,
        linger_seconds=5.0,
    )
    command_pipe_fds: list[int] = []
    command_group_evidence: list[tuple[int, int, int, int]] = []

    def recording_pipe() -> tuple[int, int]:
        pair = os.pipe()
        command_pipe_fds.extend(pair)
        return pair

    def recording_command_spawn(
        *args: object, **kwargs: object
    ) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(*args, **kwargs)  # type: ignore[arg-type]
        assert _wait_until(process_ids_path.exists)
        leader_pid, descendant_pid = _read_process_ids(process_ids_path)
        command_group_evidence.append(
            (
                leader_pid,
                os.getpgid(leader_pid),
                descendant_pid,
                os.getpgid(descendant_pid),
            )
        )
        return process

    delegate = ParentCommandRunner(
        popen_factory=recording_command_spawn,
        pipe_factory=recording_pipe,
    )
    worker_popen = _RecordingWorkerPopen()
    cleanup_evidence: list[str] = []

    class ActiveCommandRunner:
        def run(self, spec: CommandSpec, **kwargs: object) -> ProbeResult:
            replacement = replace(
                spec,
                argv=(sys.executable, "-c", command_source),
                execution_timeout_seconds=2.0,
                terminate_grace_seconds=0.05,
                kill_reap_seconds=0.3,
            )
            try:
                return delegate.run(replacement, **kwargs)  # type: ignore[arg-type]
            except CommandRunnerError:
                assert worker_popen.processes[0].poll() is None
                cleanup_evidence.append("command_before_worker")
                raise

        def cleanup_active(self) -> None:
            delegate.cleanup_active()

    supervisor = ProductionPreflightSupervisor(
        worker_module=module,
        command_runner=ActiveCommandRunner(),  # type: ignore[arg-type]
        worker_spawn_budget_seconds=0.5,
        worker_execution_timeout_seconds=2.0,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.3,
        platform_name=os.name,
        popen_factory=worker_popen,
    )
    with pytest.raises(PreflightSupervisorError):
        supervisor.collect(project_root=tmp_path)

    command_ids = _read_process_ids(process_ids_path)
    assert cleanup_evidence == ["command_before_worker"]
    assert command_group_evidence == [
        (command_ids[0], command_ids[0], command_ids[1], command_ids[0])
    ]
    assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in command_ids)
    assert _group_absent(command_ids[0])
    _assert_lock_reacquirable(lock_path)
    assert worker_popen.processes[0].returncode is not None
    assert _group_absent(worker_popen.groups[0][1])
    for file_descriptor in command_pipe_fds:
        with pytest.raises(OSError):
            os.fstat(file_descriptor)
    delegate.cleanup_active()
    delegate.cleanup_active()


def test_rpc_supervisor_restores_exact_handlers_wakeup_fd_mask_and_fds(
    tmp_path: Path,
) -> None:
    report = _supervisor_report()
    module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_signal_restore",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
    )
    old_handlers = {
        signal_number: signal.getsignal(signal_number)
        for signal_number in (signal.SIGINT, signal.SIGTERM)
    }
    old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    previous_wakeup = signal.set_wakeup_fd(-1)
    wakeup_read, wakeup_write = os.pipe()
    os.set_blocking(wakeup_read, False)
    os.set_blocking(wakeup_write, False)
    handled: list[int] = []

    def previous_handler(signum: int, _: object) -> None:
        handled.append(signum)

    target_mask = set(old_mask) | {signal.SIGUSR1}
    try:
        for signal_number in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signal_number, previous_handler)
        signal.set_wakeup_fd(wakeup_write, warn_on_full_buffer=False)
        signal.pthread_sigmask(signal.SIG_SETMASK, target_mask)
        stable_fds = set(os.listdir("/dev/fd"))

        observed = _rpc_supervisor(
            worker_module=module,
            runner=_SupervisorRecordingRunner(),
        ).collect(project_root=tmp_path)

        assert observed == report
        assert handled == []
        for signal_number in (signal.SIGINT, signal.SIGTERM):
            assert signal.getsignal(signal_number) is previous_handler
        assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == target_mask
        restored_wakeup = signal.set_wakeup_fd(-1)
        assert restored_wakeup == wakeup_write
        signal.set_wakeup_fd(restored_wakeup, warn_on_full_buffer=False)
        assert set(os.listdir("/dev/fd")) == stable_fds
    finally:
        signal.set_wakeup_fd(previous_wakeup, warn_on_full_buffer=False)
        signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
        for signal_number, handler in old_handlers.items():
            signal.signal(signal_number, handler)
        os.close(wakeup_read)
        os.close(wakeup_write)


@pytest.mark.skipif(os.name != "posix", reason="POSIX controlled PGID boundary")
def test_rpc_supervisor_wrong_worker_pgid_fails_closed_without_group_signal(
    tmp_path: Path,
) -> None:
    source_root = Path(__file__).resolve().parents[3]
    report = _supervisor_report()
    worker_module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_wrong_worker_pgid",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
    )
    parent_module = "rpc_wrong_worker_pgid_parent"
    parent_source = f"""
import os, pathlib, socket, subprocess, sys
sys.path.insert(0, {str(source_root)!r})
import app.operations.preflight_supervisor as supervisor_module
from app.operations.preflight import ProbeResult
from app.operations.preflight_rpc import CommandId
from app.operations.preflight_supervisor import (
    PreflightSupervisorError, ProductionPreflightSupervisor
)

processes = []
endpoint_fds = []
caller_pgid = os.getpgrp()
def wrong_group_spawn(*args, **kwargs):
    kwargs['start_new_session'] = False
    process = subprocess.Popen(*args, **kwargs)
    processes.append(process)
    assert os.getpgid(process.pid) == caller_pgid
    return process
def recording_socketpair(*args):
    endpoints = socket.socketpair(*args)
    endpoint_fds.extend(endpoint.fileno() for endpoint in endpoints)
    return endpoints
def forbidden_killpg(*args):
    raise AssertionError(f'caller process group must not be signalled: {{args!r}}')
supervisor_module.os.killpg = forbidden_killpg

class Runner:
    def run(self, spec, **kwargs):
        del kwargs
        stdout = 'a' * 40 if spec.command_id is CommandId.GIT_HEAD else ''
        return ProbeResult(0, stdout, '', False)
    def cleanup_active(self):
        pass

try:
    supervisor = ProductionPreflightSupervisor(
        worker_module={worker_module!r},
        command_runner=Runner(),
        worker_spawn_budget_seconds=0.5,
        worker_execution_timeout_seconds=2.0,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.3,
        platform_name='posix',
        popen_factory=wrong_group_spawn,
        socketpair_factory=recording_socketpair,
    )
    try:
        supervisor.collect(project_root=pathlib.Path({str(tmp_path)!r}))
    except PreflightSupervisorError as exc:
        assert str(exc) == 'worker process group is invalid'
    else:
        raise SystemExit(8)
    assert len(processes) == 1
    assert processes[0].returncode is not None
    assert os.getpgrp() == caller_pgid
    for file_descriptor in endpoint_fds:
        try:
            os.fstat(file_descriptor)
        except OSError:
            pass
        else:
            raise AssertionError(f'endpoint remained open: {{file_descriptor}}')
finally:
    for process in processes:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=1.0)
"""
    (tmp_path / f"{parent_module}.py").write_text(parent_source, encoding="utf-8")
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(source_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )

    parent = subprocess.run(
        [sys.executable, "-m", parent_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=3.0,
        check=False,
    )

    assert parent.returncode == 0
    assert parent.stdout == b""
    assert parent.stderr == b""


@pytest.mark.skipif(os.name != "posix", reason="POSIX controlled signal boundary")
def test_rpc_supervisor_controlled_signals_cover_active_and_cleanup_windows(
    tmp_path: Path,
) -> None:
    source_root = Path(__file__).resolve().parents[3]
    worker_lock_path = tmp_path / "signal-worker.lock"
    worker_ids_path = tmp_path / "signal-worker.ids"
    command_lock_path = tmp_path / "signal-command.lock"
    command_ids_path = tmp_path / "signal-command.ids"
    non_target_path = tmp_path / "signal-non-target"
    command_term_path = tmp_path / "signal-command-term"
    command_kill_path = tmp_path / "signal-command-kill"
    worker_term_path = tmp_path / "signal-worker-term"
    worker_kill_path = tmp_path / "signal-worker-kill"
    endpoint_close_path = tmp_path / "signal-endpoint-close"
    restored_path = tmp_path / "signal-restored"
    command_source = _forking_source(
        process_ids_path=command_ids_path,
        lock_path=command_lock_path,
        leader_exits=False,
    )
    worker_module = "rpc_controlled_signal_worker"
    worker_source = f"""
import fcntl, os, pathlib, signal, socket, sys, time
sys.path.insert(0, {str(source_root)!r})
from app.operations.preflight_rpc import (
    RPC_SCHEMA_VERSION, CommandId, CommandRequest, encode_frame
)
lock_fd = os.open({str(worker_lock_path)!r}, os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(lock_fd, fcntl.LOCK_EX)
signal.signal(signal.SIGTERM, signal.SIG_IGN)
pathlib.Path({str(worker_ids_path)!r}).write_text(
    f'{{os.getpid()}} {{os.getpgrp()}}'
)
fd = int(sys.argv[sys.argv.index('--control-fd') + 1])
control = socket.socket(fileno=fd)
control.setblocking(True)
control.sendall(encode_frame(CommandRequest(
    schema_version=RPC_SCHEMA_VERSION,
    kind='command_request',
    request_id=1,
    command_id=CommandId.GIT_HEAD,
)))
while True:
    time.sleep(1)
"""
    (tmp_path / f"{worker_module}.py").write_text(worker_source, encoding="utf-8")
    parent_module = "rpc_controlled_signal_parent"
    parent_source = f"""
import os, pathlib, signal, socket, time
from dataclasses import replace
import sys
sys.path.insert(0, {str(source_root)!r})
import app.operations.preflight_supervisor as supervisor_module
from app.operations.preflight_supervisor import (
    ParentCommandRunner, PreflightSupervisorError, ProductionPreflightSupervisor
)

target_calls = []
def target_handler(signum, frame):
    del frame
    target_calls.append(signum)
def non_target_handler(signum, frame):
    del signum, frame
    pathlib.Path({str(non_target_path)!r}).write_text('handled')

target_signals = (signal.SIGINT, signal.SIGTERM)
old_handlers = {{number: signal.getsignal(number) for number in target_signals}}
old_usr1 = signal.getsignal(signal.SIGUSR1)
old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
previous_wakeup = signal.set_wakeup_fd(-1)
wakeup_read, wakeup_write = os.pipe()
os.set_blocking(wakeup_read, False)
os.set_blocking(wakeup_write, False)
try:
    for number in target_signals:
        signal.signal(number, target_handler)
    signal.signal(signal.SIGUSR1, non_target_handler)
    signal.set_wakeup_fd(wakeup_write, warn_on_full_buffer=False)
    expected_mask = set(old_mask) | {{signal.SIGUSR2}}
    signal.pthread_sigmask(signal.SIG_SETMASK, expected_mask)
    stable_fds = set(os.listdir('/dev/fd'))

    def command_killpg(process_group_id, signal_number):
        if signal_number == signal.SIGTERM:
            pathlib.Path({str(command_term_path)!r}).write_text('term')
        elif signal_number == signal.SIGKILL:
            pathlib.Path({str(command_kill_path)!r}).write_text('kill')
        os.killpg(process_group_id, signal_number)
        if signal_number == signal.SIGKILL:
            time.sleep(0.12)

    command_runner = ParentCommandRunner(killpg_factory=command_killpg)
    original_specs = supervisor_module.COMMAND_SPECS
    supervisor_module.COMMAND_SPECS = (
        replace(
            original_specs[0],
            argv=(sys.executable, '-c', {command_source!r}),
            execution_timeout_seconds=5.0,
            terminate_grace_seconds=0.12,
            kill_reap_seconds=0.3,
        ),
        *original_specs[1:],
    )

    class ClosingSocket:
        def __init__(self, wrapped):
            self.wrapped = wrapped
        def __getattr__(self, name):
            return getattr(self.wrapped, name)
        def close(self):
            pathlib.Path({str(endpoint_close_path)!r}).write_text('close')
            time.sleep(0.12)
            self.wrapped.close()

    def socketpair_factory(*args):
        parent, child = socket.socketpair(*args)
        return ClosingSocket(parent), child

    class AuditedSupervisor(ProductionPreflightSupervisor):
        def _signal_worker_group(self, process_group_id, signal_number):
            if signal_number == signal.SIGTERM:
                pathlib.Path({str(worker_term_path)!r}).write_text('term')
            elif signal_number == signal.SIGKILL:
                pathlib.Path({str(worker_kill_path)!r}).write_text('kill')
            super()._signal_worker_group(process_group_id, signal_number)
            if signal_number == signal.SIGKILL:
                time.sleep(0.12)

    supervisor = AuditedSupervisor(
        worker_module={worker_module!r},
        command_runner=command_runner,
        worker_spawn_budget_seconds=0.5,
        worker_execution_timeout_seconds=5.0,
        worker_terminate_grace_seconds=0.12,
        worker_kill_reap_seconds=0.3,
        platform_name='posix',
        socketpair_factory=socketpair_factory,
    )
    try:
        supervisor.collect(project_root=pathlib.Path({str(tmp_path)!r}))
    except PreflightSupervisorError:
        pass
    else:
        raise AssertionError('controlled interruption unexpectedly succeeded')
    finally:
        supervisor_module.COMMAND_SPECS = original_specs

    assert target_calls == []
    assert all(signal.getsignal(number) is target_handler for number in target_signals)
    assert signal.getsignal(signal.SIGUSR1) is non_target_handler
    assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == expected_mask
    restored_wakeup = signal.set_wakeup_fd(-1)
    assert restored_wakeup == wakeup_write
    signal.set_wakeup_fd(restored_wakeup, warn_on_full_buffer=False)
    assert set(os.listdir('/dev/fd')) == stable_fds
    pathlib.Path({str(restored_path)!r}).write_text('restored')
finally:
    signal.set_wakeup_fd(previous_wakeup, warn_on_full_buffer=False)
    signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
    for number, handler in old_handlers.items():
        signal.signal(number, handler)
    signal.signal(signal.SIGUSR1, old_usr1)
    os.close(wakeup_read)
    os.close(wakeup_write)
"""
    (tmp_path / f"{parent_module}.py").write_text(parent_source, encoding="utf-8")
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(source_root), str(tmp_path), environment.get("PYTHONPATH", ""))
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
    process_ids: tuple[int, ...] = ()
    try:
        assert _wait_until(command_ids_path.exists, 2.0)
        command_ids = _read_process_ids(command_ids_path)
        worker_pid, worker_pgid = _read_process_ids(worker_ids_path)
        process_ids = (*command_ids, worker_pid)
        assert os.getpgid(command_ids[0]) == command_ids[0]
        assert os.getpgid(command_ids[1]) == command_ids[0]
        assert worker_pid == worker_pgid

        os.kill(parent.pid, signal.SIGUSR1)
        assert _wait_until(non_target_path.exists, 1.0)
        assert parent.poll() is None
        os.kill(parent.pid, signal.SIGINT)

        for marker, signum in (
            (command_term_path, signal.SIGTERM),
            (command_kill_path, signal.SIGINT),
            (worker_term_path, signal.SIGTERM),
            (worker_kill_path, signal.SIGINT),
            (endpoint_close_path, signal.SIGTERM),
        ):
            assert _wait_until(marker.exists, 2.0)
            os.kill(parent.pid, signum)
        os.kill(parent.pid, signal.SIGINT)
        stdout, stderr = parent.communicate(timeout=2.0)

        assert parent.returncode == 0
        assert stdout == b""
        assert stderr == b""
        assert restored_path.read_text(encoding="utf-8") == "restored"
        assert all(_wait_until(lambda pid=pid: _process_non_running(pid)) for pid in process_ids)
        assert _group_absent(command_ids[0])
        assert _group_absent(worker_pgid)
        _assert_lock_reacquirable(command_lock_path)
        _assert_lock_reacquirable(worker_lock_path)
    finally:
        if parent.poll() is None:
            os.killpg(parent.pid, signal.SIGKILL)
            parent.communicate(timeout=0.5)
        for process_id in process_ids:
            if not _process_non_running(process_id):
                os.kill(process_id, signal.SIGKILL)


@pytest.mark.skipif(os.name != "posix", reason="POSIX controlled signal boundary")
def test_rpc_supervisor_classifies_signal_arriving_at_restore_entry(
    tmp_path: Path,
) -> None:
    source_root = Path(__file__).resolve().parents[3]
    report = _supervisor_report()
    worker_module = _write_rpc_supervisor_worker(
        tmp_path,
        "rpc_restore_entry_signal_worker",
        requests=tuple(
            (index, spec.command_id)
            for index, spec in enumerate(COMMAND_SPECS[:8], 1)
        ),
        report=report,
    )
    parent_module = "rpc_restore_entry_signal_parent"
    parent_source = f"""
import os, pathlib, signal, sys
sys.path.insert(0, {str(source_root)!r})
import app.operations.preflight_supervisor as supervisor_module
from app.operations.preflight import ProbeResult
from app.operations.preflight_rpc import CommandId
from app.operations.preflight_supervisor import (
    PreflightSupervisorError, ProductionPreflightSupervisor
)

class Runner:
    def run(self, spec, **kwargs):
        del kwargs
        stdout = 'a' * 40 if spec.command_id is CommandId.GIT_HEAD else ''
        return ProbeResult(0, stdout, '', False)
    def cleanup_active(self):
        pass

original_restore = supervisor_module._SignalBoundary.restore
def signal_at_restore_entry(boundary):
    os.kill(os.getpid(), signal.SIGINT)
    assert boundary.interrupted is True
    original_restore(boundary)
supervisor_module._SignalBoundary.restore = signal_at_restore_entry
try:
    supervisor = ProductionPreflightSupervisor(
        worker_module={worker_module!r},
        command_runner=Runner(),
        worker_spawn_budget_seconds=0.5,
        worker_execution_timeout_seconds=2.0,
        worker_terminate_grace_seconds=0.05,
        worker_kill_reap_seconds=0.3,
        platform_name='posix',
    )
    try:
        supervisor.collect(project_root=pathlib.Path({str(tmp_path)!r}))
    except PreflightSupervisorError as exc:
        if str(exc) != 'preflight supervisor interrupted':
            raise SystemExit(7)
    else:
        raise SystemExit(8)
finally:
    supervisor_module._SignalBoundary.restore = original_restore
"""
    (tmp_path / f"{parent_module}.py").write_text(parent_source, encoding="utf-8")
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(source_root), str(tmp_path), environment.get("PYTHONPATH", ""))
    )

    parent = subprocess.run(
        [sys.executable, "-m", parent_module],
        cwd=tmp_path,
        env=environment,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=3.0,
        check=False,
    )

    assert parent.returncode == 0
    assert parent.stdout == b""
    assert parent.stderr == b""


@pytest.mark.skipif(os.name != "posix", reason="POSIX process-group boundary")
def test_rpc_supervisor_success_sweeps_lingering_worker_descendant(
    tmp_path: Path,
) -> None:
    lock_path = tmp_path / "rpc-success-descendant.lock"
    ready_path = tmp_path / "rpc-success-descendant.ready"
    ids_path = tmp_path / "rpc-success-descendant.ids"
    report = _supervisor_report()
    source_root = Path(__file__).resolve().parents[3]
    requests = tuple(
        (index, spec.command_id.value)
        for index, spec in enumerate(COMMAND_SPECS[:8], 1)
    )
    descendant_source = (
        "import fcntl, os, pathlib, signal, time; "
        f"handle=open({str(lock_path)!r}, 'w'); "
        "fcntl.flock(handle, fcntl.LOCK_EX); "
        f"pathlib.Path({str(ready_path)!r}).write_text(str(os.getpid())); "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(10)"
    )
    worker_module = "rpc_success_lingering_descendant"
    worker_source = f"""
import os, pathlib, socket, struct, subprocess, sys
sys.path.insert(0, {str(source_root)!r})
from app.operations.preflight import PreflightReport
from app.operations.preflight_rpc import (
    RPC_SCHEMA_VERSION, CommandId, CommandRequest, FinalReportFrame, encode_frame
)

def recv_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise SystemExit(9)
        data.extend(chunk)
    return bytes(data)

def recv_frame(sock):
    header = recv_exact(sock, 4)
    return header + recv_exact(sock, struct.unpack('!I', header)[0])

descendant = subprocess.Popen(
    [sys.executable, '-c', {descendant_source!r}],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    close_fds=True,
)
ready = pathlib.Path({str(ready_path)!r})
deadline = __import__('time').monotonic() + 1.0
while not ready.exists() and __import__('time').monotonic() < deadline:
    __import__('time').sleep(0.005)
pathlib.Path({str(ids_path)!r}).write_text(
    f'{{os.getpid()}} {{os.getpgrp()}} {{descendant.pid}} {{os.getpgid(descendant.pid)}}'
)
fd = int(sys.argv[sys.argv.index('--control-fd') + 1])
control = socket.socket(fileno=fd)
control.setblocking(True)
for request_id, command_id in {requests!r}:
    control.sendall(encode_frame(CommandRequest(
        schema_version=RPC_SCHEMA_VERSION,
        kind='command_request',
        request_id=request_id,
        command_id=CommandId(command_id),
    )))
    recv_frame(control)
report = PreflightReport.model_validate_json({report.model_dump_json()!r})
control.sendall(encode_frame(FinalReportFrame(
    schema_version=RPC_SCHEMA_VERSION,
    kind='final_report',
    request_count={len(requests)!r},
    report=report,
)))
control.shutdown(socket.SHUT_WR)
control.close()
"""
    (tmp_path / f"{worker_module}.py").write_text(worker_source, encoding="utf-8")
    endpoint_fds: list[int] = []
    selectors_seen: list[_RecordingSelector] = []

    def recording_socketpair(*args: object) -> tuple[socket.socket, socket.socket]:
        endpoints = socket.socketpair(*args)  # type: ignore[arg-type]
        endpoint_fds.extend(endpoint.fileno() for endpoint in endpoints)
        return endpoints

    def recording_selector() -> _RecordingSelector:
        observed = _RecordingSelector()
        selectors_seen.append(observed)
        return observed

    popen = _RecordingWorkerPopen()
    worker_pgid: int | None = None
    descendant_pid: int | None = None
    try:
        observed = ProductionPreflightSupervisor(
            worker_module=worker_module,
            command_runner=_SupervisorRecordingRunner(),  # type: ignore[arg-type]
            worker_spawn_budget_seconds=0.5,
            worker_execution_timeout_seconds=2.0,
            worker_terminate_grace_seconds=0.05,
            worker_kill_reap_seconds=0.3,
            platform_name=os.name,
            popen_factory=popen,
            socketpair_factory=recording_socketpair,
            selector_factory=recording_selector,
        ).collect(project_root=tmp_path)
        worker_pid, worker_pgid, descendant_pid, descendant_pgid = _read_process_ids(
            ids_path
        )

        assert observed == report
        assert (worker_pid, worker_pgid) == (worker_pid, worker_pid)
        assert descendant_pgid == worker_pid
        assert popen.processes[0].returncode == 0
        assert _wait_until(lambda: _process_non_running(descendant_pid))
        assert _group_absent(worker_pgid)
        _assert_lock_reacquirable(lock_path)
        assert all(selector.closed for selector in selectors_seen)
        assert all(not selector.get_map() for selector in selectors_seen)
        for file_descriptor in endpoint_fds:
            with pytest.raises(OSError):
                os.fstat(file_descriptor)
    finally:
        if worker_pgid is None and ids_path.exists():
            _, worker_pgid, descendant_pid, _ = _read_process_ids(ids_path)
        if worker_pgid is not None and not _group_absent(worker_pgid):
            os.killpg(worker_pgid, signal.SIGKILL)
        if descendant_pid is not None:
            _wait_until(lambda: _process_non_running(descendant_pid))

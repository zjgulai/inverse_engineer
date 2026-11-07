from __future__ import annotations

import errno
import os
import selectors
import signal
import socket
import stat
import subprocess
import sys
import time
from collections.abc import Callable
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from pathlib import Path
from types import FrameType
from typing import Any

from app.operations.preflight import PreflightReport, PreflightStatus, ProbeResult
from app.operations.preflight_rpc import (
    COMMAND_SPECS,
    GENERAL_FRAME_MAX_BYTES,
    RPC_SCHEMA_VERSION,
    RPC_SEND_TIMEOUT_SECONDS,
    CommandId,
    CommandRequest,
    CommandResponse,
    CommandResultWire,
    CommandSpec,
    FinalReportFrame,
    RpcFrameDecoder,
    encode_frame,
    send_frame_with_deadline,
)

_SELECT_POLL_SECONDS = 0.01
_WAIT_POLL_SECONDS = 0.005
_SIGNALS_BLOCKED_DURING_CLEANUP = frozenset({signal.SIGINT, signal.SIGTERM})
_WORKER_MODULE = "scripts.project_preflight_worker"
_WORKER_SPAWN_BUDGET_SECONDS = 2.0
_WORKER_EXECUTION_TIMEOUT_SECONDS = 90.0
_WORKER_TERMINATE_GRACE_SECONDS = 0.5
_WORKER_KILL_REAP_SECONDS = 1.0
_SignalHandler = Callable[[int, FrameType | None], Any] | int | None


class CommandRunnerError(RuntimeError):
    """The parent command boundary could not safely complete a command."""


class CommandCleanupError(CommandRunnerError):
    """The parent could not prove that an active command group disappeared."""


class PreflightSupervisorError(RuntimeError):
    """The parent could not obtain one trusted, fully cleaned preflight report."""


@dataclass(slots=True)
class _OwnedFd:
    number: int
    identity: tuple[int, int, int, int]
    closed: bool = False

    @classmethod
    def capture(cls, number: int) -> _OwnedFd:
        descriptor_stat = os.fstat(number)
        return cls(
            number=number,
            identity=(
                descriptor_stat.st_dev,
                descriptor_stat.st_ino,
                stat.S_IFMT(descriptor_stat.st_mode),
                descriptor_stat.st_rdev,
            ),
        )

    def still_owned(self) -> bool:
        if self.closed:
            return False
        try:
            descriptor_stat = os.fstat(self.number)
        except OSError as exc:
            if exc.errno == errno.EBADF:
                self.closed = True
                return False
            return False
        return self.identity == (
            descriptor_stat.st_dev,
            descriptor_stat.st_ino,
            stat.S_IFMT(descriptor_stat.st_mode),
            descriptor_stat.st_rdev,
        )

    def close_once(self) -> None:
        if not self.still_owned():
            self.closed = True
            return
        try:
            os.close(self.number)
        except OSError as exc:
            if exc.errno != errno.EBADF:
                raise
        finally:
            self.closed = True


@dataclass(slots=True)
class _ActiveCommand:
    process: subprocess.Popen[bytes]
    process_group_id: int
    spec: CommandSpec
    selector: selectors.BaseSelector
    owned_fds: tuple[_OwnedFd, ...]
    readers: dict[int, tuple[_OwnedFd, int]]
    registered: set[int | socket.socket] = field(default_factory=set)
    captured: tuple[bytearray, bytearray] = field(
        default_factory=lambda: (bytearray(), bytearray())
    )
    capture_failure: str | None = None
    group_validated: bool = False


class ParentCommandRunner:
    """Synchronously execute one parent-owned POSIX command group at a time."""

    def __init__(
        self,
        *,
        platform_name: str = os.name,
        popen_factory: Callable[..., subprocess.Popen[bytes]] = subprocess.Popen,
        pipe_factory: Callable[[], tuple[int, int]] = os.pipe,
        read_factory: Callable[[int, int], bytes] = os.read,
        selector_factory: Callable[[], selectors.BaseSelector] = (
            selectors.DefaultSelector
        ),
        killpg_factory: Callable[[int, int], None] = os.killpg,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._platform_name = platform_name
        self._popen_factory = popen_factory
        self._trust_stdlib_session_contract = popen_factory is subprocess.Popen
        self._pipe_factory = pipe_factory
        self._read_factory = read_factory
        self._selector_factory = selector_factory
        self._killpg = killpg_factory
        self._monotonic = monotonic
        self._sleep = sleep
        self._active: _ActiveCommand | None = None

    def run(
        self,
        spec: CommandSpec,
        *,
        project_root: Path,
        overall_deadline: float,
        control_socket: socket.socket | None = None,
        signal_wakeup_fd: int | None = None,
        interruption_requested: Callable[[], bool] | None = None,
    ) -> ProbeResult:
        if self._platform_name != "posix":
            raise CommandRunnerError("command runner requires POSIX")
        if self._active is not None:
            raise CommandRunnerError("a command is already active")
        trusted_root = self._resolve_project_root(project_root)

        selector = self._selector_factory()
        owned_fds: list[_OwnedFd] = []
        read_ends: list[_OwnedFd] = []
        write_ends: list[_OwnedFd] = []
        try:
            for _ in range(2):
                read_number, write_number = self._pipe_factory()
                read_end = _OwnedFd.capture(read_number)
                write_end = _OwnedFd.capture(write_number)
                owned_fds.extend((read_end, write_end))
                read_ends.append(read_end)
                write_ends.append(write_end)
                os.set_blocking(read_number, False)
        except OSError:
            self._close_unstarted(selector, owned_fds)
            return self._safe_result(126)

        spawn_started = self._monotonic()
        try:
            process = self._popen_factory(
                spec.argv,
                cwd=trusted_root,
                shell=False,
                stdin=subprocess.DEVNULL,
                stdout=write_ends[0].number,
                stderr=write_ends[1].number,
                close_fds=True,
                start_new_session=True,
            )
        except FileNotFoundError:
            self._close_unstarted(selector, owned_fds)
            return self._safe_result(127)
        except OSError:
            self._close_unstarted(selector, owned_fds)
            return self._safe_result(126)
        spawn_finished = self._monotonic()

        handle = _ActiveCommand(
            process=process,
            process_group_id=process.pid,
            spec=spec,
            selector=selector,
            owned_fds=tuple(owned_fds),
            readers={
                read_end.number: (read_end, stream_index)
                for stream_index, read_end in enumerate(read_ends)
            },
        )
        self._active = handle
        for write_end in write_ends:
            write_end.close_once()

        try:
            self._validate_process_group(handle)
        except CommandRunnerError as exc:
            if self._cleanup_and_check_interruption(
                signal_wakeup_fd=signal_wakeup_fd,
                interruption_requested=interruption_requested,
            ):
                raise CommandRunnerError("command execution was interrupted") from exc
            raise

        try:
            self._register_capture_sources(
                handle,
                control_socket=control_socket,
                signal_wakeup_fd=signal_wakeup_fd,
            )
        except (OSError, ValueError, KeyError) as exc:
            if self._cleanup_and_check_interruption(
                signal_wakeup_fd=signal_wakeup_fd,
                interruption_requested=interruption_requested,
            ):
                raise CommandRunnerError("command execution was interrupted") from exc
            return self._safe_result(126)

        if control_socket is not None and self._control_socket_active(control_socket):
            if self._cleanup_and_check_interruption(
                signal_wakeup_fd=signal_wakeup_fd,
                interruption_requested=interruption_requested,
            ):
                raise CommandRunnerError("command execution was interrupted")
            raise CommandRunnerError(
                "control socket changed while command was active"
            )

        if self._monotonic() >= overall_deadline:
            if self._cleanup_and_check_interruption(
                signal_wakeup_fd=signal_wakeup_fd,
                interruption_requested=interruption_requested,
            ):
                raise CommandRunnerError("command execution was interrupted")
            raise CommandRunnerError("overall deadline expired during command spawn")

        if spawn_finished - spawn_started > spec.spawn_budget_seconds:
            if self._cleanup_and_check_interruption(
                signal_wakeup_fd=signal_wakeup_fd,
                interruption_requested=interruption_requested,
            ):
                raise CommandRunnerError("command execution was interrupted")
            return self._safe_result(126)

        command_deadline = spawn_finished + spec.execution_timeout_seconds
        effective_deadline = min(overall_deadline, command_deadline)
        deadline_kind = (
            "overall" if overall_deadline < command_deadline else "command"
        )
        outcome = "leader_exit"
        leader_exit_code: int | None = None

        while True:
            if control_socket is not None and self._control_socket_active(
                control_socket
            ):
                outcome = "control_socket"
                break

            leader_exit_code = process.poll()
            if leader_exit_code is not None:
                if self._monotonic() >= effective_deadline:
                    outcome = (
                        "control_socket"
                        if control_socket is not None
                        and self._control_socket_active(control_socket)
                        else f"{deadline_kind}_deadline"
                    )
                    break
                outcome = "leader_exit"
                drain_state = self._drain_available(handle)
                if drain_state is not None:
                    outcome = drain_state
                break

            remaining_seconds = effective_deadline - self._monotonic()
            if remaining_seconds <= 0:
                outcome = (
                    "control_socket"
                    if control_socket is not None
                    and self._control_socket_active(control_socket)
                    else f"{deadline_kind}_deadline"
                )
                break

            try:
                events = handle.selector.select(
                    min(_SELECT_POLL_SECONDS, remaining_seconds)
                )
            except OSError:
                outcome = "read_error"
                break

            if control_socket is not None and self._control_socket_active(
                control_socket
            ):
                outcome = "control_socket"
                break

            for key, _ in events:
                source_kind, source_value = key.data
                if source_kind == "control":
                    continue
                if source_kind == "wakeup":
                    wakeup_open = self._drain_wakeup_fd(int(source_value))
                    if not wakeup_open:
                        self._unregister(handle, int(source_value))
                    if interruption_requested is not None:
                        try:
                            interrupted = interruption_requested()
                        except BaseException:
                            outcome = "interrupted"
                            break
                        if interrupted:
                            outcome = "interrupted"
                            break
            if outcome != "leader_exit":
                break

            for key, _ in events:
                source_kind, source_value = key.data
                if source_kind != "stream":
                    continue
                read_state = self._read_stream(handle, int(source_value))
                if read_state is not None:
                    outcome = read_state
                    break
            if outcome != "leader_exit":
                break

            if process.poll() is not None:
                leader_exit_code = process.returncode
                if self._monotonic() >= effective_deadline:
                    outcome = (
                        "control_socket"
                        if control_socket is not None
                        and self._control_socket_active(control_socket)
                        else f"{deadline_kind}_deadline"
                    )
                    break
                drain_state = self._drain_available(handle)
                if drain_state is not None:
                    outcome = drain_state
                break

        interrupted_after_cleanup = self._cleanup_and_check_interruption(
            signal_wakeup_fd=signal_wakeup_fd,
            interruption_requested=interruption_requested,
            interruption_already_observed=outcome == "interrupted",
        )
        if interrupted_after_cleanup:
            outcome = "interrupted"

        if outcome == "leader_exit" and handle.capture_failure is not None:
            outcome = handle.capture_failure

        if outcome == "overall_deadline":
            raise CommandRunnerError("overall deadline expired during command")
        if outcome == "control_socket":
            raise CommandRunnerError("control socket changed while command was active")
        if outcome == "interrupted":
            raise CommandRunnerError("command execution was interrupted")
        if outcome == "command_deadline":
            return self._safe_result(124, timed_out=True)
        if outcome in {"overflow", "read_error"}:
            return self._safe_result(126)

        if leader_exit_code is None:
            raise CommandRunnerError("command leader exit was not observed")
        result = ProbeResult(
            exit_code=leader_exit_code,
            stdout=handle.captured[0].decode("utf-8", errors="replace"),
            stderr=handle.captured[1].decode("utf-8", errors="replace"),
            timed_out=False,
        )
        if not self._response_fits(spec, result):
            return self._safe_result(126)
        return result

    def cleanup_active(self) -> None:
        handle = self._active
        if handle is None:
            return

        previous_mask = signal.pthread_sigmask(
            signal.SIG_BLOCK,
            _SIGNALS_BLOCKED_DURING_CLEANUP,
        )
        try:
            if handle.group_validated:
                self._sweep_active_group(handle)
            else:
                self._sweep_unvalidated_leader(handle)
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)

    def _cleanup_and_check_interruption(
        self,
        *,
        signal_wakeup_fd: int | None,
        interruption_requested: Callable[[], bool] | None,
        interruption_already_observed: bool = False,
    ) -> bool:
        self.cleanup_active()
        if signal_wakeup_fd is not None:
            self._drain_wakeup_fd(signal_wakeup_fd)
        if interruption_already_observed:
            return True
        if interruption_requested is None:
            return False
        try:
            return interruption_requested()
        except BaseException:
            return True

    def _resolve_project_root(self, project_root: Path) -> Path:
        try:
            trusted_root = project_root.resolve(strict=True)
        except OSError as exc:
            raise CommandRunnerError("project root is unavailable") from exc
        if not trusted_root.is_dir():
            raise CommandRunnerError("project root is not a directory")
        return trusted_root

    def _validate_process_group(self, handle: _ActiveCommand) -> None:
        try:
            process_group_id = os.getpgid(handle.process.pid)
        except OSError as exc:
            handle.process.poll()
            if (
                isinstance(exc, ProcessLookupError)
                and self._trust_stdlib_session_contract
                and handle.process.returncode is not None
            ):
                # Popen(start_new_session=True) is the authoritative stdlib
                # session contract. A very short command may be unobservable
                # by getpgid after exec without invalidating that contract.
                handle.group_validated = True
                return
            raise CommandRunnerError(
                "command process group ownership could not be verified"
            ) from exc
        if process_group_id != handle.process_group_id:
            raise CommandRunnerError("command process group ownership is invalid")
        handle.group_validated = True

    def _register_capture_sources(
        self,
        handle: _ActiveCommand,
        *,
        control_socket: socket.socket | None,
        signal_wakeup_fd: int | None,
    ) -> None:
        for read_number, (_, stream_index) in handle.readers.items():
            handle.selector.register(
                read_number,
                selectors.EVENT_READ,
                ("stream", stream_index),
            )
            handle.registered.add(read_number)
        if control_socket is not None:
            handle.selector.register(
                control_socket,
                selectors.EVENT_READ,
                ("control", control_socket),
            )
            handle.registered.add(control_socket)
        if signal_wakeup_fd is not None:
            handle.selector.register(
                signal_wakeup_fd,
                selectors.EVENT_READ,
                ("wakeup", signal_wakeup_fd),
            )
            handle.registered.add(signal_wakeup_fd)

    def _read_stream(self, handle: _ActiveCommand, stream_index: int) -> str | None:
        reader_entry = next(
            (
                (read_number, reader)
                for read_number, reader in handle.readers.items()
                if reader[1] == stream_index
            ),
            None,
        )
        if reader_entry is None:
            return None
        read_number, _ = reader_entry
        retained = len(handle.captured[0]) + len(handle.captured[1])
        remaining = max(0, handle.spec.capture_limit_bytes - retained)
        try:
            chunk = self._read_factory(read_number, remaining + 1)
        except BlockingIOError:
            return None
        except OSError:
            handle.capture_failure = "read_error"
            return "read_error"
        if not chunk:
            self._close_reader(handle, read_number)
            return None
        handle.captured[stream_index].extend(chunk[:remaining])
        if len(chunk) > remaining:
            handle.capture_failure = "overflow"
            return "overflow"
        return None

    def _drain_available(self, handle: _ActiveCommand) -> str | None:
        while True:
            made_progress = False
            for read_number, (_, stream_index) in tuple(handle.readers.items()):
                retained_before = len(handle.captured[0]) + len(handle.captured[1])
                readers_before = len(handle.readers)
                state = self._read_stream(handle, stream_index)
                if state in {"overflow", "read_error"}:
                    return state
                retained_after = len(handle.captured[0]) + len(handle.captured[1])
                if retained_after != retained_before or len(handle.readers) != readers_before:
                    made_progress = True
                if read_number not in handle.readers:
                    made_progress = True
            if not made_progress:
                return None

    def _control_socket_active(self, control_socket: socket.socket | None) -> bool:
        if control_socket is None:
            return False
        flags = socket.MSG_PEEK
        if hasattr(socket, "MSG_DONTWAIT"):
            flags |= socket.MSG_DONTWAIT
        try:
            data = control_socket.recv(1, flags)
        except BlockingIOError:
            return False
        except OSError:
            return True
        return data == b"" or bool(data)

    def _drain_wakeup_fd(self, file_descriptor: int) -> bool:
        while True:
            try:
                chunk = os.read(file_descriptor, 4096)
            except BlockingIOError:
                return True
            except OSError:
                return False
            if not chunk:
                return False

    def _sweep_active_group(self, handle: _ActiveCommand) -> None:
        self._drain_available(handle)
        if self._group_exists(handle.process_group_id):
            self._send_group_signal(handle.process_group_id, signal.SIGTERM)
            self._wait_for_group(handle, handle.spec.terminate_grace_seconds)
        if self._group_exists(handle.process_group_id):
            self._send_group_signal(handle.process_group_id, signal.SIGKILL)
            self._wait_for_group(handle, handle.spec.kill_reap_seconds)

        handle.process.poll()
        if handle.process.returncode is None:
            raise CommandCleanupError("command leader was not reaped")
        if self._group_exists(handle.process_group_id):
            raise CommandCleanupError("command process group is still present")

        self._drain_available(handle)
        self._close_handle_resources(handle)
        if self._active is handle:
            self._active = None

    def _sweep_unvalidated_leader(self, handle: _ActiveCommand) -> None:
        self._drain_available(handle)
        handle.process.poll()
        if handle.process.returncode is None:
            try:
                handle.process.terminate()
            except ProcessLookupError:
                pass
            self._wait_for_leader(handle, handle.spec.terminate_grace_seconds)
        if handle.process.returncode is None:
            try:
                handle.process.kill()
            except ProcessLookupError:
                pass
            self._wait_for_leader(handle, handle.spec.kill_reap_seconds)
        if handle.process.returncode is None:
            raise CommandCleanupError("unvalidated command leader was not reaped")

        self._drain_available(handle)
        self._close_handle_resources(handle)
        if self._active is handle:
            self._active = None

    def _send_group_signal(self, process_group_id: int, signal_number: int) -> None:
        try:
            self._killpg(process_group_id, signal_number)
        except ProcessLookupError:
            return
        except OSError as exc:
            if exc.errno != errno.ESRCH:
                raise CommandCleanupError("command group signal failed") from exc

    def _wait_for_group(self, handle: _ActiveCommand, timeout_seconds: float) -> None:
        deadline = self._monotonic() + max(0.0, timeout_seconds)
        while True:
            handle.process.poll()
            if not self._group_exists(handle.process_group_id):
                return
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return
            self._sleep(min(_WAIT_POLL_SECONDS, remaining))

    def _wait_for_leader(self, handle: _ActiveCommand, timeout_seconds: float) -> None:
        deadline = self._monotonic() + max(0.0, timeout_seconds)
        while handle.process.poll() is None:
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return
            self._sleep(min(_WAIT_POLL_SECONDS, remaining))

    def _group_exists(self, process_group_id: int) -> bool:
        try:
            os.killpg(process_group_id, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError as exc:
            if exc.errno == errno.ESRCH:
                return False
            return True
        return True

    def _close_reader(self, handle: _ActiveCommand, read_number: int) -> None:
        reader = handle.readers.pop(read_number, None)
        self._unregister(handle, read_number)
        if reader is not None:
            reader[0].close_once()

    def _unregister(
        self, handle: _ActiveCommand, fileobj: int | socket.socket
    ) -> None:
        if fileobj not in handle.registered:
            return
        try:
            handle.selector.unregister(fileobj)
        except (KeyError, OSError, ValueError):
            pass
        finally:
            handle.registered.discard(fileobj)

    def _close_handle_resources(self, handle: _ActiveCommand) -> None:
        for registered in tuple(handle.registered):
            self._unregister(handle, registered)
        for owned_fd in handle.owned_fds:
            owned_fd.close_once()
        handle.readers.clear()
        handle.selector.close()

    def _close_unstarted(
        self,
        selector: selectors.BaseSelector,
        owned_fds: list[_OwnedFd],
    ) -> None:
        for owned_fd in owned_fds:
            owned_fd.close_once()
        selector.close()

    def _response_fits(self, spec: CommandSpec, result: ProbeResult) -> bool:
        response = CommandResponse(
            schema_version=RPC_SCHEMA_VERSION,
            kind="command_response",
            request_id=9,
            command_id=spec.command_id,
            result=CommandResultWire(
                exit_code=result.exit_code,
                stdout=result.stdout,
                stderr=result.stderr,
                timed_out=result.timed_out,
            ),
        )
        try:
            encode_frame(response)
        except ValueError:
            return False
        return True

    def _safe_result(self, exit_code: int, *, timed_out: bool = False) -> ProbeResult:
        return ProbeResult(
            exit_code=exit_code,
            stdout="",
            stderr="",
            timed_out=timed_out,
        )


@dataclass(slots=True)
class _SignalBoundary:
    read_fd: _OwnedFd
    write_fd: _OwnedFd
    previous_wakeup_fd: int
    previous_handlers: dict[int, _SignalHandler]
    previous_mask: set[int | signal.Signals]
    interrupted: bool = False
    restored: bool = False
    active_token: Token[_SignalBoundary | None] | None = None

    @classmethod
    def install(cls) -> _SignalBoundary:
        previous_mask = signal.pthread_sigmask(
            signal.SIG_BLOCK,
            _SIGNALS_BLOCKED_DURING_CLEANUP,
        )
        read_fd: _OwnedFd | None = None
        write_fd: _OwnedFd | None = None
        previous_handlers: dict[int, _SignalHandler] = {}
        previous_wakeup_fd = -1
        wakeup_installed = False
        boundary: _SignalBoundary | None = None
        try:
            read_number, write_number = os.pipe()
            read_fd = _OwnedFd.capture(read_number)
            write_fd = _OwnedFd.capture(write_number)
            for number in _SIGNALS_BLOCKED_DURING_CLEANUP:
                previous_handlers[number] = signal.getsignal(number)
            boundary = cls(
                read_fd=read_fd,
                write_fd=write_fd,
                previous_wakeup_fd=-1,
                previous_handlers=previous_handlers,
                previous_mask=previous_mask,
            )
            os.set_blocking(read_number, False)
            os.set_blocking(write_number, False)
            os.set_inheritable(read_number, False)
            os.set_inheritable(write_number, False)
            for number in _SIGNALS_BLOCKED_DURING_CLEANUP:
                signal.signal(number, boundary._handle)
            previous_wakeup_fd = signal.set_wakeup_fd(
                write_number,
                warn_on_full_buffer=False,
            )
            wakeup_installed = True
            boundary.previous_wakeup_fd = previous_wakeup_fd
            boundary.active_token = _ACTIVE_SIGNAL_BOUNDARY.set(boundary)
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
            return boundary
        except BaseException:
            if boundary is not None and boundary.active_token is not None:
                try:
                    _ACTIVE_SIGNAL_BOUNDARY.reset(boundary.active_token)
                except BaseException:
                    pass
            if wakeup_installed:
                try:
                    signal.set_wakeup_fd(previous_wakeup_fd)
                except BaseException:
                    pass
            for restore_number, handler in previous_handlers.items():
                try:
                    signal.signal(restore_number, handler)
                except BaseException:
                    pass
            if read_fd is not None:
                read_fd.close_once()
            if write_fd is not None:
                write_fd.close_once()
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
            raise

    def _handle(self, signum: int, frame: FrameType | None) -> None:
        del frame
        if signum in _SIGNALS_BLOCKED_DURING_CLEANUP:
            self.interrupted = True

    def drain(self) -> None:
        while self.read_fd.still_owned():
            try:
                if not os.read(self.read_fd.number, 4096):
                    return
            except BlockingIOError:
                return
            except OSError:
                return

    def restore(self) -> None:
        if self.restored:
            return
        cleanup_error: BaseException | None = None
        try:
            signal.pthread_sigmask(
                signal.SIG_SETMASK,
                self.previous_mask,
            )
        except BaseException as exc:
            cleanup_error = exc
        self.drain()
        try:
            signal.set_wakeup_fd(self.previous_wakeup_fd)
        except BaseException as exc:
            cleanup_error = cleanup_error or exc
        for number, handler in self.previous_handlers.items():
            try:
                signal.signal(number, handler)
            except BaseException as exc:
                cleanup_error = cleanup_error or exc
        self.read_fd.close_once()
        self.write_fd.close_once()
        if self.active_token is not None:
            try:
                _ACTIVE_SIGNAL_BOUNDARY.reset(self.active_token)
            except (LookupError, RuntimeError, ValueError) as exc:
                cleanup_error = cleanup_error or exc
            self.active_token = None
        self.restored = True
        if cleanup_error is not None:
            raise cleanup_error


_ACTIVE_SIGNAL_BOUNDARY: ContextVar[_SignalBoundary | None] = ContextVar(
    "preflight_active_signal_boundary",
    default=None,
)


def _active_signal_boundary() -> _SignalBoundary | None:
    boundary = _ACTIVE_SIGNAL_BOUNDARY.get()
    if boundary is None or boundary.restored:
        return None
    return boundary


@dataclass(slots=True)
class _WorkerHandle:
    process: subprocess.Popen[bytes]
    process_group_id: int
    group_validated: bool = False


class ProductionPreflightSupervisor:
    """Own the worker, command RPC, signal wakeups, and terminal report binding."""

    def __init__(
        self,
        *,
        worker_module: str = _WORKER_MODULE,
        command_runner: ParentCommandRunner | None = None,
        worker_spawn_budget_seconds: float = _WORKER_SPAWN_BUDGET_SECONDS,
        worker_execution_timeout_seconds: float = _WORKER_EXECUTION_TIMEOUT_SECONDS,
        worker_terminate_grace_seconds: float = _WORKER_TERMINATE_GRACE_SECONDS,
        worker_kill_reap_seconds: float = _WORKER_KILL_REAP_SECONDS,
        platform_name: str = os.name,
        popen_factory: Callable[..., subprocess.Popen[bytes]] = subprocess.Popen,
        socketpair_factory: Callable[..., tuple[socket.socket, socket.socket]] = (
            socket.socketpair
        ),
        selector_factory: Callable[[], selectors.BaseSelector] = (
            selectors.DefaultSelector
        ),
        send_frame: Callable[..., None] = send_frame_with_deadline,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._worker_module = worker_module
        self._command_runner = command_runner or ParentCommandRunner()
        self._worker_spawn_budget_seconds = worker_spawn_budget_seconds
        self._worker_execution_timeout_seconds = worker_execution_timeout_seconds
        self._worker_terminate_grace_seconds = worker_terminate_grace_seconds
        self._worker_kill_reap_seconds = worker_kill_reap_seconds
        self._platform_name = platform_name
        self._popen_factory = popen_factory
        self._trust_stdlib_session_contract = popen_factory is subprocess.Popen
        self._socketpair_factory = socketpair_factory
        self._selector_factory = selector_factory
        self._send_frame = send_frame
        self._monotonic = monotonic
        self._sleep = sleep

    def collect(self, *, project_root: Path) -> PreflightReport:
        if self._platform_name != "posix":
            raise PreflightSupervisorError("preflight RPC supervisor requires POSIX")
        try:
            trusted_root = project_root.resolve(strict=True)
        except OSError as exc:
            raise PreflightSupervisorError("preflight project root is unavailable") from exc
        if not trusted_root.is_dir():
            raise PreflightSupervisorError("preflight project root is unavailable")

        boundary = _active_signal_boundary()
        owns_boundary = boundary is None
        parent_socket: socket.socket | None = None
        child_socket: socket.socket | None = None
        selector: selectors.BaseSelector | None = None
        worker: _WorkerHandle | None = None
        primary_error: BaseException | None = None
        report: PreflightReport | None = None
        cleanup_error: BaseException | None = None
        interrupted = False
        try:
            if boundary is None:
                boundary = _SignalBoundary.install()
            if boundary.interrupted:
                raise PreflightSupervisorError("preflight supervisor interrupted")
            parent_socket, child_socket = self._socketpair_factory(
                socket.AF_UNIX,
                socket.SOCK_STREAM,
            )
            parent_socket.setblocking(False)
            child_socket.setblocking(False)
            parent_socket.set_inheritable(False)
            child_socket.set_inheritable(False)

            spawn_started = self._monotonic()
            process = self._popen_factory(
                [
                    sys.executable,
                    "-m",
                    self._worker_module,
                    "--project-root",
                    str(trusted_root),
                    "--control-fd",
                    str(child_socket.fileno()),
                ],
                cwd=trusted_root,
                shell=False,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                pass_fds=(child_socket.fileno(),),
                start_new_session=True,
            )
            spawn_finished = self._monotonic()
            worker = _WorkerHandle(process=process, process_group_id=process.pid)
            self._validate_worker_group(worker)
            child_socket.close()
            child_socket = None
            selector = self._selector_factory()
            selector.register(parent_socket, selectors.EVENT_READ, "control")
            selector.register(boundary.read_fd.number, selectors.EVENT_READ, "wakeup")
            if spawn_finished - spawn_started > self._worker_spawn_budget_seconds:
                raise PreflightSupervisorError("preflight worker spawn over budget")
            deadline = spawn_finished + self._worker_execution_timeout_seconds
            report = self._run_protocol(
                project_root=trusted_root,
                worker=worker,
                control_socket=parent_socket,
                selector=selector,
                boundary=boundary,
                deadline=deadline,
            )
        except BaseException as exc:
            primary_error = exc
        finally:
            previous_mask: set[int | signal.Signals] | None = None
            if boundary is not None:
                try:
                    previous_mask = signal.pthread_sigmask(
                        signal.SIG_BLOCK,
                        _SIGNALS_BLOCKED_DURING_CLEANUP,
                    )
                except BaseException as exc:
                    cleanup_error = exc
            try:
                self._command_runner.cleanup_active()
            except BaseException as exc:
                cleanup_error = cleanup_error or exc
            try:
                if worker is not None:
                    self._cleanup_worker(worker)
            except BaseException as exc:
                cleanup_error = cleanup_error or exc
            if selector is not None:
                try:
                    selector.close()
                except BaseException as exc:
                    cleanup_error = cleanup_error or exc
            for endpoint in (parent_socket, child_socket):
                if endpoint is not None:
                    try:
                        endpoint.close()
                    except BaseException as exc:
                        cleanup_error = cleanup_error or exc
            if boundary is not None:
                if previous_mask is not None:
                    try:
                        signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
                    except BaseException as exc:
                        cleanup_error = cleanup_error or exc
                boundary.drain()
                if owns_boundary:
                    try:
                        boundary.restore()
                    except BaseException as exc:
                        cleanup_error = cleanup_error or exc
                interrupted = boundary.interrupted

        if cleanup_error is not None:
            raise PreflightSupervisorError("preflight supervisor cleanup failed") from cleanup_error
        if interrupted:
            raise PreflightSupervisorError("preflight supervisor interrupted")
        if primary_error is not None:
            if isinstance(primary_error, PreflightSupervisorError):
                raise primary_error
            raise PreflightSupervisorError("preflight supervisor failed") from primary_error
        if report is None:
            raise PreflightSupervisorError("preflight report is unavailable")
        return report

    def _run_protocol(
        self,
        *,
        project_root: Path,
        worker: _WorkerHandle,
        control_socket: socket.socket,
        selector: selectors.BaseSelector,
        boundary: _SignalBoundary,
        deadline: float,
    ) -> PreflightReport:
        decoder = RpcFrameDecoder(
            allowed_kinds=frozenset({"command_request", "final_report"}),
            terminal_kind="final_report",
        )
        completed: list[CommandId] = []
        parent_commit: str | None = None
        final: FinalReportFrame | None = None
        while final is None:
            frame = self._receive_frame(
                control_socket=control_socket,
                selector=selector,
                boundary=boundary,
                worker=worker,
                deadline=deadline,
                decoder=decoder,
            )
            if isinstance(frame, FinalReportFrame):
                final = frame
                break
            if not isinstance(frame, CommandRequest):
                raise PreflightSupervisorError("invalid worker RPC frame")
            expected_index = len(completed)
            if expected_index >= len(COMMAND_SPECS):
                raise PreflightSupervisorError("too many command requests")
            expected = COMMAND_SPECS[expected_index]
            if (
                frame.request_id != expected_index + 1
                or frame.command_id is not expected.command_id
            ):
                raise PreflightSupervisorError("command request sequence is invalid")
            try:
                result = self._command_runner.run(
                    expected,
                    project_root=project_root,
                    overall_deadline=deadline,
                    control_socket=control_socket,
                    signal_wakeup_fd=boundary.read_fd.number,
                    interruption_requested=lambda: boundary.interrupted,
                )
            except BaseException as exc:
                raise PreflightSupervisorError("parent command failed") from exc
            if expected.command_id is CommandId.GIT_HEAD:
                candidate = result.stdout.strip().lower()
                if (
                    result.exit_code != 0
                    or result.timed_out
                    or len(candidate) != 40
                    or any(character not in "0123456789abcdef" for character in candidate)
                ):
                    raise PreflightSupervisorError("parent Git HEAD is unavailable")
                parent_commit = candidate
            response = CommandResponse(
                schema_version=RPC_SCHEMA_VERSION,
                kind="command_response",
                request_id=frame.request_id,
                command_id=frame.command_id,
                result=CommandResultWire(
                    exit_code=result.exit_code,
                    stdout=result.stdout,
                    stderr=result.stderr,
                    timed_out=result.timed_out,
                ),
            )
            try:
                self._send_frame(
                    control_socket,
                    response,
                    deadline=min(deadline, self._monotonic() + RPC_SEND_TIMEOUT_SECONDS),
                )
            except BaseException as exc:
                raise PreflightSupervisorError("command response send failed") from exc
            completed.append(frame.command_id)

        assert final is not None
        self._validate_final(final, completed=completed, parent_commit=parent_commit)
        self._require_clean_worker_finish(
            control_socket=control_socket,
            selector=selector,
            boundary=boundary,
            worker=worker,
            deadline=deadline,
            decoder=decoder,
        )
        return final.report

    def _receive_frame(
        self,
        *,
        control_socket: socket.socket,
        selector: selectors.BaseSelector,
        boundary: _SignalBoundary,
        worker: _WorkerHandle,
        deadline: float,
        decoder: RpcFrameDecoder,
    ) -> CommandRequest | FinalReportFrame:
        header = self._recv_exact(
            control_socket,
            4,
            selector=selector,
            boundary=boundary,
            worker=worker,
            deadline=deadline,
        )
        payload_length = int.from_bytes(header, "big")
        if payload_length <= 0 or payload_length > GENERAL_FRAME_MAX_BYTES:
            raise PreflightSupervisorError("worker RPC frame length is invalid")
        payload = self._recv_exact(
            control_socket,
            payload_length,
            selector=selector,
            boundary=boundary,
            worker=worker,
            deadline=deadline,
        )
        try:
            frames = decoder.feed(header + payload)
        except (ValueError, TypeError) as exc:
            raise PreflightSupervisorError("worker RPC frame is invalid") from exc
        if len(frames) != 1 or not isinstance(frames[0], (CommandRequest, FinalReportFrame)):
            raise PreflightSupervisorError("worker RPC frame is invalid")
        return frames[0]

    def _recv_exact(
        self,
        control_socket: socket.socket,
        size: int,
        *,
        selector: selectors.BaseSelector,
        boundary: _SignalBoundary,
        worker: _WorkerHandle,
        deadline: float,
    ) -> bytes:
        received = bytearray()
        while len(received) < size:
            self._wait_for_control(
                selector=selector,
                boundary=boundary,
                worker=worker,
                deadline=deadline,
            )
            try:
                chunk = control_socket.recv(size - len(received))
            except BlockingIOError:
                continue
            except OSError as exc:
                raise PreflightSupervisorError("worker control socket failed") from exc
            if not chunk:
                raise PreflightSupervisorError("worker control socket closed early")
            received.extend(chunk)
        return bytes(received)

    def _wait_for_control(
        self,
        *,
        selector: selectors.BaseSelector,
        boundary: _SignalBoundary,
        worker: _WorkerHandle,
        deadline: float,
    ) -> None:
        while True:
            if boundary.interrupted:
                raise PreflightSupervisorError("preflight supervisor interrupted")
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise PreflightSupervisorError("preflight worker timed out")
            try:
                events = selector.select(min(_SELECT_POLL_SECONDS, remaining))
            except OSError as exc:
                raise PreflightSupervisorError("preflight selector failed") from exc
            control_ready = False
            for key, _ in events:
                if key.data == "wakeup":
                    boundary.drain()
                    if boundary.interrupted:
                        raise PreflightSupervisorError("preflight supervisor interrupted")
                elif key.data == "control":
                    control_ready = True
            if control_ready:
                return
            return_code = worker.process.poll()
            if return_code is not None:
                raise PreflightSupervisorError("preflight worker exited early")

    def _validate_final(
        self,
        final: FinalReportFrame,
        *,
        completed: list[CommandId],
        parent_commit: str | None,
    ) -> None:
        if final.request_count != len(completed):
            raise PreflightSupervisorError("final request count mismatch")
        observed_shapes = tuple(
            (check.check_id, check.required_for) for check in final.report.checks
        )
        expected_shapes = (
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
        if observed_shapes != expected_shapes:
            raise PreflightSupervisorError("final report checks are invalid")
        config = final.report.checks[6]
        required_count = 9 if config.status is PreflightStatus.READY else 8
        expected_commands = [spec.command_id for spec in COMMAND_SPECS[:required_count]]
        if completed != expected_commands:
            raise PreflightSupervisorError("mandatory command sequence is incomplete")
        if parent_commit is None or final.report.commit_sha != parent_commit:
            raise PreflightSupervisorError("final report commit binding is invalid")

    def _require_clean_worker_finish(
        self,
        *,
        control_socket: socket.socket,
        selector: selectors.BaseSelector,
        boundary: _SignalBoundary,
        worker: _WorkerHandle,
        deadline: float,
        decoder: RpcFrameDecoder,
    ) -> None:
        eof_seen = False
        while True:
            if boundary.interrupted:
                raise PreflightSupervisorError("preflight supervisor interrupted")
            return_code = worker.process.poll()
            if eof_seen and return_code is not None:
                if return_code != 0:
                    raise PreflightSupervisorError("preflight worker failed")
                return
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise PreflightSupervisorError("preflight worker timed out")
            events = selector.select(min(_SELECT_POLL_SECONDS, remaining))
            for key, _ in events:
                if key.data == "wakeup":
                    boundary.drain()
                    continue
                if key.data != "control":
                    continue
                try:
                    chunk = control_socket.recv(GENERAL_FRAME_MAX_BYTES + 4)
                except BlockingIOError:
                    continue
                if chunk:
                    try:
                        decoder.feed(chunk)
                    except ValueError as exc:
                        raise PreflightSupervisorError("trailing worker RPC data") from exc
                    raise PreflightSupervisorError("trailing worker RPC data")
                decoder.finish_eof(require_terminal=True)
                eof_seen = True

    def _validate_worker_group(self, worker: _WorkerHandle) -> None:
        try:
            observed = os.getpgid(worker.process.pid)
        except OSError as exc:
            worker.process.poll()
            if (
                isinstance(exc, ProcessLookupError)
                and self._trust_stdlib_session_contract
                and worker.process.returncode is not None
            ):
                worker.group_validated = True
                return
            raise PreflightSupervisorError("worker process group is invalid") from exc
        if observed != worker.process_group_id:
            raise PreflightSupervisorError("worker process group is invalid")
        worker.group_validated = True

    def _cleanup_worker(self, worker: _WorkerHandle) -> None:
        if worker.group_validated:
            worker.process.poll()
            if self._worker_group_exists(worker.process_group_id):
                self._signal_worker_group(worker.process_group_id, signal.SIGTERM)
                self._wait_worker_group(
                    worker,
                    self._worker_terminate_grace_seconds,
                )
            if self._worker_group_exists(worker.process_group_id):
                self._signal_worker_group(worker.process_group_id, signal.SIGKILL)
                self._wait_worker_group(worker, self._worker_kill_reap_seconds)
        else:
            worker.process.poll()
            if worker.process.returncode is None:
                try:
                    worker.process.terminate()
                except ProcessLookupError:
                    pass
                self._wait_worker_leader(worker, self._worker_terminate_grace_seconds)
            if worker.process.returncode is None:
                try:
                    worker.process.kill()
                except ProcessLookupError:
                    pass
                self._wait_worker_leader(worker, self._worker_kill_reap_seconds)
        worker.process.poll()
        if worker.process.returncode is None:
            raise PreflightSupervisorError("preflight worker was not reaped")
        if worker.group_validated and self._worker_group_exists(worker.process_group_id):
            raise PreflightSupervisorError("preflight worker group is still present")

    def _signal_worker_group(self, process_group_id: int, signum: int) -> None:
        try:
            os.killpg(process_group_id, signum)
        except ProcessLookupError:
            pass
        except OSError as exc:
            if exc.errno != errno.ESRCH:
                raise PreflightSupervisorError("preflight worker signal failed") from exc

    def _wait_worker_group(self, worker: _WorkerHandle, timeout: float) -> None:
        deadline = self._monotonic() + max(0.0, timeout)
        while self._worker_group_exists(worker.process_group_id):
            worker.process.poll()
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return
            self._sleep(min(_WAIT_POLL_SECONDS, remaining))

    def _wait_worker_leader(self, worker: _WorkerHandle, timeout: float) -> None:
        deadline = self._monotonic() + max(0.0, timeout)
        while worker.process.poll() is None:
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return
            self._sleep(min(_WAIT_POLL_SECONDS, remaining))

    @staticmethod
    def _worker_group_exists(process_group_id: int) -> bool:
        try:
            os.killpg(process_group_id, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError as exc:
            return exc.errno != errno.ESRCH
        return True


__all__ = [
    "CommandCleanupError",
    "CommandRunnerError",
    "ParentCommandRunner",
    "PreflightSupervisorError",
    "ProductionPreflightSupervisor",
]

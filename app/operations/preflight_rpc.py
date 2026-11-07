from __future__ import annotations

import asyncio
import json
import os
import selectors
import socket
import struct
import sys
import time
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Literal, cast

from pydantic import Field, StrictBool, StrictInt, StrictStr

from app.core.types import ContractModel
from app.operations.preflight import (
    BASELINE_COMMIT,
    COMMAND_TIMEOUT_SECONDS,
    PreflightReport,
    ProbeResult,
)

RPC_SCHEMA_VERSION = "project-preflight-rpc-v1"
REQUEST_FRAME_MAX_BYTES = 8 * 1024
GENERAL_FRAME_MAX_BYTES = 256 * 1024
COMMAND_CAPTURE_LIMIT_BYTES = 64 * 1024
RPC_SEND_TIMEOUT_SECONDS = 1.0


class CommandId(StrEnum):
    GIT_HEAD = "git.head"
    GIT_BRANCH = "git.branch"
    GIT_BASELINE_ANCESTOR = "git.baseline_ancestor"
    GIT_STATUS = "git.status"
    PYTHON_VERSION = "python.version"
    PACKAGE_IMPORT = "package.import"
    GITLEAKS_VERSION = "gitleaks.version"
    DOCKER_INFO = "docker.info"
    ALEMBIC_CURRENT = "alembic.current"


@dataclass(frozen=True, slots=True)
class CommandSpec:
    command_id: CommandId
    ordinal: int
    argv: tuple[str, ...]
    spawn_budget_seconds: float = 2.0
    execution_timeout_seconds: float = COMMAND_TIMEOUT_SECONDS
    terminate_grace_seconds: float = 0.2
    kill_reap_seconds: float = 0.5
    capture_limit_bytes: int = COMMAND_CAPTURE_LIMIT_BYTES


COMMAND_SPECS = (
    CommandSpec(CommandId.GIT_HEAD, 1, ("git", "rev-parse", "HEAD")),
    CommandSpec(CommandId.GIT_BRANCH, 2, ("git", "branch", "--show-current")),
    CommandSpec(
        CommandId.GIT_BASELINE_ANCESTOR,
        3,
        ("git", "merge-base", "--is-ancestor", BASELINE_COMMIT, "HEAD"),
    ),
    CommandSpec(CommandId.GIT_STATUS, 4, ("git", "status", "--porcelain")),
    CommandSpec(CommandId.PYTHON_VERSION, 5, (sys.executable, "--version")),
    CommandSpec(CommandId.PACKAGE_IMPORT, 6, (sys.executable, "-c", "import app")),
    CommandSpec(CommandId.GITLEAKS_VERSION, 7, ("gitleaks", "version")),
    CommandSpec(
        CommandId.DOCKER_INFO,
        8,
        ("docker", "info", "--format", "{{json .ServerVersion}}"),
    ),
    CommandSpec(CommandId.ALEMBIC_CURRENT, 9, (sys.executable, "-m", "alembic", "current")),
)

_COMMAND_IDS_BY_INVOCATION = {
    (spec.argv, spec.execution_timeout_seconds): spec.command_id for spec in COMMAND_SPECS
}


class CommandRequest(ContractModel):
    schema_version: Literal["project-preflight-rpc-v1"]
    kind: Literal["command_request"]
    request_id: Annotated[StrictInt, Field(ge=1)]
    command_id: CommandId


class CommandResultWire(ContractModel):
    exit_code: StrictInt
    stdout: StrictStr
    stderr: StrictStr
    timed_out: StrictBool


class CommandResponse(ContractModel):
    schema_version: Literal["project-preflight-rpc-v1"]
    kind: Literal["command_response"]
    request_id: Annotated[StrictInt, Field(ge=1)]
    command_id: CommandId
    result: CommandResultWire


class FinalReportFrame(ContractModel):
    schema_version: Literal["project-preflight-rpc-v1"]
    kind: Literal["final_report"]
    request_count: Annotated[StrictInt, Field(ge=1, le=9)]
    report: PreflightReport


WireFrame = CommandRequest | CommandResponse | FinalReportFrame

_FRAME_MODELS: dict[str, type[ContractModel]] = {
    "command_request": CommandRequest,
    "command_response": CommandResponse,
    "final_report": FinalReportFrame,
}


def command_id_for_invocation(
    argv: tuple[str, ...], *, timeout_seconds: float
) -> CommandId:
    """Map only a canonical command invocation to its parent-owned ID."""
    try:
        return _COMMAND_IDS_BY_INVOCATION[(argv, timeout_seconds)]
    except KeyError as exc:
        raise ValueError("command invocation is not in the RPC registry") from exc


def encode_frame(frame: WireFrame) -> bytes:
    """Return a deterministic length-prefixed wire frame."""
    payload = json.dumps(
        frame.model_dump(mode="json"),
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8", errors="strict")
    payload_length = len(payload)
    if payload_length == 0 or payload_length > GENERAL_FRAME_MAX_BYTES:
        raise ValueError("frame length is outside the general RPC limit")
    if isinstance(frame, CommandRequest) and payload_length > REQUEST_FRAME_MAX_BYTES:
        raise ValueError("command_request exceeds the RPC request limit")
    return struct.pack("!I", payload_length) + payload


class RpcFrameDecoder:
    """Incrementally decode strict RPC frames without accepting trailing bytes."""

    def __init__(
        self,
        *,
        allowed_kinds: frozenset[str],
        terminal_kind: str | None = None,
    ) -> None:
        if not allowed_kinds:
            raise ValueError("allowed_kinds must not be empty")
        if terminal_kind is not None and terminal_kind not in allowed_kinds:
            raise ValueError("terminal_kind must be an allowed kind")
        self._allowed_kinds = allowed_kinds
        self._terminal_kind = terminal_kind
        self._header = bytearray()
        self._payload = bytearray()
        self._expected_length: int | None = None
        self.terminal_seen = False

    def feed(self, data: bytes) -> tuple[WireFrame, ...]:
        if self.terminal_seen and data:
            raise ValueError("trailing data after terminal frame")

        frames: list[WireFrame] = []
        offset = 0
        while offset < len(data):
            if self._expected_length is None:
                needed = 4 - len(self._header)
                taken = min(needed, len(data) - offset)
                self._header.extend(data[offset : offset + taken])
                offset += taken
                if len(self._header) < 4:
                    continue
                expected_length = struct.unpack("!I", self._header)[0]
                self._header.clear()
                if expected_length == 0:
                    raise ValueError("zero-length RPC frame")
                if expected_length > GENERAL_FRAME_MAX_BYTES:
                    raise ValueError("frame length exceeds general RPC limit")
                self._expected_length = expected_length

            assert self._expected_length is not None
            needed = self._expected_length - len(self._payload)
            taken = min(needed, len(data) - offset)
            self._payload.extend(data[offset : offset + taken])
            offset += taken
            if len(self._payload) < self._expected_length:
                continue

            frame = self._decode_payload(bytes(self._payload))
            self._payload.clear()
            self._expected_length = None
            frames.append(frame)
            if frame.kind == self._terminal_kind:
                self.terminal_seen = True
                if offset != len(data):
                    raise ValueError("trailing data after terminal frame")

        return tuple(frames)

    def finish_eof(self, *, require_terminal: bool) -> None:
        if self._expected_length is not None or self._header:
            raise ValueError("partial RPC frame at EOF")
        if require_terminal and not self.terminal_seen:
            raise ValueError("terminal RPC frame required before EOF")

    def _decode_payload(self, payload: bytes) -> WireFrame:
        try:
            decoded = json.loads(payload.decode("utf-8", errors="strict"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("invalid RPC JSON payload") from exc
        if not isinstance(decoded, dict):
            raise ValueError("RPC payload must be a JSON object")
        kind = decoded.get("kind")
        if not isinstance(kind, str) or kind not in _FRAME_MODELS:
            raise ValueError("unknown RPC frame kind")
        if kind not in self._allowed_kinds:
            raise ValueError("RPC frame kind is not allowed by this decoder")
        if kind == "command_request" and len(payload) > REQUEST_FRAME_MAX_BYTES:
            raise ValueError("command_request exceeds the RPC request limit")
        return cast(WireFrame, _FRAME_MODELS[kind].model_validate(decoded))


def send_frame_with_deadline(
    control_socket: socket.socket,
    frame: WireFrame | bytes,
    *,
    deadline: float,
) -> None:
    """Synchronously send one frame with bounded nonblocking partial writes."""
    payload = encode_frame(frame) if isinstance(frame, ContractModel) else frame
    if not payload:
        raise ValueError("cannot send an empty RPC payload")

    original_timeout = control_socket.gettimeout()
    selector = selectors.DefaultSelector()
    registered = False
    offset = 0
    try:
        control_socket.setblocking(False)
        while offset < len(payload):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("RPC send deadline expired")
            try:
                sent = control_socket.send(memoryview(payload)[offset:])
            except BlockingIOError:
                selector.register(control_socket, selectors.EVENT_WRITE)
                registered = True
                try:
                    ready = selector.select(remaining)
                finally:
                    selector.unregister(control_socket)
                    registered = False
                if not ready:
                    continue
                continue
            if sent == 0:
                raise BrokenPipeError("RPC peer closed during send")
            offset += sent
    finally:
        if registered:
            selector.unregister(control_socket)
        selector.close()
        control_socket.settimeout(original_timeout)


class RpcCommandProbe:
    """Request exact registry commands over one inherited control socket."""

    def __init__(self, control_socket: socket.socket) -> None:
        if (
            control_socket.family != socket.AF_UNIX
            or control_socket.type & socket.SOCK_STREAM != socket.SOCK_STREAM
            or control_socket.getblocking()
        ):
            raise ValueError("invalid RPC control socket")
        self._control_socket = control_socket
        self._single_flight = asyncio.Lock()
        self._next_request_id = 1
        self._request_count = 0
        self._usable = True

    @property
    def request_count(self) -> int:
        return self._request_count

    async def run(
        self,
        argv: tuple[str, ...],
        *,
        timeout_seconds: float,
    ) -> ProbeResult:
        command_id = command_id_for_invocation(
            argv,
            timeout_seconds=timeout_seconds,
        )
        try:
            async with self._single_flight:
                if not self._usable:
                    raise RuntimeError("RPC control socket is unavailable")
                return await self._request(command_id)
        except asyncio.CancelledError:
            self._invalidate()
            raise

    async def _request(self, command_id: CommandId) -> ProbeResult:
        request_id = self._next_request_id
        request = CommandRequest(
            schema_version=RPC_SCHEMA_VERSION,
            kind="command_request",
            request_id=request_id,
            command_id=command_id,
        )
        loop = asyncio.get_running_loop()
        try:
            await asyncio.wait_for(
                loop.sock_sendall(self._control_socket, encode_frame(request)),
                timeout=RPC_SEND_TIMEOUT_SECONDS,
            )
            response = await self._receive_response(loop)
            if response.request_id != request_id or response.command_id != command_id:
                raise ValueError("RPC command response does not match request")
        except asyncio.CancelledError:
            raise
        except (OSError, TimeoutError, ValueError) as exc:
            self._invalidate()
            raise RuntimeError("RPC protocol failure") from exc

        self._request_count += 1
        self._next_request_id += 1
        return ProbeResult(
            exit_code=response.result.exit_code,
            stdout=response.result.stdout,
            stderr=response.result.stderr,
            timed_out=response.result.timed_out,
        )

    async def _receive_response(
        self,
        loop: asyncio.AbstractEventLoop,
    ) -> CommandResponse:
        decoder = RpcFrameDecoder(
            allowed_kinds=frozenset({"command_response"}),
            terminal_kind="command_response",
        )
        while True:
            chunk = await loop.sock_recv(
                self._control_socket,
                GENERAL_FRAME_MAX_BYTES + 4,
            )
            if not chunk:
                decoder.finish_eof(require_terminal=True)
                raise ValueError("RPC response missing before EOF")
            frames = decoder.feed(chunk)
            if not frames:
                continue
            if len(frames) != 1 or not isinstance(frames[0], CommandResponse):
                raise ValueError("RPC response frame is invalid")
            return frames[0]

    def _invalidate(self) -> None:
        if not self._usable:
            return
        self._usable = False
        self._control_socket.close()


def open_inherited_control_socket(file_descriptor: int) -> socket.socket:
    """Take ownership of one inherited AF_UNIX stream descriptor."""
    if type(file_descriptor) is not int or file_descriptor < 0:
        raise ValueError("invalid inherited control socket")
    try:
        control_socket = socket.socket(fileno=file_descriptor)
    except OSError as exc:
        try:
            os.close(file_descriptor)
        except OSError:
            pass
        raise ValueError("invalid inherited control socket") from exc

    try:
        if (
            control_socket.family != socket.AF_UNIX
            or control_socket.type & socket.SOCK_STREAM != socket.SOCK_STREAM
        ):
            raise ValueError("invalid inherited control socket")
        control_socket.setblocking(False)
    except BaseException:
        control_socket.close()
        raise
    return control_socket


def send_final_report(
    control_socket: socket.socket,
    report: PreflightReport,
    *,
    request_count: int,
    deadline: float,
) -> None:
    """Synchronously send the terminal report after async shutdown."""
    send_frame_with_deadline(
        control_socket,
        FinalReportFrame(
            schema_version=RPC_SCHEMA_VERSION,
            kind="final_report",
            request_count=request_count,
            report=report,
        ),
        deadline=deadline,
    )


__all__ = [
    "BASELINE_COMMIT",
    "COMMAND_CAPTURE_LIMIT_BYTES",
    "COMMAND_SPECS",
    "COMMAND_TIMEOUT_SECONDS",
    "GENERAL_FRAME_MAX_BYTES",
    "REQUEST_FRAME_MAX_BYTES",
    "RPC_SCHEMA_VERSION",
    "RPC_SEND_TIMEOUT_SECONDS",
    "CommandId",
    "CommandRequest",
    "CommandResponse",
    "CommandResultWire",
    "CommandSpec",
    "FinalReportFrame",
    "RpcCommandProbe",
    "RpcFrameDecoder",
    "command_id_for_invocation",
    "encode_frame",
    "open_inherited_control_socket",
    "send_final_report",
    "send_frame_with_deadline",
]

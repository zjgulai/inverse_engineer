from __future__ import annotations

import argparse
import ctypes
import errno
import hashlib
import json
import os
import re
import secrets
import signal
import stat
import sys
import weakref
from collections.abc import Callable, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from enum import Enum, auto
from pathlib import Path
from typing import NoReturn, Protocol

from app.operations.preflight import PreflightReport, PreflightStatus
from app.operations.preflight_supervisor import (
    ProductionPreflightSupervisor,
    _active_signal_boundary,
    _SignalBoundary,
)


class _Supervisor(Protocol):
    def collect(self, *, project_root: Path) -> PreflightReport: ...


class _Writer(Protocol):
    def __call__(
        self, *, project_root: Path, destination: str | Path, payload: str
    ) -> None: ...


class _AtomicOperations(Protocol):
    def fsync(self, file_descriptor: int) -> None: ...

    def replace(
        self,
        source: str,
        destination: str,
        *,
        source_directory_fd: int,
        destination_directory_fd: int,
    ) -> None: ...


class _OSAtomicOperations:
    def fsync(self, file_descriptor: int) -> None:
        os.fsync(file_descriptor)

    def replace(
        self,
        source: str,
        destination: str,
        *,
        source_directory_fd: int,
        destination_directory_fd: int,
    ) -> None:
        os.replace(
            source,
            destination,
            src_dir_fd=source_directory_fd,
            dst_dir_fd=destination_directory_fd,
        )


_OS_ATOMIC_OPERATIONS = _OSAtomicOperations()
_CLI_INTERRUPT_SIGNALS = frozenset({signal.SIGINT, signal.SIGTERM})
_PRODUCTION_QUIESCENCE_STATUS = "NOT_EVALUATED"


class AtomicWriteRecoveryError(OSError):
    """The atomic writer could not restore the pre-write artifact state."""

    def __init__(self, state: _TerminalState | None = None) -> None:
        super().__init__("preflight atomic recovery failed")
        self.state = state


class _CliSignalInterruption(BaseException):
    """A cooperative public CLI interrupt observed at a safe checkpoint."""


class _OperationOutcome(Enum):
    UNCHANGED_PROVEN = auto()
    CHANGED_BOUND = auto()
    AMBIGUOUS_MAY_HAVE_CHANGED = auto()
    CONFLICT = auto()


class _TerminalState(Enum):
    CLEAN_PREVIOUS = auto()
    CLEAN_COMMITTED = auto()
    QUARANTINED_SYNCED = auto()
    CONFLICT_PRESERVED = auto()
    DURABILITY_UNKNOWN = auto()
    EXCLUSIVE_RECOVERING = auto()
    RECOVERED_PREVIOUS = auto()
    RECOVERED_COMMITTED = auto()


class _TransactionRole(Enum):
    TMP = "tmp"
    BACKUP = "bak"
    RECOVERY = "recovery"
    QUARANTINE = "quarantine"


class _RecoveryChoice(Enum):
    PREVIOUS = auto()
    COMMITTED = auto()


class _QuiescenceAuthority:
    """Caller claim only; this module does not establish or infer quiescence."""

    def assert_quiesced(self) -> None:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class _DirectoryBinding:
    parent_fd: int
    name: str
    child_fd: int
    identity: tuple[int, int]


@dataclass(frozen=True, slots=True)
class _TransactionNames:
    transaction_id: str
    destination_key: str
    temporary: str
    backup: str
    recovery: str
    quarantine: str


@dataclass(frozen=True, slots=True)
class _OwnedRole:
    transaction_id: str
    role: _TransactionRole
    parent_identity: tuple[int, int]
    name: str
    expected_identity: tuple[int, int]
    primitive: str


@dataclass(frozen=True, slots=True)
class _EndpointObservation:
    known: bool
    identity: tuple[int, int] | None
    error: BaseException | None


@dataclass(frozen=True, slots=True)
class _NamespaceTransition:
    outcome: _OperationOutcome
    source: _EndpointObservation
    target: _EndpointObservation
    error: BaseException | None


@dataclass(frozen=True, slots=True)
class _ExclusiveRoleBinding:
    role: _TransactionRole
    name: str
    identity: tuple[int, int]


@dataclass(frozen=True, slots=True, weakref_slot=True)
class _ExclusiveRecoveryBinding:
    project_root: Path
    relative_destination: Path
    transaction_id: str
    destination_key: str
    parent_identity: tuple[int, int]
    ancestor_identities: tuple[tuple[int, int], ...]
    public_identity: tuple[int, int] | None
    roles: tuple[_ExclusiveRoleBinding, ...]
    choice: _RecoveryChoice


_ISSUED_EXCLUSIVE_RECOVERY_BINDINGS: dict[
    int,
    tuple[
        weakref.ReferenceType[_ExclusiveRecoveryBinding],
        tuple[object, ...],
    ],
] = {}


@dataclass(frozen=True, slots=True)
class _ExclusiveRecoverySelection:
    identity: tuple[int, int] | None
    source_role: _TransactionRole | None


@dataclass(frozen=True, slots=True)
class _CliRuntime:
    project_root: Path
    supervisor: _Supervisor
    writer: _Writer
    serializer: Callable[[PreflightReport], str]


def _block_cli_interrupts() -> set[int | signal.Signals]:
    return signal.pthread_sigmask(signal.SIG_BLOCK, _CLI_INTERRUPT_SIGNALS)


def _restore_signal_mask(previous_mask: set[int | signal.Signals]) -> None:
    signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)


def _raise_if_cli_interrupted() -> None:
    boundary = _active_signal_boundary()
    if boundary is not None and boundary.interrupted:
        raise _CliSignalInterruption


def _serialize_report(report: PreflightReport) -> str:
    return (
        json.dumps(
            report.model_dump(mode="json"),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        + "\n"
    )


def _status_exit_code(report: PreflightReport, scope: str) -> int:
    status = {
        "local": report.local_status,
        "integration": report.integration_status,
        "live": report.live_status,
    }[scope]
    return {
        PreflightStatus.READY: 0,
        PreflightStatus.MISCONFIGURED: 1,
        PreflightStatus.UNAVAILABLE: 2,
    }[status]


def _resolve_output_path(*, project_root: Path, output: Path) -> Path:
    root = project_root.resolve(strict=True)
    candidate = output if output.is_absolute() else root / output
    resolved = candidate.resolve(strict=False)
    artifacts_path = root / "artifacts"
    artifacts_root = artifacts_path.resolve(strict=False)
    if (
        artifacts_path.is_symlink()
        or not artifacts_root.is_relative_to(root)
        or not resolved.is_relative_to(artifacts_root)
    ):
        raise ValueError("preflight output outside artifacts is not allowed")
    return resolved


def _directory_flags() -> int:
    return os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


def _file_identity(metadata: os.stat_result) -> tuple[int, int]:
    return metadata.st_dev, metadata.st_ino


def _recheck_bindings(bindings: Sequence[_DirectoryBinding]) -> None:
    for binding in bindings:
        metadata = os.stat(
            binding.name,
            dir_fd=binding.parent_fd,
            follow_symlinks=False,
        )
        if (
            not stat.S_ISDIR(metadata.st_mode)
            or _file_identity(metadata) != binding.identity
            or _file_identity(os.fstat(binding.child_fd)) != binding.identity
        ):
            raise OSError("preflight directory identity changed")


def _close_directory_fds_after_error(
    directory_fds: Sequence[int],
    error: BaseException,
) -> NoReturn:
    for directory_fd in reversed(directory_fds):
        try:
            os.close(directory_fd)
        except BaseException:
            pass
    raise error


def _open_trusted_root(root: Path) -> tuple[list[int], list[_DirectoryBinding]]:
    directory_fds: list[int] = []
    bindings: list[_DirectoryBinding] = []
    try:
        directory_fds.append(os.open("/", _directory_flags()))
        current_fd = directory_fds[0]
        for part in root.parts[1:]:
            expected = os.stat(part, dir_fd=current_fd, follow_symlinks=False)
            if not stat.S_ISDIR(expected.st_mode):
                raise OSError("preflight directory identity changed")
            child_fd = os.open(part, _directory_flags(), dir_fd=current_fd)
            directory_fds.append(child_fd)
            identity = _file_identity(os.fstat(child_fd))
            if identity != _file_identity(expected):
                raise OSError("preflight directory identity changed")
            bindings.append(
                _DirectoryBinding(
                    parent_fd=current_fd,
                    name=part,
                    child_fd=child_fd,
                    identity=identity,
                )
            )
            current_fd = child_fd
        _recheck_bindings(bindings)
        return directory_fds, bindings
    except BaseException as error:
        _close_directory_fds_after_error(directory_fds, error)


def _open_or_create_directory(
    *,
    parent_fd: int,
    name: str,
    operations: _AtomicOperations,
    bindings: list[_DirectoryBinding],
) -> int:
    _recheck_bindings(bindings)
    try:
        expected = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        try:
            os.mkdir(name, mode=0o755, dir_fd=parent_fd)
        except FileExistsError:
            pass
        except BaseException as mkdir_error:
            try:
                operations.fsync(parent_fd)
            except BaseException:
                pass
            _raise_atomic_failure(
                _TerminalState.DURABILITY_UNKNOWN,
                mkdir_error,
            )
        else:
            try:
                operations.fsync(parent_fd)
            except BaseException as fsync_error:
                _raise_atomic_failure(
                    _TerminalState.DURABILITY_UNKNOWN,
                    fsync_error,
                )
        expected = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if not stat.S_ISDIR(expected.st_mode):
        raise OSError("preflight directory identity changed")
    child_fd = os.open(name, _directory_flags(), dir_fd=parent_fd)
    try:
        if _file_identity(os.fstat(child_fd)) != _file_identity(expected):
            raise OSError("preflight directory identity changed")
        binding = _DirectoryBinding(
            parent_fd=parent_fd,
            name=name,
            child_fd=child_fd,
            identity=_file_identity(os.fstat(child_fd)),
        )
        _recheck_bindings((*bindings, binding))
    except BaseException as error:
        _close_directory_fds_after_error((child_fd,), error)
    bindings.append(binding)
    return child_fd


def _validated_relative_destination(destination: str | Path) -> Path:
    raw_destination = os.fspath(destination)
    if (
        not raw_destination
        or os.path.isabs(raw_destination)
        or "\\" in raw_destination
    ):
        raise ValueError("preflight output must be repository relative")
    parts = raw_destination.split("/")
    if (
        len(parts) < 2
        or parts[0] != "artifacts"
        or any(part in {"", ".", ".."} for part in parts)
    ):
        raise ValueError("preflight output must be inside artifacts")
    return Path(*parts)


def _destination_identity(directory_fd: int, name: str) -> tuple[int, int] | None:
    try:
        metadata = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(metadata.st_mode):
        raise OSError("preflight output is not a regular file")
    return _file_identity(metadata)


def _observe_endpoint(directory_fd: int, name: str) -> _EndpointObservation:
    try:
        return _EndpointObservation(
            known=True,
            identity=_destination_identity(directory_fd, name),
            error=None,
        )
    except BaseException as error:
        return _EndpointObservation(known=False, identity=None, error=error)


def _destination_key(relative_destination: Path) -> str:
    return hashlib.sha256(relative_destination.as_posix().encode("utf-8")).hexdigest()[
        :16
    ]


def _role_name(
    destination_key: str,
    transaction_id: str,
    role: _TransactionRole,
) -> str:
    return f".{destination_key}.{transaction_id}.{role.value}"


def _require_transaction_names_fit(
    *,
    directory_fd: int,
    relative_destination: Path,
) -> str:
    destination_key = _destination_key(relative_destination)
    try:
        name_max = os.fpathconf(directory_fd, "PC_NAME_MAX")
    except BaseException as error:
        raise AtomicWriteRecoveryError(
            _TerminalState.CONFLICT_PRESERVED
        ) from error
    placeholder = "0" * 24
    if not isinstance(name_max, int) or name_max <= 0 or any(
        len(_role_name(destination_key, placeholder, role)) > name_max
        for role in _TransactionRole
    ):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    return destination_key


def _prepare_transaction_names(
    *,
    directory_fd: int,
    relative_destination: Path,
) -> _TransactionNames:
    destination_key = _destination_key(relative_destination)
    prefix = f".{destination_key}."
    if any(name.startswith(prefix) for name in os.listdir(directory_fd)):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    _require_transaction_names_fit(
        directory_fd=directory_fd,
        relative_destination=relative_destination,
    )
    transaction_id = secrets.token_hex(12)
    if re.fullmatch(r"[0-9a-f]{24}", transaction_id) is None:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    return _TransactionNames(
        transaction_id=transaction_id,
        destination_key=destination_key,
        temporary=_role_name(
            destination_key, transaction_id, _TransactionRole.TMP
        ),
        backup=_role_name(
            destination_key, transaction_id, _TransactionRole.BACKUP
        ),
        recovery=_role_name(
            destination_key, transaction_id, _TransactionRole.RECOVERY
        ),
        quarantine=_role_name(
            destination_key, transaction_id, _TransactionRole.QUARANTINE
        ),
    )


def _transaction_names(
    *,
    destination_key: str,
    transaction_id: str,
) -> _TransactionNames:
    if re.fullmatch(r"[0-9a-f]{24}", transaction_id) is None:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    return _TransactionNames(
        transaction_id=transaction_id,
        destination_key=destination_key,
        temporary=_role_name(
            destination_key, transaction_id, _TransactionRole.TMP
        ),
        backup=_role_name(
            destination_key, transaction_id, _TransactionRole.BACKUP
        ),
        recovery=_role_name(
            destination_key, transaction_id, _TransactionRole.RECOVERY
        ),
        quarantine=_role_name(
            destination_key, transaction_id, _TransactionRole.QUARANTINE
        ),
    )


def _is_file_identity(value: object) -> bool:
    return (
        type(value) is tuple
        and len(value) == 2
        and all(type(component) is int and component >= 0 for component in value)
    )


def _validate_exclusive_binding_coordinates(
    binding: _ExclusiveRecoveryBinding,
) -> None:
    concrete_path_type = type(Path())
    if (
        type(binding.project_root) is not concrete_path_type
        or not binding.project_root.is_absolute()
        or any(part in {".", ".."} for part in binding.project_root.parts)
        or type(binding.relative_destination) is not concrete_path_type
    ):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    try:
        relative_destination = _validated_relative_destination(
            binding.relative_destination
        )
    except BaseException as error:
        raise AtomicWriteRecoveryError(
            _TerminalState.CONFLICT_PRESERVED
        ) from error
    if relative_destination != binding.relative_destination:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    if (
        type(binding.destination_key) is not str
        or re.fullmatch(r"[0-9a-f]{16}", binding.destination_key) is None
        or binding.destination_key != _destination_key(relative_destination)
        or type(binding.transaction_id) is not str
        or re.fullmatch(r"[0-9a-f]{24}", binding.transaction_id) is None
        or not _is_file_identity(binding.parent_identity)
        or type(binding.ancestor_identities) is not tuple
        or not binding.ancestor_identities
        or not all(
            _is_file_identity(identity)
            for identity in binding.ancestor_identities
        )
        or binding.ancestor_identities[-1] != binding.parent_identity
        or (
            binding.public_identity is not None
            and not _is_file_identity(binding.public_identity)
        )
        or type(binding.roles) is not tuple
        or not binding.roles
        or len(binding.roles) > len(_TransactionRole)
        or (
            binding.choice is not _RecoveryChoice.PREVIOUS
            and binding.choice is not _RecoveryChoice.COMMITTED
        )
    ):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    names = _transaction_names(
        destination_key=binding.destination_key,
        transaction_id=binding.transaction_id,
    )
    canonical_role_names = {
        _TransactionRole.TMP: names.temporary,
        _TransactionRole.BACKUP: names.backup,
        _TransactionRole.RECOVERY: names.recovery,
        _TransactionRole.QUARANTINE: names.quarantine,
    }
    observed_roles: set[_TransactionRole] = set()
    for role in binding.roles:
        if (
            type(role) is not _ExclusiveRoleBinding
            or not isinstance(role.role, _TransactionRole)
            or role.role in observed_roles
            or type(role.name) is not str
            or role.name != canonical_role_names[role.role]
            or not _is_file_identity(role.identity)
        ):
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        observed_roles.add(role.role)


def _exclusive_binding_snapshot(
    binding: _ExclusiveRecoveryBinding,
) -> tuple[object, ...]:
    return (
        binding.project_root,
        binding.relative_destination,
        binding.transaction_id,
        binding.destination_key,
        binding.parent_identity,
        binding.ancestor_identities,
        binding.public_identity,
        tuple(
            (role.role, role.name, role.identity)
            for role in binding.roles
        ),
        binding.choice,
    )


def _issue_exclusive_binding(
    binding: _ExclusiveRecoveryBinding,
) -> _ExclusiveRecoveryBinding:
    _validate_exclusive_binding_coordinates(binding)
    binding_id = id(binding)

    def discard(
        reference: weakref.ReferenceType[_ExclusiveRecoveryBinding],
    ) -> None:
        registered = _ISSUED_EXCLUSIVE_RECOVERY_BINDINGS.get(binding_id)
        if registered is not None and registered[0] is reference:
            _ISSUED_EXCLUSIVE_RECOVERY_BINDINGS.pop(binding_id, None)

    reference = weakref.ref(binding, discard)
    _ISSUED_EXCLUSIVE_RECOVERY_BINDINGS[binding_id] = (
        reference,
        _exclusive_binding_snapshot(binding),
    )
    return binding


def _require_issued_exclusive_binding(
    binding: object,
) -> _ExclusiveRecoveryBinding:
    if type(binding) is not _ExclusiveRecoveryBinding:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    registered = _ISSUED_EXCLUSIVE_RECOVERY_BINDINGS.get(id(binding))
    if registered is None or registered[0]() is not binding:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    _validate_exclusive_binding_coordinates(binding)
    if _exclusive_binding_snapshot(binding) != registered[1]:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    return binding


def _require_quiescence(authority: object) -> _QuiescenceAuthority:
    if not isinstance(authority, _QuiescenceAuthority):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    try:
        authority.assert_quiesced()
    except BaseException as error:
        raise AtomicWriteRecoveryError(
            _TerminalState.CONFLICT_PRESERVED
        ) from error
    return authority


def _open_existing_destination_directory(
    *,
    project_root: Path,
    relative_destination: Path,
) -> tuple[list[int], list[_DirectoryBinding], int]:
    directory_fds, bindings = _open_trusted_root(project_root)
    try:
        current_fd = directory_fds[-1]
        for part in relative_destination.parts[:-1]:
            expected = os.stat(part, dir_fd=current_fd, follow_symlinks=False)
            if not stat.S_ISDIR(expected.st_mode):
                raise OSError("preflight directory identity changed")
            child_fd = os.open(part, _directory_flags(), dir_fd=current_fd)
            directory_fds.append(child_fd)
            identity = _file_identity(os.fstat(child_fd))
            if identity != _file_identity(expected):
                raise OSError("preflight directory identity changed")
            bindings.append(
                _DirectoryBinding(
                    parent_fd=current_fd,
                    name=part,
                    child_fd=child_fd,
                    identity=identity,
                )
            )
            current_fd = child_fd
        _recheck_bindings(bindings)
        return directory_fds, bindings, current_fd
    except BaseException as error:
        _close_directory_fds_after_error(directory_fds, error)


def _recovery_selection(
    *,
    public_identity: tuple[int, int] | None,
    roles: tuple[_ExclusiveRoleBinding, ...],
    choice: _RecoveryChoice,
) -> _ExclusiveRecoverySelection:
    if (
        choice is not _RecoveryChoice.PREVIOUS
        and choice is not _RecoveryChoice.COMMITTED
    ):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    role_map = {binding.role: binding for binding in roles}
    if len(role_map) != len(roles) or not roles:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    role_set = frozenset(role_map)
    previous_identity: tuple[int, int] | None
    previous_source: _TransactionRole | None
    committed_identity: tuple[int, int]
    committed_source: _TransactionRole | None

    if role_set == {_TransactionRole.TMP}:
        temporary = role_map[_TransactionRole.TMP]
        if public_identity == temporary.identity:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        if choice is _RecoveryChoice.COMMITTED:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        return _ExclusiveRecoverySelection(
            identity=public_identity,
            source_role=None,
        )
    elif role_set == {_TransactionRole.TMP, _TransactionRole.BACKUP}:
        temporary = role_map[_TransactionRole.TMP]
        backup = role_map[_TransactionRole.BACKUP]
        if (
            public_identity != backup.identity
            or temporary.identity == backup.identity
        ):
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        previous_identity = public_identity
        previous_source = None
        committed_identity = temporary.identity
        committed_source = _TransactionRole.TMP
    elif role_set == {_TransactionRole.QUARANTINE}:
        quarantine = role_map[_TransactionRole.QUARANTINE]
        if quarantine.identity == public_identity:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        if public_identity is None:
            previous_identity = None
            previous_source = None
            committed_identity = quarantine.identity
            committed_source = _TransactionRole.QUARANTINE
        else:
            previous_identity = quarantine.identity
            previous_source = _TransactionRole.QUARANTINE
            committed_identity = public_identity
            committed_source = None
    elif role_set == {
        _TransactionRole.TMP,
        _TransactionRole.QUARANTINE,
    }:
        temporary = role_map[_TransactionRole.TMP]
        quarantine = role_map[_TransactionRole.QUARANTINE]
        if (
            public_identity is not None
            or temporary.identity != quarantine.identity
        ):
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        previous_identity = None
        previous_source = None
        committed_identity = quarantine.identity
        committed_source = _TransactionRole.QUARANTINE
    elif role_set == {_TransactionRole.BACKUP}:
        backup = role_map[_TransactionRole.BACKUP]
        if public_identity is None or public_identity == backup.identity:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        previous_identity = backup.identity
        previous_source = _TransactionRole.BACKUP
        committed_identity = public_identity
        committed_source = None
    elif role_set == {
        _TransactionRole.BACKUP,
        _TransactionRole.QUARANTINE,
    }:
        backup = role_map[_TransactionRole.BACKUP]
        quarantine = role_map[_TransactionRole.QUARANTINE]
        if (
            backup.identity == quarantine.identity
            and public_identity is not None
            and public_identity != backup.identity
        ):
            previous_identity = backup.identity
            previous_source = _TransactionRole.QUARANTINE
            committed_identity = public_identity
            committed_source = None
        elif (
            public_identity == backup.identity
            and quarantine.identity != backup.identity
        ):
            previous_identity = public_identity
            previous_source = None
            committed_identity = quarantine.identity
            committed_source = _TransactionRole.QUARANTINE
        else:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    elif role_set == {
        _TransactionRole.BACKUP,
        _TransactionRole.RECOVERY,
    }:
        backup = role_map[_TransactionRole.BACKUP]
        recovery = role_map[_TransactionRole.RECOVERY]
        if recovery.identity == backup.identity:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        if public_identity is None:
            previous_identity = backup.identity
            previous_source = _TransactionRole.BACKUP
            committed_identity = recovery.identity
            committed_source = _TransactionRole.RECOVERY
        elif public_identity == backup.identity:
            previous_identity = public_identity
            previous_source = None
            committed_identity = recovery.identity
            committed_source = _TransactionRole.RECOVERY
        elif public_identity == recovery.identity:
            previous_identity = backup.identity
            previous_source = _TransactionRole.BACKUP
            committed_identity = public_identity
            committed_source = None
        else:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    elif role_set == {_TransactionRole.RECOVERY}:
        recovery = role_map[_TransactionRole.RECOVERY]
        if public_identity is None:
            previous_identity = None
            previous_source = None
            committed_identity = recovery.identity
            committed_source = _TransactionRole.RECOVERY
        elif public_identity == recovery.identity:
            previous_identity = None
            previous_source = None
            committed_identity = public_identity
            committed_source = None
        else:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    else:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)

    if choice is _RecoveryChoice.PREVIOUS:
        return _ExclusiveRecoverySelection(
            identity=previous_identity,
            source_role=previous_source,
        )
    return _ExclusiveRecoverySelection(
        identity=committed_identity,
        source_role=committed_source,
    )


def _read_exclusive_roles(
    *,
    directory_fd: int,
    destination_key: str,
    transaction_id: str,
) -> tuple[_ExclusiveRoleBinding, ...]:
    names = _transaction_names(
        destination_key=destination_key,
        transaction_id=transaction_id,
    )
    expected_names = {
        names.temporary: _TransactionRole.TMP,
        names.backup: _TransactionRole.BACKUP,
        names.recovery: _TransactionRole.RECOVERY,
        names.quarantine: _TransactionRole.QUARANTINE,
    }
    destination_prefix = f".{destination_key}."
    selected_prefix = f".{destination_key}.{transaction_id}."
    entries = tuple(os.listdir(directory_fd))
    if any(
        name.startswith(destination_prefix)
        and (
            not name.startswith(selected_prefix)
            or name not in expected_names
        )
        for name in entries
    ):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    roles: list[_ExclusiveRoleBinding] = []
    for name, role in expected_names.items():
        if name not in entries:
            continue
        identity = _destination_identity(directory_fd, name)
        if identity is None:
            raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
        roles.append(_ExclusiveRoleBinding(role=role, name=name, identity=identity))
    return tuple(roles)


def _bind_exclusive_recovery(
    *,
    project_root: Path,
    destination: str | Path,
    transaction_id: str,
    choice: _RecoveryChoice,
    authority: object,
) -> _ExclusiveRecoveryBinding:
    _require_quiescence(authority)
    relative_destination = _validated_relative_destination(destination)
    root = project_root.absolute()
    directory_fds: list[int] = []
    first_error: BaseException | None = None
    result: _ExclusiveRecoveryBinding | None = None
    try:
        directory_fds, bindings, directory_fd = _open_existing_destination_directory(
            project_root=root,
            relative_destination=relative_destination,
        )
        _recheck_bindings(bindings)
        destination_key = _destination_key(relative_destination)
        public_identity = _destination_identity(
            directory_fd, relative_destination.name
        )
        roles = _read_exclusive_roles(
            directory_fd=directory_fd,
            destination_key=destination_key,
            transaction_id=transaction_id,
        )
        _recovery_selection(
            public_identity=public_identity,
            roles=roles,
            choice=choice,
        )
        result = _ExclusiveRecoveryBinding(
            project_root=root,
            relative_destination=relative_destination,
            transaction_id=transaction_id,
            destination_key=destination_key,
            parent_identity=_file_identity(os.fstat(directory_fd)),
            ancestor_identities=tuple(
                _file_identity(os.fstat(ancestor_fd))
                for ancestor_fd in directory_fds
            ),
            public_identity=public_identity,
            roles=roles,
            choice=choice,
        )
    except BaseException as error:
        first_error = error
    finally:
        for directory_fd in reversed(directory_fds):
            try:
                os.close(directory_fd)
            except BaseException as error:
                first_error = first_error or error
    if first_error is not None:
        if isinstance(first_error, AtomicWriteRecoveryError):
            raise first_error
        _raise_atomic_failure(_TerminalState.CONFLICT_PRESERVED, first_error)
    assert result is not None
    return _issue_exclusive_binding(result)


def _verify_exclusive_binding(
    *,
    directory_fds: Sequence[int],
    bindings: Sequence[_DirectoryBinding],
    directory_fd: int,
    binding: _ExclusiveRecoveryBinding,
    public_identity: tuple[int, int] | None,
    remaining_roles: tuple[_ExclusiveRoleBinding, ...],
) -> None:
    _recheck_bindings(bindings)
    if tuple(
        _file_identity(os.fstat(ancestor_fd))
        for ancestor_fd in directory_fds
    ) != binding.ancestor_identities:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    if _file_identity(os.fstat(directory_fd)) != binding.parent_identity:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    if (
        _destination_identity(directory_fd, binding.relative_destination.name)
        != public_identity
    ):
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)
    observed = _read_exclusive_roles(
        directory_fd=directory_fd,
        destination_key=binding.destination_key,
        transaction_id=binding.transaction_id,
    )
    if observed != remaining_roles:
        raise AtomicWriteRecoveryError(_TerminalState.CONFLICT_PRESERVED)


def _exclusive_recover(
    *,
    binding: _ExclusiveRecoveryBinding,
    authority: object,
    operations: _AtomicOperations = _OS_ATOMIC_OPERATIONS,
) -> _TerminalState:
    binding = _require_issued_exclusive_binding(binding)
    authority_capability = _require_quiescence(authority)
    directory_fds: list[int] = []
    first_error: BaseException | None = None
    result: _TerminalState | None = None
    try:
        directory_fds, bindings, directory_fd = _open_existing_destination_directory(
            project_root=binding.project_root,
            relative_destination=binding.relative_destination,
        )
        _recheck_bindings(bindings)
        selection = _recovery_selection(
            public_identity=binding.public_identity,
            roles=binding.roles,
            choice=binding.choice,
        )
        remaining = binding.roles
        current_public_identity = binding.public_identity
        _verify_exclusive_binding(
            directory_fds=directory_fds,
            bindings=bindings,
            directory_fd=directory_fd,
            binding=binding,
            public_identity=current_public_identity,
            remaining_roles=remaining,
        )

        if selection.identity is None and current_public_identity is not None:
            authority_capability.assert_quiesced()
            _verify_exclusive_binding(
                directory_fds=directory_fds,
                bindings=bindings,
                directory_fd=directory_fd,
                binding=binding,
                public_identity=current_public_identity,
                remaining_roles=remaining,
            )
            public_unlink_error: BaseException | None = None
            try:
                os.unlink(binding.relative_destination.name, dir_fd=directory_fd)
            except BaseException as error:
                public_unlink_error = error
            try:
                operations.fsync(directory_fd)
            except BaseException as error:
                _raise_atomic_failure(
                    _TerminalState.DURABILITY_UNKNOWN,
                    public_unlink_error or error,
                )
            if public_unlink_error is not None:
                _raise_atomic_failure(
                    _TerminalState.CONFLICT_PRESERVED,
                    public_unlink_error,
                )
            current_public_identity = None
            _verify_exclusive_binding(
                directory_fds=directory_fds,
                bindings=bindings,
                directory_fd=directory_fd,
                binding=binding,
                public_identity=current_public_identity,
                remaining_roles=remaining,
            )

        if selection.source_role is not None:
            source = next(
                role
                for role in remaining
                if role.role is selection.source_role
            )
            authority_capability.assert_quiesced()
            _verify_exclusive_binding(
                directory_fds=directory_fds,
                bindings=bindings,
                directory_fd=directory_fd,
                binding=binding,
                public_identity=current_public_identity,
                remaining_roles=remaining,
            )
            transition = _replace_public_once(
                directory_fd=directory_fd,
                source=_OwnedRole(
                    transaction_id=binding.transaction_id,
                    role=source.role,
                    parent_identity=binding.parent_identity,
                    name=source.name,
                    expected_identity=source.identity,
                    primitive="exclusive-role-to-public",
                ),
                destination_name=binding.relative_destination.name,
                previous_identity=current_public_identity,
                operations=operations,
            )
            if transition.outcome is not _OperationOutcome.UNCHANGED_PROVEN:
                _fsync_terminal_namespace(
                    directory_fd=directory_fd,
                    operations=operations,
                    first_error=transition.error,
                )
            if (
                transition.outcome is not _OperationOutcome.CHANGED_BOUND
                or transition.error is not None
            ):
                state = (
                    _TerminalState.CONFLICT_PRESERVED
                    if transition.outcome is _OperationOutcome.CONFLICT
                    else _TerminalState.QUARANTINED_SYNCED
                )
                _raise_atomic_failure(state, transition.error)
            current_public_identity = selection.identity
            remaining = tuple(role for role in remaining if role != source)
            _verify_exclusive_binding(
                directory_fds=directory_fds,
                bindings=bindings,
                directory_fd=directory_fd,
                binding=binding,
                public_identity=current_public_identity,
                remaining_roles=remaining,
            )

        for role in tuple(remaining):
            authority_capability.assert_quiesced()
            _verify_exclusive_binding(
                directory_fds=directory_fds,
                bindings=bindings,
                directory_fd=directory_fd,
                binding=binding,
                public_identity=current_public_identity,
                remaining_roles=remaining,
            )
            unlink_error: BaseException | None = None
            try:
                os.unlink(role.name, dir_fd=directory_fd)
            except BaseException as error:
                unlink_error = error
            try:
                operations.fsync(directory_fd)
            except BaseException as error:
                _raise_atomic_failure(
                    _TerminalState.DURABILITY_UNKNOWN,
                    unlink_error or error,
                )
            remaining = tuple(candidate for candidate in remaining if candidate != role)
            if unlink_error is not None:
                _raise_atomic_failure(
                    _TerminalState.CONFLICT_PRESERVED,
                    unlink_error,
                )
            if _destination_identity(directory_fd, role.name) is not None:
                _raise_atomic_failure(
                    _TerminalState.CONFLICT_PRESERVED,
                    OSError("preflight exclusive recovery role retained"),
                )
            if remaining:
                _verify_exclusive_binding(
                    directory_fds=directory_fds,
                    bindings=bindings,
                    directory_fd=directory_fd,
                    binding=binding,
                    public_identity=current_public_identity,
                    remaining_roles=remaining,
                )
        if _read_exclusive_roles(
            directory_fd=directory_fd,
            destination_key=binding.destination_key,
            transaction_id=binding.transaction_id,
        ):
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                OSError("preflight exclusive recovery roles retained"),
            )
        if (
            _destination_identity(directory_fd, binding.relative_destination.name)
            != selection.identity
        ):
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                OSError("preflight exclusive recovery public state changed"),
            )
        result = (
            _TerminalState.RECOVERED_COMMITTED
            if binding.choice is _RecoveryChoice.COMMITTED
            else _TerminalState.RECOVERED_PREVIOUS
        )
    except BaseException as error:
        first_error = error
    finally:
        for directory_fd in reversed(directory_fds):
            try:
                os.close(directory_fd)
            except BaseException as error:
                first_error = first_error or error
    if first_error is not None:
        if isinstance(first_error, AtomicWriteRecoveryError):
            raise first_error
        _raise_atomic_failure(_TerminalState.CONFLICT_PRESERVED, first_error)
    assert result is not None
    return result


def _raise_atomic_failure(
    state: _TerminalState,
    error: BaseException | None,
) -> NoReturn:
    failure = AtomicWriteRecoveryError(state)
    if error is None:
        raise failure
    raise failure from error


def _fsync_terminal_namespace(
    *,
    directory_fd: int,
    operations: _AtomicOperations,
    first_error: BaseException | None,
) -> None:
    try:
        operations.fsync(directory_fd)
    except BaseException as fsync_error:
        _raise_atomic_failure(
            _TerminalState.DURABILITY_UNKNOWN,
            first_error or fsync_error,
        )


def _classify_move(
    *,
    expected_identity: tuple[int, int],
    source: _EndpointObservation,
    target: _EndpointObservation,
) -> _OperationOutcome:
    if not source.known or not target.known:
        return _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    if source.identity == expected_identity and target.identity == expected_identity:
        return _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    if source.identity is None and target.identity == expected_identity:
        return _OperationOutcome.CHANGED_BOUND
    if source.identity == expected_identity and target.identity is None:
        return _OperationOutcome.UNCHANGED_PROVEN
    if source.identity == expected_identity and target.identity != expected_identity:
        return _OperationOutcome.UNCHANGED_PROVEN
    if source.identity is None and target.identity is None:
        return _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    return _OperationOutcome.CONFLICT


def _move_role_no_replace(
    *,
    directory_fd: int,
    source: _OwnedRole,
    target_name: str,
) -> _NamespaceTransition:
    primitive_error: BaseException | None = None
    try:
        _rename_no_replace(
            directory_fd,
            source.name,
            directory_fd,
            target_name,
        )
    except BaseException as caught_error:
        primitive_error = caught_error
    source_observation = _observe_endpoint(directory_fd, source.name)
    target_observation = _observe_endpoint(directory_fd, target_name)
    transition_error = (
        primitive_error
        or source_observation.error
        or target_observation.error
    )
    outcome = _classify_move(
        expected_identity=source.expected_identity,
        source=source_observation,
        target=target_observation,
    )
    if (
        primitive_error is None
        and outcome is _OperationOutcome.UNCHANGED_PROVEN
    ):
        outcome = (
            _OperationOutcome.CONFLICT
            if target_observation.identity is not None
            and target_observation.identity != source.expected_identity
            else _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
        )
    if transition_error is None and outcome is not _OperationOutcome.CHANGED_BOUND:
        transition_error = OSError("preflight namespace transition failed")
    return _NamespaceTransition(
        outcome=outcome,
        source=source_observation,
        target=target_observation,
        error=transition_error,
    )


def _classify_public_replace(
    *,
    new_identity: tuple[int, int],
    previous_identity: tuple[int, int] | None,
    source: _EndpointObservation,
    target: _EndpointObservation,
) -> _OperationOutcome:
    if not source.known or not target.known:
        return _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    if source.identity is None and target.identity == new_identity:
        return _OperationOutcome.CHANGED_BOUND
    if (
        source.identity == new_identity
        and target.identity == previous_identity
    ):
        return _OperationOutcome.UNCHANGED_PROVEN
    if source.identity == new_identity and target.identity == new_identity:
        return _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    if source.identity is None and target.identity is None:
        return _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    return _OperationOutcome.CONFLICT


def _replace_public_once(
    *,
    directory_fd: int,
    source: _OwnedRole,
    destination_name: str,
    previous_identity: tuple[int, int] | None,
    operations: _AtomicOperations,
) -> _NamespaceTransition:
    primitive_error: BaseException | None = None
    try:
        operations.replace(
            source.name,
            destination_name,
            source_directory_fd=directory_fd,
            destination_directory_fd=directory_fd,
        )
    except BaseException as caught_error:
        primitive_error = caught_error
    source_observation = _observe_endpoint(directory_fd, source.name)
    target_observation = _observe_endpoint(directory_fd, destination_name)
    transition_error = (
        primitive_error
        or source_observation.error
        or target_observation.error
    )
    outcome = _classify_public_replace(
        new_identity=source.expected_identity,
        previous_identity=previous_identity,
        source=source_observation,
        target=target_observation,
    )
    if transition_error is None and outcome is not _OperationOutcome.CHANGED_BOUND:
        transition_error = OSError("preflight public replacement failed")
    return _NamespaceTransition(
        outcome=outcome,
        source=source_observation,
        target=target_observation,
        error=transition_error,
    )


def _link_role_no_overwrite(
    *,
    directory_fd: int,
    source: _OwnedRole,
    target_name: str,
) -> _NamespaceTransition:
    primitive_error: BaseException | None = None
    try:
        os.link(
            source.name,
            target_name,
            src_dir_fd=directory_fd,
            dst_dir_fd=directory_fd,
            follow_symlinks=False,
        )
    except BaseException as caught_error:
        primitive_error = caught_error
    source_observation = _observe_endpoint(directory_fd, source.name)
    target_observation = _observe_endpoint(directory_fd, target_name)
    transition_error = (
        primitive_error
        or source_observation.error
        or target_observation.error
    )
    if not source_observation.known or not target_observation.known:
        outcome = _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    elif (
        source_observation.identity == source.expected_identity
        and target_observation.identity == source.expected_identity
    ):
        outcome = _OperationOutcome.CHANGED_BOUND
    elif (
        source_observation.identity == source.expected_identity
        and target_observation.identity is None
    ):
        outcome = _OperationOutcome.UNCHANGED_PROVEN
    else:
        outcome = _OperationOutcome.CONFLICT
    if primitive_error is None and outcome is _OperationOutcome.UNCHANGED_PROVEN:
        outcome = _OperationOutcome.AMBIGUOUS_MAY_HAVE_CHANGED
    if transition_error is None and outcome is not _OperationOutcome.CHANGED_BOUND:
        transition_error = OSError("preflight link transition failed")
    return _NamespaceTransition(
        outcome=outcome,
        source=source_observation,
        target=target_observation,
        error=transition_error,
    )


def _rename_no_replace(
    source_directory_fd: int,
    source: str,
    target_directory_fd: int,
    target: str,
) -> None:
    if sys.platform == "darwin":
        symbol = "renameatx_np"
        no_replace_flag = 0x00000004
    elif sys.platform.startswith("linux"):
        symbol = "renameat2"
        no_replace_flag = 0x00000001
    else:
        raise OSError(errno.ENOTSUP, "preflight no-replace rename unavailable")

    library = ctypes.CDLL(None, use_errno=True)
    try:
        primitive = getattr(library, symbol)
    except AttributeError as error:
        raise OSError(
            errno.ENOTSUP,
            "preflight no-replace rename unavailable",
        ) from error
    primitive.argtypes = (
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    )
    primitive.restype = ctypes.c_int
    ctypes.set_errno(0)
    result = primitive(
        source_directory_fd,
        os.fsencode(source),
        target_directory_fd,
        os.fsencode(target),
        no_replace_flag,
    )
    if result != 0:
        error_number = ctypes.get_errno() or errno.EIO
        raise OSError(error_number, "preflight no-replace rename failed")


def _quarantine_role(
    *,
    directory_fd: int,
    source: _OwnedRole,
    quarantine_name: str,
    operations: _AtomicOperations,
    first_error: BaseException | None,
) -> NoReturn:
    transition = _move_role_no_replace(
        directory_fd=directory_fd,
        source=source,
        target_name=quarantine_name,
    )
    authoritative_error = transition.error or first_error
    if transition.outcome is not _OperationOutcome.UNCHANGED_PROVEN:
        _fsync_terminal_namespace(
            directory_fd=directory_fd,
            operations=operations,
            first_error=authoritative_error,
        )
    if transition.outcome is _OperationOutcome.CHANGED_BOUND:
        _raise_atomic_failure(
            _TerminalState.QUARANTINED_SYNCED,
            authoritative_error,
        )
    if transition.outcome is _OperationOutcome.UNCHANGED_PROVEN:
        _raise_atomic_failure(
            _TerminalState.CONFLICT_PRESERVED,
            authoritative_error,
        )
    if transition.outcome is _OperationOutcome.CONFLICT:
        _raise_atomic_failure(
            _TerminalState.CONFLICT_PRESERVED,
            authoritative_error,
        )
    _raise_atomic_failure(
        _TerminalState.QUARANTINED_SYNCED,
        authoritative_error,
    )


def _rollback_replaced_publication(
    *,
    directory_fd: int,
    parent_identity: tuple[int, int],
    destination_name: str,
    names: _TransactionNames,
    new_identity: tuple[int, int],
    previous_identity: tuple[int, int] | None,
    operations: _AtomicOperations,
    primary_error: BaseException,
) -> NoReturn:
    public_source = _OwnedRole(
        transaction_id=names.transaction_id,
        role=_TransactionRole.RECOVERY,
        parent_identity=parent_identity,
        name=destination_name,
        expected_identity=new_identity,
        primitive="public-to-recovery",
    )
    move = _move_role_no_replace(
        directory_fd=directory_fd,
        source=public_source,
        target_name=names.recovery,
    )
    authoritative_error = move.error or primary_error
    if move.outcome is not _OperationOutcome.UNCHANGED_PROVEN:
        _fsync_terminal_namespace(
            directory_fd=directory_fd,
            operations=operations,
            first_error=authoritative_error,
        )
    if (
        move.outcome is not _OperationOutcome.CHANGED_BOUND
        or move.error is not None
    ):
        state = (
            _TerminalState.CONFLICT_PRESERVED
            if move.outcome is _OperationOutcome.CONFLICT
            or (
                move.outcome is _OperationOutcome.UNCHANGED_PROVEN
                and move.target.identity is not None
            )
            else _TerminalState.QUARANTINED_SYNCED
        )
        _raise_atomic_failure(state, authoritative_error)

    if previous_identity is None:
        _raise_atomic_failure(
            _TerminalState.QUARANTINED_SYNCED,
            primary_error,
        )

    backup = _OwnedRole(
        transaction_id=names.transaction_id,
        role=_TransactionRole.BACKUP,
        parent_identity=parent_identity,
        name=names.backup,
        expected_identity=previous_identity,
        primitive="backup-to-public",
    )
    link = _link_role_no_overwrite(
        directory_fd=directory_fd,
        source=backup,
        target_name=destination_name,
    )
    authoritative_error = link.error or primary_error
    if link.outcome is not _OperationOutcome.UNCHANGED_PROVEN:
        _fsync_terminal_namespace(
            directory_fd=directory_fd,
            operations=operations,
            first_error=authoritative_error,
        )
    if link.outcome is not _OperationOutcome.CHANGED_BOUND or link.error is not None:
        state = (
            _TerminalState.CONFLICT_PRESERVED
            if link.outcome is _OperationOutcome.CONFLICT
            or (
                link.outcome is _OperationOutcome.UNCHANGED_PROVEN
                and link.target.identity is not None
            )
            else _TerminalState.QUARANTINED_SYNCED
        )
        _raise_atomic_failure(state, authoritative_error)
    _raise_atomic_failure(
        _TerminalState.QUARANTINED_SYNCED,
        primary_error,
    )


def _atomic_write(
    *,
    project_root: Path,
    destination: str | Path,
    payload: str,
    operations: _AtomicOperations = _OS_ATOMIC_OPERATIONS,
) -> None:
    root = project_root.absolute()
    relative_destination = _validated_relative_destination(destination)
    directory_fds: list[int] = []
    bindings: list[_DirectoryBinding] = []
    file_descriptor: int | None = None
    first_failure: BaseException | None = None
    terminal_state = _TerminalState.CLEAN_PREVIOUS
    try:
        directory_fds, bindings = _open_trusted_root(root)
        root_fd = directory_fds[-1]
        current_fd = root_fd
        directory_parts = relative_destination.parts[:-1]
        first_missing_part = len(directory_parts)
        for index, part in enumerate(directory_parts):
            try:
                expected = os.stat(
                    part,
                    dir_fd=current_fd,
                    follow_symlinks=False,
                )
            except FileNotFoundError:
                first_missing_part = index
                break
            if not stat.S_ISDIR(expected.st_mode):
                raise OSError("preflight directory identity changed")
            child_fd = os.open(part, _directory_flags(), dir_fd=current_fd)
            directory_fds.append(child_fd)
            identity = _file_identity(os.fstat(child_fd))
            if identity != _file_identity(expected):
                raise OSError("preflight directory identity changed")
            bindings.append(
                _DirectoryBinding(
                    parent_fd=current_fd,
                    name=part,
                    child_fd=child_fd,
                    identity=identity,
                )
            )
            current_fd = child_fd
            _recheck_bindings(bindings)

        _require_transaction_names_fit(
            directory_fd=current_fd,
            relative_destination=relative_destination,
        )
        for part in directory_parts[first_missing_part:]:
            current_fd = _open_or_create_directory(
                parent_fd=current_fd,
                name=part,
                operations=operations,
                bindings=bindings,
            )
            directory_fds.append(current_fd)

        _recheck_bindings(bindings)
        names = _prepare_transaction_names(
            directory_fd=current_fd,
            relative_destination=relative_destination,
        )
        parent_identity = _file_identity(os.fstat(current_fd))
        file_descriptor = os.open(
            names.temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=current_fd,
        )
        try:
            temporary_identity = _file_identity(os.fstat(file_descriptor))
        except BaseException as identity_error:
            _fsync_terminal_namespace(
                directory_fd=current_fd,
                operations=operations,
                first_error=identity_error,
            )
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                identity_error,
            )
        temporary = _OwnedRole(
            transaction_id=names.transaction_id,
            role=_TransactionRole.TMP,
            parent_identity=parent_identity,
            name=names.temporary,
            expected_identity=temporary_identity,
            primitive="exclusive-create",
        )
        _fsync_terminal_namespace(
            directory_fd=current_fd,
            operations=operations,
            first_error=None,
        )
        terminal_state = _TerminalState.QUARANTINED_SYNCED
        handle = os.fdopen(file_descriptor, "w", encoding="utf-8")
        file_descriptor = None
        with handle:
            handle.write(payload)
            handle.flush()
            operations.fsync(handle.fileno())
        _recheck_bindings(bindings)
        if _destination_identity(current_fd, names.temporary) != temporary_identity:
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                OSError("preflight temporary file identity changed"),
            )
        _raise_if_cli_interrupted()

        previous_identity = _destination_identity(
            current_fd, relative_destination.name
        )
        if previous_identity is not None:
            public_previous = _OwnedRole(
                transaction_id=names.transaction_id,
                role=_TransactionRole.BACKUP,
                parent_identity=parent_identity,
                name=relative_destination.name,
                expected_identity=previous_identity,
                primitive="public-to-backup",
            )
            backup_link = _link_role_no_overwrite(
                directory_fd=current_fd,
                source=public_previous,
                target_name=names.backup,
            )
            if backup_link.outcome is not _OperationOutcome.UNCHANGED_PROVEN:
                _fsync_terminal_namespace(
                    directory_fd=current_fd,
                    operations=operations,
                    first_error=backup_link.error,
                )
            if (
                backup_link.outcome is not _OperationOutcome.CHANGED_BOUND
                or backup_link.error is not None
            ):
                _raise_atomic_failure(
                    _TerminalState.CONFLICT_PRESERVED,
                    backup_link.error,
                )
        _raise_if_cli_interrupted()

        _recheck_bindings(bindings)
        if _destination_identity(current_fd, names.temporary) != temporary_identity:
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                OSError("preflight temporary file identity changed"),
            )
        if _destination_identity(current_fd, relative_destination.name) != previous_identity:
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                OSError("preflight destination identity changed"),
            )
        _raise_if_cli_interrupted()

        replacement = _replace_public_once(
            directory_fd=current_fd,
            source=temporary,
            destination_name=relative_destination.name,
            previous_identity=previous_identity,
            operations=operations,
        )
        if replacement.outcome is _OperationOutcome.UNCHANGED_PROVEN:
            _quarantine_role(
                directory_fd=current_fd,
                source=temporary,
                quarantine_name=names.quarantine,
                operations=operations,
                first_error=replacement.error,
            )
        if replacement.outcome is not _OperationOutcome.CHANGED_BOUND:
            _fsync_terminal_namespace(
                directory_fd=current_fd,
                operations=operations,
                first_error=replacement.error,
            )
            failure_state = (
                _TerminalState.CONFLICT_PRESERVED
                if replacement.outcome is _OperationOutcome.CONFLICT
                else _TerminalState.QUARANTINED_SYNCED
            )
            _raise_atomic_failure(failure_state, replacement.error)

        _fsync_terminal_namespace(
            directory_fd=current_fd,
            operations=operations,
            first_error=replacement.error,
        )
        terminal_state = _TerminalState.CONFLICT_PRESERVED
        if replacement.error is not None:
            _raise_atomic_failure(
                _TerminalState.QUARANTINED_SYNCED,
                replacement.error,
            )
        _recheck_bindings(bindings)
        if (
            _destination_identity(current_fd, relative_destination.name)
            != temporary_identity
        ):
            _raise_atomic_failure(
                _TerminalState.CONFLICT_PRESERVED,
                OSError("preflight replacement identity changed"),
            )
        try:
            arbitration_mask = _block_cli_interrupts()
            try:
                _raise_if_cli_interrupted()
            finally:
                _restore_signal_mask(arbitration_mask)
        except BaseException as primary_error:
            _rollback_replaced_publication(
                directory_fd=current_fd,
                parent_identity=parent_identity,
                destination_name=relative_destination.name,
                names=names,
                new_identity=temporary_identity,
                previous_identity=previous_identity,
                operations=operations,
                primary_error=primary_error,
            )

        terminal_state = _TerminalState.CLEAN_COMMITTED
        if previous_identity is not None:
            backup = _OwnedRole(
                transaction_id=names.transaction_id,
                role=_TransactionRole.BACKUP,
                parent_identity=parent_identity,
                name=names.backup,
                expected_identity=previous_identity,
                primitive="backup-to-quarantine",
            )
            _quarantine_role(
                directory_fd=current_fd,
                source=backup,
                quarantine_name=names.quarantine,
                operations=operations,
                first_error=OSError("preflight committed backup retained"),
            )
    except BaseException as error:
        first_failure = error
    finally:
        if file_descriptor is not None:
            try:
                os.close(file_descriptor)
            except BaseException as error:
                first_failure = first_failure or error
        for directory_fd in reversed(directory_fds):
            try:
                os.close(directory_fd)
            except BaseException as error:
                first_failure = first_failure or error
    if first_failure is not None:
        if isinstance(first_failure, AtomicWriteRecoveryError):
            raise first_failure
        _raise_atomic_failure(terminal_state, first_failure)


class _PreflightArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        del message
        raise ValueError("invalid preflight arguments")


def _parser() -> argparse.ArgumentParser:
    parser = _PreflightArgumentParser(
        description="Collect a read-only project preflight",
        add_help=False,
        allow_abbrev=False,
    )
    parser.add_argument("--scope", choices=("local", "integration", "live"), required=True)
    parser.add_argument("--output")
    return parser


def _run_cli(
    argv: Sequence[str] | None,
    *,
    project_root: Path,
    supervisor: _Supervisor,
    writer: _Writer,
    serializer: Callable[[PreflightReport], str] = _serialize_report,
) -> int:
    try:
        arguments = _parser().parse_args(argv)
    except ValueError:
        sys.stderr.write("preflight_usage_error\n")
        return 2
    boundary: _SignalBoundary | None = None
    failed = False
    exit_code = 3
    try:
        if os.name == "posix":
            boundary = _SignalBoundary.install()
        report = supervisor.collect(project_root=project_root)
        _raise_if_cli_interrupted()
        payload = serializer(report)
        _raise_if_cli_interrupted()
        if arguments.output is None:
            sys.stdout.write(payload)
        else:
            _resolve_output_path(
                project_root=project_root,
                output=Path(arguments.output),
            )
            writer(
                project_root=project_root,
                destination=arguments.output,
                payload=payload,
            )
        _raise_if_cli_interrupted()
        exit_code = _status_exit_code(report, arguments.scope)
    except BaseException:
        failed = True
    finally:
        if boundary is not None:
            try:
                boundary.restore()
            except BaseException:
                failed = True
            failed = failed or boundary.interrupted
    if failed:
        sys.stderr.write("preflight_internal_error\n")
        return 3
    return exit_code


def _production_cli_runtime() -> _CliRuntime:
    project_root = Path(__file__).resolve().parents[1]
    return _CliRuntime(
        project_root=project_root,
        supervisor=ProductionPreflightSupervisor(),
        writer=_atomic_write,
        serializer=_serialize_report,
    )


_CLI_RUNTIME_FACTORY: ContextVar[Callable[[], _CliRuntime]] = ContextVar(
    "preflight_cli_runtime_factory",
    default=_production_cli_runtime,
)


def main(argv: Sequence[str] | None = None) -> int:
    try:
        runtime = _CLI_RUNTIME_FACTORY.get()()
        return _run_cli(
            argv,
            project_root=runtime.project_root,
            supervisor=runtime.supervisor,
            writer=runtime.writer,
            serializer=runtime.serializer,
        )
    except BaseException:
        sys.stderr.write("preflight_internal_error\n")
        return 3


if __name__ == "__main__":
    raise SystemExit(main())

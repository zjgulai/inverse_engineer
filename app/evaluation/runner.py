from __future__ import annotations

import errno
import os
import secrets
import stat
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from app.evaluation.contracts import (
    EvaluationRun,
    Gate,
    aggregate_gate_status,
)
from app.evaluation.gates import GateEvaluator
from app.evaluation.knowledge_qa_replay import GateEvidenceCollector

_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
_TEMP_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
_MAX_CLEANUP_ATTEMPTS = 2


@dataclass(frozen=True)
class _FileIdentity:
    device: int
    inode: int
    file_type: int
    device_type: int


@dataclass
class _OwnedFileDescriptor:
    value: int
    identity: _FileIdentity
    close_attempts: int = 0
    released: bool = False


class QualityGateRunnerError(RuntimeError):
    """A stable fail-closed Runner boundary."""


class QualityGateSaveError(QualityGateRunnerError):
    """The evaluation artifact was not durably published."""


class QualityGateRunner:
    def __init__(
        self,
        collector: GateEvidenceCollector,
        evaluator: GateEvaluator,
    ) -> None:
        self._collector = collector
        self._evaluator = evaluator

    async def run(
        self,
        *,
        dataset_dir: Path,
        run_id: str,
        build_id: str,
    ) -> EvaluationRun:
        started_at = datetime.now(UTC)
        collected = await self._collector.collect(
            dataset_dir=dataset_dir,
            run_id=run_id,
        )
        if collected.measurements.evidence_mode is not collected.evidence_mode:
            raise QualityGateRunnerError("collected evidence mode does not match measurements")

        results = await self._evaluator.evaluate_all(
            collected.measurements,
            collected.evidence_refs,
        )
        if any(result.evidence_refs != collected.evidence_refs for result in results):
            raise QualityGateRunnerError("gate evidence does not match collected evidence")

        required_gates = tuple(Gate)
        overall_status = aggregate_gate_status(results, required_gates)
        completed_at = datetime.now(UTC)
        return EvaluationRun(
            run_id=run_id,
            dataset_version=collected.dataset_version,
            build_id=build_id,
            config_hash=collected.config_hash,
            evidence_mode=collected.evidence_mode,
            started_at=started_at,
            completed_at=completed_at,
            required_gates=required_gates,
            gate_results=results,
            overall_status=overall_status,
        )

    def save(self, *, output_path: Path, run: EvaluationRun) -> None:
        payload = (run.model_dump_json(indent=2) + "\n").encode("utf-8")
        absolute_output = _validated_output_path(output_path)

        parent: _OwnedFileDescriptor | None = None
        temp: _OwnedFileDescriptor | None = None
        temp_name: str | None = None
        first_error: BaseException | None = None
        try:
            parent = _open_directory_chain(absolute_output.parent)
            _reject_symlink_or_non_regular_leaf(parent.value, absolute_output.name)
            temp, temp_name = _open_unique_temp(parent.value, absolute_output.name)
            os.fchmod(temp.value, 0o600)
            _write_all(temp.value, payload)
            os.fsync(temp.value)
            close_error = _close_owned_descriptor(temp)
            if close_error is not None:
                raise close_error

            _require_owned_leaf(parent.value, temp_name, temp.identity)
            _reject_symlink_or_non_regular_leaf(parent.value, absolute_output.name)
            os.replace(
                temp_name,
                absolute_output.name,
                src_dir_fd=parent.value,
                dst_dir_fd=parent.value,
            )
            temp_name = None
            os.fsync(parent.value)
        except BaseException as exc:
            first_error = exc
        finally:
            if temp_name is not None and parent is not None and temp is not None:
                cleanup_error = _unlink_owned_leaf(
                    parent.value,
                    temp_name,
                    temp.identity,
                )
                if first_error is None and cleanup_error is not None:
                    first_error = cleanup_error
            if temp is not None:
                cleanup_error = _close_owned_descriptor(temp)
                if first_error is None and cleanup_error is not None:
                    first_error = cleanup_error
            if parent is not None:
                cleanup_error = _close_owned_descriptor(parent)
                if first_error is None and cleanup_error is not None:
                    first_error = cleanup_error

        if first_error is not None:
            if isinstance(first_error, Exception):
                raise QualityGateSaveError(
                    "quality gate artifact could not be saved"
                ) from first_error
            raise first_error


def _validated_output_path(output_path: Path) -> Path:
    absolute_output = output_path.absolute()
    normalized_output = Path(os.path.abspath(output_path))
    if (
        ".." in output_path.parts
        or absolute_output != normalized_output
        or absolute_output != absolute_output.resolve(strict=False)
        or absolute_output.name in ("", ".", "..")
    ):
        raise QualityGateSaveError("quality gate output path is not canonical")
    return absolute_output


def _open_directory_chain(directory: Path) -> _OwnedFileDescriptor:
    absolute_directory = directory.absolute()
    current: _OwnedFileDescriptor | None = None
    next_descriptor: _OwnedFileDescriptor | None = None
    try:
        current = _own_descriptor(
            os.open(absolute_directory.anchor, _DIRECTORY_FLAGS)
        )
        for component in absolute_directory.parts[1:]:
            try:
                try:
                    next_descriptor = _own_descriptor(
                        os.open(component, _DIRECTORY_FLAGS, dir_fd=current.value)
                    )
                except FileNotFoundError:
                    os.mkdir(component, mode=0o700, dir_fd=current.value)
                    os.fsync(current.value)
                    next_descriptor = _own_descriptor(
                        os.open(component, _DIRECTORY_FLAGS, dir_fd=current.value)
                    )
                close_error = _close_owned_descriptor(current)
                if close_error is not None:
                    raise close_error
                current = next_descriptor
                next_descriptor = None
            except BaseException:
                if next_descriptor is not None:
                    _close_owned_descriptor(next_descriptor)
                    next_descriptor = None
                raise
        result = current
        current = None
        return result
    except BaseException:
        raise
    finally:
        if next_descriptor is not None:
            _close_owned_descriptor(next_descriptor)
        if current is not None:
            _close_owned_descriptor(current)


def _identity_from_stat(file_stat: os.stat_result) -> _FileIdentity:
    return _FileIdentity(
        device=file_stat.st_dev,
        inode=file_stat.st_ino,
        file_type=stat.S_IFMT(file_stat.st_mode),
        device_type=file_stat.st_rdev,
    )


def _descriptor_identity(file_descriptor: int) -> _FileIdentity:
    return _identity_from_stat(os.fstat(file_descriptor))


def _own_descriptor(file_descriptor: int) -> _OwnedFileDescriptor:
    try:
        identity = _descriptor_identity(file_descriptor)
    except BaseException:
        try:
            os.close(file_descriptor)
        except BaseException:
            pass
        raise
    return _OwnedFileDescriptor(value=file_descriptor, identity=identity)


def _close_owned_descriptor(
    descriptor: _OwnedFileDescriptor,
) -> BaseException | None:
    if descriptor.released:
        return None

    first_error: BaseException | None = None
    while descriptor.close_attempts < _MAX_CLEANUP_ATTEMPTS:
        descriptor.close_attempts += 1
        try:
            os.close(descriptor.value)
        except BaseException as exc:
            if first_error is None:
                first_error = exc
            try:
                current_identity = _descriptor_identity(descriptor.value)
            except OSError:
                descriptor.released = True
                return first_error
            except BaseException:
                descriptor.released = True
                return first_error
            if current_identity != descriptor.identity:
                descriptor.released = True
                return first_error
            continue
        descriptor.released = True
        return first_error
    return first_error


def _reject_symlink_or_non_regular_leaf(parent_fd: int, name: str) -> None:
    try:
        leaf = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(leaf.st_mode) or not stat.S_ISREG(leaf.st_mode):
        raise QualityGateSaveError("quality gate output leaf is not a regular file")


def _open_unique_temp(
    parent_fd: int,
    output_name: str,
) -> tuple[_OwnedFileDescriptor, str]:
    for _ in range(128):
        temp_name = f".{output_name}.{secrets.token_hex(16)}.tmp"
        try:
            return (
                _own_descriptor(
                    os.open(temp_name, _TEMP_FLAGS, 0o600, dir_fd=parent_fd)
                ),
                temp_name,
            )
        except OSError as exc:
            if exc.errno != errno.EEXIST:
                raise
    raise QualityGateSaveError("quality gate temporary name allocation failed")


def _leaf_identity(parent_fd: int, name: str) -> _FileIdentity | None:
    try:
        leaf = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    return _identity_from_stat(leaf)


def _require_owned_leaf(
    parent_fd: int,
    name: str,
    identity: _FileIdentity,
) -> None:
    if _leaf_identity(parent_fd, name) != identity:
        raise QualityGateSaveError("quality gate temporary leaf identity changed")


def _unlink_owned_leaf(
    parent_fd: int,
    name: str,
    identity: _FileIdentity,
) -> BaseException | None:
    first_error: BaseException | None = None
    for _ in range(_MAX_CLEANUP_ATTEMPTS):
        try:
            current_identity = _leaf_identity(parent_fd, name)
        except BaseException as exc:
            return first_error or exc
        if current_identity is None or current_identity != identity:
            return None
        try:
            os.unlink(name, dir_fd=parent_fd)
        except BaseException as exc:
            if first_error is None:
                first_error = exc
            continue
        return None
    return first_error


def _write_all(file_descriptor: int, payload: bytes) -> None:
    offset = 0
    while offset < len(payload):
        try:
            written = os.write(file_descriptor, payload[offset:])
        except InterruptedError:
            continue
        if written <= 0:
            raise OSError("quality gate artifact write made no progress")
        offset += written
